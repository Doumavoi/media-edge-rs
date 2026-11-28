use crate::cache::{CachedImage, ImageCache, MediaPathCache, ResolvedMedia};
use crate::direct_play::{ProxyBody, resolve_direct_disk_path, serve_file_direct};
use crate::metrics::EdgeMetrics;
use crate::prefetch::Prefetcher;
use crate::subtitles::{
    MAX_CLEANABLE_SUBTITLE_BYTES, SubtitleFormat, clean_subtitle_text, decode_subtitle_bytes,
    parse_text_subtitle_format,
};
use bytes::Bytes;
use http::header::{self, HeaderName, HeaderValue};
use http::{Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;
use tracing::{debug, warn};

pub type HttpClient = Client<HttpConnector, Incoming>;

const MAX_CACHEABLE_IMAGE_BYTES: usize = 2 * 1024 * 1024;

pub struct EdgeState {
    pub upstream_addr: String,
    pub jellyfin_base_url: String,
    pub media_prefix: String,
    pub disk_roots: Vec<(String, &'static str)>,
    pub http_api: reqwest::Client,
    pub image_cache: ImageCache,
    pub path_cache: MediaPathCache,
    pub prefetcher: Arc<Prefetcher>,
    pub metrics: Arc<EdgeMetrics>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinItemsResponse {
    #[serde(default)]
    items: Vec<JellyfinItemInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinItemInfo {
    #[serde(default)]
    path: Option<String>,
    #[serde(rename = "Type", default)]
    item_type: Option<String>,
    #[serde(default)]
    series_id: Option<String>,
}

/// Extract item_id if this request is a Direct Play video stream or file download.
pub fn parse_direct_play_item_id(method: &Method, uri: &Uri) -> Option<String> {
    if method != Method::GET && method != Method::HEAD {
        return None;
    }
    let path = uri.path();
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    // The id is interpolated into a Jellyfin API URL: accept only GUID-shaped values.
    let id = *segments.get(1)?;
    if !(32..=36).contains(&id.len()) || !id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        return None;
    }
    // Another media source = another file than the item's Path: let Jellyfin pick it.
    let normalize = |s: &str| s.replace('-', "").to_ascii_lowercase();
    let other_source = uri.query().unwrap_or("").split('&').any(|pair| {
        pair.split_once('=').is_some_and(|(k, v)| {
            k.eq_ignore_ascii_case("mediasourceid")
                && !v.is_empty()
                && normalize(v) != normalize(id)
        })
    });
    if other_source {
        return None;
    }

    // Case 1: /Videos/{itemId}/stream or /Videos/{itemId}/stream.{ext} with static=true
    if segments.len() == 3
        && segments[0].eq_ignore_ascii_case("videos")
        && (segments[2].eq_ignore_ascii_case("stream")
            || segments[2].to_ascii_lowercase().starts_with("stream."))
    {
        let query = uri.query().unwrap_or("");
        let is_static = query.split('&').any(|pair| {
            let mut kv = pair.splitn(2, '=');
            match (kv.next(), kv.next()) {
                (Some(k), Some(v)) => {
                    k.eq_ignore_ascii_case("static") && v.eq_ignore_ascii_case("true")
                }
                _ => false,
            }
        });
        if is_static {
            return Some(segments[1].to_string());
        }
    }

    // Case 2: /Items/{itemId}/Download
    if segments.len() == 3
        && segments[0].eq_ignore_ascii_case("items")
        && segments[2].eq_ignore_ascii_case("download")
    {
        return Some(segments[1].to_string());
    }

    None
}

pub fn is_cacheable_image(method: &Method, path: &str) -> bool {
    if method != Method::GET {
        return false;
    }
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    segments.len() >= 4
        && segments[0].eq_ignore_ascii_case("items")
        && segments[2].eq_ignore_ascii_case("images")
}

/// Extract Jellyfin API token from headers or query string.
pub fn extract_jellyfin_token(req: &Request<Incoming>) -> Option<String> {
    for hdr in ["x-emby-token", "x-mediabrowser-token"] {
        if let Some(val) = req.headers().get(hdr).and_then(|v| v.to_str().ok()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    for hdr in [header::AUTHORIZATION.as_str(), "x-emby-authorization"] {
        if let Some(val) = req.headers().get(hdr).and_then(|v| v.to_str().ok())
            && let Some(token) = parse_mediabrowser_token(val)
        {
            return Some(token);
        }
    }
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            let mut kv = pair.splitn(2, '=');
            if let (Some(k), Some(v)) = (kv.next(), kv.next())
                && (k.eq_ignore_ascii_case("api_key") || k.eq_ignore_ascii_case("apikey"))
                && !v.is_empty()
            {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn parse_mediabrowser_token(header_val: &str) -> Option<String> {
    let lower = header_val.to_ascii_lowercase();
    let idx = lower.find("token=")?;
    let rest = &header_val[idx + 6..];
    let val = if let Some(stripped) = rest.strip_prefix('"') {
        stripped.split('"').next()?
    } else {
        rest.split([',', ' ']).next()?
    };
    if val.is_empty() {
        None
    } else {
        Some(val.to_string())
    }
}

fn hash_token(token: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    token.hash(&mut hasher);
    hasher.finish()
}

fn compute_etag(bytes: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    format!("\"{:016x}-{:x}\"", hasher.finish(), bytes.len())
}

/// Weak-comparison ETag matcher per RFC 9110 §13.1.2 for `If-None-Match`.
pub fn if_none_match_matches(header_val: &str, etag: &str) -> bool {
    fn norm(s: &str) -> &str {
        let t = s.trim();
        t.strip_prefix("W/")
            .or_else(|| t.strip_prefix("w/"))
            .unwrap_or(t)
            .trim()
    }
    let target = norm(etag);
    if target.is_empty() {
        return false;
    }
    header_val.split(',').any(|cand| {
        let c = cand.trim();
        c == "*" || norm(c) == target
    })
}

fn default_image_cache_control(path_and_query: &str) -> String {
    if path_and_query.to_ascii_lowercase().contains("tag=") {
        "public, max-age=604800, immutable".to_string()
    } else {
        "private, max-age=3600".to_string()
    }
}

fn is_websocket_upgrade(req: &Request<Incoming>) -> bool {
    let has_upgrade_conn = req
        .headers()
        .get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_ascii_lowercase().contains("upgrade"))
        .unwrap_or(false);
    has_upgrade_conn && req.headers().contains_key(header::UPGRADE)
}

fn strip_hop_by_hop(headers: &mut http::HeaderMap, preserve_upgrade: bool) {
    let extra: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();

    if !preserve_upgrade {
        headers.remove(header::CONNECTION);
        headers.remove(header::UPGRADE);
    }
    headers.remove("keep-alive");
    headers.remove("proxy-authenticate");
    headers.remove("proxy-authorization");
    headers.remove(header::TE);
    headers.remove(header::TRAILER);
    headers.remove(header::TRANSFER_ENCODING);
    headers.remove("proxy-connection");

    for name in extra {
        if preserve_upgrade && name == header::UPGRADE {
            continue;
        }
        headers.remove(name);
    }
}

fn text_response(status: StatusCode, body: String) -> Response<ProxyBody> {
    let mut resp = Response::new(
        Full::new(Bytes::from(body))
            .map_err(|never| match never {})
            .boxed(),
    );
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

async fn resolve_media_for_caller(
    state: &EdgeState,
    item_id: &str,
    token: &str,
) -> Option<ResolvedMedia> {
    let thash = hash_token(token);
    if let Some(cached) = state.path_cache.get(thash, item_id) {
        return Some(cached);
    }

    let url = format!(
        "{}/Items?Ids={item_id}&Fields=Path",
        state.jellyfin_base_url
    );
    let resp = state
        .http_api
        .get(&url)
        .header("Authorization", format!("MediaBrowser Token=\"{token}\""))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let parsed: JellyfinItemsResponse = resp.json().await.ok()?;
    let item = parsed.items.into_iter().next()?;
    let jf_path = item.path?;
    let (disk_path, disk_label) =
        resolve_direct_disk_path(&jf_path, &state.media_prefix, &state.disk_roots)?;

    let resolved = ResolvedMedia {
        disk_path,
        disk_label,
        item_type: item.item_type,
        series_id: item.series_id,
    };
    state
        .path_cache
        .insert(thash, item_id.to_string(), resolved.clone());
    Some(resolved)
}

/// Avoid triggering 72 MiB next-episode HDD prefetches on HEAD checks, metadata probes,
/// or tiny bounded Range requests (< 4 MiB).
pub fn is_playback_range(method: &Method, range_header: Option<&str>) -> bool {
    if method != Method::GET {
        return false;
    }
    let Some(raw) = range_header else {
        return true;
    };
    let Some(spec) = raw.trim().strip_prefix("bytes=") else {
        return false;
    };
    if spec.contains(',') {
        return false;
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return false;
    };
    if start_str.is_empty() {
        // Suffix range (e.g. bytes=-1048576 for MKV Cues probe)
        return false;
    }
    if end_str.trim().is_empty() {
        // Open-ended streaming range (bytes=0-, bytes=123456-)
        return true;
    }
    match (
        start_str.trim().parse::<u64>(),
        end_str.trim().parse::<u64>(),
    ) {
        (Ok(start), Ok(end)) if end >= start => (end - start + 1) >= 4 * 1024 * 1024,
        _ => false,
    }
}

pub async fn handle_request(
    req: Request<Incoming>,
    state: Arc<EdgeState>,
    client: HttpClient,
) -> Result<Response<ProxyBody>, hyper::Error> {
    if let Some(token) = extract_jellyfin_token(&req) {
        state.prefetcher.remember_token(token);
    }

    if is_websocket_upgrade(&req) {
        state
            .metrics
            .websocket_upgrades
            .fetch_add(1, Ordering::Relaxed);
        return Ok(proxy_websocket(req, &state).await);
    }

    // 1. Direct-Play zero-copy path (bypasses .NET Kestrel AND mergerfs!)
    if let Some(item_id) = parse_direct_play_item_id(req.method(), req.uri()) {
        if let Some(token) = extract_jellyfin_token(&req)
            && let Some(resolved) = resolve_media_for_caller(&state, &item_id, &token).await
        {
            let range_hdr = req
                .headers()
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok());
            if is_playback_range(req.method(), range_hdr)
                && resolved
                    .item_type
                    .as_deref()
                    .map(|t| t.eq_ignore_ascii_case("Episode"))
                    .unwrap_or(false)
            {
                state.prefetcher.trigger_next_episode(
                    item_id.clone(),
                    resolved.series_id.clone(),
                    Some(token),
                );
            }
            match serve_file_direct(
                &req,
                &resolved.disk_path,
                resolved.disk_label,
                Arc::clone(&state.metrics),
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err(err) => {
                    warn!(
                        item_id = %item_id,
                        path = %resolved.disk_path.display(),
                        error = %err,
                        "direct play read failed, falling back to Jellyfin"
                    );
                }
            }
        }
        // Never log the query string: it may carry an api_key.
        warn!(
            item_id = %item_id,
            has_token = extract_jellyfin_token(&req).is_some(),
            "direct play candidate sent to Jellyfin"
        );
        state
            .metrics
            .direct_play_fallbacks
            .fetch_add(1, Ordering::Relaxed);
    }

    // 2. RAM FIFO cache for posters/images (/Items/{id}/Images/*)
    if is_cacheable_image(req.method(), req.uri().path()) {
        let accept = req
            .headers()
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let pq = req
            .uri()
            .path_and_query()
            .map_or(req.uri().path(), |pq| pq.as_str());
        let cache_key = format!("{pq}\n{accept}");

        if let Some(cached) = state.image_cache.get(&cache_key) {
            state
                .metrics
                .image_cache_hits
                .fetch_add(1, Ordering::Relaxed);
            let client_inm = req
                .headers()
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok());
            if let (Some(inm), Some(etag)) = (client_inm, cached.etag.as_deref())
                && if_none_match_matches(inm, etag)
            {
                state
                    .metrics
                    .image_cache_not_modified
                    .fetch_add(1, Ordering::Relaxed);
                let mut resp = Response::new(Empty::new().map_err(|never| match never {}).boxed());
                *resp.status_mut() = StatusCode::NOT_MODIFIED;
                let h = resp.headers_mut();
                if let Ok(v) = HeaderValue::from_str(etag) {
                    h.insert(header::ETAG, v);
                }
                if let Some(cc) = &cached.cache_control
                    && let Ok(v) = HeaderValue::from_str(cc)
                {
                    h.insert(header::CACHE_CONTROL, v);
                }
                h.insert("x-media-edge", HeaderValue::from_static("image-304"));
                return Ok(resp);
            }
            let mut resp = Response::new(
                Full::new(cached.body)
                    .map_err(|never| match never {})
                    .boxed(),
            );
            let h = resp.headers_mut();
            if let Ok(v) = HeaderValue::from_str(&cached.content_type) {
                h.insert(header::CONTENT_TYPE, v);
            }
            if let Some(etag) = &cached.etag
                && let Ok(v) = HeaderValue::from_str(etag)
            {
                h.insert(header::ETAG, v);
            }
            if let Some(cc) = &cached.cache_control
                && let Ok(v) = HeaderValue::from_str(cc)
            {
                h.insert(header::CACHE_CONTROL, v);
            }
            h.insert("x-media-edge", HeaderValue::from_static("image-hit"));
            return Ok(resp);
        }

        state
            .metrics
            .image_cache_misses
            .fetch_add(1, Ordering::Relaxed);
        return Ok(proxy_and_cache_image(req, &state, &client, cache_key).await);
    }

    // 3. On-the-fly text subtitle cleaner (.srt / .vtt -> clean UTF-8 without ad spam)
    if let Some(sub_fmt) = parse_text_subtitle_format(req.method(), req.uri().path()) {
        return Ok(proxy_and_clean_subtitle(req, &state, &client, sub_fmt).await);
    }

    // 4. Transparent streaming proxy to Jellyfin for everything else
    state
        .metrics
        .proxied_requests
        .fetch_add(1, Ordering::Relaxed);
    Ok(proxy_http(req, &state, &client).await)
}

async fn proxy_and_clean_subtitle(
    mut req: Request<Incoming>,
    state: &EdgeState,
    client: &HttpClient,
    format: SubtitleFormat,
) -> Response<ProxyBody> {
    let pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let Ok(upstream_uri) = format!("http://{}{}", state.upstream_addr, pq).parse::<Uri>() else {
        return text_response(StatusCode::BAD_REQUEST, "invalid uri\n".into());
    };
    *req.uri_mut() = upstream_uri;
    strip_hop_by_hop(req.headers_mut(), false);
    // Request uncompressed text from local Jellyfin so we can decode & clean cleanly.
    req.headers_mut().remove(header::ACCEPT_ENCODING);

    let upstream_resp = match client.request(req).await {
        Ok(r) => r,
        Err(err) => {
            return text_response(StatusCode::BAD_GATEWAY, format!("upstream error: {err}\n"));
        }
    };

    let (mut parts, body) = upstream_resp.into_parts();
    strip_hop_by_hop(&mut parts.headers, false);

    let is_uncompressed = !parts.headers.contains_key(header::CONTENT_ENCODING);
    let content_len = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    if parts.status == StatusCode::OK
        && is_uncompressed
        && content_len.is_none_or(|n| n <= MAX_CLEANABLE_SUBTITLE_BYTES)
    {
        if let Ok(collected) = body.collect().await {
            let raw = collected.to_bytes();
            if raw.len() <= MAX_CLEANABLE_SUBTITLE_BYTES && !raw.is_empty() {
                let decoded = decode_subtitle_bytes(&raw);
                let (cleaned, removed) = clean_subtitle_text(&decoded, format);
                let out_bytes = Bytes::from(cleaned);
                state
                    .metrics
                    .subtitles_cleaned
                    .fetch_add(1, Ordering::Relaxed);
                let ct = match format {
                    SubtitleFormat::Srt => "application/x-subrip; charset=utf-8",
                    SubtitleFormat::Vtt => "text/vtt; charset=utf-8",
                };
                parts
                    .headers
                    .insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
                if let Ok(v) = HeaderValue::from_str(&out_bytes.len().to_string()) {
                    parts.headers.insert(header::CONTENT_LENGTH, v);
                }
                parts.headers.remove(header::ETAG);
                parts.headers.insert(
                    "x-media-edge",
                    HeaderValue::from_static(if removed > 0 {
                        "srt-cleaned"
                    } else {
                        "srt-utf8"
                    }),
                );
                if let Ok(v) = HeaderValue::from_str(&removed.to_string()) {
                    parts.headers.insert("x-media-edge-ads-removed", v);
                }
                return Response::from_parts(
                    parts,
                    Full::new(out_bytes).map_err(|never| match never {}).boxed(),
                );
            }
            return Response::from_parts(
                parts,
                Full::new(raw).map_err(|never| match never {}).boxed(),
            );
        }
        return text_response(
            StatusCode::BAD_GATEWAY,
            "failed reading subtitle body\n".into(),
        );
    }

    Response::from_parts(
        parts,
        body.map_err(|e| std::io::Error::other(e.to_string()))
            .boxed(),
    )
}

async fn proxy_and_cache_image(
    mut req: Request<Incoming>,
    state: &EdgeState,
    client: &HttpClient,
    cache_key: String,
) -> Response<ProxyBody> {
    let pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let default_cc = default_image_cache_control(pq);
    let Ok(upstream_uri) = format!("http://{}{}", state.upstream_addr, pq).parse::<Uri>() else {
        return text_response(StatusCode::BAD_REQUEST, "invalid uri\n".into());
    };
    *req.uri_mut() = upstream_uri;
    strip_hop_by_hop(req.headers_mut(), false);

    let upstream_resp = match client.request(req).await {
        Ok(r) => r,
        Err(err) => {
            return text_response(StatusCode::BAD_GATEWAY, format!("upstream error: {err}\n"));
        }
    };

    let (mut parts, body) = upstream_resp.into_parts();
    strip_hop_by_hop(&mut parts.headers, false);

    let content_len = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    if parts.status == StatusCode::OK && content_len.is_none_or(|n| n <= MAX_CACHEABLE_IMAGE_BYTES)
    {
        if let Ok(collected) = body.collect().await {
            let bytes = collected.to_bytes();
            if bytes.len() <= MAX_CACHEABLE_IMAGE_BYTES && !bytes.is_empty() {
                let ct = parts
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("application/octet-stream")
                    .to_string();
                let etag = parts
                    .headers
                    .get(header::ETAG)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| compute_etag(&bytes));
                let cc = parts
                    .headers
                    .get(header::CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string())
                    .unwrap_or(default_cc);
                if !parts.headers.contains_key(header::ETAG)
                    && let Ok(v) = HeaderValue::from_str(&etag)
                {
                    parts.headers.insert(header::ETAG, v);
                }
                if !parts.headers.contains_key(header::CACHE_CONTROL)
                    && let Ok(v) = HeaderValue::from_str(&cc)
                {
                    parts.headers.insert(header::CACHE_CONTROL, v);
                }
                let (used_bytes, entries) = state.image_cache.insert(
                    cache_key,
                    CachedImage {
                        content_type: ct,
                        etag: Some(etag),
                        cache_control: Some(cc),
                        body: bytes.clone(),
                    },
                );
                state
                    .metrics
                    .image_cache_bytes
                    .store(used_bytes, Ordering::Relaxed);
                state
                    .metrics
                    .image_cache_entries
                    .store(entries, Ordering::Relaxed);
            }
            parts
                .headers
                .insert("x-media-edge", HeaderValue::from_static("image-miss"));
            return Response::from_parts(
                parts,
                Full::new(bytes).map_err(|never| match never {}).boxed(),
            );
        }
        return text_response(
            StatusCode::BAD_GATEWAY,
            "failed reading image body\n".into(),
        );
    }

    Response::from_parts(
        parts,
        body.map_err(|e| std::io::Error::other(e.to_string()))
            .boxed(),
    )
}

async fn proxy_http(
    mut req: Request<Incoming>,
    state: &EdgeState,
    client: &HttpClient,
) -> Response<ProxyBody> {
    let pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let Ok(upstream_uri) = format!("http://{}{}", state.upstream_addr, pq).parse::<Uri>() else {
        return text_response(StatusCode::BAD_REQUEST, "invalid uri\n".into());
    };
    *req.uri_mut() = upstream_uri;
    strip_hop_by_hop(req.headers_mut(), false);

    match client.request(req).await {
        Ok(resp) => {
            let (mut parts, body) = resp.into_parts();
            strip_hop_by_hop(&mut parts.headers, false);
            Response::from_parts(
                parts,
                body.map_err(|e| std::io::Error::other(e.to_string()))
                    .boxed(),
            )
        }
        Err(err) => text_response(StatusCode::BAD_GATEWAY, format!("upstream error: {err}\n")),
    }
}

async fn proxy_websocket(mut req: Request<Incoming>, state: &EdgeState) -> Response<ProxyBody> {
    let stream = match TcpStream::connect(&state.upstream_addr).await {
        Ok(s) => s,
        Err(err) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                format!("websocket connect error: {err}\n"),
            );
        }
    };
    let io = TokioIo::new(stream);
    let (mut sender, conn) = match hyper::client::conn::http1::handshake(io).await {
        Ok(pair) => pair,
        Err(err) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                format!("websocket handshake error: {err}\n"),
            );
        }
    };
    tokio::spawn(async move {
        if let Err(err) = conn.with_upgrades().await {
            debug!(error = %err, "upstream websocket connection ended");
        }
    });

    let pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let Ok(upstream_uri) = pq.parse::<Uri>() else {
        return text_response(StatusCode::BAD_REQUEST, "invalid uri\n".into());
    };
    let client_upgrade = hyper::upgrade::on(&mut req);
    let (mut req_parts, req_body) = req.into_parts();
    req_parts.uri = upstream_uri;
    strip_hop_by_hop(&mut req_parts.headers, true);

    let mut upstream_resp = match sender
        .send_request(Request::from_parts(req_parts, req_body))
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                format!("websocket upstream error: {err}\n"),
            );
        }
    };

    if upstream_resp.status() == StatusCode::SWITCHING_PROTOCOLS {
        let server_upgrade = hyper::upgrade::on(&mut upstream_resp);
        tokio::spawn(async move {
            match tokio::try_join!(client_upgrade, server_upgrade) {
                Ok((c, s)) => {
                    let mut c_io = TokioIo::new(c);
                    let mut s_io = TokioIo::new(s);
                    let _ = tokio::io::copy_bidirectional(&mut c_io, &mut s_io).await;
                }
                Err(err) => debug!(error = %err, "websocket upgrade failed"),
            }
        });
    }

    let (parts, body) = upstream_resp.into_parts();
    Response::from_parts(
        parts,
        body.map_err(|e| std::io::Error::other(e.to_string()))
            .boxed(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_direct_play_urls_only_when_static_or_download() {
        assert_eq!(
            parse_direct_play_item_id(
                &Method::GET,
                &"/Videos/0123456789abcdef0123456789abcdef/stream?static=true&api_key=xyz"
                    .parse()
                    .unwrap()
            ),
            Some("0123456789abcdef0123456789abcdef".to_string())
        );
        assert_eq!(
            parse_direct_play_item_id(
                &Method::HEAD,
                &"/Videos/0123456789abcdef0123456789abcdef/stream.mkv?Static=True"
                    .parse()
                    .unwrap()
            ),
            Some("0123456789abcdef0123456789abcdef".to_string())
        );
        assert_eq!(
            parse_direct_play_item_id(
                &Method::GET,
                &"/Items/0123456789abcdef0123456789abcdef/Download"
                    .parse()
                    .unwrap()
            ),
            Some("0123456789abcdef0123456789abcdef".to_string())
        );
        // Non-static transcode stream must NOT be intercepted
        assert_eq!(
            parse_direct_play_item_id(
                &Method::GET,
                &"/Videos/0123456789abcdef0123456789abcdef/stream?VideoCodec=h264"
                    .parse()
                    .unwrap()
            ),
            None
        );
        assert_eq!(
            parse_direct_play_item_id(
                &Method::GET,
                &"/Videos/0123456789abcdef0123456789abcdef/master.m3u8"
                    .parse()
                    .unwrap()
            ),
            None
        );
    }

    #[test]
    fn rejects_non_guid_ids_and_other_media_sources() {
        let id = "0123456789abcdef0123456789abcdef";
        let parse = |uri: String| parse_direct_play_item_id(&Method::GET, &uri.parse().unwrap());
        assert_eq!(parse("/Items/x&Ids=y/Download".into()), None);
        let other = "f".repeat(32);
        assert_eq!(
            parse(format!(
                "/Videos/{id}/stream?static=true&MediaSourceId={other}"
            )),
            None
        );
        assert!(
            parse(format!(
                "/Videos/{id}/stream?static=true&mediaSourceId={id}"
            ))
            .is_some()
        );
    }

    #[test]
    fn parses_mediabrowser_token_header() {
        assert_eq!(
            parse_mediabrowser_token("MediaBrowser Client=\"Infuse\", Token=\"secret123\""),
            Some("secret123".to_string())
        );
        assert_eq!(
            parse_mediabrowser_token("MediaBrowser Token=baretoken, Version=\"1.0\""),
            Some("baretoken".to_string())
        );
    }

    #[test]
    fn skips_prefetch_on_head_or_small_probe_ranges() {
        assert!(!is_playback_range(&Method::HEAD, None));
        assert!(!is_playback_range(&Method::GET, Some("bytes=0-1")));
        assert!(!is_playback_range(&Method::GET, Some("bytes=0-1048575")));
        assert!(!is_playback_range(&Method::GET, Some("bytes=-1048576")));
        assert!(is_playback_range(&Method::GET, None));
        assert!(is_playback_range(&Method::GET, Some("bytes=0-")));
        assert!(is_playback_range(&Method::GET, Some("bytes=10485760-")));
        assert!(is_playback_range(&Method::GET, Some("bytes=0-67108863")));
    }

    #[test]
    fn matches_if_none_match_etags_rfc9110() {
        assert!(if_none_match_matches("\"abc123\"", "\"abc123\""));
        assert!(if_none_match_matches("W/\"abc123\"", "\"abc123\""));
        assert!(if_none_match_matches("\"abc123\"", "W/\"abc123\""));
        assert!(if_none_match_matches(
            "\"other\", W/\"abc123\", \"zzz\"",
            "\"abc123\""
        ));
        assert!(if_none_match_matches("*", "\"abc123\""));
        assert!(!if_none_match_matches("\"different\"", "\"abc123\""));
    }
}
