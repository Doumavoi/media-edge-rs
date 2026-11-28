use crate::metrics::EdgeMetrics;
use anyhow::Context as _;
use bytes::{Bytes, BytesMut};
use http::header::{self, HeaderValue};
use http::{Method, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty};
use hyper::body::{Body, Frame, Incoming};
use pin_project_lite::pin_project;
use std::fs::Metadata;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::UNIX_EPOCH;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncSeekExt, ReadBuf};

pub type ProxyBody = BoxBody<Bytes, std::io::Error>;

/// Bytes per disk read. `STREAM_CHUNK_KB` overrides it, to compare sizes on real disks.
static STREAM_CHUNK_BYTES: LazyLock<usize> = LazyLock::new(|| {
    std::env::var("STREAM_CHUNK_KB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|kb| (64..=16 * 1024).contains(kb))
        .unwrap_or(256)
        * 1024
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64, // inclusive
}

impl ByteRange {
    pub fn len(self) -> u64 {
        self.end.saturating_sub(self.start) + 1
    }
}

/// Parse a single HTTP `Range: bytes=...` header according to RFC 9110.
pub fn parse_range_header(raw: &str, total_len: u64) -> Option<ByteRange> {
    if total_len == 0 {
        return None;
    }
    let spec = raw.trim().strip_prefix("bytes=")?;
    // Multi-range requests fall back to full stream / upstream
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    if start_str.is_empty() {
        // Suffix range: bytes=-500 (last 500 bytes, e.g. MKV Cues seek!)
        let suffix: u64 = end_str.trim().parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some(ByteRange {
            start,
            end: total_len - 1,
        });
    }
    let start: u64 = start_str.trim().parse().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if end_str.trim().is_empty() {
        total_len - 1
    } else {
        let parsed: u64 = end_str.trim().parse().ok()?;
        if parsed < start {
            return None;
        }
        parsed.min(total_len - 1)
    };
    Some(ByteRange { start, end })
}

/// Resolve a Jellyfin `/media/...` path directly onto raw underlying ext4 disks
/// (`/disk1/...`, `/disk2/...`) to bypass `mergerfs` FUSE completely on reads!
pub fn resolve_direct_disk_path(
    jellyfin_path: &str,
    media_prefix: &str,
    disk_roots: &[(String, &'static str)],
) -> Option<(PathBuf, &'static str)> {
    let prefix = media_prefix.trim_end_matches('/');
    let rel = jellyfin_path
        .strip_prefix(prefix)
        .and_then(|s| s.strip_prefix('/'));

    if let Some(rel_path) = rel {
        // Prevent path traversal
        if rel_path.contains("..") {
            return None;
        }
        for (root, label) in disk_roots {
            let candidate = Path::new(root).join(rel_path);
            if candidate.is_file() {
                return Some((candidate, *label));
            }
        }
    }

    let fallback = PathBuf::from(jellyfin_path);
    if fallback.is_file() {
        return Some((fallback, "media"));
    }
    None
}

pub fn content_type_for_path(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("mkv") => "video/x-matroska",
        Some("mp4") | Some("m4v") => "video/mp4",
        Some("webm") => "video/webm",
        Some("avi") => "video/x-msvideo",
        Some("mov") => "video/quicktime",
        Some("ts") | Some("m2ts") => "video/mp2t",
        _ => "application/octet-stream",
    }
}

fn build_etag(meta: &Metadata) -> String {
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("\"{:x}-{:x}\"", meta.len(), mtime)
}

#[cfg(target_os = "linux")]
fn advise_sequential_read(file: &std::fs::File, offset: u64, len: u64) {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let off = offset.min(i64::MAX as u64) as libc::off_t;
    let total = len.min(i64::MAX as u64) as libc::off_t;
    let eager = len.min(16 * 1024 * 1024) as libc::off_t;
    unsafe {
        libc::posix_fadvise(fd, off, total, libc::POSIX_FADV_SEQUENTIAL);
        libc::posix_fadvise(fd, off, eager, libc::POSIX_FADV_WILLNEED);
    }
}

#[cfg(not(target_os = "linux"))]
fn advise_sequential_read(_file: &std::fs::File, _offset: u64, _len: u64) {}

pin_project! {
    struct FileRangeBody {
        #[pin]
        file: File,
        remaining: u64,
        buf: BytesMut,
        metrics: Arc<EdgeMetrics>,
    }
}

impl Body for FileRangeBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        if *this.remaining == 0 {
            return Poll::Ready(None);
        }
        let to_read = (*this.remaining as usize).min(*STREAM_CHUNK_BYTES);
        if this.buf.capacity() < to_read {
            this.buf.reserve(to_read);
        }
        this.buf.clear();
        let spare = &mut this.buf.spare_capacity_mut()[..to_read];
        let mut read_buf = ReadBuf::uninit(spare);
        match this.file.poll_read(cx, &mut read_buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Ready(Ok(())) => {
                let n = read_buf.filled().len();
                if n == 0 {
                    *this.remaining = 0;
                    return Poll::Ready(None);
                }
                // SAFETY: `poll_read` initialized `n` bytes in `spare`.
                unsafe {
                    this.buf.set_len(n);
                }
                *this.remaining = this.remaining.saturating_sub(n as u64);
                this.metrics
                    .direct_play_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
                let chunk = this.buf.split().freeze();
                Poll::Ready(Some(Ok(Frame::data(chunk))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }
}

pub async fn serve_file_direct(
    req: &Request<Incoming>,
    disk_path: &Path,
    disk_label: &'static str,
    metrics: Arc<EdgeMetrics>,
) -> anyhow::Result<Response<ProxyBody>> {
    let std_file = std::fs::File::open(disk_path)?;
    let meta = std_file.metadata()?;
    let total_len = meta.len();
    let etag = build_etag(&meta);
    let content_type = content_type_for_path(disk_path);

    let range_hdr = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok());

    // File replaced since the player's first request: don't splice two files together.
    if let Some(if_range) = req.headers().get(header::IF_RANGE) {
        anyhow::ensure!(if_range.as_bytes() == etag.as_bytes(), "If-Range mismatch");
    }

    let (status, start, len, content_range) = if let Some(raw_range) = range_hdr {
        // Multi-range, malformed or unsatisfiable: Jellyfin answers those.
        let r = parse_range_header(raw_range, total_len).context("unsupported Range")?;
        (
            StatusCode::PARTIAL_CONTENT,
            r.start,
            r.len(),
            Some(format!("bytes {}-{}/{}", r.start, r.end, total_len)),
        )
    } else {
        (StatusCode::OK, 0, total_len, None)
    };

    advise_sequential_read(&std_file, start, len);

    let body: ProxyBody = if req.method() == Method::HEAD {
        Empty::new().map_err(|never| match never {}).boxed()
    } else {
        let mut async_file = File::from_std(std_file);
        // tokio caps one blocking read at 2 MiB unless told otherwise.
        async_file.set_max_buf_size(*STREAM_CHUNK_BYTES);
        if start > 0 {
            async_file.seek(SeekFrom::Start(start)).await?;
        }
        FileRangeBody {
            file: async_file,
            remaining: len,
            buf: BytesMut::with_capacity(*STREAM_CHUNK_BYTES),
            metrics: Arc::clone(&metrics),
        }
        .boxed()
    };

    metrics.direct_play_requests.fetch_add(1, Ordering::Relaxed);

    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&len.to_string())?,
    );
    headers.insert(header::ETAG, HeaderValue::from_str(&etag)?);
    headers.insert("x-media-edge", HeaderValue::from_static("direct-play"));
    headers.insert("x-media-edge-disk", HeaderValue::from_static(disk_label));
    if let Some(cr) = content_range {
        headers.insert(header::CONTENT_RANGE, HeaderValue::from_str(&cr)?);
    }
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_rfc9110_range_variants() {
        assert_eq!(
            parse_range_header("bytes=0-1023", 10_000),
            Some(ByteRange {
                start: 0,
                end: 1023
            })
        );
        assert_eq!(
            parse_range_header("bytes=500-", 10_000),
            Some(ByteRange {
                start: 500,
                end: 9999
            })
        );
        assert_eq!(
            parse_range_header("bytes=-2048", 10_000),
            Some(ByteRange {
                start: 7952,
                end: 9999
            })
        );
        assert_eq!(
            parse_range_header("bytes=0-99999999", 10_000),
            Some(ByteRange {
                start: 0,
                end: 9999
            })
        );
        assert_eq!(parse_range_header("bytes=10000-", 10_000), None);
        assert_eq!(parse_range_header("bytes=500-400", 10_000), None);
    }
}
