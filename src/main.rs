mod cache;
mod direct_play;
mod metrics;
mod prefetch;
mod proxy;
mod subtitles;

use crate::cache::{ImageCache, MediaPathCache};
use crate::metrics::EdgeMetrics;
use crate::prefetch::{
    PrefetchConfig, Prefetcher, spawn_hot_media_warmer, spawn_kafka_prefetch_consumer,
};
use crate::proxy::{EdgeState, HttpClient, handle_request};
use anyhow::Context;
use bytes::Bytes;
use http::header::{self, HeaderValue};
use http::{Response, StatusCode};
use http_body_util::Full;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_opt(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_u64(key: &str, default: u64) -> u64 {
    env_opt(key)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(default)
}

fn parse_disk_roots(raw: &str) -> Vec<(String, &'static str)> {
    raw.split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|path| {
            let label: &'static str = match path.trim_end_matches('/') {
                "/disk1" => "disk1",
                "/disk2" => "disk2",
                "/disk3" => "disk3",
                "/disk4" => "disk4",
                _ => "disk",
            };
            (path.to_string(), label)
        })
        .collect()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let listen_addr = env_or("LISTEN_ADDR", "0.0.0.0:8096");
    let metrics_addr = env_or("METRICS_ADDR", "0.0.0.0:9101");
    let upstream_addr = env_or("JELLYFIN_UPSTREAM", "jellyfin.media.svc.cluster.local:8096");
    let jellyfin_base_url = format!("http://{upstream_addr}");
    let jellyfin_token = env_opt("JELLYFIN_TOKEN");
    let media_prefix = env_or("MEDIA_PREFIX", "/media");
    let disk_roots_raw = env_or("DISK_ROOTS", "/disk1,/disk2");
    let disk_roots = parse_disk_roots(&disk_roots_raw);
    let image_cache_mb = env_u64("IMAGE_CACHE_MAX_MB", 128) as usize;
    let prefetch_head_mb = env_u64("PREFETCH_HEAD_MB", 64);
    let prefetch_tail_mb = env_u64("PREFETCH_TAIL_MB", 8);
    let hot_warm_interval_secs = env_u64("HOT_WARM_INTERVAL_SECS", 1800);
    let hot_warm_max_items = env_u64("HOT_WARM_MAX_ITEMS", 20) as usize;

    let kafka_brokers = env_opt("KAFKA_BROKERS");
    let kafka_topic = env_or("KAFKA_TOPIC", "now-playing");
    let kafka_group = env_or("KAFKA_GROUP_ID", "media-edge-prefetch");

    let metrics = Arc::new(EdgeMetrics::default());
    let http_api = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
        .context("failed to build reqwest client")?;

    let prefetcher = Arc::new(Prefetcher::new(
        http_api.clone(),
        PrefetchConfig {
            jellyfin_url: jellyfin_base_url.clone(),
            jellyfin_token,
            media_prefix: media_prefix.clone(),
            disk_roots: disk_roots.clone(),
            head_mb: prefetch_head_mb,
            tail_mb: prefetch_tail_mb,
        },
        Arc::clone(&metrics),
    ));

    spawn_hot_media_warmer(
        Arc::clone(&prefetcher),
        hot_warm_interval_secs,
        hot_warm_max_items,
    );

    if let Some(brokers) = kafka_brokers {
        spawn_kafka_prefetch_consumer(
            brokers,
            kafka_topic,
            kafka_group,
            Arc::clone(&prefetcher),
            Arc::clone(&metrics),
        );
    }

    let state = Arc::new(EdgeState {
        upstream_addr,
        jellyfin_base_url,
        media_prefix,
        disk_roots,
        http_api,
        image_cache: ImageCache::new(image_cache_mb * 1024 * 1024),
        path_cache: MediaPathCache::new(Duration::from_secs(600)),
        prefetcher,
        metrics: Arc::clone(&metrics),
    });

    // Dedicated internal metrics + healthz listener (never collides with Jellyfin URLs).
    let metrics_for_srv = Arc::clone(&metrics);
    let metrics_listener = TcpListener::bind(&metrics_addr)
        .await
        .with_context(|| format!("failed to bind metrics addr {metrics_addr}"))?;
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = metrics_listener.accept().await else {
                continue;
            };
            let metrics = Arc::clone(&metrics_for_srv);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let metrics = Arc::clone(&metrics);
                    async move {
                        let (status, ct, body) = match req.uri().path() {
                            "/healthz" | "/readyz" => (
                                StatusCode::OK,
                                "text/plain; charset=utf-8",
                                "ok\n".to_string(),
                            ),
                            "/metrics" => (
                                StatusCode::OK,
                                "text/plain; version=0.0.4; charset=utf-8",
                                metrics.render_prometheus(),
                            ),
                            _ => (
                                StatusCode::NOT_FOUND,
                                "text/plain; charset=utf-8",
                                "not found\n".to_string(),
                            ),
                        };
                        let mut resp = Response::new(Full::new(Bytes::from(body)));
                        *resp.status_mut() = status;
                        resp.headers_mut()
                            .insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    let listener = TcpListener::bind(&listen_addr)
        .await
        .with_context(|| format!("failed to bind {listen_addr}"))?;
    let client: HttpClient = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(64)
        .build_http();

    info!(
        listen_addr = %listen_addr,
        metrics_addr = %metrics_addr,
        upstream = %state.upstream_addr,
        image_cache_mb,
        prefetch_head_mb,
        prefetch_tail_mb,
        "media-edge listening"
    );

    loop {
        tokio::select! {
            accept = listener.accept() => {
                match accept {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let state = Arc::clone(&state);
                        let client = client.clone();
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                handle_request(req, Arc::clone(&state), client.clone())
                            });
                            if let Err(err) = http1::Builder::new()
                                .serve_connection(io, svc)
                                .with_upgrades()
                                .await
                            {
                                debug!(peer = %peer, error = %err, "connection closed");
                            }
                        });
                    }
                    Err(err) => warn!(error = %err, "TCP accept error"),
                }
            }
            _ = shutdown_signal() => {
                info!("shutdown signal received, exiting");
                break;
            }
        }
    }

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
