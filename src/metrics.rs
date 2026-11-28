use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[derive(Default)]
pub struct EdgeMetrics {
    pub direct_play_requests: AtomicU64,
    pub direct_play_bytes: AtomicU64,
    pub direct_play_fallbacks: AtomicU64,
    pub image_cache_hits: AtomicU64,
    pub image_cache_not_modified: AtomicU64,
    pub image_cache_misses: AtomicU64,
    pub image_cache_bytes: AtomicUsize,
    pub image_cache_entries: AtomicUsize,
    pub proxied_requests: AtomicU64,
    pub websocket_upgrades: AtomicU64,
    pub prefetches_total: AtomicU64,
    pub prefetch_bytes_total: AtomicU64,
    pub hot_warm_runs: AtomicU64,
    pub hot_warm_items: AtomicU64,
    pub subtitles_cleaned: AtomicU64,
    pub kafka_events_consumed: AtomicU64,
}

impl EdgeMetrics {
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(
            out,
            "# HELP media_edge_direct_play_requests_total Direct Play requests served straight from disk (bypassing Jellyfin .NET and mergerfs)."
        );
        let _ = writeln!(out, "# TYPE media_edge_direct_play_requests_total counter");
        let _ = writeln!(
            out,
            "media_edge_direct_play_requests_total {}",
            self.direct_play_requests.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_direct_play_bytes_total Total video bytes served via direct play."
        );
        let _ = writeln!(out, "# TYPE media_edge_direct_play_bytes_total counter");
        let _ = writeln!(
            out,
            "media_edge_direct_play_bytes_total {}",
            self.direct_play_bytes.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_direct_play_fallbacks_total Direct play attempts that fell back to Jellyfin."
        );
        let _ = writeln!(out, "# TYPE media_edge_direct_play_fallbacks_total counter");
        let _ = writeln!(
            out,
            "media_edge_direct_play_fallbacks_total {}",
            self.direct_play_fallbacks.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_image_cache_hits_total Poster/image RAM FIFO cache hits."
        );
        let _ = writeln!(out, "# TYPE media_edge_image_cache_hits_total counter");
        let _ = writeln!(
            out,
            "media_edge_image_cache_hits_total {}",
            self.image_cache_hits.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_image_cache_not_modified_total Poster/image cache hits answered with 304 Not Modified."
        );
        let _ = writeln!(
            out,
            "# TYPE media_edge_image_cache_not_modified_total counter"
        );
        let _ = writeln!(
            out,
            "media_edge_image_cache_not_modified_total {}",
            self.image_cache_not_modified.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_image_cache_misses_total Poster/image RAM FIFO cache misses."
        );
        let _ = writeln!(out, "# TYPE media_edge_image_cache_misses_total counter");
        let _ = writeln!(
            out,
            "media_edge_image_cache_misses_total {}",
            self.image_cache_misses.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_image_cache_bytes Current size of poster RAM FIFO cache in bytes."
        );
        let _ = writeln!(out, "# TYPE media_edge_image_cache_bytes gauge");
        let _ = writeln!(
            out,
            "media_edge_image_cache_bytes {}",
            self.image_cache_bytes.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_image_cache_entries Current number of cached poster images."
        );
        let _ = writeln!(out, "# TYPE media_edge_image_cache_entries gauge");
        let _ = writeln!(
            out,
            "media_edge_image_cache_entries {}",
            self.image_cache_entries.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_proxied_requests_total Requests forwarded transparently to Jellyfin."
        );
        let _ = writeln!(out, "# TYPE media_edge_proxied_requests_total counter");
        let _ = writeln!(
            out,
            "media_edge_proxied_requests_total {}",
            self.proxied_requests.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_websocket_upgrades_total WebSocket connections tunneled to Jellyfin."
        );
        let _ = writeln!(out, "# TYPE media_edge_websocket_upgrades_total counter");
        let _ = writeln!(
            out,
            "media_edge_websocket_upgrades_total {}",
            self.websocket_upgrades.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_prefetches_total Next-episode predictive page-cache prefetches completed."
        );
        let _ = writeln!(out, "# TYPE media_edge_prefetches_total counter");
        let _ = writeln!(
            out,
            "media_edge_prefetches_total {}",
            self.prefetches_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_prefetch_bytes_total Total bytes prewarmed into kernel page cache."
        );
        let _ = writeln!(out, "# TYPE media_edge_prefetch_bytes_total counter");
        let _ = writeln!(
            out,
            "media_edge_prefetch_bytes_total {}",
            self.prefetch_bytes_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_hot_warm_runs_total Periodic hot-media (Resume/NextUp/Latest) warming cycles completed."
        );
        let _ = writeln!(out, "# TYPE media_edge_hot_warm_runs_total counter");
        let _ = writeln!(
            out,
            "media_edge_hot_warm_runs_total {}",
            self.hot_warm_runs.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_hot_warm_items_total Media files prewarmed by the hot-media warmer."
        );
        let _ = writeln!(out, "# TYPE media_edge_hot_warm_items_total counter");
        let _ = writeln!(
            out,
            "media_edge_hot_warm_items_total {}",
            self.hot_warm_items.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_subtitles_cleaned_total Text subtitle streams normalized to UTF-8 and cleaned on the fly."
        );
        let _ = writeln!(out, "# TYPE media_edge_subtitles_cleaned_total counter");
        let _ = writeln!(
            out,
            "media_edge_subtitles_cleaned_total {}",
            self.subtitles_cleaned.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP media_edge_kafka_events_consumed_total Events consumed from Kafka now-playing topic."
        );
        let _ = writeln!(out, "# TYPE media_edge_kafka_events_consumed_total counter");
        let _ = writeln!(
            out,
            "media_edge_kafka_events_consumed_total {}",
            self.kafka_events_consumed.load(Ordering::Relaxed)
        );

        out
    }
}
