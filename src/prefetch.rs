use crate::direct_play::resolve_direct_disk_path;
use crate::metrics::EdgeMetrics;
use krafka::Kafka;
use krafka::consumer::{AutoOffsetReset, GroupProtocol};
use reqwest::Client;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

const PREFETCH_COOLDOWN: Duration = Duration::from_secs(900);
/// Opening container headers (EBML/Tracks/SeekHead) warmed when resuming mid-file.
const RESUME_HEADER_BYTES: u64 = 4 * 1024 * 1024;
/// Cushion before the estimated linear resume byte offset to absorb VBR bitrate variance.
const RESUME_BACK_CUSHION_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct NowPlayingEvent {
    #[serde(default)]
    state: String,
    #[serde(default)]
    item_id: String,
    #[serde(default)]
    media_type: String,
    #[serde(default)]
    title: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinItemsResp {
    #[serde(default)]
    items: Vec<JellyfinItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinUserData {
    #[serde(default)]
    playback_position_ticks: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinItem {
    id: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    series_id: Option<String>,
    #[serde(default)]
    run_time_ticks: Option<u64>,
    #[serde(default)]
    user_data: Option<JellyfinUserData>,
}

struct WarmTarget {
    path: String,
    resume_fraction: Option<f64>,
}

fn compute_resume_fraction(item: &JellyfinItem) -> Option<f64> {
    let pos = item.user_data.as_ref()?.playback_position_ticks;
    let dur = item.run_time_ticks?;
    if pos == 0 || dur == 0 || pos >= dur {
        return None;
    }
    let frac = pos as f64 / dur as f64;
    // Ignore tiny starts (< 2%) where opening head_bytes already cover the playback position.
    (0.02..=0.98).contains(&frac).then_some(frac)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JellyfinUser {
    id: String,
}

pub struct PrefetchConfig {
    pub jellyfin_url: String,
    pub jellyfin_token: Option<String>,
    pub media_prefix: String,
    pub disk_roots: Vec<(String, &'static str)>,
    pub head_mb: u64,
    pub tail_mb: u64,
}

pub struct Prefetcher {
    http: Client,
    jellyfin_url: String,
    jellyfin_token: Option<String>,
    media_prefix: String,
    disk_roots: Vec<(String, &'static str)>,
    head_bytes: u64,
    tail_bytes: u64,
    metrics: Arc<EdgeMetrics>,
    recent: Mutex<HashMap<String, Instant>>,
    /// Latest player token, memory only: Kafka events & hot-warmer reuse it without storing secrets.
    last_token: Mutex<Option<String>>,
    /// At most 1 background prefetch at a time so HDD heads are never thrashed.
    gate: Arc<Semaphore>,
}

impl Prefetcher {
    pub fn new(http: Client, cfg: PrefetchConfig, metrics: Arc<EdgeMetrics>) -> Self {
        Self {
            http,
            jellyfin_url: cfg.jellyfin_url.trim_end_matches('/').to_string(),
            jellyfin_token: cfg.jellyfin_token,
            media_prefix: cfg.media_prefix,
            disk_roots: cfg.disk_roots,
            head_bytes: cfg.head_mb * 1024 * 1024,
            tail_bytes: cfg.tail_mb * 1024 * 1024,
            metrics,
            recent: Mutex::new(HashMap::new()),
            last_token: Mutex::new(None),
            gate: Arc::new(Semaphore::new(1)),
        }
    }

    pub fn remember_token(&self, token: String) {
        if let Ok(mut last) = self.last_token.lock() {
            *last = Some(token);
        }
    }

    fn active_token(&self, caller_token: Option<String>) -> Option<String> {
        caller_token
            .or_else(|| self.jellyfin_token.clone())
            .or_else(|| self.last_token.lock().ok()?.clone())
    }

    pub fn trigger_next_episode(
        self: &Arc<Self>,
        episode_id: String,
        series_id: Option<String>,
        caller_token: Option<String>,
    ) {
        let normalized_id = episode_id.replace('-', "").to_ascii_lowercase();
        if !self.claim(&normalized_id) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let Some(token) = this.active_token(caller_token) else {
                return;
            };
            let sid = match series_id {
                Some(s) => s,
                None => match this.fetch_series_id(&normalized_id, &token).await {
                    Some(s) => s,
                    None => return,
                },
            };
            if let Some(next_path) = this
                .fetch_next_episode_path(&sid, &normalized_id, &token)
                .await
                && let Some((disk_path, disk_label)) =
                    resolve_direct_disk_path(&next_path, &this.media_prefix, &this.disk_roots)
            {
                this.prefetch_file(disk_path, disk_label, "next-episode", None)
                    .await;
            }
        });
    }

    /// Prewarm Continue Watching (around exact resume offset!) + Next Up + Latest added media
    /// into the Linux kernel page cache.
    pub async fn warm_hot_media_once(&self, max_items: usize) -> usize {
        if max_items == 0 {
            return 0;
        }
        let Some(token) = self.active_token(None) else {
            debug!("hot-media warmer waiting for first player token");
            return 0;
        };

        let user_ids = self.fetch_user_ids(&token).await;
        let mut targets: Vec<WarmTarget> = Vec::new();
        let mut seen_paths: HashSet<String> = HashSet::new();

        let mut push_items = |items: Vec<JellyfinItem>, with_resume: bool| {
            for item in items {
                let resume_fraction = if with_resume {
                    compute_resume_fraction(&item)
                } else {
                    None
                };
                if let Some(path) = item.path
                    && seen_paths.insert(path.clone())
                {
                    targets.push(WarmTarget {
                        path,
                        resume_fraction,
                    });
                }
            }
        };

        // 1. Continue Watching & Next Up for every visible user (highest probability of next click!)
        for uid in &user_ids {
            let resume_url = format!(
                "{}/Users/{uid}/Items/Resume?Limit=6&MediaTypes=Video&Fields=Path",
                self.jellyfin_url
            );
            push_items(self.fetch_items(&resume_url, &token).await, true);

            let nextup_url = format!(
                "{}/Shows/NextUp?UserId={uid}&Limit=6&Fields=Path",
                self.jellyfin_url
            );
            push_items(self.fetch_items(&nextup_url, &token).await, false);
        }

        // 2. Recently added movies & episodes
        let latest_url = format!(
            "{}/Items?SortBy=DateCreated&SortOrder=Descending&IncludeItemTypes=Movie,Episode&Recursive=true&Limit=8&Fields=Path",
            self.jellyfin_url
        );
        push_items(self.fetch_items(&latest_url, &token).await, false);

        // Select top `max_items` by priority (Resume > NextUp > Latest), then warm in reverse
        // order so highest-priority Resume items land freshest at the head of Linux's LRU.
        let selected: Vec<WarmTarget> = targets.into_iter().take(max_items).collect();
        let mut warmed = 0usize;
        for target in selected.into_iter().rev() {
            if let Some((disk_path, disk_label)) =
                resolve_direct_disk_path(&target.path, &self.media_prefix, &self.disk_roots)
                && self
                    .prefetch_file(disk_path, disk_label, "hot-warm", target.resume_fraction)
                    .await
            {
                warmed += 1;
                self.metrics.hot_warm_items.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }

        if warmed > 0 {
            self.metrics.hot_warm_runs.fetch_add(1, Ordering::Relaxed);
            info!(
                warmed,
                max_items,
                users = user_ids.len(),
                "hot-media page-cache warming cycle complete"
            );
        }
        warmed
    }

    async fn fetch_user_ids(&self, token: &str) -> Vec<String> {
        let auth = format!("MediaBrowser Token=\"{token}\"");
        if let Ok(resp) = self
            .http
            .get(format!("{}/Users", self.jellyfin_url))
            .header("Authorization", &auth)
            .send()
            .await
            && resp.status().is_success()
            && let Ok(users) = resp.json::<Vec<JellyfinUser>>().await
        {
            return users.into_iter().map(|u| u.id).collect();
        }
        // Fallback for non-admin tokens: only the caller's own profile.
        if let Ok(resp) = self
            .http
            .get(format!("{}/Users/Me", self.jellyfin_url))
            .header("Authorization", &auth)
            .send()
            .await
            && resp.status().is_success()
            && let Ok(me) = resp.json::<JellyfinUser>().await
        {
            return vec![me.id];
        }
        Vec::new()
    }

    async fn fetch_items(&self, url: &str, token: &str) -> Vec<JellyfinItem> {
        let Ok(resp) = self
            .http
            .get(url)
            .header("Authorization", format!("MediaBrowser Token=\"{token}\""))
            .send()
            .await
        else {
            return Vec::new();
        };
        if !resp.status().is_success() {
            return Vec::new();
        }
        resp.json::<JellyfinItemsResp>()
            .await
            .map(|r| r.items)
            .unwrap_or_default()
    }

    /// False if this episode was already handled within the cooldown.
    fn claim(&self, episode_id: &str) -> bool {
        let Ok(mut recent) = self.recent.lock() else {
            return false;
        };
        recent.retain(|_, when| when.elapsed() < PREFETCH_COOLDOWN);
        recent
            .insert(episode_id.to_string(), Instant::now())
            .is_none()
    }

    async fn fetch_series_id(&self, item_id: &str, token: &str) -> Option<String> {
        let url = format!("{}/Items?Ids={item_id}", self.jellyfin_url);
        self.fetch_items(&url, token)
            .await
            .into_iter()
            .next()
            .and_then(|i| i.series_id)
    }

    async fn fetch_next_episode_path(
        &self,
        series_id: &str,
        current_id: &str,
        token: &str,
    ) -> Option<String> {
        let url = format!(
            "{}/Shows/{series_id}/Episodes?AdjacentTo={current_id}&Fields=Path",
            self.jellyfin_url
        );
        let items = self.fetch_items(&url, token).await;
        let pos = items
            .iter()
            .position(|it| it.id.eq_ignore_ascii_case(current_id))?;
        items.get(pos + 1).and_then(|it| it.path.clone())
    }

    async fn prefetch_file(
        &self,
        path: PathBuf,
        disk_label: &'static str,
        reason: &'static str,
        resume_fraction: Option<f64>,
    ) -> bool {
        let Ok(_permit) = self.gate.clone().acquire_owned().await else {
            return false;
        };
        let head = self.head_bytes;
        let tail = self.tail_bytes;
        let metrics = Arc::clone(&self.metrics);
        let path_for_log = path.clone();

        let res = tokio::task::spawn_blocking(move || {
            warm_page_cache(&path, head, tail, resume_fraction)
        })
        .await;
        match res {
            Ok(Ok(bytes)) => {
                metrics.prefetches_total.fetch_add(1, Ordering::Relaxed);
                metrics
                    .prefetch_bytes_total
                    .fetch_add(bytes, Ordering::Relaxed);
                let resume_pct = resume_fraction.map(|f| (f * 100.0).round() as u8);
                info!(
                    reason,
                    file = %path_for_log.display(),
                    disk = disk_label,
                    prefetched_mb = bytes / (1024 * 1024),
                    resume_pct,
                    "prefetched media ranges into kernel page cache"
                );
                true
            }
            Ok(Err(err)) => {
                warn!(reason, file = %path_for_log.display(), error = %err, "prefetch failed");
                false
            }
            Err(err) => {
                warn!(reason, error = %err, "prefetch task panicked");
                false
            }
        }
    }
}

/// Compute non-overlapping `(offset, len)` ranges to warm for a file of `total` bytes.
/// - Standard (start of playback): `[0..head_bytes]` + tail `[total-tail_bytes..total]`.
/// - Mid-file resume (`resume_fraction` in 2%..98%): opening container headers (`4 MiB`),
///   a `head_bytes` window anchored `8 MiB` before the estimated linear resume offset
///   (to absorb VBR variance), plus tail MKV Cues (`tail_bytes`).
fn compute_warm_ranges(
    total: u64,
    head_bytes: u64,
    tail_bytes: u64,
    resume_fraction: Option<f64>,
) -> Vec<(u64, u64)> {
    if total == 0 {
        return Vec::new();
    }
    if total <= head_bytes.saturating_add(tail_bytes) {
        return vec![(0, total)];
    }

    let tail_start = total - tail_bytes;
    let mut ranges = Vec::with_capacity(3);

    if let Some(frac) = resume_fraction {
        let header_len = RESUME_HEADER_BYTES.min(head_bytes).min(total);
        if header_len > 0 {
            ranges.push((0, header_len));
        }

        let approx = ((total as f64) * frac.clamp(0.0, 1.0)) as u64;
        let win_start = approx
            .saturating_sub(RESUME_BACK_CUSHION_BYTES)
            .max(header_len)
            .min(tail_start);
        let win_end = win_start.saturating_add(head_bytes).min(tail_start);
        if win_end > win_start {
            ranges.push((win_start, win_end - win_start));
        }
    } else if head_bytes > 0 {
        ranges.push((0, head_bytes));
    }

    if tail_bytes > 0 {
        ranges.push((tail_start, tail_bytes));
    }
    ranges
}

/// Read `len` bytes starting at `offset` into `buf`, returning actual bytes read.
fn read_range(f: &mut File, offset: u64, len: u64, buf: &mut [u8]) -> anyhow::Result<u64> {
    if len == 0 {
        return Ok(0);
    }
    f.seek(SeekFrom::Start(offset))?;
    let mut rem = len;
    let mut read_total = 0u64;
    while rem > 0 {
        let want = (rem as usize).min(buf.len());
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        rem -= n as u64;
        read_total += n as u64;
    }
    Ok(read_total)
}

/// Warm targeted byte ranges of `path` twice: pass 1 pulls pages from disk into the
/// Linux page cache, and pass 2 re-touches them in RAM (~5-10 ms) to mark folios accessed.
fn warm_page_cache(
    path: &Path,
    head_bytes: u64,
    tail_bytes: u64,
    resume_fraction: Option<f64>,
) -> anyhow::Result<u64> {
    let mut f = File::open(path)?;
    let total = f.metadata()?.len();
    let ranges = compute_warm_ranges(total, head_bytes, tail_bytes, resume_fraction);
    let mut buf = vec![0u8; 1024 * 1024];

    // Pass 1: load ranges from disk into kernel page cache.
    let mut warmed_bytes = 0u64;
    for &(offset, len) in &ranges {
        warmed_bytes += read_range(&mut f, offset, len, &mut buf)?;
    }

    // Pass 2 (pure RAM, ~5-10 ms): mark warmed folios accessed.
    for &(offset, len) in &ranges {
        let _ = read_range(&mut f, offset, len, &mut buf)?;
    }

    Ok(warmed_bytes)
}

pub fn spawn_hot_media_warmer(prefetcher: Arc<Prefetcher>, interval_secs: u64, max_items: usize) {
    if interval_secs == 0 || max_items == 0 {
        return;
    }
    tokio::spawn(async move {
        // Wait briefly for startup / first client token, then warm immediately.
        loop {
            if prefetcher.active_token(None).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        prefetcher.warm_hot_media_once(max_items).await;

        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            prefetcher.warm_hot_media_once(max_items).await;
        }
    });
}

pub fn spawn_kafka_prefetch_consumer(
    brokers: String,
    topic: String,
    group_id: String,
    prefetcher: Arc<Prefetcher>,
    metrics: Arc<EdgeMetrics>,
) {
    tokio::spawn(async move {
        loop {
            info!(brokers = %brokers, topic = %topic, group = %group_id, "connecting Kafka now-playing prefetcher");
            if let Err(err) =
                run_consumer_loop(&brokers, &topic, &group_id, &prefetcher, &metrics).await
            {
                warn!(error = %err, "Kafka prefetcher disconnected, retrying in 15s");
            }
            tokio::time::sleep(Duration::from_secs(15)).await;
        }
    });
}

async fn run_consumer_loop(
    brokers: &str,
    topic: &str,
    group_id: &str,
    prefetcher: &Arc<Prefetcher>,
    metrics: &Arc<EdgeMetrics>,
) -> anyhow::Result<()> {
    let kafka = Kafka::builder(brokers)
        .client_id("media-edge-prefetch")
        .connect()
        .await?;
    let consumer = kafka
        .consumer(group_id)
        .group_protocol(GroupProtocol::Consumer)
        .auto_offset_reset(AutoOffsetReset::Latest)
        .enable_auto_commit(true)
        .build()
        .await?;
    consumer.subscribe([topic]).await?;
    info!(topic = %topic, "Kafka prefetcher subscribed");

    while let Some(record) = consumer.recv().await? {
        metrics
            .kafka_events_consumed
            .fetch_add(1, Ordering::Relaxed);
        let Some(raw) = record.value_str() else {
            continue;
        };
        let Ok(ev) = serde_json::from_str::<NowPlayingEvent>(raw) else {
            continue;
        };
        if ev.state.eq_ignore_ascii_case("playing")
            && ev.media_type.eq_ignore_ascii_case("Episode")
            && !ev.item_id.is_empty()
        {
            debug!(item_id = %ev.item_id, title = %ev.title, "Kafka now-playing episode detected -> prefetching next");
            prefetcher.trigger_next_episode(ev.item_id, None, None);
        }
    }
    anyhow::bail!("consumer closed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_standard_and_mid_file_resume_warm_ranges() {
        let gib10 = 10 * 1024 * 1024 * 1024u64;
        let head = 64 * 1024 * 1024u64;
        let tail = 8 * 1024 * 1024u64;

        // Standard: head + tail
        let std_ranges = compute_warm_ranges(gib10, head, tail, None);
        assert_eq!(std_ranges, vec![(0, head), (gib10 - tail, tail)]);

        // Resume at 50%: 4 MiB header + 64 MiB window around 5 GiB (-8 MiB) + 8 MiB tail
        let res_ranges = compute_warm_ranges(gib10, head, tail, Some(0.5));
        assert_eq!(res_ranges.len(), 3);
        assert_eq!(res_ranges[0], (0, RESUME_HEADER_BYTES));
        assert_eq!(res_ranges[1], (gib10 / 2 - RESUME_BACK_CUSHION_BYTES, head));
        assert_eq!(res_ranges[2], (gib10 - tail, tail));
    }

    #[test]
    fn filters_trivial_resume_fractions() {
        let mk = |pos, dur| JellyfinItem {
            id: "x".into(),
            path: Some("/media/a.mkv".into()),
            series_id: None,
            run_time_ticks: Some(dur),
            user_data: Some(JellyfinUserData {
                playback_position_ticks: pos,
            }),
        };
        assert_eq!(compute_resume_fraction(&mk(0, 1000)), None);
        assert_eq!(compute_resume_fraction(&mk(10, 1000)), None); // 1% -> head already covers
        assert_eq!(compute_resume_fraction(&mk(995, 1000)), None); // 99.5% -> tail already covers
        assert_eq!(compute_resume_fraction(&mk(500, 1000)), Some(0.5));
    }
}
