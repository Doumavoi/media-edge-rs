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
struct JellyfinItem {
    id: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    series_id: Option<String>,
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
                this.prefetch_file(disk_path, disk_label, "next-episode")
                    .await;
            }
        });
    }

    /// Prewarm Continue Watching + Next Up + Latest added media into the Linux kernel page cache.
    pub async fn warm_hot_media_once(&self, max_items: usize) -> usize {
        if max_items == 0 {
            return 0;
        }
        let Some(token) = self.active_token(None) else {
            debug!("hot-media warmer waiting for first player token");
            return 0;
        };

        let user_ids = self.fetch_user_ids(&token).await;
        let mut candidate_paths: Vec<String> = Vec::new();
        let mut seen_paths: HashSet<String> = HashSet::new();

        let mut push_items = |items: Vec<JellyfinItem>| {
            for item in items {
                if let Some(path) = item.path
                    && seen_paths.insert(path.clone())
                {
                    candidate_paths.push(path);
                }
            }
        };

        // 1. Continue Watching & Next Up for every visible user (highest probability of next click!)
        for uid in &user_ids {
            let resume_url = format!(
                "{}/Users/{uid}/Items/Resume?Limit=6&MediaTypes=Video&Fields=Path",
                self.jellyfin_url
            );
            push_items(self.fetch_items(&resume_url, &token).await);

            let nextup_url = format!(
                "{}/Shows/NextUp?UserId={uid}&Limit=6&Fields=Path",
                self.jellyfin_url
            );
            push_items(self.fetch_items(&nextup_url, &token).await);
        }

        // 2. Recently added movies & episodes
        let latest_url = format!(
            "{}/Items?SortBy=DateCreated&SortOrder=Descending&IncludeItemTypes=Movie,Episode&Recursive=true&Limit=8&Fields=Path",
            self.jellyfin_url
        );
        push_items(self.fetch_items(&latest_url, &token).await);

        let mut warmed = 0usize;
        for jf_path in candidate_paths.into_iter().take(max_items) {
            if let Some((disk_path, disk_label)) =
                resolve_direct_disk_path(&jf_path, &self.media_prefix, &self.disk_roots)
                && self.prefetch_file(disk_path, disk_label, "hot-warm").await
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
    ) -> bool {
        let Ok(_permit) = self.gate.clone().acquire_owned().await else {
            return false;
        };
        let head = self.head_bytes;
        let tail = self.tail_bytes;
        let metrics = Arc::clone(&self.metrics);
        let path_for_log = path.clone();

        let res = tokio::task::spawn_blocking(move || warm_page_cache(&path, head, tail)).await;
        match res {
            Ok(Ok(bytes)) => {
                metrics.prefetches_total.fetch_add(1, Ordering::Relaxed);
                metrics
                    .prefetch_bytes_total
                    .fetch_add(bytes, Ordering::Relaxed);
                info!(
                    reason,
                    file = %path_for_log.display(),
                    disk = disk_label,
                    prefetched_mb = bytes / (1024 * 1024),
                    "prefetched head + MKV Cues into kernel page cache"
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

/// Read the first `head_bytes` and last `tail_bytes` (MKV Cues index) of `path`
/// twice: the first pass pulls pages from disk into Linux page cache, and the
/// fast in-RAM second pass marks every folio accessed so Linux promotes them
/// from `Inactive(file)` to `Active(file)` (preventing premature kswapd eviction).
fn warm_page_cache(path: &Path, head_bytes: u64, tail_bytes: u64) -> anyhow::Result<u64> {
    let mut f = File::open(path)?;
    let total = f.metadata()?.len();
    let mut buf = vec![0u8; 1024 * 1024];

    let head_len = total.min(head_bytes);
    let tail_range = if total > head_bytes + tail_bytes && tail_bytes > 0 {
        Some((total - tail_bytes, tail_bytes))
    } else {
        None
    };

    // Pass 1: load opening + MKV Cues into kernel page cache.
    let mut warmed_bytes = read_range(&mut f, 0, head_len, &mut buf)?;
    if let Some((tail_start, tail_len)) = tail_range {
        warmed_bytes += read_range(&mut f, tail_start, tail_len, &mut buf)?;
    }

    // Pass 2 (pure RAM, ~5-10 ms): promote warmed folios to Active(file).
    let _ = read_range(&mut f, 0, head_len, &mut buf)?;
    if let Some((tail_start, tail_len)) = tail_range {
        let _ = read_range(&mut f, tail_start, tail_len, &mut buf)?;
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
