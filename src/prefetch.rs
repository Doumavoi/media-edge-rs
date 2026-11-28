use crate::direct_play::resolve_direct_disk_path;
use crate::metrics::EdgeMetrics;
use krafka::Kafka;
use krafka::consumer::{AutoOffsetReset, GroupProtocol};
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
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
    /// Latest player token, memory only: Kafka events carry none and follow a playback.
    last_token: Mutex<Option<String>>,
    /// At most 1 background prefetch at a time so HDD heads are never thrashed.
    gate: Arc<Semaphore>,
}

impl Prefetcher {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        http: Client,
        jellyfin_url: String,
        jellyfin_token: Option<String>,
        media_prefix: String,
        disk_roots: Vec<(String, &'static str)>,
        head_mb: u64,
        tail_mb: u64,
        metrics: Arc<EdgeMetrics>,
    ) -> Self {
        Self {
            http,
            jellyfin_url: jellyfin_url.trim_end_matches('/').to_string(),
            jellyfin_token,
            media_prefix,
            disk_roots,
            head_bytes: head_mb * 1024 * 1024,
            tail_bytes: tail_mb * 1024 * 1024,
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
            let token = caller_token
                .or_else(|| this.jellyfin_token.clone())
                .or_else(|| this.last_token.lock().ok()?.clone());
            let Some(token) = token else {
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
                this.prefetch_file(disk_path, disk_label).await;
            }
        });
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
        let resp = self
            .http
            .get(&url)
            .header("Authorization", format!("MediaBrowser Token=\"{token}\""))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: JellyfinItemsResp = resp.json().await.ok()?;
        body.items.into_iter().next().and_then(|i| i.series_id)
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
        let resp = self
            .http
            .get(&url)
            .header("Authorization", format!("MediaBrowser Token=\"{token}\""))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: JellyfinItemsResp = resp.json().await.ok()?;
        let pos = body
            .items
            .iter()
            .position(|it| it.id.eq_ignore_ascii_case(current_id))?;
        body.items.get(pos + 1).and_then(|it| it.path.clone())
    }

    async fn prefetch_file(&self, path: PathBuf, disk_label: &'static str) {
        let Ok(_permit) = self.gate.clone().acquire_owned().await else {
            return;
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
                    file = %path_for_log.display(),
                    disk = disk_label,
                    prefetched_mb = bytes / (1024 * 1024),
                    "prefetched next episode head + MKV Cues into kernel page cache"
                );
            }
            Ok(Err(err)) => {
                warn!(file = %path_for_log.display(), error = %err, "prefetch failed");
            }
            Err(err) => {
                warn!(error = %err, "prefetch task panicked");
            }
        }
    }
}

/// Read the first `head_bytes` and last `tail_bytes` (MKV Cues index) of `path`
/// to warm the Linux kernel page cache cleanly.
fn warm_page_cache(path: &Path, head_bytes: u64, tail_bytes: u64) -> anyhow::Result<u64> {
    let mut f = File::open(path)?;
    let total = f.metadata()?.len();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut read_total = 0u64;

    // 1. Warm start of file (EBML headers + opening minutes)
    let mut rem = total.min(head_bytes);
    while rem > 0 {
        let want = (rem as usize).min(buf.len());
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        rem -= n as u64;
        read_total += n as u64;
    }

    // 2. Warm tail of file (MKV Cues seek index)
    if total > head_bytes + tail_bytes && tail_bytes > 0 {
        let tail_start = total - tail_bytes;
        f.seek(SeekFrom::Start(tail_start))?;
        let mut rem_tail = tail_bytes;
        while rem_tail > 0 {
            let want = (rem_tail as usize).min(buf.len());
            let n = f.read(&mut buf[..want])?;
            if n == 0 {
                break;
            }
            rem_tail -= n as u64;
            read_total += n as u64;
        }
    }

    Ok(read_total)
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
