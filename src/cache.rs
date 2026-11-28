use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Image URLs without a `tag=` are not versioned: expire them so new posters show up.
const IMAGE_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub struct CachedImage {
    pub content_type: String,
    pub etag: Option<String>,
    pub cache_control: Option<String>,
    pub body: Bytes,
}

struct ImageCacheInner {
    map: HashMap<String, (Instant, CachedImage)>,
    order: VecDeque<String>,
    current_bytes: usize,
    max_bytes: usize,
}

/// Bounded-byte RAM cache for Jellyfin posters/backdrops (`/Items/*/Images/*`).
pub struct ImageCache {
    inner: Mutex<ImageCacheInner>,
}

impl ImageCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(ImageCacheInner {
                map: HashMap::new(),
                order: VecDeque::new(),
                current_bytes: 0,
                max_bytes,
            }),
        }
    }

    pub fn get(&self, key: &str) -> Option<CachedImage> {
        let guard = self.inner.lock().ok()?;
        let (at, item) = guard.map.get(key)?;
        (at.elapsed() < IMAGE_TTL).then(|| item.clone())
    }

    pub fn insert(&self, key: String, item: CachedImage) -> (usize, usize) {
        let Ok(mut guard) = self.inner.lock() else {
            return (0, 0);
        };
        let item_size = item.body.len();
        if guard.max_bytes == 0 || item_size > guard.max_bytes / 4 {
            return (guard.current_bytes, guard.map.len());
        }

        if let Some((_, prev)) = guard.map.remove(&key) {
            guard.current_bytes = guard.current_bytes.saturating_sub(prev.body.len());
            guard.order.retain(|k| k != &key);
        }

        while guard.current_bytes + item_size > guard.max_bytes {
            let Some(oldest) = guard.order.pop_front() else {
                break;
            };
            if let Some((_, evicted)) = guard.map.remove(&oldest) {
                guard.current_bytes = guard.current_bytes.saturating_sub(evicted.body.len());
            }
        }

        guard.current_bytes += item_size;
        guard.map.insert(key.clone(), (Instant::now(), item));
        guard.order.push_back(key);
        (guard.current_bytes, guard.map.len())
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedMedia {
    pub disk_path: PathBuf,
    pub disk_label: &'static str,
    pub item_type: Option<String>,
    pub series_id: Option<String>,
}

struct MediaCacheEntry {
    value: ResolvedMedia,
    inserted_at: Instant,
}

/// Short TTL cache mapping `(token_hash, item_id)` -> resolved on-disk path.
pub struct MediaPathCache {
    inner: Mutex<HashMap<(u64, String), MediaCacheEntry>>,
    ttl: Duration,
}

impl MediaPathCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    pub fn get(&self, token_hash: u64, item_id: &str) -> Option<ResolvedMedia> {
        let mut guard = self.inner.lock().ok()?;
        let key = (token_hash, item_id.to_string());
        if let Some(entry) = guard.get(&key) {
            if entry.inserted_at.elapsed() < self.ttl {
                return Some(entry.value.clone());
            }
            guard.remove(&key);
        }
        None
    }

    pub fn insert(&self, token_hash: u64, item_id: String, value: ResolvedMedia) {
        if let Ok(mut guard) = self.inner.lock() {
            if guard.len() > 4096 {
                let ttl = self.ttl;
                guard.retain(|_, v| v.inserted_at.elapsed() < ttl);
            }
            guard.insert(
                (token_hash, item_id),
                MediaCacheEntry {
                    value,
                    inserted_at: Instant::now(),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_cache_evicts_oldest_under_byte_limit() {
        let cache = ImageCache::new(100);
        let mk = |sz: usize| CachedImage {
            content_type: "image/jpeg".into(),
            etag: None,
            cache_control: None,
            body: Bytes::from(vec![0u8; sz]),
        };
        cache.insert("k1".into(), mk(20));
        cache.insert("k2".into(), mk(20));
        cache.insert("k3".into(), mk(20));
        cache.insert("k4".into(), mk(20));
        cache.insert("k5".into(), mk(20));
        assert!(cache.get("k1").is_some());
        // Adding 20 more must evict k1
        cache.insert("k6".into(), mk(20));
        assert!(cache.get("k1").is_none());
        assert!(cache.get("k6").is_some());
    }
}
