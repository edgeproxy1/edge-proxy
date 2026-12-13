use crate::config::CacheConfig;
use bytes::Bytes;
use hyper::StatusCode;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct CachedResponse {
    pub status: StatusCode,
    pub body: Bytes,
    pub expires_at: Instant,
}

#[derive(Debug)]
struct CacheEntry {
    key: String,
    value: CachedResponse,
    size_bytes: usize,
}

pub struct ResponseCache {
    max_bytes: usize,
    default_ttl: Duration,
    used_bytes: Mutex<usize>,
    entries: Mutex<VecDeque<CacheEntry>>,
}

impl ResponseCache {
    pub fn new(cfg: &CacheConfig) -> Self {
        Self {
            max_bytes: cfg.max_bytes,
            default_ttl: Duration::from_secs(cfg.default_ttl_secs.max(1)),
            used_bytes: Mutex::new(0),
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub fn get(&self, key: &str) -> Option<CachedResponse> {
        let now = Instant::now();
        let mut used = self.used_bytes.lock().ok()?;
        let mut queue = self.entries.lock().ok()?;

        while let Some(front) = queue.front() {
            if now >= front.value.expires_at {
                let expired = queue.pop_front()?;
                *used = used.saturating_sub(expired.size_bytes);
            } else {
                break;
            }
        }

        for entry in queue.iter() {
            if entry.key == key && now < entry.value.expires_at {
                return Some(entry.value.clone());
            }
        }

        None
    }

    pub fn put(&self, key: String, status: StatusCode, body: Bytes) {
        if self.max_bytes == 0 || status != StatusCode::OK {
            return;
        }

        let entry_size = key.len() + body.len() + 64;
        if entry_size > self.max_bytes {
            return;
        }

        let mut used = match self.used_bytes.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        let mut queue = match self.entries.lock() {
            Ok(g) => g,
            Err(_) => return,
        };

        queue.retain(|e| {
            let keep = e.key != key;
            if !keep {
                *used = used.saturating_sub(e.size_bytes);
            }
            keep
        });

        while *used + entry_size > self.max_bytes {
            if let Some(oldest) = queue.pop_front() {
                *used = used.saturating_sub(oldest.size_bytes);
            } else {
                return;
            }
        }

        let expires_at = Instant::now() + self.default_ttl;
        *used += entry_size;
        queue.push_back(CacheEntry {
            key,
            value: CachedResponse {
                status,
                body,
                expires_at,
            },
            size_bytes: entry_size,
        });
    }
}