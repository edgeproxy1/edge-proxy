use crate::config::{RateLimitConfig, RouteLimit};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
struct BucketEntry {
    key: (IpAddr, String),
    window_start: Instant,
    count: u64,
}

pub struct RateLimiter {
    routes: HashMap<String, RouteLimit>,
    entries: Mutex<Vec<Option<BucketEntry>>>,
    next_evict_idx: Mutex<usize>,
    max_entries: usize,
}

impl RateLimiter {
    pub fn new(cfg: &RateLimitConfig, max_entries: usize) -> Self {
        let cap = max_entries.max(64);
        Self {
            routes: cfg.routes.clone(),
            entries: Mutex::new(vec![None; cap]),
            next_evict_idx: Mutex::new(0),
            max_entries: cap,
        }
    }

    fn match_route(&self, path: &str) -> Option<(String, RouteLimit)> {
        if let Some(limit) = self.routes.get(path) {
            return Some((path.to_string(), limit.clone()));
        }

        let mut best_prefix: Option<(String, RouteLimit)> = None;
        for (pattern, limit) in &self.routes {
            if let Some(prefix) = pattern.strip_suffix("/*") {
                if path.starts_with(prefix) {
                    let is_longer = best_prefix
                        .as_ref()
                        .map(|(prev, _)| prev.len() < pattern.len())
                        .unwrap_or(true);
                    if is_longer {
                        best_prefix = Some((pattern.clone(), limit.clone()));
                    }
                }
            }
        }
        if best_prefix.is_some() {
            return best_prefix;
        }

        if let Some(limit) = self.routes.get("/*") {
            return Some(("/*".to_string(), limit.clone()));
        }

        None
    }

    pub fn allow(&self, ip: IpAddr, path: &str) -> bool {
        let Some((rule_key, limit)) = self.match_route(path) else {
            return true;
        };

        if limit.max == 0 {
            return false;
        }

        let now = Instant::now();
        let window = Duration::from_secs(limit.window.max(1));
        let lookup_key = (ip, rule_key);

        let mut table = match self.entries.lock() {
            Ok(guard) => guard,
            Err(_) => return true,
        };

        if let Some(slot) = table.iter_mut().flatten().find(|e| e.key == lookup_key) {
            if now.duration_since(slot.window_start) >= window {
                slot.window_start = now;
                slot.count = 1;
                return true;
            }
            if slot.count < limit.max {
                slot.count += 1;
                return true;
            }
            return false;
        }

        let new_entry = BucketEntry {
            key: lookup_key,
            window_start: now,
            count: 1,
        };

        if let Some(free_slot) = table.iter_mut().find(|s| s.is_none()) {
            *free_slot = Some(new_entry);
            return true;
        }

        let mut idx = match self.next_evict_idx.lock() {
            Ok(guard) => guard,
            Err(_) => return true,
        };
        let slot_index = *idx % self.max_entries;
        table[slot_index] = Some(new_entry);
        *idx = (slot_index + 1) % self.max_entries;

        true
    }
}