use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct StatsCounters {
    pub total_requests: AtomicU64,
    pub successful_requests: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub cache_bypasses: AtomicU64,
    pub rate_limited: AtomicU64,
    pub bot_blocked: AtomicU64,
    pub upstream_errors: AtomicU64,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct StatsSnapshot {
    pub total_requests: u64,
    pub successful_requests: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_bypasses: u64,
    pub rate_limited: u64,
    pub bot_blocked: u64,
    pub upstream_errors: u64,
}

impl StatsSnapshot {
    pub fn delta_since(&self, prev: &Self) -> Self {
        Self {
            total_requests: self.total_requests.saturating_sub(prev.total_requests),
            successful_requests: self
                .successful_requests
                .saturating_sub(prev.successful_requests),
            cache_hits: self.cache_hits.saturating_sub(prev.cache_hits),
            cache_misses: self.cache_misses.saturating_sub(prev.cache_misses),
            cache_bypasses: self.cache_bypasses.saturating_sub(prev.cache_bypasses),
            rate_limited: self.rate_limited.saturating_sub(prev.rate_limited),
            bot_blocked: self.bot_blocked.saturating_sub(prev.bot_blocked),
            upstream_errors: self.upstream_errors.saturating_sub(prev.upstream_errors),
        }
    }

    pub fn cache_hit_rate_pct(&self) -> f64 {
        let denom = self.cache_hits + self.cache_misses + self.cache_bypasses;
        if denom == 0 {
            0.0
        } else {
            (self.cache_hits as f64 / denom as f64) * 100.0
        }
    }

    pub fn format_window(&self, window_label: &str) -> String {
        format!(
            "\n=== Edge Proxy Stats ({}) ===\n  Total Requests:     {}\n  Successful:         {}\n  Cache Hit Rate:     {:.1}% ({} hits, {} misses, {} bypass)\n  Rate Limited:       {}\n  Bot Blocked:        {}\n  Upstream Errors:    {}\n===============================",
            window_label,
            self.total_requests,
            self.successful_requests,
            self.cache_hit_rate_pct(),
            self.cache_hits,
            self.cache_misses,
            self.cache_bypasses,
            self.rate_limited,
            self.bot_blocked,
            self.upstream_errors,
        )
    }

    pub fn to_json(&self) -> String {
        format!(
            "{{\n  \"total_requests\": {},\n  \"successful_requests\": {},\n  \"cache_hits\": {},\n  \"cache_misses\": {},\n  \"cache_bypasses\": {},\n  \"rate_limited\": {},\n  \"bot_blocked\": {},\n  \"upstream_errors\": {}\n}}",
            self.total_requests,
            self.successful_requests,
            self.cache_hits,
            self.cache_misses,
            self.cache_bypasses,
            self.rate_limited,
            self.bot_blocked,
            self.upstream_errors,
        )
    }
}

impl StatsCounters {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_total(&self) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_success(&self) {
        self.successful_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_cache_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_cache_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_cache_bypass(&self) {
        self.cache_bypasses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rate_limited(&self) {
        self.rate_limited.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_bot_blocked(&self) {
        self.bot_blocked.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_upstream_error(&self) {
        self.upstream_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            total_requests: self.total_requests.load(Ordering::Relaxed),
            successful_requests: self.successful_requests.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_bypasses: self.cache_bypasses.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            bot_blocked: self.bot_blocked.load(Ordering::Relaxed),
            upstream_errors: self.upstream_errors.load(Ordering::Relaxed),
        }
    }
}