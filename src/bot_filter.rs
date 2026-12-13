use hyper::header::{ACCEPT_ENCODING, USER_AGENT};
use hyper::{Method, Request};
use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct HitRecord {
    ip: IpAddr,
    path: String,
    seen_at: Instant,
}

pub struct BotFilter {
    recent_hits: Mutex<VecDeque<HitRecord>>,
    max_records: usize,
}

impl BotFilter {
    pub fn new(max_records: usize) -> Self {
        Self {
            recent_hits: Mutex::new(VecDeque::with_capacity(max_records.max(64))),
            max_records: max_records.max(64),
        }
    }

    fn check_layer1<B>(&self, req: &Request<B>) -> Result<(), &'static str> {
        if req.headers().len() > 64 {
            return Err("too many headers");
        }

        let Some(ua_val) = req.headers().get(USER_AGENT) else {
            return Err("missing user-agent");
        };

        let Ok(ua_str) = ua_val.to_str() else {
            return Err("invalid user-agent");
        };

        let ua_trimmed = ua_str.trim();
        if ua_trimmed.is_empty() || ua_trimmed.len() > 512 {
            return Err("bad user-agent length");
        }

        let ua_lower = ua_trimmed.to_ascii_lowercase();
        let blocked_tokens = [
            "sqlmap",
            "nikto",
            "nmap",
            "masscan",
            "zgrab",
            "scrapy",
            "python-requests",
            "go-http-client",
        ];

        for token in blocked_tokens {
            if ua_lower.contains(token) {
                return Err("known bot user-agent");
            }
        }

        Ok(())
    }

    fn check_layer2<B>(&self, ip: IpAddr, path: &str, req: &Request<B>) -> Result<(), &'static str> {
        if *req.method() == Method::GET && !req.headers().contains_key(ACCEPT_ENCODING) {
            return Err("missing accept-encoding on GET");
        }

        let now = Instant::now();
        let window = Duration::from_secs(60);

        let mut records = match self.recent_hits.lock() {
            Ok(g) => g,
            Err(_) => return Ok(()),
        };

        while let Some(front) = records.front() {
            if now.duration_since(front.seen_at) > window {
                records.pop_front();
            } else {
                break;
            }
        }

        let mut same_path_count = 0usize;
        for r in records.iter() {
            if r.ip == ip && r.path == path && now.duration_since(r.seen_at) <= window {
                same_path_count += 1;
            }
        }

        if same_path_count >= 30 {
            return Err("repetitive path pattern");
        }

        if records.len() >= self.max_records {
            records.pop_front();
        }
        records.push_back(HitRecord {
            ip,
            path: path.to_string(),
            seen_at: now,
        });

        Ok(())
    }

    pub fn inspect<B>(&self, ip: IpAddr, path: &str, req: &Request<B>) -> Result<(), &'static str> {
        self.check_layer1(req)?;
        self.check_layer2(ip, path, req)?;
        Ok(())
    }
}