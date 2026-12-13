use serde::Deserialize;
use std::collections::HashMap;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub server: ServerConfig,
    pub cache: CacheConfig,
    pub rate_limit: RateLimitConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ServerConfig {
    pub listen: String,
    pub upstream: String,
    pub max_memory_mb: usize,
    pub drain_timeout_secs: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct CacheConfig {
    pub max_bytes: usize,
    pub default_ttl_secs: u64,
    pub bypass_header: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RateLimitConfig {
    pub routes: HashMap<String, RouteLimit>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RouteLimit {
    pub max: u64,
    pub window: u64,
}

impl Config {
    pub fn load(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let raw = fs::read_to_string(path)?;
        let parsed: Config = toml::from_str(&raw)?;
        Ok(parsed)
    }
}