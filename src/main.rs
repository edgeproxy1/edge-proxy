mod bot_filter;
mod cache;
mod compress;
mod config;
mod proxy;
mod rate_limit;
mod stats;

use bot_filter::BotFilter;
use cache::ResponseCache;
use config::Config;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use proxy::{build_client, forward_request};
use rate_limit::RateLimiter;
use stats::{StatsCounters, StatsSnapshot};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Notify;

async fn wait_for_shutdown(drain_timeout_secs: u64) {
    let _ = tokio::signal::ctrl_c().await;
    println!(
        "\nShutdown signal received. Stopping new accepts and draining up to {}s...",
        drain_timeout_secs
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Arc::new(Config::load("proxy.toml")?);
    let addr: SocketAddr = cfg.server.listen.parse()?;
    let listener = TcpListener::bind(addr).await?;
    let client = build_client();

    let table_cap = cfg.server.max_memory_mb.max(1) * 128;
    let bot_filter = Arc::new(BotFilter::new(table_cap));
    let limiter = Arc::new(RateLimiter::new(&cfg.rate_limit, table_cap));
    let cache = Arc::new(ResponseCache::new(&cfg.cache));
    let stats = Arc::new(StatsCounters::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let shutdown_notify = Arc::new(Notify::new());

    println!(
        "edge-proxy listening on http://{} -> upstream {} (budget: {}MB)",
        cfg.server.listen, cfg.server.upstream, cfg.server.max_memory_mb
    );

    let stats_for_printer = stats.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(10));
        ticker.tick().await;
        let mut prev = StatsSnapshot::default();
        loop {
            ticker.tick().await;
            let current = stats_for_printer.snapshot();
            let window_delta = current.delta_since(&prev);
            println!("{}", window_delta.format_window("last 10s"));
            prev = current;
        }
    });

    let shutdown_flag = shutdown_notify.clone();
    let drain_secs = cfg.server.drain_timeout_secs;
    tokio::spawn(async move {
        wait_for_shutdown(drain_secs).await;
        shutdown_flag.notify_waiters();
    });

    loop {
        tokio::select! {
            _ = shutdown_notify.notified() => {
                break;
            }
            accept_res = listener.accept() => {
                let (stream, peer_addr) = match accept_res {
                    Ok(pair) => pair,
                    Err(e) => {
                        eprintln!("Accept error: {}", e);
                        continue;
                    }
                };
                let io = TokioIo::new(stream);
                let client = client.clone();
                let bot_filter = bot_filter.clone();
                let limiter = limiter.clone();
                let cache = cache.clone();
                let stats = stats.clone();
                let in_flight = in_flight.clone();
                let bypass_header = cfg.cache.bypass_header.clone();
                let client_ip = peer_addr.ip();
                let upstream = cfg.server.upstream.clone();

                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        forward_request(
                            client.clone(),
                            bot_filter.clone(),
                            limiter.clone(),
                            cache.clone(),
                            stats.clone(),
                            in_flight.clone(),
                            bypass_header.clone(),
                            client_ip,
                            upstream.clone(),
                            req,
                        )
                    });
                    if let Err(err) = http1::Builder::new().serve_connection(io, svc).await {
                        eprintln!("Connection error: {}", err);
                    }
                });
            }
        }
    }

    let deadline = Instant::now() + Duration::from_secs(cfg.server.drain_timeout_secs);
    loop {
        let active = in_flight.load(Ordering::SeqCst);
        if active == 0 {
            println!("All in-flight requests drained.");
            break;
        }
        if Instant::now() >= deadline {
            println!(
                "Drain timeout ({}s) reached with {} active request(s) remaining; exiting.",
                cfg.server.drain_timeout_secs, active
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    println!("edge-proxy stopped cleanly.");
    Ok(())
}