use crate::bot_filter::BotFilter;
use crate::cache::ResponseCache;
use crate::compress::maybe_gzip_body;
use crate::rate_limit::RateLimiter;
use crate::stats::StatsCounters;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderName, HeaderValue, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

static REQ_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> String {
    let n = REQ_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("req-{:012x}", n)
}

pub struct ActiveRequestGuard {
    in_flight: Arc<AtomicUsize>,
}

impl ActiveRequestGuard {
    pub fn new(in_flight: Arc<AtomicUsize>) -> Self {
        in_flight.fetch_add(1, Ordering::SeqCst);
        Self { in_flight }
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

pub type HttpClient = Client<HttpConnector, Full<Bytes>>;

pub fn build_client() -> HttpClient {
    let connector = HttpConnector::new();
    Client::builder(TokioExecutor::new()).build(connector)
}

fn should_bypass_cache(req: &Request<Incoming>, bypass_header: &str) -> bool {
    let Ok(header_name) = HeaderName::from_bytes(bypass_header.as_bytes()) else {
        return false;
    };
    req.headers()
        .get(header_name)
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            let trimmed = s.trim();
            trimmed.eq_ignore_ascii_case("true") || trimmed == "1"
        })
        .unwrap_or(false)
}

pub async fn forward_request(
    client: HttpClient,
    bot_filter: Arc<BotFilter>,
    limiter: Arc<RateLimiter>,
    cache: Arc<ResponseCache>,
    stats: Arc<StatsCounters>,
    in_flight: Arc<AtomicUsize>,
    bypass_header: String,
    client_ip: IpAddr,
    upstream_base: String,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let _guard = ActiveRequestGuard::new(in_flight);

    let start = Instant::now();
    let req_id = next_request_id();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    if method == Method::GET && path == "/stats" {
        let mut resp = Response::new(Full::from(Bytes::from(stats.snapshot().to_json())));
        *resp.status_mut() = StatusCode::OK;
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        if let Ok(val) = HeaderValue::from_str(&req_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-request-id"), val);
        }
        return Ok(resp);
    }

    stats.inc_total();

    if let Err(reason) = bot_filter.inspect(client_ip, &path, &req) {
        stats.inc_bot_blocked();
        let mut resp = Response::new(Full::from(Bytes::from_static(b"Forbidden")));
        *resp.status_mut() = StatusCode::FORBIDDEN;
        if let Ok(val) = HeaderValue::from_str(&req_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-request-id"), val);
        }
        let elapsed = start.elapsed();
        println!(
            "[{}] {} {} -> 403 ({:.2}ms) [bot: {}]",
            req_id,
            method,
            path_and_query,
            elapsed.as_secs_f64() * 1000.0,
            reason
        );
        return Ok(resp);
    }

    if !limiter.allow(client_ip, &path) {
        stats.inc_rate_limited();
        let mut resp = Response::new(Full::from(Bytes::from_static(b"Too Many Requests")));
        *resp.status_mut() = StatusCode::TOO_MANY_REQUESTS;
        if let Ok(val) = HeaderValue::from_str(&req_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-request-id"), val);
        }
        let elapsed = start.elapsed();
        println!(
            "[{}] {} {} -> 429 ({:.2}ms) [rate-limited]",
            req_id,
            method,
            path_and_query,
            elapsed.as_secs_f64() * 1000.0
        );
        return Ok(resp);
    }

    let is_get = method == Method::GET;
    let bypass = should_bypass_cache(&req, &bypass_header);
    let cache_key = format!("GET:{}", path_and_query);

    if is_get && !bypass {
        if let Some(hit) = cache.get(&cache_key) {
            stats.inc_cache_hit();
            if hit.status.is_success() {
                stats.inc_success();
            }
            let mut out = Response::new(Full::from(hit.body));
            *out.status_mut() = hit.status;
            if let Ok(val) = HeaderValue::from_str(&req_id) {
                out.headers_mut()
                    .insert(HeaderName::from_static("x-request-id"), val);
            }
            out.headers_mut()
                .insert(HeaderName::from_static("x-cache"), HeaderValue::from_static("HIT"));
            let elapsed = start.elapsed();
            println!(
                "[{}] {} {} -> {} ({:.2}ms) [cache-hit]",
                req_id,
                method,
                path_and_query,
                out.status().as_u16(),
                elapsed.as_secs_f64() * 1000.0
            );
            return Ok(out);
        }
    }

    let base = upstream_base.trim_end_matches('/');
    let target_uri: hyper::Uri = match format!("{}{}", base, path_and_query).parse() {
        Ok(uri) => uri,
        Err(_) => {
            stats.inc_upstream_error();
            let mut resp = Response::new(Full::from(Bytes::from_static(b"Bad upstream URI")));
            *resp.status_mut() = StatusCode::BAD_GATEWAY;
            return Ok(resp);
        }
    };

    let copied_req_headers = req.headers().clone();

    let mut copied_headers = Vec::new();
    for (k, v) in req.headers() {
        if k.as_str() != "host" {
            copied_headers.push((k.clone(), v.clone()));
        }
    }

    let collected = req.collect().await?.to_bytes();

    let mut built_req = Request::builder()
        .method(method.clone())
        .uri(target_uri);

    if let Some(headers) = built_req.headers_mut() {
        for (k, v) in copied_headers {
            headers.append(k, v);
        }
        if let Ok(val) = HeaderValue::from_str(&req_id) {
            headers.insert(HeaderName::from_static("x-request-id"), val);
        }
    }

    let final_req = match built_req.body(Full::new(collected)) {
        Ok(r) => r,
        Err(_) => {
            stats.inc_upstream_error();
            let mut resp = Response::new(Full::from(Bytes::from_static(b"Request build failed")));
            *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            return Ok(resp);
        }
    };

    let res = match client.request(final_req).await {
        Ok(upstream_res) => {
            let status = upstream_res.status();
            let headers = upstream_res.headers().clone();
            let body_bytes = upstream_res.into_body().collect().await?.to_bytes();

            if status.is_server_error() {
                stats.inc_upstream_error();
            } else {
                if is_get {
                    if bypass {
                        stats.inc_cache_bypass();
                    } else {
                        stats.inc_cache_miss();
                    }
                }
                if status.is_success() {
                    stats.inc_success();
                }
                if is_get && status == StatusCode::OK {
                    cache.put(cache_key, status, body_bytes.clone());
                }
            }

            let orig_len = body_bytes.len();
            let mut final_body = body_bytes;
            let mut did_gzip = false;

            if let Some(compressed) = maybe_gzip_body(&copied_req_headers, &headers, &final_body) {
                final_body = compressed;
                did_gzip = true;
            }

            let mut out = Response::builder().status(status);
            if let Some(out_headers) = out.headers_mut() {
                for (k, v) in &headers {
                    if did_gzip && (k == CONTENT_LENGTH || k == CONTENT_ENCODING) {
                        continue;
                    }
                    out_headers.append(k.clone(), v.clone());
                }
                if did_gzip {
                    out_headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
                }
                if let Ok(val) = HeaderValue::from_str(&req_id) {
                    out_headers.insert(HeaderName::from_static("x-request-id"), val);
                }
                if is_get {
                    let cache_status = if bypass { "BYPASS" } else { "MISS" };
                    if let Ok(cval) = HeaderValue::from_str(cache_status) {
                        out_headers.insert(HeaderName::from_static("x-cache"), cval);
                    }
                }
            }

            if did_gzip {
                let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
                println!(
                    "[{}] gzip {} -> {} bytes ({:.2}ms)",
                    req_id, orig_len, final_body.len(), elapsed_ms
                );
            }

            out.body(Full::new(final_body))
                .unwrap_or_else(|_| Response::new(Full::from(Bytes::new())))
        }
        Err(_) => {
            stats.inc_upstream_error();
            let mut resp = Response::new(Full::from(Bytes::from_static(b"Upstream unreachable")));
            *resp.status_mut() = StatusCode::BAD_GATEWAY;
            if let Ok(val) = HeaderValue::from_str(&req_id) {
                resp.headers_mut()
                    .insert(HeaderName::from_static("x-request-id"), val);
            }
            resp
        }
    };

    let elapsed = start.elapsed();
    println!(
        "[{}] {} {} -> {} ({:.2}ms)",
        req_id,
        method,
        path_and_query,
        res.status().as_u16(),
        elapsed.as_secs_f64() * 1000.0
    );

    Ok(res)
}