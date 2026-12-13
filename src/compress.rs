use bytes::Bytes;
use flate2::write::GzEncoder;
use flate2::Compression;
use hyper::header::{HeaderMap, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE};
use std::io::Write;

const MIN_COMPRESS_BYTES: usize = 1024;

pub fn client_accepts_gzip(req_headers: &HeaderMap) -> bool {
    req_headers
        .get_all(ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|val| {
            val.split(',').any(|part| {
                let token = part.split(';').next().unwrap_or("").trim();
                token.eq_ignore_ascii_case("gzip")
            })
        })
}

pub fn is_compressible_content_type(resp_headers: &HeaderMap) -> bool {
    let Some(ct_val) = resp_headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let mime = ct_val
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    mime.starts_with("text/")
        || mime == "application/json"
        || mime == "application/javascript"
        || mime == "application/x-javascript"
        || mime == "application/xml"
        || mime == "application/xhtml+xml"
        || mime.ends_with("+json")
        || mime.ends_with("+xml")
}

pub fn maybe_gzip_body(
    req_headers: &HeaderMap,
    resp_headers: &HeaderMap,
    body: &Bytes,
) -> Option<Bytes> {
    if body.len() <= MIN_COMPRESS_BYTES {
        return None;
    }
    if resp_headers.contains_key(CONTENT_ENCODING) {
        return None;
    }
    if !client_accepts_gzip(req_headers) {
        return None;
    }
    if !is_compressible_content_type(resp_headers) {
        return None;
    }

    let mut encoder = GzEncoder::new(Vec::with_capacity(body.len() / 2), Compression::fast());
    encoder.write_all(body).ok()?;
    let compressed = encoder.finish().ok()?;

    // Only keep compressed payload if it actually saves bytes
    if compressed.len() < body.len() {
        Some(Bytes::from(compressed))
    } else {
        None
    }
}