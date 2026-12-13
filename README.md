# edge-proxy

A lightweight Rust reverse proxy for self-hosted servers and small APIs.

## Features
- Bot blocking (`403`)
- Per-route rate limiting (`429`)
- Bounded in-memory cache (FIFO eviction)
- Gzip compression for responses over `1 KB`
- `/stats` endpoint + 10s console stats
- Graceful shutdown with connection draining
- Zero telemetry, no phone home

## Quick Start
1. Extract `edge-proxy.exe` and `proxy.toml`.
2. Edit `proxy.toml` to set your listen address and `upstream_url`.
3. Run `.\edge-proxy.exe`.

## Memory
- ~`6 MB` observed working set (`< 32 MB` budget).

## License
- Free for non-commercial testing. Commercial license options if applicable.