# Changelog

## v0.5.0-beta
- Modular refactor into `core/` and `ui/` packages.
- Added English Dictionary scanner with 7 curated packs (`niche`, `goth`, `com`, `cyber`, `myth`, `nature`, `romaji`) plus full ~370k English dictionary auto-cache, length filters, and `_`/`.` variant modes.
- Added zero-dependency Local Desktop GUI (`127.0.0.1` + live SSE) and interactive Terminal vs. GUI startup picker (`--tui` / `--gui`).
- Added CSV and JSON hit exports, `--direct` single-run bypass flag, and configurable gateway timeout.
- Fixed dead static-proxy client eviction on CAPTCHA and 403/5xx responses, background-thread signal handler safety, and explicit double-verify status tracking.

## v0.4.1-beta
- Added 3-IP concurrent gateway probe, smooth burst hysteresis, 8s gateway timeout, and visible retry counts.

## v0.4.0-beta
- Switched engine to `curl_cffi` (Chrome TLS/HTTP2) + `uvloop`, added HTTP/2 micro-burst rotation, live MB/cost tracking, rarity scoring `[S/A/B/C]`, streaming disk persistence, and headless CLI.
