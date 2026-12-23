# Changelog

## v0.7.0-beta
- Added **Check ALL possible combinations** mode across every category: Dictionary, Pattern, Length, and Wordlist (GUI checkbox, TUI `all` count input, and CLI `--all` flag).
- Upgraded `core/engine.py` to stream lazily from `Iterable[str]` with zero-RAM shuffled-slot exhaustive generators (`iter_pattern_candidates` / `iter_length_candidates`) so multi-million pools start instantly without memory spikes.
- Added live `/api/estimate` pool size, MB, and cost estimator with Budget Guard auto-stop warnings before launching exhaustive scans.

## v0.6.0-beta
- Added Global SQLite WAL Taken Cache (`history/cache.db`) with automatic migration from legacy `.checked` files.
- Confirmed taken and invalid usernames are now blocked globally across all modes (Dictionary, Pattern, Length, Wordlist, Specific) so you never pay to re-check a taken handle twice.
- Added built-in burned-word prefilter for exact dictionary scans plus expanded rare/obscure words across all 7 curated packs.
- Added granular Taken Reset controls: Reset ALL Takens, Reset Takens Older Than X Days, and per-run Re-check override (`--force` / GUI checkbox).
- Fixed GUI stuck scanning text on 0-hit batches, clipped Variant dropdown labels, stopped-early progress count, and live `left / total` dictionary counts.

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
