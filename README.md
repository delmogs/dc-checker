# dc-checker

> **Beta (`v0.6.0-beta`):** Active beta release. Expect bugs and breaking changes. Built with AI assistance and uses an undocumented unauthenticated Discord endpoint that Discord can throttle or change without notice.

High-throughput Discord username availability checker with both a **Rich Terminal UI** and a **zero-dependency Local Desktop GUI** (`127.0.0.1`). No Discord account token required - bring your own proxies and optional Discord webhook.

## What Is Inside
- **Dual Interface:** Launch in Terminal (`--tui`) or Local Desktop GUI (`--gui`), or choose interactively on startup.
- **English Dictionary Engine:** 7 built-in curated packs (`Niche`, `Goth`, `Com`, `Cyber`, `Mythology`, `Nature`, `Romaji`) plus the full **~370,000-word English dictionary** (auto-downloaded and cached locally), with length filters and clean `_` / `.` variant generators.
- **Fast C-Backed Network Engine:** `curl_cffi` (Chrome TLS/HTTP2 impersonation) + `uvloop` on Linux/macOS, with automatic fallback to `httpx` and `asyncio`.
- **Scan Modes:** 2/3/4-char, custom length (`5-32`), English Dictionary, phonetic/pattern masks (`KVKV`, `KVCKV`, `KVK_`, `L.LL`, custom), specific usernames, `.txt` wordlists, and live watchlist drop monitoring.
- **Smart Proxy & Budget Guard:** Rotating gateway + static `proxies.txt` pool, 3-IP gateway health probe, CAPTCHA-on-400 handling, smooth burst auto-tuning, live MB/$ meter, and optional hard MB cap.
- **Vault & Exports:** Crash-safe streaming persistence (`results/`, `history/`), `[S / A / B / C]` rarity ranking, cross-platform clipboard copy, CSV/JSON export, and ranked Discord webhook embeds.

## Quick Start
Requires Python 3.10+.

```bash
git clone https://github.com/delmogs/dc-checker.git
cd dc-checker
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python checker.py
```

Configure your proxy gateway, `proxies.txt`, and Discord webhook in **Settings**. Private files (`config.json`, `proxies.txt`, `results/`, `history/`, `wordlists/`) are git-ignored and stay local.

## CLI Examples
```bash
python checker.py --gui
python checker.py --tui
python checker.py --dict goth --min-len 4 --max-len 8 --variant clean_mix --count 200
python checker.py --dict all --min-len 5 --max-len 7 --count 500
python checker.py --pattern KVCKV --count 500 --workers 35 --burst 1
python checker.py --check name1,name2 --direct
python checker.py --watch target1,target2 --interval 60
```

## Architecture
```text
checker.py            # CLI + Terminal/GUI launcher
core/cache.py         # Global SQLite WAL cache for taken/invalid deduplication & resets
core/config.py        # Settings, proxy parsing, stats cache, clipboard, CSV/JSON exports
core/dictionaries.py  # 7 curated packs + ~370k English dictionary loader
core/generators.py    # Validation, rarity scoring, pattern/length/variant generators
core/engine.py        # Async curl_cffi + uvloop engine, streaming writer, webhooks
ui/tui.py             # Rich Terminal UI
ui/gui.py             # Localhost web GUI (ThreadingHTTPServer + SSE)
```

## Disclaimer
For personal and educational availability checks only. Respect rate limits. Discord enforces undisclosed reserved-word checks, so an available handle can still be rejected on the rename screen.
