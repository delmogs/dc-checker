# dc-checker

High-throughput terminal Discord username checker using the unauthenticated unique-username endpoint (no Discord account token required).

## Highlights (v4)
- **Chrome TLS + HTTP/2 Engine:** Powered by `curl_cffi` (`libcurl-impersonate`) + `uvloop` (automatic fallback to `httpx` / `asyncio`)
- **HTTP/2 Micro-Burst Rotation:** Reuses each proxy tunnel for a configurable burst (`1-10` checks, auto-tuned on `429`) before rotating IPs, cutting residential proxy bandwidth by ~60-70%
- **Scan Modes:** 2/3/4-char, custom length (5-32), specific usernames, clean phonetic/pattern masks (`KVKV`, `KVCKV`, `L.LL`, custom), `.txt` wordlists, and live watchlist drop monitor
- **Rarity Scoring:** Automatically grades and sorts hits `[S / A / B / C]` by length, letter purity, pronounceability, and symmetry
- **Crash-Safe + Budget Guard:** Streams hits and checked-history to disk mid-scan, estimates live MB & cost, and enforces an optional hard MB stop cap
- **Discord Webhooks & Vault:** Sends ranked batch embeds (auto-attaching `.txt` on large batches), optional instant hit pings, and built-in `wl-copy` support

## Quick Start
```bash
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python checker.py
```

Open **Settings (`s`)** inside the app to configure your own Discord webhook URL, proxy gateway or `proxies.txt`, worker speed, burst size, and MB cap. Private files (`config.json`, `proxies.txt`, `results/`, `history/`) stay local and are ignored by git.

## Headless CLI Examples
```bash
python checker.py --check name1,name2
python checker.py --pattern KVKV --count 500 --workers 20 --burst 3 --max-mb 10
python checker.py --length 4 --charset 123 --count 1000
python checker.py --wordlist wordlists/words.txt --count 500
python checker.py --watch target1,target2 --interval 60
```

## Disclaimer
Uses an undocumented unauthenticated endpoint for personal/educational availability checks. Respect rate limits. Discord may still reserve certain handles on rename even when reported available.
