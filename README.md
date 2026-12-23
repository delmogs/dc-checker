# dc-checker

> **Beta (`v0.4.0-beta`):** This project is in early beta. Expect bugs, rough edges, and breaking changes. It was built with AI assistance and uses an undocumented Discord endpoint that Discord can throttle or change without notice.

Terminal Discord username availability checker using the unauthenticated registration endpoint (no Discord account token required). Bring your own proxies and optional Discord webhook.

## Features
- **Engine:** `curl_cffi` (Chrome TLS/HTTP2 impersonation) + `uvloop` on Linux/macOS, with automatic fallback to `httpx` and standard `asyncio`.
- **Bandwidth-Saving Rotation:** Reuses each rotating proxy tunnel for a configurable HTTP/2 micro-burst (`1-10` checks, auto-tuned down on `429`) before rotating IPs.
- **Scan Modes:** 2/3/4-character, custom length (`5-32`), specific usernames, phonetic/pattern masks (`KVKV`, `KVCKV`, `L.LL`, custom), `.txt` wordlists, and a watchlist drop monitor.
- **Rarity Ranking:** Scores and sorts available hits `[S / A / B / C]` by length, letter purity, pronounceability, and symmetry.
- **Crash-Safe Storage & Budget Guard:** Streams hits (`results/<profile>.txt`) and checked history (`history/<profile>.checked`) to disk mid-scan, tracks estimated MB/cost, and supports a hard MB stop cap.
- **Webhooks & Proxy Tools:** Posts ranked batch embeds (auto-attaching `.txt` on large batches), optional instant hit pings, and a bulk proxy validator with dead-proxy pruning.

## Quick Start
Requires Python 3.10+.

```bash
git clone [https://github.com/delmogs/dc-checker.git](https://github.com/delmogs/dc-checker.git)
cd dc-checker
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python checker.py
```

Open **Settings (`s`)** inside the app to add your own Discord webhook URL, rotating proxy gateway, or static proxies (`proxies.txt`, one per line in `http://user:pass@ip:port`, `socks5://user:pass@ip:port`, or `ip:port:user:pass` format). Local config, proxies, results, and history are git-ignored.

## CLI Usage
```bash
python checker.py --check name1,name2
python checker.py --pattern KVKV --count 500 --workers 20 --burst 3 --max-mb 10
python checker.py --length 4 --charset 123 --count 1000
python checker.py --wordlist wordlists/words.txt --count 500
python checker.py --watch target1,target2 --interval 60
```

## Notes & Disclaimer
- Direct mode (no proxy) is only for quick tests; Discord rate-limits single IPs aggressively.
- Discord enforces undisclosed reserved-word rules, so a handle reported as available can still be rejected on the actual rename screen.
- For personal/educational availability checks only. Respect rate limits.
