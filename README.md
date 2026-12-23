# dc-checker

Minimal terminal Discord username checker using Discord's unauthenticated registration check endpoint (no Discord account token required).

## Features
- 2/3/4-char, custom length (5-32), specific usernames, pronounceable/pattern masks (`CVCV`, `CVCCV`, `L.LL`), and `.txt` wordlist scanning
- Watchlist drop monitor with instant Discord webhook alerts
- Per-profile `.txt` hit files (appends new unique hits with settings header) + checked-history auto-resume
- Rotating residential gateway & static `proxies.txt` support with bulk proxy validator and adaptive rate-limit throttling
- Optional double-verification on hits and Discord webhook batch summaries

## Quick Start
```bash
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python checker.py
```

Open **Settings (`s`)** inside the app to add your own Discord webhook URL and proxy credentials. Config, proxies, and results stay local and are ignored by git.

## Disclaimer
Uses an undocumented unauthenticated endpoint for educational/personal availability checks. Do not abuse rate limits. Discord may still reserve certain usernames on rename even when reported available.
