"""Configuration, proxy parsing, stats cache, clipboard, and exports."""

import csv
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

VERSION = "0.8.0-beta"

BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = BASE_DIR / "config.json"
PROXIES_FILE = BASE_DIR / "proxies.txt"
RESULTS_DIR = BASE_DIR / "results"
HISTORY_DIR = BASE_DIR / "history"
WORDLISTS_DIR = BASE_DIR / "wordlists"
ENGLISH_ALL_FILE = WORDLISTS_DIR / "english_all.txt"

WEBHOOK_HOSTS = {
    "discord.com",
    "discordapp.com",
    "canary.discord.com",
    "ptb.discord.com",
}

DEFAULT_CONFIG: Dict[str, Any] = {
    "webhook_url": "",
    "proxy_mode": "none",  # none | gateway | list
    "gateway_url": "",
    "concurrency_gateway": 35,
    "concurrency_list": 5,
    "burst_per_ip": 1,
    "gateway_timeout": 8.0,
    "list_ip_delay": 1.6,
    "direct_delay": 1.8,
    "double_verify": True,
    "instant_hit_webhook": False,
    "hits_webhook_url": "",
    "price_per_gb": 1.0,
    "max_mb_per_batch": 25.0,
    "ui_preference": "ask",  # ask | tui | gui
}

_STATS_CACHE: Dict[str, Any] = {"dirty": True, "files": 0, "hits": 0, "checked": 0}


def invalidate_stats_cache() -> None:
    _STATS_CACHE["dirty"] = True


def get_cached_stats() -> Tuple[int, int, int]:
    if _STATS_CACHE["dirty"]:
        from core.cache import get_cache_counts
        files = sorted(RESULTS_DIR.glob("*.txt"))
        total_hits = 0
        for f in files:
            for line in f.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = line.strip()
                if s and not s.startswith("#"):
                    total_hits += 1
        counts = get_cache_counts()
        _STATS_CACHE["files"] = len(files)
        _STATS_CACHE["hits"] = total_hits
        _STATS_CACHE["checked"] = counts["total"]
        _STATS_CACHE["dirty"] = False
    return _STATS_CACHE["files"], _STATS_CACHE["hits"], _STATS_CACHE["checked"]


def ensure_dirs() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    WORDLISTS_DIR.mkdir(parents=True, exist_ok=True)
    if not PROXIES_FILE.exists():
        PROXIES_FILE.write_text(
            "# One proxy per line for Proxy List mode\n"
            "# Formats: http://user:pass@ip:port | socks5://user:pass@ip:port | ip:port:user:pass | ip:port\n",
            encoding="utf-8",
        )
        try:
            os.chmod(PROXIES_FILE, 0o600)
        except OSError:
            pass


def load_config() -> Dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_FILE.exists():
        try:
            saved = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                cfg.update(saved)
        except Exception:
            pass
    return cfg


def save_config(cfg: Dict[str, Any]) -> None:
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    try:
        os.chmod(CONFIG_FILE, 0o600)
    except OSError:
        pass


def mask_url(url: str) -> str:
    if not url:
        return "not set"
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if host in WEBHOOK_HOSTS:
            parts = parsed.path.strip("/").split("/")
            if len(parts) >= 4:
                return f"webhook/{parts[2][:8]}.../***"
            return "webhook/***"
        if parsed.username or parsed.password:
            port = f":{parsed.port}" if parsed.port else ""
            return f"{parsed.scheme}://{parsed.hostname}{port}"
        return url
    except Exception:
        return "***"


def is_valid_webhook_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        return (
            parsed.scheme == "https"
            and host in WEBHOOK_HOSTS
            and parsed.path.startswith("/api/webhooks/")
            and len(parsed.path.strip("/").split("/")) >= 4
        )
    except Exception:
        return False


def normalize_proxy_line(line: str) -> Optional[str]:
    s = line.strip()
    if not s or s.startswith("#"):
        return None
    if s.startswith("socks5://"):
        return "socks5h://" + s[len("socks5://"):]
    if "://" in s:
        return s
    if "@" in s:
        return f"http://{s}"
    parts = s.split(":")
    if len(parts) == 2:
        return f"http://{parts[0]}:{parts[1]}"
    if len(parts) == 4:
        host, port, user, pwd = parts
        u_enc = quote(user, safe="")
        p_enc = quote(pwd, safe="")
        return f"http://{u_enc}:{p_enc}@{host}:{port}"
    return None


def load_proxy_list() -> List[str]:
    if not PROXIES_FILE.exists():
        return []
    proxies: List[str] = []
    for raw in PROXIES_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
        norm = normalize_proxy_line(raw)
        if norm:
            proxies.append(norm)
    return proxies


def save_proxy_list(urls: List[str]) -> None:
    header = (
        "# One proxy per line for Proxy List mode\n"
        "# Formats: http://user:pass@ip:port | socks5://user:pass@ip:port | ip:port:user:pass | ip:port\n"
    )
    body = "\n".join(urls) + ("\n" if urls else "")
    PROXIES_FILE.write_text(header + body, encoding="utf-8")
    try:
        os.chmod(PROXIES_FILE, 0o600)
    except OSError:
        pass


def copy_to_clipboard(text: str) -> Tuple[bool, str]:
    candidates = [
        (["wl-copy"], "wl-copy"),
        (["pbcopy"], "pbcopy"),
        (["xclip", "-selection", "clipboard"], "xclip"),
        (["xsel", "--clipboard", "--input"], "xsel"),
        (["clip"], "clip"),
    ]
    for cmd, bin_name in candidates:
        exe = shutil.which(bin_name)
        if not exe:
            continue
        try:
            subprocess.run([exe] + cmd[1:], input=text.encode("utf-8"), check=True)
            return True, f"copied to clipboard ({bin_name})"
        except Exception as exc:
            return False, str(exc)
    return False, "no clipboard tool found (install wl-copy, xclip, or pbcopy)"


def read_hits_file(path: Path) -> List[str]:
    if not path.is_file():
        return []
    seen = set()
    hits: List[str] = []
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and s not in seen:
            seen.add(s)
            hits.append(s)
    return hits


def export_hits_csv(path: Path, scored_rows: List[Tuple[str, str, int]]) -> Path:
    out = path.with_suffix(".csv")
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["username", "tier", "score", "length"])
        for u, tier, pts in scored_rows:
            w.writerow([u, tier, pts, len(u)])
    return out


def export_hits_json(path: Path, scored_rows: List[Tuple[str, str, int]]) -> Path:
    out = path.with_suffix(".json")
    data = [
        {"username": u, "tier": tier, "score": pts, "length": len(u)}
        for u, tier, pts in scored_rows
    ]
    out.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return out


def get_all_saved_hits() -> List[str]:
    from core.cache import get_invalid_set, get_taken_set
    blocked = get_taken_set() | get_invalid_set()
    seen = set()
    hits: List[str] = []
    if not RESULTS_DIR.is_dir():
        return hits
    for rf in sorted(RESULTS_DIR.glob("*.txt")):
        if rf.name.startswith("_"):
            continue
        for u in read_hits_file(rf):
            ul = u.lower()
            if ul not in seen and ul not in blocked:
                seen.add(ul)
                hits.append(ul)
    return hits
