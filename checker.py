#!/usr/bin/env python3
"""
dc-checker v4 - High-throughput Discord username checker.
Engine: curl_cffi (Chrome TLS/HTTP2 impersonation) + uvloop + HTTP/2 micro-burst rotation.
Uses Discord unauthenticated endpoint only (no Discord account token required).
"""

import argparse
import asyncio
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Set, Tuple
from urllib.parse import quote, urlparse

import httpx
from rich import box
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

try:
    from curl_cffi.requests import AsyncSession as CurlAsyncSession
    HAS_CURL_CFFI = True
except Exception:
    CurlAsyncSession = None
    HAS_CURL_CFFI = False

try:
    import uvloop
    HAS_UVLOOP = True
except Exception:
    uvloop = None
    HAS_UVLOOP = False

BASE_DIR = Path(__file__).resolve().parent
CONFIG_FILE = BASE_DIR / "config.json"
PROXIES_FILE = BASE_DIR / "proxies.txt"
RESULTS_DIR = BASE_DIR / "results"
HISTORY_DIR = BASE_DIR / "history"
WORDLISTS_DIR = BASE_DIR / "wordlists"

DISCORD_ENDPOINT = "https://discord.com/api/v9/unique-username/username-attempt-unauthed"
FALLBACK_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)

# Estimated TLS 1.3 + HTTP CONNECT handshake overhead per brand-new proxy tunnel (bytes)
TLS_HANDSHAKE_EST_BYTES = 5600

# Tokyo Night palette
C_ACCENT = "#7AA2F7"
C_OK = "#9ECE6A"
C_WARN = "#E0AF68"
C_ERR = "#F7768E"
C_MUTED = "#565F89"
C_TEXT = "#C0CAF5"
C_BORDER = "#3B4252"
C_GOLD = "#F5C2E7"

VALID_RE = re.compile(r"^[a-z0-9_.]+$")
RESERVED_EXACT = {"everyone", "here"}
WEBHOOK_HOSTS = {"discord.com", "discordapp.com", "canary.discord.com", "ptb.discord.com"}
VOWELS = set("aeiou")
CLEAN_CONSONANTS = "bcdfghklmnprstvz"

CHARSET_OPTIONS = {
    "1": ("letters", "Letters (a-z)", "abcdefghijklmnopqrstuvwxyz", "26"),
    "2": ("numbers", "Numbers (0-9)", "0123456789", "10"),
    "3": ("underscore", "Underscore (_)", "_", "1"),
    "4": ("dot", "Period (.)", ".", "1"),
}

PATTERN_TOKENS = {
    "K": CLEAN_CONSONANTS,
    "C": "bcdfghjklmnpqrstvwxyz",
    "V": "aeiou",
    "L": "abcdefghijklmnopqrstuvwxyz",
    "D": "0123456789",
    "W": "abcdefghijklmnopqrstuvwxyz0123456789",
    "A": "abcdefghijklmnopqrstuvwxyz0123456789_.",
}

PATTERN_PRESETS = {
    "1": ("KVKV", "4-char clean pronounceable (kavo, nori, melo)"),
    "2": ("KVCKV", "5-char clean brandable (kalvo, mertu, zento)"),
    "3": ("KVK_", "4-char clean + underscore (kav_, nor_)"),
    "4": ("L.LL", "4-char dot split (k.va, m.lo)"),
    "5": ("LL_D", "4-char letters + _ + digit (ka_7, nx_4)"),
    "6": ("CVCV", "4-char full consonant-vowel (11,025 pool)"),
}

DEFAULT_CONFIG = {
    "webhook_url": "",
    "proxy_mode": "none",  # none | gateway | list
    "gateway_url": "",
    "concurrency_gateway": 15,
    "concurrency_list": 5,
    "burst_per_ip": 3,
    "list_ip_delay": 1.6,
    "direct_delay": 1.8,
    "double_verify": True,
    "instant_hit_webhook": False,
    "price_per_gb": 1.0,
    "max_mb_per_batch": 0.0,
}

console = Console()
_STATS_CACHE: Dict[str, Any] = {"dirty": True, "files": 0, "hits": 0, "checked": 0}


def run_coro(coro: Any) -> Any:
    if HAS_UVLOOP and uvloop is not None:
        return uvloop.run(coro)
    return asyncio.run(coro)


def ui_width() -> int:
    return max(68, min(console.width, 86))


def pause() -> None:
    console.input(f"\n[{C_MUTED}]press enter...[/{C_MUTED}]")


def invalidate_stats_cache() -> None:
    _STATS_CACHE["dirty"] = True


def get_cached_stats() -> Tuple[int, int, int]:
    if _STATS_CACHE["dirty"]:
        files = sorted(RESULTS_DIR.glob("*.txt"))
        total_hits = 0
        for f in files:
            for line in f.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = line.strip()
                if s and not s.startswith("#"):
                    total_hits += 1
        total_checked = 0
        for f in HISTORY_DIR.glob("*.checked"):
            with f.open("rb") as fh:
                total_checked += fh.read().count(b"\n")
        _STATS_CACHE["files"] = len(files)
        _STATS_CACHE["hits"] = total_hits
        _STATS_CACHE["checked"] = total_checked
        _STATS_CACHE["dirty"] = False
    return _STATS_CACHE["files"], _STATS_CACHE["hits"], _STATS_CACHE["checked"]


def ensure_dirs() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    WORDLISTS_DIR.mkdir(parents=True, exist_ok=True)
    if not PROXIES_FILE.exists():
        PROXIES_FILE.write_text(
            "# One proxy per line for Proxy List mode (e.g. Webshare free 10)\n"
            "# Formats: http://user:pass@ip:port | socks5h://user:pass@ip:port | ip:port:user:pass | ip:port\n",
            encoding="utf-8",
        )
        os.chmod(PROXIES_FILE, 0o600)


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_FILE.exists():
        try:
            saved = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                cfg.update(saved)
        except Exception:
            pass
    return cfg


def save_config(cfg: dict) -> None:
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    os.chmod(CONFIG_FILE, 0o600)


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
        "# Formats: http://user:pass@ip:port | socks5h://user:pass@ip:port | ip:port:user:pass | ip:port\n"
    )
    body = "\n".join(urls) + ("\n" if urls else "")
    PROXIES_FILE.write_text(header + body, encoding="utf-8")
    os.chmod(PROXIES_FILE, 0o600)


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


def score_username(u: str) -> Tuple[str, int]:
    """Score aesthetic/rarity value of a username -> (tier, points)."""
    pts = 0
    n = len(u)
    if n == 2:
        pts += 100
    elif n == 3:
        pts += 82
    elif n == 4:
        pts += 60
    elif n == 5:
        pts += 42
    elif n <= 7:
        pts += 24
    else:
        pts += 10

    is_alpha = u.isalpha()
    has_digit = any(c.isdigit() for c in u)
    has_sym = ("_" in u) or ("." in u)

    if is_alpha:
        pts += 22
    elif not has_sym:
        pts += 10

    if not has_digit:
        pts += 6
    if not has_sym:
        pts += 6

    # Palindrome or clean repeating pattern (abba, koko, x_x)
    if n >= 3 and u == u[::-1]:
        pts += 14
    elif n == 4 and u[:2] == u[2:]:
        pts += 12

    # Pronounceable rhythm check on pure letters
    if is_alpha and n <= 7:
        v_count = sum(1 for c in u if c in VOWELS)
        if 1 <= v_count <= max(1, n - 1):
            alternations = sum(
                1 for i in range(n - 1) if (u[i] in VOWELS) != (u[i + 1] in VOWELS)
            )
            if alternations >= n - 2:
                pts += 14
        if all(c in (CLEAN_CONSONANTS + "aeiou") for c in u):
            pts += 6

    if pts >= 92:
        return "S", pts
    if pts >= 74:
        return "A", pts
    if pts >= 52:
        return "B", pts
    return "C", pts


def sort_by_rarity(usernames: List[str]) -> List[str]:
    return sorted(usernames, key=lambda u: (-score_username(u)[1], len(u), u))


def validate_username(raw: str) -> Tuple[bool, str, str]:
    u = raw.strip().lstrip("@").lower()
    if len(u) < 2 or len(u) > 32:
        return False, u, "must be 2-32 chars"
    if not VALID_RE.match(u):
        return False, u, "only a-z, 0-9, _ and . allowed"
    if ".." in u:
        return False, u, "consecutive periods (..) not allowed"
    if "discord" in u:
        return False, u, "cannot contain discord"
    if u in RESERVED_EXACT:
        return False, u, f"{u} is reserved"
    return True, u, ""


def max_valid_combinations(length: int, charset: str) -> int:
    if length < 2 or not charset:
        return 0
    has_dot = "." in charset
    non_dot = len(charset) - (1 if has_dot else 0)
    if not has_dot:
        total = len(charset) ** length
    else:
        end_non_dot = non_dot
        end_dot = 1
        for _ in range(length - 1):
            end_non_dot, end_dot = (end_non_dot + end_dot) * non_dot, end_non_dot
        total = end_non_dot + end_dot
    if length == 4 and set("here").issubset(charset):
        total = max(0, total - 1)
    if length == 8 and set("everyone").issubset(charset):
        total = max(0, total - 1)
    return total


def parse_pattern(mask: str) -> Tuple[bool, List[str], str]:
    s = mask.strip()
    if len(s) < 2 or len(s) > 32:
        return False, [], "pattern must be 2-32 characters"
    if ".." in s:
        return False, [], "pattern cannot contain literal .."
    if "discord" in s.lower():
        return False, [], "pattern cannot contain discord"
    slots: List[str] = []
    for ch in s:
        if ch in PATTERN_TOKENS:
            slots.append(PATTERN_TOKENS[ch])
        elif VALID_RE.match(ch):
            slots.append(ch)
        else:
            return False, [], f"invalid token or character: {ch}"
    return True, slots, ""


def count_pattern_combinations(slots: List[str]) -> int:
    if not slots:
        return 0
    end_dot = 1 if "." in slots[0] else 0
    end_non = len(slots[0]) - end_dot
    for pool in slots[1:]:
        has_dot = "." in pool
        non_cnt = len(pool) - (1 if has_dot else 0)
        new_non = (end_non + end_dot) * non_cnt
        new_dot = end_non if has_dot else 0
        end_non, end_dot = new_non, new_dot
    return end_non + end_dot


def enumerate_pattern_strings(slots: List[str]) -> List[str]:
    results: List[str] = []

    def backtrack(idx: int, prefix: List[str]) -> None:
        if idx == len(slots):
            cand = "".join(prefix)
            ok, clean, _ = validate_username(cand)
            if ok:
                results.append(clean)
            return
        pool = slots[idx]
        prev_dot = bool(prefix and prefix[-1] == ".")
        for ch in pool:
            if prev_dot and ch == ".":
                continue
            prefix.append(ch)
            backtrack(idx + 1, prefix)
            prefix.pop()

    backtrack(0, [])
    return results


def generate_pattern_candidates(
    slots: List[str], count: int, already_checked: Set[str]
) -> Tuple[List[str], int, int]:
    total_possible = count_pattern_combinations(slots)
    if total_possible <= 0:
        return [], 0, 0

    if total_possible <= 120000:
        all_valid = enumerate_pattern_strings(slots)
        remaining = [u for u in all_valid if u not in already_checked]
        random.shuffle(remaining)
        return remaining[:count], total_possible, len(remaining)

    chosen: Set[str] = set()
    ordered: List[str] = []
    max_attempts = max(count * 35, 60000)
    attempts = 0
    while len(ordered) < count and attempts < max_attempts:
        attempts += 1
        buf: List[str] = []
        failed = False
        for pool in slots:
            if buf and buf[-1] == ".":
                opts = [c for c in pool if c != "."]
                if not opts:
                    failed = True
                    break
                buf.append(random.choice(opts))
            else:
                buf.append(random.choice(pool))
        if failed:
            continue
        cand = "".join(buf)
        if cand in chosen or cand in already_checked:
            continue
        ok, clean, _ = validate_username(cand)
        if ok:
            chosen.add(clean)
            ordered.append(clean)
    return ordered, total_possible, max(0, total_possible - len(already_checked))


def load_checked_history(profile_key: str) -> Set[str]:
    path = HISTORY_DIR / f"{profile_key}.checked"
    if not path.exists():
        return set()
    return {
        line.strip().lower()
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines()
        if line.strip()
    }


def append_checked_history(profile_key: str, usernames: List[str]) -> None:
    if not usernames:
        return
    path = HISTORY_DIR / f"{profile_key}.checked"
    with path.open("a", encoding="utf-8") as fh:
        fh.write("\n".join(usernames) + "\n")
    invalidate_stats_cache()


def enumerate_valid_strings(length: int, charset: str) -> List[str]:
    chars = list(charset)
    non_dot = [c for c in chars if c != "."]
    results: List[str] = []

    def backtrack(prefix: List[str]) -> None:
        if len(prefix) == length:
            candidate = "".join(prefix)
            ok, clean, _ = validate_username(candidate)
            if ok:
                results.append(clean)
            return
        pool = non_dot if (prefix and prefix[-1] == ".") else chars
        for ch in pool:
            prefix.append(ch)
            backtrack(prefix)
            prefix.pop()

    backtrack([])
    return results


def generate_candidates(
    length: int, charset: str, count: int, already_checked: Set[str]
) -> Tuple[List[str], int, int]:
    total_possible = max_valid_combinations(length, charset)
    if total_possible <= 0:
        return [], 0, 0

    if total_possible <= 120000:
        all_valid = enumerate_valid_strings(length, charset)
        remaining = [u for u in all_valid if u not in already_checked]
        random.shuffle(remaining)
        return remaining[:count], total_possible, len(remaining)

    chars = list(charset)
    non_dot = [c for c in chars if c != "."]
    chosen: Set[str] = set()
    ordered: List[str] = []
    max_attempts = max(count * 35, 60000)
    attempts = 0

    while len(ordered) < count and attempts < max_attempts:
        attempts += 1
        buf: List[str] = []
        for _ in range(length):
            pool = non_dot if (buf and buf[-1] == ".") else chars
            buf.append(random.choice(pool))
        candidate = "".join(buf)
        if candidate in chosen or candidate in already_checked:
            continue
        ok, clean, _ = validate_username(candidate)
        if ok:
            chosen.add(clean)
            ordered.append(clean)

    remaining_est = max(0, total_possible - len(already_checked))
    return ordered, total_possible, remaining_est


@dataclass
class ProxyState:
    url: str
    cooldown_until: float = 0.0
    next_slot: float = 0.0
    fails: int = 0


class StaticProxyPool:
    def __init__(self, urls: List[str], ip_delay: float) -> None:
        self.states = [ProxyState(url=u) for u in urls]
        self.ip_delay = ip_delay
        self.cursor = 0
        self.lock = asyncio.Lock()

    async def acquire(self) -> Tuple[Optional[ProxyState], float]:
        async with self.lock:
            now = time.monotonic()
            n = len(self.states)
            earliest = float("inf")
            for offset in range(n):
                idx = (self.cursor + offset) % n
                st = self.states[idx]
                ready_at = max(st.cooldown_until, st.next_slot)
                if ready_at <= now:
                    self.cursor = (idx + 1) % n
                    st.next_slot = now + self.ip_delay
                    return st, 0.0
                if ready_at < earliest:
                    earliest = ready_at
            return None, max(0.1, earliest - now)

    async def mark_rate_limited(self, st: ProxyState, retry_after: float) -> None:
        async with self.lock:
            wait = max(2.0, min(retry_after + 1.0, 600.0))
            st.cooldown_until = time.monotonic() + wait

    async def mark_failed(self, st: ProxyState) -> None:
        async with self.lock:
            st.fails += 1
            st.cooldown_until = time.monotonic() + min(5.0 * st.fails, 60.0)


class AdaptiveController:
    """Tracks latency, 429 ratio, transient retries, bandwidth, and smooth burst tuning."""

    def __init__(self, initial_burst: int) -> None:
        self.initial_burst: int = max(1, min(initial_burst, 15))
        self.burst_limit: int = self.initial_burst
        self.outcomes: Deque[bool] = deque(maxlen=30)
        self.reused_outcomes: Deque[bool] = deque(maxlen=16)
        self.latencies_ms: Deque[int] = deque(maxlen=40)
        self.retries: Dict[str, int] = {}
        self.extra_delay: float = 0.0
        self.est_bytes: int = 0
        self.tunnels_opened: int = 0

    def add_tunnel(self) -> None:
        self.tunnels_opened += 1
        self.est_bytes += TLS_HANDSHAKE_EST_BYTES

    def add_transfer(self, req_bytes: int, resp_bytes: int) -> None:
        self.est_bytes += req_bytes + resp_bytes

    def add_retry(self, kind: str) -> None:
        self.retries[kind] = self.retries.get(kind, 0) + 1

    def total_retries(self) -> int:
        return sum(self.retries.values())

    def retries_summary(self) -> str:
        total = self.total_retries()
        if total == 0:
            return "0"
        parts = [f"{v}x {k}" for k, v in sorted(self.retries.items(), key=lambda kv: -kv[1])]
        return f"{total} (" + ", ".join(parts) + ")"

    def record(self, was_rate_limited: bool, latency_ms: int, burst_index: int = 1) -> None:
        self.outcomes.append(was_rate_limited)
        if latency_ms > 0:
            self.latencies_ms.append(latency_ms)
        if burst_index > 1 and self.burst_limit > 1:
            self.reused_outcomes.append(was_rate_limited)
            rl_reused = sum(1 for x in self.reused_outcomes if x)
            if rl_reused >= 3 and (rl_reused / len(self.reused_outcomes)) >= 0.30:
                self.burst_limit = max(1, self.burst_limit - 1)
                self.reused_outcomes.clear()
        if len(self.outcomes) >= 8:
            rl_ratio = sum(1 for x in self.outcomes if x) / len(self.outcomes)
            if rl_ratio > 0.25:
                self.extra_delay = min(1.5, self.extra_delay + 0.15)
            elif rl_ratio < 0.05 and self.extra_delay > 0.0:
                self.extra_delay = max(0.0, self.extra_delay - 0.05)

    def avg_ms(self) -> int:
        if not self.latencies_ms:
            return 0
        return int(sum(self.latencies_ms) / len(self.latencies_ms))

    def mb_used(self) -> float:
        return self.est_bytes / (1024.0 * 1024.0)


@dataclass
class BatchMeta:
    mode_label: str
    charset_label: str
    profile_key: str
    requested_count: int
    proxy_mode: str
    is_specific: bool


@dataclass
class BatchResult:
    available: List[str]
    taken: List[str]
    invalid: List[Tuple[str, str]]
    rate_limited: List[str]
    errors: List[Tuple[str, str]]
    checked_ok: List[str]
    stopped_early: bool
    stop_reason: str
    elapsed_sec: float
    avg_ms: int
    mb_used: float
    tunnels_opened: int
    est_cost_usd: float
    retries_total: int = 0
    retries_note: str = ""


class StreamingResultsWriter:
    """Crash-safe incremental writer for per-profile results .txt and .checked history."""

    def __init__(self, meta: BatchMeta) -> None:
        self.meta = meta
        self.filepath = RESULTS_DIR / f"{meta.profile_key}.txt"
        self.existing: Set[str] = set()
        self.new_saved: int = 0
        self.batch_header_written: bool = False
        self._pending_hits: List[str] = []
        self._pending_hist: List[str] = []
        self._last_flush: float = time.monotonic()
        self._init_file()

    def _init_file(self) -> None:
        now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
        if not self.filepath.exists():
            header = (
                "# dc-checker results\n"
                f"# mode    : {self.meta.mode_label}\n"
                f"# charset : {self.meta.charset_label}\n"
                f"# profile : {self.meta.profile_key}\n"
                f"# created : {now_str}\n"
                "# ------------------------------------------------------------\n"
            )
            self.filepath.write_text(header, encoding="utf-8")
            invalidate_stats_cache()
        else:
            for line in self.filepath.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = line.strip()
                if s and not s.startswith("#"):
                    self.existing.add(s.lower())

    def queue_hit(self, username: str) -> None:
        if username not in self.existing:
            self.existing.add(username)
            self._pending_hits.append(username)
            self.new_saved += 1

    def queue_checked(self, username: str) -> None:
        if not self.meta.is_specific:
            self._pending_hist.append(username)

    def maybe_flush(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and len(self._pending_hist) < 25 and not self._pending_hits and (now - self._last_flush) < 2.0:
            return
        if self._pending_hits:
            now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
            with self.filepath.open("a", encoding="utf-8") as fh:
                if not self.batch_header_written:
                    fh.write(f"\n# batch {now_str}\n")
                    self.batch_header_written = True
                for u in self._pending_hits:
                    fh.write(u + "\n")
            self._pending_hits.clear()
            invalidate_stats_cache()
        if self._pending_hist:
            append_checked_history(self.meta.profile_key, self._pending_hist)
            self._pending_hist.clear()
        self._last_flush = now

    @property
    def total_saved(self) -> int:
        return len(self.existing)


def build_discord_headers(is_curl: bool, close_conn: bool) -> Dict[str, str]:
    headers = {
        "Content-Type": "application/json",
        "Origin": "https://discord.com",
        "Referer": "https://discord.com/register",
    }
    if not is_curl:
        headers["Accept"] = "*/*"
        headers["Accept-Language"] = "en-US,en;q=0.9"
        headers["User-Agent"] = FALLBACK_UA
        if close_conn:
            headers["Connection"] = "close"
    return headers


def make_client(proxy_url: Optional[str], max_clients: int = 4, timeout_sec: float = 15.0) -> Tuple[Any, bool]:
    if HAS_CURL_CFFI and CurlAsyncSession is not None:
        kwargs: Dict[str, Any] = {
            "impersonate": "chrome",
            "max_clients": max_clients,
            "timeout": timeout_sec,
        }
        if proxy_url:
            if proxy_url.startswith("socks5://"):
                proxy_url = "socks5h://" + proxy_url[len("socks5://"):]
            kwargs["proxy"] = proxy_url
        return CurlAsyncSession(**kwargs), True
    if proxy_url and proxy_url.startswith("socks5h://"):
        proxy_url = "socks5://" + proxy_url[len("socks5h://"):]
    client = httpx.AsyncClient(
        proxy=proxy_url,
        http2=(proxy_url is None),
        timeout=httpx.Timeout(timeout_sec, connect=min(timeout_sec, 6.0)),
        limits=httpx.Limits(max_connections=max_clients + 2, max_keepalive_connections=max_clients),
    )
    return client, False


async def close_client(client: Any, is_curl: bool) -> None:
    if client is None:
        return
    try:
        if is_curl:
            await client.close()
        else:
            await client.aclose()
    except Exception:
        pass


def is_captcha_response(resp: Any) -> bool:
    try:
        data = resp.json()
        if isinstance(data, dict):
            return any(k in data for k in ("captcha_key", "captcha_sitekey", "captcha_service"))
    except Exception:
        pass
    return False


def parse_discord_400(resp: Any) -> str:
    try:
        data = resp.json()
        errs = data.get("errors", {}).get("username", {}).get("_errors", [])
        if errs and isinstance(errs, list):
            msg = errs[0].get("message") or errs[0].get("code")
            if msg:
                return str(msg)
        if "message" in data:
            return str(data["message"])
    except Exception:
        pass
    return "rejected (400)"


def parse_retry_after(resp: Any) -> float:
    try:
        data = resp.json()
        if "retry_after" in data:
            return float(data["retry_after"])
    except Exception:
        pass
    try:
        hdr = resp.headers.get("retry-after")
        if hdr:
            return float(hdr)
    except Exception:
        pass
    return 5.0


def build_webhook_payload(
    meta: BatchMeta,
    res: BatchResult,
    filepath: Path,
    new_saved: int,
    total_saved: int,
) -> Tuple[dict, Optional[bytes]]:
    checked_total = len(res.checked_ok)
    sorted_hits = sort_by_rarity(res.available)
    avail_count = len(sorted_hits)
    taken_count = len(res.taken)
    invalid_count = len(res.invalid)
    skipped_total = len(res.rate_limited) + len(res.errors)
    rate_rps = checked_total / max(res.elapsed_sec, 0.05)
    hit_pct = (avail_count / checked_total * 100.0) if checked_total > 0 else 0.0

    if res.stopped_early:
        color = 0xE0AF68
        title = f"{avail_count} available (stopped early)"
    elif avail_count > 0:
        color = 0x57F287
        title = f"{avail_count} available"
    else:
        color = 0x4E5058
        title = "0 available"

    attach_bytes: Optional[bytes] = None
    if not sorted_hits:
        description = "No available usernames in this batch."
    else:
        formatted_lines = [f"[{score_username(u)[0]}] {u}" for u in sorted_hits]
        full_block = "\n".join(formatted_lines)
        raw_attach = "\n".join(sorted_hits) + "\n"
        if len(full_block) <= 3200:
            description = f"```text\n{full_block}\n```"
        else:
            preview_lines: List[str] = []
            char_sum = 0
            for line in formatted_lines:
                if char_sum + len(line) + 1 > 2600:
                    break
                preview_lines.append(line)
                char_sum += len(line) + 1
            preview_block = "\n".join(preview_lines)
            description = (
                f"```text\n{preview_block}\n```\n"
                f"Showing top {len(preview_lines)} of {avail_count} (sorted by rarity). Full batch attached."
            )
            attach_bytes = raw_attach.encode("utf-8")

    cfg_lines = [
        f"Mode: `{meta.mode_label}`",
        f"Charset: `{meta.charset_label}`",
        f"Batch: `{meta.requested_count:,}`",
        f"Proxy: `{meta.proxy_mode}`",
    ]
    run_lines = [
        f"Checked: `{checked_total:,}` ({rate_rps:.1f}/s)",
        f"Available: `{avail_count:,}` ({hit_pct:.1f}%)",
        f"Taken: `{taken_count:,}`",
        f"Traffic: `~{res.mb_used:.2f} MB` (`${res.est_cost_usd:.4f}`)",
    ]
    if invalid_count > 0:
        run_lines.append(f"Invalid: `{invalid_count:,}`")
    if skipped_total > 0:
        run_lines.append(f"RL/Err: `{skipped_total:,}`")
    if res.retries_total > 0:
        run_lines.append(f"Retries: `{res.retries_note}`")

    fields = [
        {"name": "Settings", "value": "\n".join(cfg_lines), "inline": True},
        {"name": "Run", "value": "\n".join(run_lines), "inline": True},
        {
            "name": "Output File",
            "value": f"`results/{filepath.name}`  •  +{new_saved:,} new ({total_saved:,} total)",
            "inline": False,
        },
    ]
    if res.stopped_early and res.stop_reason:
        fields.append({"name": "Stop Reason", "value": res.stop_reason[:950], "inline": False})

    engine_tag = "curl_cffi" if HAS_CURL_CFFI else "httpx"
    payload = {
        "username": "dc-checker",
        "embeds": [
            {
                "author": {"name": f"dc-checker v4 • {meta.profile_key}"},
                "title": title,
                "description": description,
                "color": color,
                "fields": fields,
                "footer": {
                    "text": f"{res.elapsed_sec:.1f}s • avg {res.avg_ms}ms • {engine_tag} • {res.tunnels_opened} IPs"
                },
                "timestamp": datetime.now().astimezone().isoformat(),
            }
        ],
    }
    return payload, attach_bytes


async def send_webhook_payload(
    webhook_url: str,
    payload: dict,
    attach_name: Optional[str] = None,
    attach_bytes: Optional[bytes] = None,
) -> Tuple[bool, str]:
    if not webhook_url:
        return False, "no webhook configured"

    async with httpx.AsyncClient(timeout=20.0) as client:
        for _ in range(3):
            try:
                if attach_bytes is not None and attach_name:
                    resp = await client.post(
                        webhook_url,
                        data={"payload_json": json.dumps(payload)},
                        files={"files[0]": (attach_name, attach_bytes, "text/plain")},
                    )
                else:
                    resp = await client.post(webhook_url, json=payload)

                if resp.status_code in (200, 204):
                    return True, "sent"
                if resp.status_code == 429:
                    wait = 2.0
                    try:
                        wait = float(resp.json().get("retry_after", 2.0)) + 0.5
                    except Exception:
                        pass
                    await asyncio.sleep(min(wait, 15.0))
                    continue
                return False, f"HTTP {resp.status_code}: {resp.text[:160]}"
            except Exception as exc:
                return False, str(exc)

    return False, "webhook rate-limited"


async def send_webhook_report(
    webhook_url: str,
    meta: BatchMeta,
    res: BatchResult,
    filepath: Path,
    new_saved: int,
    total_saved: int,
) -> Tuple[bool, str]:
    payload, attach_bytes = build_webhook_payload(meta, res, filepath, new_saved, total_saved)
    return await send_webhook_payload(
        webhook_url,
        payload,
        attach_name=f"batch_{filepath.name}",
        attach_bytes=attach_bytes,
    )


async def send_instant_hit_webhook(webhook_url: str, username: str, source_label: str) -> None:
    if not webhook_url:
        return
    tier, _ = score_username(username)
    payload = {
        "username": "dc-checker",
        "embeds": [
            {
                "author": {"name": f"live hit • {source_label}"},
                "title": f"[{tier}] `{username}` is available",
                "color": 0x57F287,
                "timestamp": datetime.now().astimezone().isoformat(),
            }
        ],
    }
    await send_webhook_payload(webhook_url, payload)


async def send_webhook_test(webhook_url: str, cfg: dict) -> Tuple[bool, str]:
    mode_label = {
        "none": "direct (no proxy)",
        "gateway": "rotating gateway",
        "list": f"proxy list ({len(load_proxy_list())} loaded)",
    }.get(cfg.get("proxy_mode", "none"), "unknown")
    eng = "curl_cffi (chrome)" if HAS_CURL_CFFI else "httpx"

    payload = {
        "username": "dc-checker",
        "embeds": [
            {
                "author": {"name": "dc-checker v4 • test"},
                "title": "Webhook connected",
                "description": f"Proxy: `{mode_label}` • Engine: `{eng}`",
                "color": 0x5865F2,
                "timestamp": datetime.now().astimezone().isoformat(),
            }
        ],
    }
    return await send_webhook_payload(webhook_url, payload)


async def probe_single_proxy(proxy_url: Optional[str]) -> Tuple[str, int, str]:
    t0 = time.monotonic()
    client, is_curl = make_client(proxy_url, max_clients=2, timeout_sec=8.0)
    try:
        resp = await client.post(
            DISCORD_ENDPOINT,
            headers=build_discord_headers(is_curl, close_conn=True),
            json={"username": "discord"},
        )
        ms = int((time.monotonic() - t0) * 1000)
        eng = "chrome-tls" if is_curl else "httpx"
        if resp.status_code == 400 and is_captcha_response(resp):
            return "CAP", ms, f"CAPTCHA blocked ({eng})"
        if resp.status_code in (200, 400):
            return "OK", ms, f"HTTP {resp.status_code} ({eng})"
        if resp.status_code == 429:
            ra = parse_retry_after(resp)
            return "429", ms, f"retry {ra:.0f}s ({eng})"
        return "ERR", ms, f"HTTP {resp.status_code} ({eng})"
    except Exception as exc:
        ms = int((time.monotonic() - t0) * 1000)
        detail = str(exc).splitlines()[0][:60] if str(exc) else ""
        tag = type(exc).__name__
        return "DEAD", ms, f"{tag}: {detail}" if "407" in detail else tag
    finally:
        await close_client(client, is_curl)


async def probe_gateway_multi(proxy_url: str, attempts: int = 3) -> Tuple[str, int, str]:
    results = list(await asyncio.gather(*(probe_single_proxy(proxy_url) for _ in range(attempts))))
    ok_ms = [ms for st, ms, _ in results if st == "OK"]
    issues: Dict[str, int] = {}
    for st, _, note in results:
        if st != "OK":
            key = note.split("(")[0].strip() if st in ("CAP", "429", "ERR") else note
            issues[key] = issues.get(key, 0) + 1
    if ok_ms:
        avg_m = int(sum(ok_ms) / len(ok_ms))
        extra = ""
        if issues:
            extra = " • transient: " + ", ".join(f"{v}x {k}" for k, v in issues.items())
        return "OK", avg_m, f"{len(ok_ms)}/{attempts} IPs passed (chrome-tls){extra}"
    avg_m = int(sum(ms for _, ms, _ in results) / len(results))
    summary = ", ".join(f"{v}x {k}" for k, v in issues.items())
    has_429 = any(st == "429" for st, _, _ in results)
    return ("429" if has_429 else "DEAD"), avg_m, f"0/{attempts} passed ({summary})"


async def validate_all_proxies(urls: List[str]) -> List[Tuple[str, str, int, str]]:
    sem = asyncio.Semaphore(12)

    async def check(u: str) -> Tuple[str, str, int, str]:
        async with sem:
            st, ms, note = await probe_single_proxy(u)
            return u, st, ms, note

    return list(await asyncio.gather(*(check(u) for u in urls)))


async def verify_hit_fresh(username: str, proxy_mode: str, gateway_url: str, proxy_list: List[str]) -> bool:
    """Double-verify an available hit on a brand-new tunnel/IP (up to 2 attempts)."""
    for _ in range(2):
        p_url: Optional[str] = None
        if proxy_mode == "gateway":
            p_url = gateway_url
        elif proxy_mode == "list" and proxy_list:
            p_url = random.choice(proxy_list)
        client, is_curl = make_client(p_url, max_clients=1, timeout_sec=8.0)
        try:
            resp = await client.post(
                DISCORD_ENDPOINT,
                headers=build_discord_headers(is_curl, close_conn=True),
                json={"username": username},
            )
            if resp.status_code == 200:
                return resp.json().get("taken") is False
        except Exception:
            pass
        finally:
            await close_client(client, is_curl)
    return True


async def run_batch(
    candidates: List[str],
    meta: BatchMeta,
    cfg: dict,
    workers_override: Optional[int] = None,
    burst_override: Optional[int] = None,
    max_mb_override: Optional[float] = None,
) -> Tuple[BatchResult, StreamingResultsWriter]:
    proxy_mode = cfg.get("proxy_mode", "none")
    gateway_url = cfg.get("gateway_url", "").strip()
    proxy_list = load_proxy_list() if proxy_mode == "list" else []

    if proxy_mode == "gateway" and not gateway_url:
        proxy_mode = "none"
    elif proxy_mode == "list" and not proxy_list:
        proxy_mode = "none"

    burst_cfg = burst_override if burst_override is not None else int(cfg.get("burst_per_ip", 3))
    burst_cfg = max(1, min(burst_cfg, 15))
    max_mb = max_mb_override if max_mb_override is not None else float(cfg.get("max_mb_per_batch", 0.0))
    price_per_gb = float(cfg.get("price_per_gb", 1.0))

    meta.proxy_mode = {
        "none": "direct",
        "gateway": f"gateway (burst {burst_cfg})",
        "list": f"proxy list ({len(proxy_list)})",
    }[proxy_mode]

    available: List[str] = []
    taken: List[str] = []
    invalid: List[Tuple[str, str]] = []
    rate_limited: List[str] = []
    errors: List[Tuple[str, str]] = []
    checked_ok: List[str] = []

    live_hits: Deque[str] = deque(maxlen=8)
    recent_events: Deque[str] = deque(maxlen=4)
    bg_tasks: Set[asyncio.Task] = set()

    stopped_early = False
    stop_reason = ""
    consecutive_failures = 0
    done_count = 0
    sigint_count = 0
    stop_event = asyncio.Event()
    state_lock = asyncio.Lock()
    ctrl = AdaptiveController(initial_burst=burst_cfg)
    writer = StreamingResultsWriter(meta)

    double_verify = bool(cfg.get("double_verify", True)) and (proxy_mode != "none")
    instant_wh = bool(cfg.get("instant_hit_webhook", False)) and bool(cfg.get("webhook_url"))
    wh_url = cfg.get("webhook_url", "")

    start_time = time.monotonic()

    queue: asyncio.Queue[str] = asyncio.Queue()
    for u in candidates:
        queue.put_nowait(u)

    if workers_override is not None and proxy_mode != "none":
        workers = max(1, min(workers_override, len(candidates)))
    elif proxy_mode == "gateway":
        workers = max(1, min(int(cfg.get("concurrency_gateway", 15)), len(candidates)))
    elif proxy_mode == "list":
        workers = max(1, min(int(cfg.get("concurrency_list", 5)), len(proxy_list), len(candidates)))
    else:
        workers = 1

    direct_delay = float(cfg.get("direct_delay", 1.8))
    list_pool = StaticProxyPool(proxy_list, float(cfg.get("list_ip_delay", 1.6))) if proxy_mode == "list" else None
    list_clients: Dict[str, Tuple[Any, bool]] = {}

    direct_client: Any = None
    direct_is_curl = False
    if proxy_mode == "none":
        direct_client, direct_is_curl = make_client(None, max_clients=2)
        ctrl.add_tunnel()

    progress = Progress(
        SpinnerColumn(style=C_ACCENT),
        BarColumn(bar_width=32, complete_style=C_OK, finished_style=C_OK, pulse_style=C_ACCENT),
        MofNCompleteColumn(),
        TextColumn(f"[{C_MUTED}]•[/{C_MUTED}]"),
        TimeElapsedColumn(),
        TextColumn(f"[{C_MUTED}]eta[/{C_MUTED}]"),
        TimeRemainingColumn(),
        console=console,
    )
    task_id = progress.add_task("scan", total=len(candidates))

    def spawn_bg(coro: Any) -> None:
        t = asyncio.create_task(coro)
        bg_tasks.add(t)
        t.add_done_callback(bg_tasks.discard)

    def render_hud() -> Panel:
        w = ui_width()
        elapsed = max(time.monotonic() - start_time, 0.05)
        rps = done_count / elapsed
        rl_err = len(rate_limited) + len(errors)
        mb = ctrl.mb_used()
        cost = (mb / 1024.0) * price_per_gb
        eng = "chrome-h2" if HAS_CURL_CFFI else "httpx"

        stats = Table.grid(expand=True)
        stats.add_column()
        stats.add_column(justify="right")
        stats.add_row(
            f"[bold {C_TEXT}]{meta.mode_label}[/bold {C_TEXT}] [{C_MUTED}]• {meta.charset_label}[/{C_MUTED}]",
            f"[{C_MUTED}]{eng} • {workers}w • b{ctrl.burst_limit}[/{C_MUTED}]",
        )

        ret_n = ctrl.total_retries()
        metrics = Table.grid(padding=(0, 2))
        metrics.add_row(
            f"[{C_MUTED}]avail[/{C_MUTED}] [bold {C_OK}]{len(available):,}[/bold {C_OK}]",
            f"[{C_MUTED}]taken[/{C_MUTED}] [{C_TEXT}]{len(taken):,}[/{C_TEXT}]",
            f"[{C_MUTED}]err[/{C_MUTED}] [{C_ERR if rl_err else C_MUTED}]{rl_err:,}[/{C_ERR if rl_err else C_MUTED}]",
            f"[{C_MUTED}]ret[/{C_MUTED}] [{C_WARN if ret_n else C_MUTED}]{ret_n:,}[/{C_WARN if ret_n else C_MUTED}]",
            f"[{C_MUTED}]rate[/{C_MUTED}] [{C_ACCENT}]{rps:.1f}/s[/{C_ACCENT}]",
            f"[{C_MUTED}]ping[/{C_MUTED}] [{C_TEXT}]{ctrl.avg_ms()}ms[/{C_TEXT}]",
            f"[{C_TEXT}]{mb:.2f}MB[/{C_TEXT}] [{C_MUTED}](${cost:.3f})[/{C_MUTED}]",
        )

        body_parts = [stats, Text(""), progress, Text(""), metrics]

        if live_hits:
            body_parts.append(Rule(style=C_BORDER))
            hit_lines = Text()
            for idx, h in enumerate(live_hits):
                if idx > 0:
                    hit_lines.append("\n")
                tier, _ = score_username(h)
                t_col = C_GOLD if tier == "S" else (C_OK if tier == "A" else C_ACCENT)
                hit_lines.append(f"  [{tier}] ", style=f"bold {t_col}")
                hit_lines.append(h, style="bold white")
            body_parts.append(hit_lines)
        elif recent_events:
            body_parts.append(Rule(style=C_BORDER))
            ev_lines = Text()
            for idx, ev in enumerate(recent_events):
                if idx > 0:
                    ev_lines.append("\n")
                ev_lines.append(f"  {ev}", style=C_MUTED)
            body_parts.append(ev_lines)

        return Panel(
            Group(*body_parts),
            title=f"[bold {C_ACCENT}]dc-checker v4-beta[/bold {C_ACCENT}] [{C_MUTED}]ctrl+c to stop & save[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
            padding=(0, 1),
        )

    tasks: List[asyncio.Task] = []
    loop = asyncio.get_running_loop()

    def on_sigint() -> None:
        nonlocal sigint_count, stopped_early, stop_reason
        sigint_count += 1
        stopped_early = True
        stop_reason = "Stopped by user (Ctrl+C). Partial results saved."
        stop_event.set()
        if sigint_count >= 2:
            for t in tasks:
                t.cancel()

    try:
        loop.add_signal_handler(signal.SIGINT, on_sigint)
    except NotImplementedError:
        pass

    async def worker() -> None:
        nonlocal consecutive_failures, stopped_early, stop_reason, done_count
        gw_client: Any = None
        gw_is_curl = False
        gw_uses = 0

        async def rotate_gw() -> None:
            nonlocal gw_client, gw_is_curl, gw_uses
            if gw_client is not None:
                await close_client(gw_client, gw_is_curl)
                gw_client = None
            gw_uses = 0

        try:
            while not stop_event.is_set():
                if max_mb > 0.0 and ctrl.mb_used() >= max_mb:
                    async with state_lock:
                        stopped_early = True
                        stop_reason = f"Reached bandwidth cap ({max_mb:.1f} MB). Stopped cleanly."
                        stop_event.set()
                    return

                try:
                    username = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                try:
                    max_attempts = 4 if proxy_mode == "gateway" else (3 if proxy_mode == "list" else 2)
                    for attempt in range(1, max_attempts + 1):
                        if stop_event.is_set():
                            break

                        proxy_state: Optional[ProxyState] = None
                        client: Any = None
                        is_curl = False
                        burst_idx = 1

                        if proxy_mode == "gateway":
                            if gw_client is None or gw_uses >= ctrl.burst_limit:
                                await rotate_gw()
                                gw_client, gw_is_curl = make_client(gateway_url, max_clients=2, timeout_sec=8.0)
                                ctrl.add_tunnel()
                            gw_uses += 1
                            burst_idx = gw_uses
                            client, is_curl = gw_client, gw_is_curl
                            if ctrl.extra_delay > 0.0:
                                await asyncio.sleep(ctrl.extra_delay)
                        elif proxy_mode == "list" and list_pool is not None:
                            while not stop_event.is_set():
                                proxy_state, wait_for = await list_pool.acquire()
                                if proxy_state is not None:
                                    break
                                if wait_for > 25.0:
                                    async with state_lock:
                                        stopped_early = True
                                        stop_reason = f"All proxies on cooldown ({wait_for:.0f}s wait)."
                                        stop_event.set()
                                    break
                                await asyncio.sleep(min(wait_for, 2.0))
                            if stop_event.is_set() or proxy_state is None:
                                break
                            if proxy_state.url not in list_clients:
                                list_clients[proxy_state.url] = make_client(proxy_state.url, max_clients=2)
                                ctrl.add_tunnel()
                            client, is_curl = list_clients[proxy_state.url]
                        else:
                            client, is_curl = direct_client, direct_is_curl

                        t0 = time.monotonic()
                        try:
                            resp = await client.post(
                                DISCORD_ENDPOINT,
                                headers=build_discord_headers(
                                    is_curl, close_conn=(proxy_mode == "gateway" and ctrl.burst_limit == 1)
                                ),
                                json={"username": username},
                            )
                            ms = int((time.monotonic() - t0) * 1000)
                            resp_len = len(resp.content) + 420
                            ctrl.add_transfer(260 + len(username), resp_len)
                        except Exception as exc:
                            ms = int((time.monotonic() - t0) * 1000)
                            if proxy_mode == "gateway":
                                await rotate_gw()
                            elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                                await list_pool.mark_failed(proxy_state)
                            if attempt < max_attempts and not stop_event.is_set():
                                ctrl.add_retry(type(exc).__name__)
                                await asyncio.sleep(0.45)
                                continue
                            async with state_lock:
                                errors.append((username, type(exc).__name__))
                                recent_events.append(f"err   {username} ({type(exc).__name__})")
                                consecutive_failures += 1
                                if consecutive_failures >= 15:
                                    stopped_early = True
                                    stop_reason = f"15 consecutive errors (last: {type(exc).__name__}). Check proxy."
                                    stop_event.set()
                            break

                        if resp.status_code == 200:
                            ctrl.record(False, ms, burst_idx)
                            try:
                                data = resp.json()
                            except Exception:
                                data = {}
                            taken_flag = data.get("taken")

                            if taken_flag is False:
                                confirmed = True
                                if double_verify and (len(username) <= 5 or meta.is_specific) and not stop_event.is_set():
                                    confirmed = await verify_hit_fresh(username, proxy_mode, gateway_url, proxy_list)
                                    ctrl.add_tunnel()
                                    ctrl.add_transfer(260 + len(username), 460)
                                async with state_lock:
                                    if confirmed:
                                        available.append(username)
                                        live_hits.append(username)
                                        writer.queue_hit(username)
                                    else:
                                        taken.append(username)
                                        recent_events.append(f"taken {username} (re-verified)")
                                    checked_ok.append(username)
                                    writer.queue_checked(username)
                                    writer.maybe_flush()
                                    consecutive_failures = 0
                                if confirmed and instant_wh:
                                    spawn_bg(send_instant_hit_webhook(wh_url, username, meta.profile_key))
                            elif taken_flag is True:
                                async with state_lock:
                                    taken.append(username)
                                    checked_ok.append(username)
                                    writer.queue_checked(username)
                                    writer.maybe_flush()
                                    recent_events.append(f"taken {username}")
                                    consecutive_failures = 0
                            else:
                                async with state_lock:
                                    errors.append((username, "Bad200"))
                                    consecutive_failures += 1

                            if proxy_mode == "none" and not stop_event.is_set() and not queue.empty():
                                await asyncio.sleep(direct_delay)
                            break

                        if resp.status_code == 400:
                            if is_captcha_response(resp):
                                ctrl.record(True, ms, burst_idx)
                                if proxy_mode == "gateway":
                                    await rotate_gw()
                                elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                                    await list_pool.mark_failed(proxy_state)
                                if attempt < max_attempts and not stop_event.is_set():
                                    ctrl.add_retry("CAPTCHA")
                                    await asyncio.sleep(0.5)
                                    continue
                                async with state_lock:
                                    errors.append((username, "CAPTCHA"))
                                    recent_events.append(f"cap   {username} (ip flagged)")
                                    consecutive_failures += 1
                                    if consecutive_failures >= 15:
                                        stopped_early = True
                                        stop_reason = "15 consecutive CAPTCHA/errors. Proxy pool may be flagged."
                                        stop_event.set()
                                break
                            ctrl.record(False, ms, burst_idx)
                            reason = parse_discord_400(resp)
                            async with state_lock:
                                invalid.append((username, reason))
                                checked_ok.append(username)
                                writer.queue_checked(username)
                                writer.maybe_flush()
                                recent_events.append(f"skip  {username} ({reason})")
                                consecutive_failures = 0
                            if proxy_mode == "none" and not stop_event.is_set() and not queue.empty():
                                await asyncio.sleep(direct_delay)
                            break

                        if resp.status_code == 429:
                            ctrl.record(True, ms, burst_idx)
                            retry_after = parse_retry_after(resp)
                            if proxy_mode == "gateway":
                                await rotate_gw()
                                if attempt < max_attempts:
                                    ctrl.add_retry("429")
                                    await asyncio.sleep(0.35 + ctrl.extra_delay)
                                    continue
                            elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                                await list_pool.mark_rate_limited(proxy_state, retry_after)
                                if attempt < max_attempts:
                                    continue
                            else:
                                if retry_after <= 15.0 and attempt < max_attempts:
                                    recent_events.append(f"429   waiting {retry_after:.1f}s")
                                    await asyncio.sleep(retry_after + 0.6)
                                    continue
                                async with state_lock:
                                    rate_limited.append(username)
                                    stopped_early = True
                                    stop_reason = (
                                        f"Direct IP rate-limited (retry_after={retry_after:.0f}s). "
                                        "Use proxies in [S] Settings for larger batches."
                                    )
                                    stop_event.set()
                                break

                            async with state_lock:
                                rate_limited.append(username)
                                recent_events.append(f"429   {username}")
                                consecutive_failures += 1
                                if consecutive_failures >= 15:
                                    stopped_early = True
                                    stop_reason = "15 consecutive 429/errors. Stopped to protect proxy quota."
                                    stop_event.set()
                            break

                        # 403 / 5xx
                        if proxy_mode == "gateway":
                            await rotate_gw()
                        elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                            await list_pool.mark_failed(proxy_state)
                            old_c = list_clients.pop(proxy_state.url, None)
                            if old_c is not None:
                                await close_client(old_c[0], old_c[1])
                        if attempt < max_attempts and not stop_event.is_set():
                            ctrl.add_retry(f"HTTP{resp.status_code}")
                            await asyncio.sleep(0.6)
                            continue
                        async with state_lock:
                            errors.append((username, f"HTTP {resp.status_code}"))
                            recent_events.append(f"http  {resp.status_code} on {username}")
                            consecutive_failures += 1
                            if consecutive_failures >= 15:
                                stopped_early = True
                                stop_reason = f"15 consecutive failures (last HTTP {resp.status_code})."
                                stop_event.set()
                        break
                finally:
                    done_count += 1
                    progress.advance(task_id, 1)
                    queue.task_done()
        finally:
            await rotate_gw()

    try:
        with Live(get_renderable=render_hud, console=console, refresh_per_second=8, transient=False) as live:
            tasks = [asyncio.create_task(worker()) for _ in range(workers)]
            await asyncio.gather(*tasks, return_exceptions=True)
            live.refresh()
    finally:
        try:
            loop.remove_signal_handler(signal.SIGINT)
        except NotImplementedError:
            pass
        writer.maybe_flush(force=True)
        if bg_tasks:
            await asyncio.gather(*list(bg_tasks), return_exceptions=True)
        if direct_client is not None:
            await close_client(direct_client, direct_is_curl)
        if list_clients:
            await asyncio.gather(
                *(close_client(c, ic) for c, ic in list_clients.values()),
                return_exceptions=True,
            )

    if proxy_mode == "gateway" and ctrl.burst_limit != burst_cfg:
        meta.proxy_mode = f"gateway (burst {burst_cfg} -> {ctrl.burst_limit})"
    mb_final = ctrl.mb_used()
    res = BatchResult(
        available=sort_by_rarity(available),
        taken=taken,
        invalid=invalid,
        rate_limited=rate_limited,
        errors=errors,
        checked_ok=checked_ok,
        stopped_early=stopped_early,
        stop_reason=stop_reason,
        elapsed_sec=time.monotonic() - start_time,
        avg_ms=ctrl.avg_ms(),
        mb_used=mb_final,
        tunnels_opened=ctrl.tunnels_opened,
        est_cost_usd=(mb_final / 1024.0) * price_per_gb,
        retries_total=ctrl.total_retries(),
        retries_note=ctrl.retries_summary(),
    )
    return res, writer


async def run_watchlist_monitor(targets: List[str], interval_sec: int, cfg: dict) -> None:
    proxy_mode = cfg.get("proxy_mode", "none")
    gateway_url = cfg.get("gateway_url", "").strip()
    proxy_list = load_proxy_list() if proxy_mode == "list" else []
    if proxy_mode == "gateway" and not gateway_url:
        proxy_mode = "none"
    elif proxy_mode == "list" and not proxy_list:
        proxy_mode = "none"

    statuses: Dict[str, Tuple[str, str]] = {u: ("pending", "-") for u in targets}
    alerted: Set[str] = set()
    stop_event = asyncio.Event()
    round_num = 0
    wh_url = cfg.get("webhook_url", "")
    loop = asyncio.get_running_loop()

    def on_sigint() -> None:
        stop_event.set()

    try:
        loop.add_signal_handler(signal.SIGINT, on_sigint)
    except NotImplementedError:
        pass

    def render_watch() -> Panel:
        w = ui_width()
        tbl = Table(box=box.SIMPLE, width=w - 4, show_edge=False)
        tbl.add_column("Username", style="bold white")
        tbl.add_column("Status", width=16)
        tbl.add_column("Checked", style=C_MUTED, justify="right", width=12)
        for u in targets:
            st, ts = statuses[u]
            if st == "AVAILABLE":
                st_fmt = f"[bold {C_OK}]AVAILABLE[/bold {C_OK}]"
            elif st == "taken":
                st_fmt = f"[{C_MUTED}]taken[/{C_MUTED}]"
            elif st == "pending":
                st_fmt = f"[{C_MUTED}]pending[/{C_MUTED}]"
            else:
                st_fmt = f"[{C_WARN}]{st}[/{C_WARN}]"
            tbl.add_row(u, st_fmt, ts)
        return Panel(
            tbl,
            title=f"[bold {C_ACCENT}]watchlist[/bold {C_ACCENT}] [{C_MUTED}]round {round_num} • every {interval_sec}s • ctrl+c to stop[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )

    watch_meta = BatchMeta("Watchlist", "Monitored", "watchlist_hits", len(targets), proxy_mode, True)
    watch_writer = StreamingResultsWriter(watch_meta)
    client: Any = None
    is_curl = False
    idx_cursor = 0

    try:
        with Live(get_renderable=render_watch, console=console, refresh_per_second=4) as live:
            while not stop_event.is_set():
                round_num += 1
                p_url: Optional[str] = None
                if proxy_mode == "gateway":
                    p_url = gateway_url
                    if client is not None:
                        await close_client(client, is_curl)
                        client = None
                elif proxy_mode == "list":
                    p_url = proxy_list[idx_cursor % len(proxy_list)]
                    idx_cursor += 1
                    if client is not None:
                        await close_client(client, is_curl)
                        client = None

                if client is None:
                    client, is_curl = make_client(p_url, max_clients=2)

                for u in targets:
                    if stop_event.is_set():
                        break
                    try:
                        resp = await client.post(
                            DISCORD_ENDPOINT,
                            headers=build_discord_headers(is_curl, close_conn=False),
                            json={"username": u},
                        )
                        now_t = datetime.now().strftime("%H:%M:%S")
                        if resp.status_code == 200:
                            tk = resp.json().get("taken")
                            if tk is False:
                                confirmed = True
                                if proxy_mode != "none":
                                    confirmed = await verify_hit_fresh(u, proxy_mode, gateway_url, proxy_list)
                                if confirmed:
                                    statuses[u] = ("AVAILABLE", now_t)
                                    if u not in alerted:
                                        alerted.add(u)
                                        sys.stdout.write("\a")
                                        sys.stdout.flush()
                                        watch_writer.queue_hit(u)
                                        watch_writer.maybe_flush(force=True)
                                        if wh_url:
                                            await send_instant_hit_webhook(wh_url, u, "watchlist")
                                else:
                                    statuses[u] = ("taken", now_t)
                            else:
                                statuses[u] = ("taken", now_t)
                        elif resp.status_code == 429:
                            statuses[u] = ("rate-limited", now_t)
                        else:
                            statuses[u] = (f"http {resp.status_code}", now_t)
                    except Exception as exc:
                        statuses[u] = (type(exc).__name__, datetime.now().strftime("%H:%M:%S"))
                    live.refresh()
                    if not stop_event.is_set():
                        await asyncio.sleep(1.0)

                for _ in range(interval_sec):
                    if stop_event.is_set():
                        break
                    await asyncio.sleep(1.0)
    finally:
        try:
            loop.remove_signal_handler(signal.SIGINT)
        except NotImplementedError:
            pass
        await close_client(client, is_curl)


def render_header(cfg: dict) -> None:
    console.clear()
    w = ui_width()
    proxy_mode = cfg.get("proxy_mode", "none")
    gw_masked = mask_url(cfg.get("gateway_url", ""))
    wh_masked = mask_url(cfg.get("webhook_url", ""))
    plist_len = len(load_proxy_list())
    file_count, saved_hits, hist_total = get_cached_stats()
    burst = int(cfg.get("burst_per_ip", 3))

    if proxy_mode == "gateway":
        proxy_val = f"[{C_OK}]gateway[/{C_OK}] [{C_MUTED}]({gw_masked} • burst {burst})[/{C_MUTED}]"
    elif proxy_mode == "list":
        proxy_val = f"[{C_OK}]list[/{C_OK}] [{C_MUTED}]({plist_len} proxies)[/{C_MUTED}]"
    else:
        proxy_val = f"[{C_WARN}]direct[/{C_WARN}] [{C_MUTED}](no proxy)[/{C_MUTED}]"

    wh_val = (
        f"[{C_OK}]on[/{C_OK}] [{C_MUTED}]({wh_masked})[/{C_MUTED}]"
        if cfg.get("webhook_url")
        else f"[{C_MUTED}]off[/{C_MUTED}]"
    )

    eng_bits = [
        f"[{C_OK}]curl_cffi[/{C_OK}]" if HAS_CURL_CFFI else f"[{C_WARN}]httpx[/{C_WARN}]",
        f"[{C_OK}]uvloop[/{C_OK}]" if HAS_UVLOOP else f"[{C_MUTED}]asyncio[/{C_MUTED}]",
    ]

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style=C_MUTED, width=9)
    grid.add_column()
    grid.add_row("engine", " + ".join(eng_bits))
    grid.add_row("proxy", proxy_val)
    grid.add_row("webhook", wh_val)
    grid.add_row(
        "saved",
        f"[bold white]{saved_hits:,}[/bold white] [{C_MUTED}]hits in[/{C_MUTED}] "
        f"[bold white]{file_count}[/bold white] [{C_MUTED}]files  •  {hist_total:,} checked[/{C_MUTED}]",
    )

    console.print(
        Panel(
            grid,
            title=f"[bold {C_ACCENT}]dc-checker[/bold {C_ACCENT}] [{C_MUTED}]v4-beta[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
            padding=(0, 1),
        )
    )


def prompt_charset(length: int) -> Tuple[str, str, str]:
    w = ui_width()
    tbl = Table(box=box.SIMPLE, show_header=True, header_style=C_MUTED, width=w - 4, show_edge=False)
    tbl.add_column("key", style=f"bold {C_ACCENT}", width=5)
    tbl.add_column("charset", style="bold white")
    tbl.add_column("chars", style=C_MUTED, justify="right", width=6)
    for key, (_, desc, _, cnt) in CHARSET_OPTIONS.items():
        tbl.add_row(key, desc, cnt)

    console.print(
        Panel(
            tbl,
            title=f"[bold white]{length}-char • pick charsets[/bold white]",
            title_align="left",
            subtitle=f"[{C_MUTED}]combine keys: 1 | 12 | 123 | 1234 | all[/{C_MUTED}]",
            subtitle_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )
    )

    while True:
        raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] charset: ").strip().lower()
        res = parse_charset_selection(raw)
        if res is not None:
            return res


def parse_charset_selection(raw: str) -> Optional[Tuple[str, str, str]]:
    s = raw.strip().lower()
    if s == "all":
        picked_keys = ["1", "2", "3", "4"]
    else:
        picked_keys = []
        for ch in s:
            if ch in CHARSET_OPTIONS and ch not in picked_keys:
                picked_keys.append(ch)
        picked_keys.sort(key=int)

    if not picked_keys:
        console.print(f"[{C_ERR}]pick at least one of 1, 2, 3, 4[/{C_ERR}]")
        return None
    if picked_keys == ["4"]:
        console.print(f"[{C_ERR}]periods alone are invalid (.. is banned)[/{C_ERR}]")
        return None

    slugs = [CHARSET_OPTIONS[k][0] for k in picked_keys]
    labels = [CHARSET_OPTIONS[k][1] for k in picked_keys]
    chars = "".join(CHARSET_OPTIONS[k][2] for k in picked_keys)
    return chars, ", ".join(labels), "-".join(slugs)


def prompt_count(remaining: int, total_possible: int, already_n: int, proxy_mode: str) -> int:
    console.print(
        f"  [{C_MUTED}]pool[/{C_MUTED}] {total_possible:,}  •  "
        f"[{C_MUTED}]checked[/{C_MUTED}] {already_n:,}  •  "
        f"[{C_MUTED}]left[/{C_MUTED}] [{C_OK}]{remaining:,}[/{C_OK}]"
    )
    if proxy_mode == "none":
        console.print(f"  [{C_WARN}]direct mode: keep batches small (1-15) to avoid IP rate limits[/{C_WARN}]")
    while True:
        raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] count (1-{remaining:,}): ").strip()
        if not raw.isdigit():
            console.print(f"[{C_ERR}]enter a positive number[/{C_ERR}]")
            continue
        val = int(raw)
        if val <= 0:
            console.print(f"[{C_ERR}]must be at least 1[/{C_ERR}]")
            continue
        if val > remaining:
            console.print(f"[{C_WARN}]capped to {remaining:,} remaining[/{C_WARN}]")
            return remaining
        return val


def prompt_pattern() -> Optional[Tuple[str, List[str]]]:
    w = ui_width()
    tbl = Table(box=box.SIMPLE, show_header=True, header_style=C_MUTED, width=w - 4, show_edge=False)
    tbl.add_column("key", style=f"bold {C_ACCENT}", width=5)
    tbl.add_column("mask", style="bold white", width=10)
    tbl.add_column("example", style=C_MUTED)
    for k, (mask, desc) in PATTERN_PRESETS.items():
        tbl.add_row(k, mask, desc)

    legend = (
        f"[{C_MUTED}]tokens (UPPER): K=clean consonant  C=all consonant  V=vowel  L=letter  D=digit  W=a-z0-9  A=all\n"
        f"literals (lower): any a-z 0-9 _ .   (example: KVKV, x_LL, KVK_)[/{C_MUTED}]"
    )
    console.print(
        Panel(
            Group(tbl, Text(""), Text.from_markup(legend)),
            title="[bold white]pattern generator[/bold white]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )
    )
    raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] preset (1-6) or custom mask (blank to cancel): ").strip()
    if not raw:
        return None
    mask = PATTERN_PRESETS[raw][0] if raw in PATTERN_PRESETS else raw
    ok, slots, err = parse_pattern(mask)
    if not ok:
        console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
        pause()
        return None
    return mask, slots


def load_wordlist_file(path: Path) -> Tuple[List[str], int, str]:
    slug = re.sub(r"[^a-z0-9_-]+", "_", path.stem.lower()).strip("_") or "list"
    profile_key = f"wordlist_{slug}"
    valid_pool: List[str] = []
    seen: Set[str] = set()
    skipped_invalid = 0
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = raw.strip()
        if not s or s.startswith("#"):
            continue
        ok, clean, _ = validate_username(s)
        if not ok:
            skipped_invalid += 1
            continue
        if clean not in seen:
            seen.add(clean)
            valid_pool.append(clean)
    return valid_pool, skipped_invalid, profile_key


def prompt_wordlist(proxy_mode: str) -> Optional[Tuple[List[str], BatchMeta]]:
    w = ui_width()
    files = sorted(WORDLISTS_DIR.glob("*.txt"))
    lines: List[str] = []
    if files:
        for idx, f in enumerate(files, 1):
            lines.append(f"  [{C_ACCENT}][{idx}][/{C_ACCENT}] {f.name}")
    else:
        lines.append(f"  [{C_MUTED}]no .txt files in {WORDLISTS_DIR} yet[/{C_MUTED}]")
    lines.append(f"\n  [{C_MUTED}]pick a number above or paste any .txt file path[/{C_MUTED}]")
    console.print(
        Panel(
            "\n".join(lines),
            title="[bold white]wordlist scan[/bold white]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )
    )
    pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] file # or path: ").strip()
    if not pick:
        return None
    if pick.isdigit() and 1 <= int(pick) <= len(files):
        path = files[int(pick) - 1]
    else:
        path = Path(pick).expanduser()
    if not path.is_file():
        console.print(f"[{C_ERR}]file not found: {path}[/{C_ERR}]")
        pause()
        return None

    valid_pool, skipped_invalid, profile_key = load_wordlist_file(path)
    already = load_checked_history(profile_key)
    remaining = [u for u in valid_pool if u not in already]
    if not remaining:
        console.print(f"[{C_WARN}]no unchecked valid usernames left in {path.name}[/{C_WARN}]")
        pause()
        return None

    console.print(
        f"  [{C_MUTED}]loaded[/{C_MUTED}] {len(valid_pool):,} valid "
        f"[{C_MUTED}]({skipped_invalid:,} invalid skipped)[/{C_MUTED}]"
    )
    count = prompt_count(len(remaining), len(valid_pool), len(valid_pool) - len(remaining), proxy_mode)
    meta = BatchMeta(
        mode_label=f"Wordlist ({path.name})",
        charset_label="File",
        profile_key=profile_key,
        requested_count=count,
        proxy_mode=proxy_mode,
        is_specific=False,
    )
    return remaining[:count], meta


def results_viewer() -> None:
    while True:
        console.clear()
        w = ui_width()
        files = sorted(RESULTS_DIR.glob("*.txt"))
        if not files:
            console.print(
                Panel(
                    f"[{C_MUTED}]no result files yet in {RESULTS_DIR}[/{C_MUTED}]",
                    title="[bold white]results[/bold white]",
                    title_align="left",
                    border_style=C_BORDER,
                    width=w,
                )
            )
            pause()
            return

        tbl = Table(box=box.SIMPLE, width=w - 4, show_edge=False)
        tbl.add_column("#", style=f"bold {C_ACCENT}", width=4)
        tbl.add_column("file", style="bold white")
        tbl.add_column("hits", style=f"bold {C_OK}", justify="right", width=7)
        tbl.add_column("updated", style=C_MUTED, justify="right", width=16)

        file_hits: List[Tuple[Path, List[str]]] = []
        for idx, f in enumerate(files, 1):
            hits = [
                line.strip()
                for line in f.read_text(encoding="utf-8", errors="ignore").splitlines()
                if line.strip() and not line.strip().startswith("#")
            ]
            mtime = datetime.fromtimestamp(f.stat().st_mtime).strftime("%Y-%m-%d %H:%M")
            tbl.add_row(str(idx), f.name, str(len(hits)), mtime)
            file_hits.append((f, hits))

        console.print(
            Panel(
                tbl,
                title=f"[bold white]results[/bold white] [{C_MUTED}]{RESULTS_DIR}[/{C_MUTED}]",
                title_align="left",
                border_style=C_BORDER,
                box=box.ROUNDED,
                width=w,
            )
        )
        pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] file # to inspect (or enter to go back): ").strip().lower()
        if pick in ("", "b", "back", "q"):
            return
        if pick.isdigit() and 1 <= int(pick) <= len(file_hits):
            fpath, hits = file_hits[int(pick) - 1]
            ranked = sort_by_rarity(hits)
            console.print(Rule(f"[bold white]{fpath.name}[/bold white] ({len(ranked)} sorted best-first)", style=C_BORDER))
            if not ranked:
                console.print(f"  [{C_MUTED}]empty[/{C_MUTED}]")
                pause()
                continue
            preview = ranked[:80]
            if len(ranked) > 80:
                console.print(f"  [{C_MUTED}]showing top 80 of {len(ranked)}:[/{C_MUTED}]")
            for h in preview:
                tier, _ = score_username(h)
                t_col = C_GOLD if tier == "S" else (C_OK if tier == "A" else C_ACCENT)
                console.print(f"  [bold {t_col}][{tier}][/bold {t_col}] {h}")
            act = console.input(
                f"\n[{C_MUTED}]press c to copy all to clipboard, or enter to go back:[/{C_MUTED}] "
            ).strip().lower()
            if act == "c":
                ok, msg = copy_to_clipboard("\n".join(ranked) + "\n")
                console.print(f"  [{C_OK if ok else C_ERR}]{msg}[/{C_OK if ok else C_ERR}]")
                pause()


def settings_menu(cfg: dict) -> None:
    while True:
        console.clear()
        w = ui_width()
        proxy_count = len(load_proxy_list())
        pm = cfg.get("proxy_mode", "none")
        gw_w = cfg.get("concurrency_gateway", 15)
        pl_w = cfg.get("concurrency_list", 5)
        burst = int(cfg.get("burst_per_ip", 3))
        max_mb = float(cfg.get("max_mb_per_batch", 0.0))
        price = float(cfg.get("price_per_gb", 1.0))
        dv = "on" if cfg.get("double_verify", True) else "off"
        ih = "on" if cfg.get("instant_hit_webhook", False) else "off"
        cap_str = f"{max_mb:.1f} MB" if max_mb > 0 else "unlimited"

        stbl = Table.grid(padding=(0, 2))
        stbl.add_column(style=C_MUTED, width=18)
        stbl.add_column()
        stbl.add_row("proxy mode", f"[bold white]{pm}[/bold white]")
        stbl.add_row("gateway", mask_url(cfg.get("gateway_url", "")))
        stbl.add_row("proxies.txt", f"{proxy_count} valid loaded")
        stbl.add_row("webhook", mask_url(cfg.get("webhook_url", "")))
        stbl.add_row("workers / burst", f"gateway={gw_w} (burst {burst}/IP)  •  list={pl_w}")
        stbl.add_row("budget guard", f"cap={cap_str}  •  rate=${price:.2f}/GB")
        stbl.add_row("verify / live ping", f"double-verify={dv}  •  instant-ping={ih}")

        console.print(
            Panel(
                stbl,
                title=f"[bold {C_ACCENT}]settings[/bold {C_ACCENT}]",
                title_align="left",
                border_style=C_BORDER,
                box=box.ROUNDED,
                width=w,
            )
        )

        mtbl = Table.grid(padding=(0, 2))
        mtbl.add_column(style=f"bold {C_ACCENT}", width=4)
        mtbl.add_column(style="white")
        mtbl.add_row("1", "Switch proxy mode (direct / gateway / list)")
        mtbl.add_row("2", "Configure rotating gateway (DataImpulse / IPRoyal)")
        mtbl.add_row("3", "Set Discord webhook URL")
        mtbl.add_row("4", "Test Discord webhook")
        mtbl.add_row("5", "Test current proxy / Chrome TLS connection")
        mtbl.add_row("6", "Validate all proxies in proxies.txt (+ prune dead)")
        mtbl.add_row("7", "Tune workers & HTTP/2 burst-per-IP (saves ~65% bandwidth)")
        mtbl.add_row("8", "Set bandwidth MB cap & $/GB cost rate")
        mtbl.add_row("9", f"Toggle smart double-verify (currently {dv})")
        mtbl.add_row("i", f"Toggle instant webhook ping per hit (currently {ih})")
        mtbl.add_row("0", "Clear checked history")
        mtbl.add_row("b", f"[{C_MUTED}]back[/{C_MUTED}]")
        console.print(Panel(mtbl, border_style=C_BORDER, box=box.ROUNDED, width=w, padding=(0, 1)))

        choice = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] option: ").strip().lower()

        if choice == "1":
            console.print(
                f"  [{C_ACCENT}]1[/{C_ACCENT}] direct  (no proxy, test only)\n"
                f"  [{C_ACCENT}]2[/{C_ACCENT}] gateway (rotating residential)\n"
                f"  [{C_ACCENT}]3[/{C_ACCENT}] list    (proxies.txt)"
            )
            m = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] mode: ").strip()
            mapping = {"1": "none", "2": "gateway", "3": "list"}
            if m in mapping:
                cfg["proxy_mode"] = mapping[m]
                save_config(cfg)
                console.print(f"[{C_OK}]proxy mode set to {mapping[m]}[/{C_OK}]")
            else:
                console.print(f"[{C_ERR}]invalid choice[/{C_ERR}]")
            pause()

        elif choice == "2":
            console.print(
                f"[{C_MUTED}]paste full URL (http://user:pass@gw.dataimpulse.com:823) or press enter for fields:[/{C_MUTED}]"
            )
            raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] gateway URL: ").strip()
            if raw:
                norm = normalize_proxy_line(raw)
                if not norm:
                    console.print(f"[{C_ERR}]could not parse URL[/{C_ERR}]")
                    pause()
                    continue
                cfg["gateway_url"] = norm
            else:
                host = console.input("  host: ").strip()
                port = console.input("  port: ").strip()
                user = console.input("  username: ").strip()
                pwd = console.input("  password: ").strip()
                if not host or not port:
                    console.print(f"[{C_ERR}]host and port required[/{C_ERR}]")
                    pause()
                    continue
                if user:
                    u_enc = quote(user, safe="")
                    p_enc = quote(pwd, safe="")
                    cfg["gateway_url"] = f"http://{u_enc}:{p_enc}@{host}:{port}"
                else:
                    cfg["gateway_url"] = f"http://{host}:{port}"
            cfg["proxy_mode"] = "gateway"
            save_config(cfg)
            console.print(f"[{C_OK}]gateway saved & activated[/{C_OK}]")
            pause()

        elif choice == "3":
            url = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] webhook URL (blank to disable): ").strip()
            if url and not is_valid_webhook_url(url):
                console.print(f"[{C_ERR}]invalid Discord webhook URL[/{C_ERR}]")
                pause()
                continue
            cfg["webhook_url"] = url
            save_config(cfg)
            console.print(f"[{C_OK}]saved[/{C_OK}]" if url else f"[{C_WARN}]webhook disabled[/{C_WARN}]")
            pause()

        elif choice == "4":
            if not cfg.get("webhook_url"):
                console.print(f"[{C_ERR}]set webhook URL first[/{C_ERR}]")
                pause()
                continue
            ok, msg = run_coro(send_webhook_test(cfg["webhook_url"], cfg))
            console.print(f"[{C_OK if ok else C_ERR}]{msg}[/{C_OK if ok else C_ERR}]")
            pause()

        elif choice == "5":
            mode = cfg.get("proxy_mode", "none")
            if mode == "gateway":
                p_url = cfg.get("gateway_url", "").strip()
                if not p_url:
                    console.print(f"[{C_ERR}]gateway URL not set[/{C_ERR}]")
                    pause()
                    continue
                console.print(f"[{C_MUTED}]probing 3 rotating exit IPs...[/{C_MUTED}]")
                st, ms, note = run_coro(probe_gateway_multi(p_url, attempts=3))
            else:
                p_url_opt: Optional[str] = None
                if mode == "list":
                    pl = load_proxy_list()
                    p_url_opt = pl[0] if pl else None
                st, ms, note = run_coro(probe_single_proxy(p_url_opt))
            col = C_OK if st == "OK" else (C_WARN if st == "429" else C_ERR)
            console.print(f"[{col}]{st}[/{col}]  {ms}ms  ({note})")
            pause()

        elif choice == "6":
            urls = load_proxy_list()
            if not urls:
                console.print(f"[{C_WARN}]proxies.txt is empty[/{C_WARN}]")
                pause()
                continue
            console.print(f"[{C_MUTED}]testing {len(urls)} proxies against Discord...[/{C_MUTED}]")
            results = run_coro(validate_all_proxies(urls))
            tbl = Table(box=box.SIMPLE, width=w, show_edge=False)
            tbl.add_column("#", style=C_MUTED, width=4)
            tbl.add_column("proxy", style="white")
            tbl.add_column("status", width=8)
            tbl.add_column("ping", justify="right", width=8)
            tbl.add_column("info", style=C_MUTED)
            alive: List[str] = []
            for idx, (u, st, ms, note) in enumerate(results, 1):
                col = C_OK if st == "OK" else (C_WARN if st == "429" else C_ERR)
                if st in ("OK", "429"):
                    alive.append(u)
                tbl.add_row(str(idx), mask_url(u), f"[{col}]{st}[/{col}]", f"{ms}ms", note)
            console.print(tbl)
            dead_n = len(urls) - len(alive)
            if dead_n > 0:
                ans = console.input(
                    f"[{C_WARN}]remove {dead_n} dead proxy(s) from proxies.txt? (y/N): [/{C_WARN}]"
                ).strip().lower()
                if ans == "y":
                    save_proxy_list(alive)
                    console.print(f"[{C_OK}]kept {len(alive)} working proxies[/{C_OK}]")
            pause()

        elif choice == "7":
            gw = console.input(f"  gateway workers [{gw_w}, recommended 12-30]: ").strip()
            if gw.isdigit() and 1 <= int(gw) <= 100:
                cfg["concurrency_gateway"] = int(gw)
            b_in = console.input(f"  HTTP/2 checks per IP before rotate [{burst}, 1-15, rec 3-5]: ").strip()
            if b_in.isdigit() and 1 <= int(b_in) <= 15:
                cfg["burst_per_ip"] = int(b_in)
            pl = console.input(f"  list workers [{pl_w}]: ").strip()
            if pl.isdigit() and 1 <= int(pl) <= 30:
                cfg["concurrency_list"] = int(pl)
            save_config(cfg)
            console.print(f"[{C_OK}]updated[/{C_OK}]")
            pause()

        elif choice == "8":
            cap_in = console.input(f"  max MB per batch (0 = unlimited) [{max_mb:.1f}]: ").strip()
            if cap_in:
                try:
                    v = float(cap_in)
                    if v >= 0:
                        cfg["max_mb_per_batch"] = v
                except ValueError:
                    pass
            pr_in = console.input(f"  proxy cost $/GB [{price:.2f}]: ").strip()
            if pr_in:
                try:
                    v = float(pr_in)
                    if v >= 0:
                        cfg["price_per_gb"] = v
                except ValueError:
                    pass
            save_config(cfg)
            console.print(f"[{C_OK}]budget settings updated[/{C_OK}]")
            pause()

        elif choice == "9":
            cfg["double_verify"] = not bool(cfg.get("double_verify", True))
            save_config(cfg)
            st_lbl = "on" if cfg["double_verify"] else "off"
            console.print(f"[{C_OK}]double-verify set to {st_lbl}[/{C_OK}]")
            pause()

        elif choice == "i":
            cfg["instant_hit_webhook"] = not bool(cfg.get("instant_hit_webhook", False))
            save_config(cfg)
            st_lbl = "on" if cfg["instant_hit_webhook"] else "off"
            console.print(f"[{C_OK}]instant hit webhook set to {st_lbl}[/{C_OK}]")
            pause()

        elif choice == "0":
            confirm = console.input(f"[{C_WARN}]clear all checked history files? (y/N): [/{C_WARN}]").strip().lower()
            if confirm == "y":
                removed = 0
                for f in HISTORY_DIR.glob("*.checked"):
                    f.unlink(missing_ok=True)
                    removed += 1
                invalidate_stats_cache()
                console.print(f"[{C_OK}]cleared {removed} file(s)[/{C_OK}]")
            pause()

        elif choice in ("b", "back", "q", ""):
            return


def print_summary(
    meta: BatchMeta, res: BatchResult, filepath: Path, new_saved: int, total_saved: int
) -> None:
    w = ui_width()
    checked_n = len(res.checked_ok)
    avail_n = len(res.available)
    rps = checked_n / max(res.elapsed_sec, 0.05)
    hit_pct = (avail_n / checked_n * 100.0) if checked_n > 0 else 0.0

    border = C_WARN if res.stopped_early else (C_OK if avail_n > 0 else C_BORDER)
    tbl = Table(box=box.SIMPLE, show_header=False, width=w - 4, padding=(0, 1))
    tbl.add_column("k", style=C_MUTED, width=18)
    tbl.add_column("v")

    tbl.add_row("mode", f"[bold white]{meta.mode_label}[/bold white]")
    tbl.add_row("charset", meta.charset_label)
    tbl.add_row("proxy", meta.proxy_mode)
    tbl.add_row("checked", f"{checked_n:,} in {res.elapsed_sec:.1f}s ({rps:.1f}/s • {res.avg_ms}ms)")
    tbl.add_row("available", f"[bold {C_OK}]{avail_n:,}[/bold {C_OK}] [{C_MUTED}]({hit_pct:.1f}%)[/{C_MUTED}]")
    tbl.add_row("taken", f"{len(res.taken):,}")
    tbl.add_row(
        "bandwidth",
        f"~{res.mb_used:.2f} MB  •  ${res.est_cost_usd:.4f}  •  {res.tunnels_opened} tunnel(s)",
    )
    if res.invalid:
        tbl.add_row("invalid", f"[{C_WARN}]{len(res.invalid):,}[/{C_WARN}]")
    if res.rate_limited or res.errors:
        tbl.add_row("rl / err", f"[{C_ERR}]{len(res.rate_limited)} / {len(res.errors)}[/{C_ERR}]")
    if res.retries_total > 0:
        tbl.add_row("retries", f"[{C_MUTED}]{res.retries_note}[/{C_MUTED}]")
    tbl.add_row(
        "saved",
        f"results/{filepath.name}  ([{C_OK}]+{new_saved}[/{C_OK}] new • {total_saved:,} total)",
    )
    if res.available:
        top_preview = ", ".join(f"[{score_username(u)[0]}] {u}" for u in res.available[:8])
        tbl.add_row("top hits", f"[bold {C_OK}]{top_preview}[/bold {C_OK}]")
    if res.stopped_early and res.stop_reason:
        tbl.add_row("notice", f"[{C_WARN}]{res.stop_reason}[/{C_WARN}]")

    console.print("")
    console.print(
        Panel(
            tbl,
            title=f"[bold {border}]summary[/bold {border}]",
            title_align="left",
            border_style=border,
            box=box.ROUNDED,
            width=w,
        )
    )


def execute_batch_and_report(
    candidates: List[str],
    meta: BatchMeta,
    cfg: dict,
    workers_override: Optional[int] = None,
    burst_override: Optional[int] = None,
    max_mb_override: Optional[float] = None,
) -> None:
    console.print("")
    res, writer = run_coro(
        run_batch(
            candidates,
            meta,
            cfg,
            workers_override=workers_override,
            burst_override=burst_override,
            max_mb_override=max_mb_override,
        )
    )
    print_summary(meta, res, writer.filepath, writer.new_saved, writer.total_saved)

    if cfg.get("webhook_url"):
        ok, msg = run_coro(
            send_webhook_report(
                cfg["webhook_url"], meta, res, writer.filepath, writer.new_saved, writer.total_saved
            )
        )
        col = C_OK if ok else C_ERR
        console.print(f"  [{col}]webhook: {msg}[/{col}]")


def handle_cli_args(args: argparse.Namespace, cfg: dict) -> bool:
    proxy_mode = cfg.get("proxy_mode", "none")

    if args.watch:
        targets: List[str] = []
        for p in args.watch.split(","):
            if not p.strip():
                continue
            ok, clean, err = validate_username(p)
            if ok and clean not in targets:
                targets.append(clean)
            elif not ok:
                console.print(f"[{C_ERR}]skip {p.strip()}: {err}[/{C_ERR}]")
        if not targets:
            return True
        min_iv = 30 if proxy_mode == "none" else 15
        iv = max(min_iv, int(args.interval or 60))
        run_coro(run_watchlist_monitor(targets[:10], iv, cfg))
        return True

    candidates: List[str] = []
    meta: Optional[BatchMeta] = None

    if args.check:
        seen: Set[str] = set()
        for p in args.check.split(","):
            if not p.strip():
                continue
            ok, clean, err = validate_username(p)
            if ok and clean not in seen:
                seen.add(clean)
                candidates.append(clean)
            elif not ok:
                console.print(f"[{C_ERR}]skip {p.strip()}: {err}[/{C_ERR}]")
        if not candidates:
            return True
        meta = BatchMeta("Specific username(s)", "User-provided", "specific_usernames", len(candidates), proxy_mode, True)

    elif args.pattern:
        ok, slots, err = parse_pattern(args.pattern)
        if not ok:
            console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
            return True
        safe_mask = re.sub(r"[^A-Za-z0-9_.-]+", "", args.pattern)
        profile_key = f"pattern_{safe_mask}"
        already = load_checked_history(profile_key)
        count = max(1, int(args.count or 25))
        candidates, _, _ = generate_pattern_candidates(slots, count, already)
        if not candidates:
            console.print(f"[{C_WARN}]no unchecked candidates remaining for {args.pattern}[/{C_WARN}]")
            return True
        meta = BatchMeta(f"Pattern ({args.pattern})", f"Mask {args.pattern}", profile_key, len(candidates), proxy_mode, False)

    elif args.length:
        length = int(args.length)
        if not (2 <= length <= 32):
            console.print(f"[{C_ERR}]--length must be 2-32[/{C_ERR}]")
            return True
        parsed_cs = parse_charset_selection(args.charset or "1")
        if parsed_cs is None:
            return True
        charset, charset_label, charset_slug = parsed_cs
        profile_key = f"{length}char_{charset_slug}"
        already = load_checked_history(profile_key)
        count = max(1, int(args.count or 25))
        candidates, _, _ = generate_candidates(length, charset, count, already)
        if not candidates:
            console.print(f"[{C_WARN}]no unchecked candidates remaining[/{C_WARN}]")
            return True
        meta = BatchMeta(f"{length}-character", charset_label, profile_key, len(candidates), proxy_mode, False)

    elif args.wordlist:
        path = Path(args.wordlist).expanduser()
        if not path.is_file():
            console.print(f"[{C_ERR}]file not found: {path}[/{C_ERR}]")
            return True
        valid_pool, _, profile_key = load_wordlist_file(path)
        already = load_checked_history(profile_key)
        remaining = [u for u in valid_pool if u not in already]
        if not remaining:
            console.print(f"[{C_WARN}]no unchecked names left in {path.name}[/{C_WARN}]")
            return True
        count = max(1, min(int(args.count or len(remaining)), len(remaining)))
        candidates = remaining[:count]
        meta = BatchMeta(f"Wordlist ({path.name})", "File", profile_key, len(candidates), proxy_mode, False)
    else:
        return False

    assert meta is not None
    execute_batch_and_report(
        candidates,
        meta,
        cfg,
        workers_override=args.workers,
        burst_override=args.burst,
        max_mb_override=args.max_mb,
    )
    return True


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="dc-checker", description="High-throughput Discord username checker")
    p.add_argument("-v", "--version", action="version", version="dc-checker 0.4.1-beta")
    p.add_argument("--check", help="Comma-separated specific usernames to check")
    p.add_argument("--pattern", help="Pattern mask (e.g. KVKV, KVCKV, L.LL, x_LL)")
    p.add_argument("--length", type=int, help="Random username length (2-32)")
    p.add_argument("--charset", default="1", help="Charset keys for --length (e.g. 1, 12, 123, all)")
    p.add_argument("--wordlist", help="Path to .txt wordlist file")
    p.add_argument("--watch", help="Comma-separated usernames to monitor for drops")
    p.add_argument("--interval", type=int, default=60, help="Watchlist poll interval in seconds")
    p.add_argument("--count", type=int, help="Number of usernames to check")
    p.add_argument("--workers", type=int, help="Override worker concurrency")
    p.add_argument("--burst", type=int, help="Override HTTP/2 checks per IP before rotating (1-15)")
    p.add_argument("--max-mb", type=float, dest="max_mb", help="Hard proxy bandwidth cap in MB")
    return p


def main() -> None:
    ensure_dirs()
    cfg = load_config()
    args = build_arg_parser().parse_args()
    if handle_cli_args(args, cfg):
        return

    while True:
        render_header(cfg)
        w = ui_width()
        proxy_mode = cfg.get("proxy_mode", "none")

        menu = Table.grid(padding=(0, 2))
        menu.add_column(style=f"bold {C_ACCENT}", width=4)
        menu.add_column(style="bold white", width=24)
        menu.add_column(style=C_MUTED)

        menu.add_row("1", "2-character", "multi-choice charset + count")
        menu.add_row("2", "3-character", "multi-choice charset + count")
        menu.add_row("3", "4-character", "multi-choice charset + count")
        menu.add_row("4", "Specific username(s)", "instant check (comma-separated)")
        menu.add_row("5", "Pattern / Pronounceable", "KVKV, KVCKV, L.LL, custom masks")
        menu.add_row("6", "Wordlist file", "scan .txt list with auto-resume")
        menu.add_row("7", "Watchlist monitor", "poll targets + instant drop alert")
        menu.add_row("8", "Custom length (5-32)", "any valid Discord length")
        menu.add_row("", "", "")
        menu.add_row("r", "Results", "ranked hits [S/A/B/C] + clipboard")
        menu.add_row("s", "Settings", "proxy, burst, MB cap, webhook, speed")
        menu.add_row("q", "Quit", "")

        console.print(
            Panel(
                menu,
                border_style=C_BORDER,
                box=box.ROUNDED,
                width=w,
                padding=(0, 1),
            )
        )

        choice = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] ").strip().lower()

        if choice in ("q", "quit", "exit"):
            return
        if choice in ("r", "results"):
            results_viewer()
            continue
        if choice in ("s", "settings"):
            settings_menu(cfg)
            continue

        if choice == "7":
            raw_watch = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] targets to watch (comma-separated, max 10): ").strip()
            if not raw_watch:
                continue
            targets: List[str] = []
            for p in raw_watch.split(","):
                if not p.strip():
                    continue
                ok, clean, err = validate_username(p)
                if ok and clean not in targets:
                    targets.append(clean)
                elif not ok:
                    console.print(f"  [{C_ERR}]skip {p.strip()}: {err}[/{C_ERR}]")
            targets = targets[:10]
            if not targets:
                pause()
                continue
            min_iv = 30 if proxy_mode == "none" else 15
            raw_iv = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] interval seconds (min {min_iv}, default 60): ").strip()
            iv = int(raw_iv) if raw_iv.isdigit() and int(raw_iv) >= min_iv else 60
            run_coro(run_watchlist_monitor(targets, iv, cfg))
            pause()
            continue

        candidates: List[str] = []
        meta: Optional[BatchMeta] = None

        if choice == "4":
            raw_names = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] username(s) (comma-separated): ").strip()
            if not raw_names:
                continue
            seen: Set[str] = set()
            for part in raw_names.split(","):
                pc = part.strip()
                if not pc:
                    continue
                ok, clean, err = validate_username(pc)
                if not ok:
                    console.print(f"  [{C_ERR}]skip {pc}: {err}[/{C_ERR}]")
                elif clean not in seen:
                    seen.add(clean)
                    candidates.append(clean)
            if not candidates:
                pause()
                continue
            meta = BatchMeta(
                mode_label="Specific username(s)",
                charset_label="User-provided",
                profile_key="specific_usernames",
                requested_count=len(candidates),
                proxy_mode=proxy_mode,
                is_specific=True,
            )

        elif choice == "5":
            parsed = prompt_pattern()
            if not parsed:
                continue
            mask, slots = parsed
            safe_mask = re.sub(r"[^A-Za-z0-9_.-]+", "", mask)
            profile_key = f"pattern_{safe_mask}"
            already = load_checked_history(profile_key)
            total_possible = count_pattern_combinations(slots)
            remaining = max(0, total_possible - len(already))
            if remaining <= 0:
                console.print(f"[{C_WARN}]all {total_possible:,} combinations for {mask} already checked[/{C_WARN}]")
                pause()
                continue
            count = prompt_count(remaining, total_possible, len(already), proxy_mode)
            candidates, _, _ = generate_pattern_candidates(slots, count, already)
            if not candidates:
                pause()
                continue
            meta = BatchMeta(
                mode_label=f"Pattern ({mask})",
                charset_label=f"Mask {mask}",
                profile_key=profile_key,
                requested_count=len(candidates),
                proxy_mode=proxy_mode,
                is_specific=False,
            )

        elif choice == "6":
            picked = prompt_wordlist(proxy_mode)
            if not picked:
                continue
            candidates, meta = picked

        elif choice in ("1", "2", "3", "8"):
            if choice == "1":
                length = 2
            elif choice == "2":
                length = 3
            elif choice == "3":
                length = 4
            else:
                raw_len = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] length (5-32): ").strip()
                if not raw_len.isdigit() or not (5 <= int(raw_len) <= 32):
                    console.print(f"[{C_ERR}]enter 5-32[/{C_ERR}]")
                    pause()
                    continue
                length = int(raw_len)

            charset, charset_label, charset_slug = prompt_charset(length)
            profile_key = f"{length}char_{charset_slug}"
            already = load_checked_history(profile_key)
            total_possible = max_valid_combinations(length, charset)
            remaining = max(0, total_possible - len(already))
            if remaining <= 0:
                console.print(f"[{C_WARN}]all {total_possible:,} combinations already checked[/{C_WARN}]")
                pause()
                continue
            count = prompt_count(remaining, total_possible, len(already), proxy_mode)
            candidates, _, _ = generate_candidates(length, charset, count, already)
            if not candidates:
                pause()
                continue
            meta = BatchMeta(
                mode_label=f"{length}-character",
                charset_label=charset_label,
                profile_key=profile_key,
                requested_count=len(candidates),
                proxy_mode=proxy_mode,
                is_specific=False,
            )
        else:
            continue

        assert meta is not None
        execute_batch_and_report(candidates, meta, cfg)
        pause()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
