"""UI-agnostic async scanning engine (curl_cffi + uvloop, fallback httpx + asyncio)."""

import asyncio
import json
import random
import signal
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional, Set, Tuple

import httpx

from core.cache import record_batch
from core.config import (
    RESULTS_DIR,
    VERSION,
    invalidate_stats_cache,
    load_proxy_list,
)
from core.generators import (
    append_checked_history,
    score_username,
    sort_by_rarity,
)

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

DISCORD_ENDPOINT = "https://discord.com/api/v9/unique-username/username-attempt-unauthed"
FALLBACK_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)
TLS_HANDSHAKE_EST_BYTES = 10400


def run_coro(coro: Any) -> Any:
    if HAS_UVLOOP and uvloop is not None:
        return uvloop.run(coro)
    return asyncio.run(coro)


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
    unverified_hits: int = 0
    completed_count: int = 0


class StreamingResultsWriter:
    def __init__(self, meta: BatchMeta) -> None:
        self.meta = meta
        self.filepath = RESULTS_DIR / f"{meta.profile_key}.txt"
        self.existing: Set[str] = set()
        self.new_saved: int = 0
        self.batch_header_written: bool = False
        self._pending_hits: List[str] = []
        self._pending_cache: List[Tuple[str, str]] = []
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
        self._pending_cache.append((username, "available"))
        if username not in self.existing:
            self.existing.add(username)
            self._pending_hits.append(username)
            self.new_saved += 1

    def queue_taken(self, username: str) -> None:
        self._pending_cache.append((username, "taken"))

    def queue_invalid(self, username: str) -> None:
        self._pending_cache.append((username, "invalid"))

    def queue_checked(self, username: str) -> None:
        self._pending_cache.append((username, "taken"))

    def maybe_flush(self, force: bool = False) -> None:
        now = time.monotonic()
        if (
            not force
            and len(self._pending_cache) < 25
            and not self._pending_hits
            and (now - self._last_flush) < 2.0
        ):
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
        if self._pending_cache:
            record_batch(self._pending_cache, source=self.meta.profile_key)
            self._pending_cache.clear()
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


def make_client(
    proxy_url: Optional[str], max_clients: int = 4, timeout_sec: float = 12.0
) -> Tuple[Any, bool]:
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
        f"Pool: `{meta.charset_label}`",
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
                "author": {"name": f"dc-checker v{VERSION} • {meta.profile_key}"},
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


async def send_plain_hits_webhook(webhook_url: str, usernames: List[str]) -> Tuple[bool, str, int]:
    if not webhook_url:
        return False, "no hits webhook configured", 0
    clean: List[str] = []
    seen: Set[str] = set()
    for u in usernames:
        s = u.strip()
        if s and s not in seen:
            seen.add(s)
            clean.append(s)
    if not clean:
        return True, "nothing to send", 0

    chunks: List[List[str]] = []
    cur: List[str] = []
    cur_len = 0
    for u in clean:
        add_len = len(u) + (1 if cur else 0)
        if cur and (cur_len + add_len) > 1900:
            chunks.append(cur)
            cur = [u]
            cur_len = len(u)
        else:
            cur.append(u)
            cur_len += add_len
    if cur:
        chunks.append(cur)

    sent_total = 0
    async with httpx.AsyncClient(timeout=20.0) as client:
        for idx, chunk in enumerate(chunks):
            payload = {"content": chr(10).join(chunk)}
            delivered = False
            last_err = "failed"
            for _ in range(5):
                try:
                    resp = await client.post(webhook_url, json=payload)
                    if resp.status_code in (200, 204):
                        sent_total += len(chunk)
                        delivered = True
                        break
                    if resp.status_code == 429:
                        wait = 2.0
                        try:
                            wait = float(resp.json().get("retry_after", 2.0)) + 0.5
                        except Exception:
                            pass
                        await asyncio.sleep(min(wait, 20.0))
                        continue
                    last_err = f"HTTP {resp.status_code}: {resp.text[:140]}"
                    break
                except Exception as exc:
                    last_err = str(exc)
                    await asyncio.sleep(1.0)
            if not delivered:
                return False, last_err, sent_total
            if idx + 1 < len(chunks):
                await asyncio.sleep(0.6)
    return True, "sent", sent_total


class LiveHitsPusher:
    def __init__(self, webhook_url: str) -> None:
        self.webhook_url = webhook_url.strip()
        self.queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
        self._task: Optional[asyncio.Task] = None
        if self.webhook_url:
            self._task = asyncio.create_task(self._worker())

    def push(self, username: str) -> None:
        if self._task is not None and username:
            self.queue.put_nowait(username)

    async def _worker(self) -> None:
        while True:
            first = await self.queue.get()
            if first is None:
                return
            batch: List[str] = [first]
            stop_after = False
            deadline = time.monotonic() + 0.35
            while len(batch) < 40:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    nxt = await asyncio.wait_for(self.queue.get(), timeout=rem)
                except asyncio.TimeoutError:
                    break
                if nxt is None:
                    stop_after = True
                    break
                batch.append(nxt)
            await send_plain_hits_webhook(self.webhook_url, batch)
            if stop_after:
                return

    async def close(self) -> None:
        if self._task is not None:
            self.queue.put_nowait(None)
            try:
                await self._task
            except Exception:
                pass
            self._task = None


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
                "author": {"name": f"dc-checker v{VERSION} • test"},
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


async def verify_hit_fresh(
    username: str,
    proxy_mode: str,
    gateway_url: str,
    proxy_list: List[str],
    timeout_sec: float = 8.0,
) -> Tuple[str, int]:
    """Verify an available hit on a fresh IP -> (confirmed|taken|unverified, tunnels_used)."""
    used = 0
    for _ in range(2):
        p_url: Optional[str] = None
        if proxy_mode == "gateway":
            p_url = gateway_url
        elif proxy_mode == "list" and proxy_list:
            p_url = random.choice(proxy_list)
        client, is_curl = make_client(p_url, max_clients=1, timeout_sec=timeout_sec)
        used += 1
        try:
            resp = await client.post(
                DISCORD_ENDPOINT,
                headers=build_discord_headers(is_curl, close_conn=True),
                json={"username": username},
            )
            if resp.status_code == 200:
                tk = resp.json().get("taken")
                if tk is False:
                    return "confirmed", used
                if tk is True:
                    return "taken", used
        except Exception:
            pass
        finally:
            await close_client(client, is_curl)
    return "unverified", used


async def run_batch(
    candidates: Iterable[str],
    meta: BatchMeta,
    cfg: dict,
    workers_override: Optional[int] = None,
    burst_override: Optional[int] = None,
    max_mb_override: Optional[float] = None,
    force_direct: bool = False,
    on_update: Optional[Callable[[Dict[str, Any]], None]] = None,
    external_stop: Optional[asyncio.Event] = None,
    install_sigint: bool = True,
    total_expected: Optional[int] = None,
) -> Tuple[BatchResult, StreamingResultsWriter]:
    proxy_mode = "none" if force_direct else cfg.get("proxy_mode", "none")
    gateway_url = cfg.get("gateway_url", "").strip()
    proxy_list = load_proxy_list() if proxy_mode == "list" else []

    if proxy_mode == "gateway" and not gateway_url:
        proxy_mode = "none"
    elif proxy_mode == "list" and not proxy_list:
        proxy_mode = "none"

    burst_cfg = burst_override if burst_override is not None else int(cfg.get("burst_per_ip", 1))
    burst_cfg = max(1, min(burst_cfg, 15))
    max_mb = max_mb_override if max_mb_override is not None else float(cfg.get("max_mb_per_batch", 0.0))
    price_per_gb = float(cfg.get("price_per_gb", 1.0))
    gw_timeout = max(4.0, min(float(cfg.get("gateway_timeout", 8.0)), 30.0))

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
    unverified_hits = 0

    live_hits: Deque[Dict[str, Any]] = deque(maxlen=12)
    recent_events: Deque[str] = deque(maxlen=8)
    bg_tasks: Set[asyncio.Task] = set()

    stopped_early = False
    stop_reason = ""
    consecutive_failures = 0
    done_count = 0
    sigint_count = 0
    stop_event = external_stop if external_stop is not None else asyncio.Event()
    state_lock = asyncio.Lock()
    ctrl = AdaptiveController(initial_burst=burst_cfg)
    writer = StreamingResultsWriter(meta)

    double_verify = bool(cfg.get("double_verify", True)) and (proxy_mode != "none")
    instant_wh = bool(cfg.get("instant_hit_webhook", False)) and bool(cfg.get("webhook_url"))
    wh_url = cfg.get("webhook_url", "")
    hits_wh_url = cfg.get("hits_webhook_url", "").strip()
    live_pusher = LiveHitsPusher(hits_wh_url) if hits_wh_url else None

    start_time = time.monotonic()
    last_emit = 0.0
    if total_expected is not None:
        total_n = max(0, int(total_expected))
        cand_iter = iter(candidates)
    elif isinstance(candidates, (list, tuple, set)):
        total_n = len(candidates)
        cand_iter = iter(candidates)
    else:
        mat = list(candidates)
        total_n = len(mat)
        cand_iter = iter(mat)
    iter_exhausted = False

    def pull_next_candidate() -> Optional[str]:
        nonlocal iter_exhausted
        if iter_exhausted or stop_event.is_set():
            return None
        try:
            return next(cand_iter)
        except StopIteration:
            iter_exhausted = True
            return None

    if workers_override is not None and proxy_mode != "none":
        workers = max(1, min(workers_override, total_n))
    elif proxy_mode == "gateway":
        workers = max(1, min(int(cfg.get("concurrency_gateway", 35)), total_n))
    elif proxy_mode == "list":
        workers = max(1, min(int(cfg.get("concurrency_list", 5)), len(proxy_list), total_n))
    else:
        workers = 1

    direct_delay = float(cfg.get("direct_delay", 1.8))
    list_pool = StaticProxyPool(proxy_list, float(cfg.get("list_ip_delay", 1.6))) if proxy_mode == "list" else None
    list_clients: Dict[str, Tuple[Any, bool]] = {}

    direct_client: Any = None
    direct_is_curl = False
    if proxy_mode == "none":
        direct_client, direct_is_curl = make_client(None, max_clients=2, timeout_sec=12.0)
        ctrl.add_tunnel()

    def build_snapshot(status: str = "running") -> Dict[str, Any]:
        elapsed = max(time.monotonic() - start_time, 0.05)
        rps = done_count / elapsed
        eta = (total_n - done_count) / rps if rps > 0.01 else 0.0
        mb = ctrl.mb_used()
        return {
            "status": status,
            "mode_label": meta.mode_label,
            "charset_label": meta.charset_label,
            "profile_key": meta.profile_key,
            "engine": "chrome-h2" if HAS_CURL_CFFI else "httpx",
            "workers": workers,
            "burst_limit": ctrl.burst_limit,
            "done": done_count,
            "total": total_n,
            "available": len(available),
            "taken": len(taken),
            "invalid": len(invalid),
            "errors": len(rate_limited) + len(errors),
            "retries": ctrl.total_retries(),
            "rate_rps": round(rps, 2),
            "avg_ms": ctrl.avg_ms(),
            "mb_used": round(mb, 3),
            "cost_usd": round((mb / 1024.0) * price_per_gb, 4),
            "elapsed_sec": round(elapsed, 1),
            "eta_sec": round(eta, 1),
            "live_hits": list(live_hits),
            "recent_events": list(recent_events),
            "stop_reason": stop_reason,
        }

    def emit(force: bool = False, status: str = "running") -> None:
        nonlocal last_emit
        if on_update is None:
            return
        now = time.monotonic()
        if not force and (now - last_emit) < 0.10:
            return
        last_emit = now
        try:
            on_update(build_snapshot(status))
        except Exception:
            pass

    def spawn_bg(coro: Any) -> None:
        t = asyncio.create_task(coro)
        bg_tasks.add(t)
        t.add_done_callback(bg_tasks.discard)

    tasks: List[asyncio.Task] = []
    loop = asyncio.get_running_loop()
    sigint_installed = False

    def on_sigint() -> None:
        nonlocal sigint_count, stopped_early, stop_reason
        sigint_count += 1
        stopped_early = True
        stop_reason = "Stopped by user (Ctrl+C). Partial results saved."
        stop_event.set()
        if sigint_count >= 2:
            for t in tasks:
                t.cancel()

    if install_sigint:
        try:
            loop.add_signal_handler(signal.SIGINT, on_sigint)
            sigint_installed = True
        except (NotImplementedError, RuntimeError, ValueError):
            pass

    async def drop_list_client(url: str) -> None:
        old_c = list_clients.pop(url, None)
        if old_c is not None:
            await close_client(old_c[0], old_c[1])

    async def worker() -> None:
        nonlocal consecutive_failures, stopped_early, stop_reason, done_count, unverified_hits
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

                username = pull_next_candidate()
                if username is None:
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
                                gw_client, gw_is_curl = make_client(
                                    gateway_url, max_clients=2, timeout_sec=gw_timeout
                                )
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
                                list_clients[proxy_state.url] = make_client(
                                    proxy_state.url, max_clients=2, timeout_sec=12.0
                                )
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
                            ctrl.add_transfer(260 + len(username), len(resp.content) + 420)
                        except Exception as exc:
                            ms = int((time.monotonic() - t0) * 1000)
                            if proxy_mode == "gateway":
                                await rotate_gw()
                            elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                                await list_pool.mark_failed(proxy_state)
                                await drop_list_client(proxy_state.url)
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
                                v_state = "confirmed"
                                if double_verify and (len(username) <= 6 or meta.is_specific) and not stop_event.is_set():
                                    v_state, used_t = await verify_hit_fresh(
                                        username, proxy_mode, gateway_url, proxy_list, gw_timeout
                                    )
                                    for _ in range(used_t):
                                        ctrl.add_tunnel()
                                        ctrl.add_transfer(260 + len(username), 460)
                                async with state_lock:
                                    if v_state in ("confirmed", "unverified"):
                                        if v_state == "unverified":
                                            unverified_hits += 1
                                        available.append(username)
                                        tier, pts = score_username(username)
                                        live_hits.append(
                                            {"username": username, "tier": tier, "score": pts, "verified": v_state == "confirmed"}
                                        )
                                        writer.queue_hit(username)
                                    else:
                                        taken.append(username)
                                        writer.queue_taken(username)
                                        recent_events.append(f"taken {username} (re-verified)")
                                    checked_ok.append(username)
                                    writer.maybe_flush()
                                    consecutive_failures = 0
                                if v_state in ("confirmed", "unverified"):
                                    if live_pusher is not None:
                                        live_pusher.push(username)
                                    if instant_wh:
                                        spawn_bg(send_instant_hit_webhook(wh_url, username, meta.profile_key))
                            elif taken_flag is True:
                                async with state_lock:
                                    taken.append(username)
                                    checked_ok.append(username)
                                    writer.queue_taken(username)
                                    writer.maybe_flush()
                                    recent_events.append(f"taken {username}")
                                    consecutive_failures = 0
                            else:
                                async with state_lock:
                                    errors.append((username, "Bad200"))
                                    consecutive_failures += 1

                            if proxy_mode == "none" and not stop_event.is_set() and not iter_exhausted and (done_count + 1) < total_n:
                                await asyncio.sleep(direct_delay)
                            break

                        if resp.status_code == 400:
                            if is_captcha_response(resp):
                                ctrl.record(True, ms, burst_idx)
                                if proxy_mode == "gateway":
                                    await rotate_gw()
                                elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                                    await list_pool.mark_failed(proxy_state)
                                    await drop_list_client(proxy_state.url)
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
                                writer.queue_invalid(username)
                                writer.maybe_flush()
                                recent_events.append(f"skip  {username} ({reason})")
                                consecutive_failures = 0
                            if proxy_mode == "none" and not stop_event.is_set() and not iter_exhausted and (done_count + 1) < total_n:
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
                                    ctrl.add_retry("429")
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
                                        "Configure proxies in Settings for larger batches."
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

                        if proxy_mode == "gateway":
                            await rotate_gw()
                        elif proxy_mode == "list" and list_pool is not None and proxy_state is not None:
                            await list_pool.mark_failed(proxy_state)
                            await drop_list_client(proxy_state.url)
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
                    emit()
        finally:
            await rotate_gw()

    emit(force=True, status="running")
    try:
        tasks = [asyncio.create_task(worker()) for _ in range(workers)]
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        if sigint_installed:
            try:
                loop.remove_signal_handler(signal.SIGINT)
            except (NotImplementedError, RuntimeError, ValueError):
                pass
        writer.maybe_flush(force=True)
        if live_pusher is not None:
            await live_pusher.close()
        if bg_tasks:
            await asyncio.gather(*list(bg_tasks), return_exceptions=True)
        if direct_client is not None:
            await close_client(direct_client, direct_is_curl)
        if list_clients:
            await asyncio.gather(
                *(close_client(c, ic) for c, ic in list_clients.values()),
                return_exceptions=True,
            )

    if stop_event.is_set() and not stopped_early:
        stopped_early = True
        stop_reason = "Stopped by user. Partial results saved."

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
        unverified_hits=unverified_hits,
        completed_count=done_count,
    )
    emit(force=True, status="stopped" if stopped_early else "finished")
    return res, writer


async def run_watchlist_monitor(
    targets: List[str],
    interval_sec: int,
    cfg: dict,
    on_update: Optional[Callable[[Dict[str, Any]], None]] = None,
    external_stop: Optional[asyncio.Event] = None,
    install_sigint: bool = True,
) -> None:
    proxy_mode = cfg.get("proxy_mode", "none")
    gateway_url = cfg.get("gateway_url", "").strip()
    proxy_list = load_proxy_list() if proxy_mode == "list" else []
    if proxy_mode == "gateway" and not gateway_url:
        proxy_mode = "none"
    elif proxy_mode == "list" and not proxy_list:
        proxy_mode = "none"

    statuses: Dict[str, Tuple[str, str]] = {u: ("pending", "-") for u in targets}
    alerted: Set[str] = set()
    stop_event = external_stop if external_stop is not None else asyncio.Event()
    round_num = 0
    wh_url = cfg.get("webhook_url", "")
    hits_wh_url = cfg.get("hits_webhook_url", "").strip()
    loop = asyncio.get_running_loop()
    sigint_installed = False

    def on_sigint() -> None:
        stop_event.set()

    if install_sigint:
        try:
            loop.add_signal_handler(signal.SIGINT, on_sigint)
            sigint_installed = True
        except (NotImplementedError, RuntimeError, ValueError):
            pass

    def emit(running: bool = True) -> None:
        if on_update is None:
            return
        try:
            on_update(
                {
                    "running": running,
                    "round": round_num,
                    "interval": interval_sec,
                    "items": [
                        {"username": u, "status": statuses[u][0], "checked_at": statuses[u][1]}
                        for u in targets
                    ],
                }
            )
        except Exception:
            pass

    watch_meta = BatchMeta("Watchlist", "Monitored", "watchlist_hits", len(targets), proxy_mode, True)
    watch_writer = StreamingResultsWriter(watch_meta)
    client: Any = None
    is_curl = False
    idx_cursor = 0

    try:
        emit(True)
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
                client, is_curl = make_client(p_url, max_clients=2, timeout_sec=10.0)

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
                            v_state = "confirmed"
                            if proxy_mode != "none":
                                v_state, _ = await verify_hit_fresh(u, proxy_mode, gateway_url, proxy_list)
                            if v_state in ("confirmed", "unverified"):
                                statuses[u] = ("AVAILABLE", now_t)
                                if u not in alerted:
                                    alerted.add(u)
                                    watch_writer.queue_hit(u)
                                    watch_writer.maybe_flush(force=True)
                                    if hits_wh_url:
                                        await send_plain_hits_webhook(hits_wh_url, [u])
                                    if wh_url:
                                        await send_instant_hit_webhook(wh_url, u, "watchlist")
                            else:
                                statuses[u] = ("taken", now_t)
                                record_batch([(u, "taken")], source="watchlist")
                        else:
                            statuses[u] = ("taken", now_t)
                            record_batch([(u, "taken")], source="watchlist")
                    elif resp.status_code == 429:
                        statuses[u] = ("rate-limited", now_t)
                    else:
                        statuses[u] = (f"http {resp.status_code}", now_t)
                except Exception as exc:
                    statuses[u] = (type(exc).__name__, datetime.now().strftime("%H:%M:%S"))
                emit(True)
                if not stop_event.is_set():
                    await asyncio.sleep(1.0)

            for _ in range(interval_sec):
                if stop_event.is_set():
                    break
                await asyncio.sleep(1.0)
    finally:
        if sigint_installed:
            try:
                loop.remove_signal_handler(signal.SIGINT)
            except (NotImplementedError, RuntimeError, ValueError):
                pass
        await close_client(client, is_curl)
        emit(False)
