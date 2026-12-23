"""Zero-dependency localhost Web GUI for dc-checker v0.5.0-beta."""

import asyncio
import json
import queue
import re
import shutil
import subprocess
import threading
import time
import webbrowser
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import quote, unquote, urlparse

from core.cache import clear_all_cache, get_cache_counts, reset_taken
from core.config import (
    RESULTS_DIR,
    VERSION,
    WORDLISTS_DIR,
    copy_to_clipboard,
    export_hits_csv,
    export_hits_json,
    get_all_saved_hits,
    get_cached_stats,
    is_valid_webhook_url,
    load_config,
    load_proxy_list,
    mask_url,
    normalize_proxy_line,
    read_hits_file,
    save_config,
    save_proxy_list,
)
from core.dictionaries import (
    ensure_full_english_dict,
    estimate_dictionary_pool,
    get_category_meta,
    get_dictionary_candidates,
    get_dictionary_stats,
)
from core.engine import (
    HAS_CURL_CFFI,
    HAS_UVLOOP,
    BatchMeta,
    probe_gateway_multi,
    probe_single_proxy,
    run_batch,
    run_coro,
    run_watchlist_monitor,
    send_webhook_report,
    send_plain_hits_webhook,
    send_webhook_test,
    validate_all_proxies,
)
from core.generators import (
    PATTERN_PRESETS,
    VARIANT_MODES,
    clear_checked_history,
    count_blocked_for_length,
    count_blocked_for_pattern,
    count_pattern_combinations,
    estimate_bandwidth,
    filter_specific_usernames,
    iter_length_candidates,
    iter_pattern_candidates,
    max_valid_combinations,
    generate_candidates,
    generate_pattern_candidates,
    load_checked_history,
    load_wordlist_file,
    parse_charset_selection,
    parse_pattern,
    score_username,
    sort_by_rarity,
    validate_username,
)


class EventBus:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: Set[queue.Queue] = set()

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=40)
        with self._lock:
            self._subs.add(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            self._subs.discard(q)

    def publish(self, event_type: str, payload: Dict[str, Any]) -> None:
        msg = f"event: {event_type}\ndata: {json.dumps(payload)}\n\n".encode("utf-8")
        with self._lock:
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(msg)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(msg)
                except Exception:
                    pass


class JobManager:
    def __init__(self, bus: EventBus) -> None:
        self.bus = bus
        self._lock = threading.Lock()
        self.scan_state: Dict[str, Any] = {"status": "idle"}
        self.watch_state: Dict[str, Any] = {"running": False, "round": 0, "interval": 60, "items": []}
        self._scan_loop: Optional[asyncio.AbstractEventLoop] = None
        self._scan_stop: Optional[asyncio.Event] = None
        self._scan_thread: Optional[threading.Thread] = None
        self._watch_loop: Optional[asyncio.AbstractEventLoop] = None
        self._watch_stop: Optional[asyncio.Event] = None
        self._watch_thread: Optional[threading.Thread] = None

    def is_scanning(self) -> bool:
        with self._lock:
            return self._scan_thread is not None and self._scan_thread.is_alive()

    def is_watching(self) -> bool:
        with self._lock:
            return self._watch_thread is not None and self._watch_thread.is_alive()

    def start_scan(
        self,
        candidates: Iterable[str],
        meta: BatchMeta,
        cfg: Dict[str, Any],
        workers_override: Optional[int] = None,
        burst_override: Optional[int] = None,
        max_mb_override: Optional[float] = None,
        force_direct: bool = False,
        total_expected: Optional[int] = None,
    ) -> Tuple[bool, str]:
        total_n = total_expected if total_expected is not None else (len(candidates) if isinstance(candidates, (list, tuple, set)) else meta.requested_count)
        with self._lock:
            if self._scan_thread is not None and self._scan_thread.is_alive():
                return False, "A scan is already running. Stop it first."

            def runner() -> None:
                async def _job() -> None:
                    loop = asyncio.get_running_loop()
                    stop_ev = asyncio.Event()
                    with self._lock:
                        self._scan_loop = loop
                        self._scan_stop = stop_ev

                    def on_upd(snap: Dict[str, Any]) -> None:
                        with self._lock:
                            self.scan_state = snap
                        self.bus.publish("scan", snap)

                    res, writer = await run_batch(
                        candidates,
                        meta,
                        cfg,
                        workers_override=workers_override,
                        burst_override=burst_override,
                        max_mb_override=max_mb_override,
                        force_direct=force_direct,
                        on_update=on_upd,
                        external_stop=stop_ev,
                        install_sigint=False,
                        total_expected=total_n,
                    )
                    wh_msg = ""
                    if cfg.get("webhook_url"):
                        _, wh_msg = await send_webhook_report(
                            cfg["webhook_url"], meta, res, writer.filepath, writer.new_saved, writer.total_saved
                        )
                    summary = {
                        "status": "stopped" if res.stopped_early else "finished",
                        "mode_label": meta.mode_label,
                        "charset_label": meta.charset_label,
                        "profile_key": meta.profile_key,
                        "proxy_mode": meta.proxy_mode,
                        "done": res.completed_count or len(res.checked_ok),
                        "total": total_n,
                        "checked": len(res.checked_ok),
                        "available": len(res.available),
                        "taken": len(res.taken),
                        "invalid": len(res.invalid),
                        "errors": len(res.rate_limited) + len(res.errors),
                        "retries": res.retries_total,
                        "retries_note": res.retries_note,
                        "rate_rps": round(len(res.checked_ok) / max(res.elapsed_sec, 0.05), 2),
                        "avg_ms": res.avg_ms,
                        "mb_used": round(res.mb_used, 3),
                        "cost_usd": round(res.est_cost_usd, 4),
                        "elapsed_sec": round(res.elapsed_sec, 1),
                        "eta_sec": 0.0,
                        "tunnels": res.tunnels_opened,
                        "saved_file": writer.filepath.name,
                        "new_saved": writer.new_saved,
                        "total_saved": writer.total_saved,
                        "webhook": wh_msg,
                        "stop_reason": res.stop_reason,
                        "live_hits": [
                            {"username": u, "tier": score_username(u)[0], "score": score_username(u)[1]}
                            for u in res.available[:40]
                        ],
                    }
                    with self._lock:
                        self.scan_state = summary
                    self.bus.publish("scan", summary)

                try:
                    run_coro(_job())
                except Exception as exc:
                    err_snap = {"status": "error", "stop_reason": str(exc)}
                    with self._lock:
                        self.scan_state = err_snap
                    self.bus.publish("scan", err_snap)
                finally:
                    with self._lock:
                        self._scan_loop = None
                        self._scan_stop = None

            t = threading.Thread(target=runner, daemon=True)
            self._scan_thread = t
            t.start()
            return True, "started"

    def stop_scan(self) -> None:
        with self._lock:
            loop = self._scan_loop
            ev = self._scan_stop
        if loop is not None and ev is not None:
            try:
                loop.call_soon_threadsafe(ev.set)
            except Exception:
                pass

    def start_watch(self, targets: List[str], interval_sec: int, cfg: Dict[str, Any]) -> Tuple[bool, str]:
        with self._lock:
            if self._watch_thread is not None and self._watch_thread.is_alive():
                return False, "Watchlist is already running."

            def runner() -> None:
                async def _job() -> None:
                    loop = asyncio.get_running_loop()
                    stop_ev = asyncio.Event()
                    with self._lock:
                        self._watch_loop = loop
                        self._watch_stop = stop_ev

                    def on_upd(snap: Dict[str, Any]) -> None:
                        with self._lock:
                            self.watch_state = snap
                        self.bus.publish("watch", snap)

                    await run_watchlist_monitor(
                        targets, interval_sec, cfg, on_update=on_upd, external_stop=stop_ev, install_sigint=False
                    )

                try:
                    run_coro(_job())
                finally:
                    with self._lock:
                        self._watch_loop = None
                        self._watch_stop = None

            t = threading.Thread(target=runner, daemon=True)
            self._watch_thread = t
            t.start()
            return True, "started"

    def stop_watch(self) -> None:
        with self._lock:
            loop = self._watch_loop
            ev = self._watch_stop
        if loop is not None and ev is not None:
            try:
                loop.call_soon_threadsafe(ev.set)
            except Exception:
                pass

    def stop_all(self) -> None:
        self.stop_scan()
        self.stop_watch()


GUI_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>dc-checker</title>
<style>
:root {
  --bg: #0f1117;
  --panel: #161922;
  --panel-2: #1c202c;
  --border: #262b3a;
  --text: #dce3f5;
  --muted: #7f89a6;
  --accent: #7aa2f7;
  --accent-bg: rgba(122, 162, 247, 0.14);
  --ok: #9ece6a;
  --ok-bg: rgba(158, 206, 106, 0.14);
  --warn: #e0af68;
  --err: #f7768e;
  --gold: #f5c2e7;
  --radius: 10px;
  --mono: ui-monospace, "JetBrains Mono", "Fira Code", Menlo, Consolas, monospace;
  --sans: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
  background: var(--bg);
  color: var(--text);
  font-family: var(--sans);
  font-size: 14px;
  line-height: 1.45;
  min-height: 100vh;
  display: flex;
}
aside {
  width: 224px;
  background: var(--panel);
  border-right: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  padding: 18px 14px;
  flex-shrink: 0;
}
.brand {
  padding: 4px 10px 18px;
  border-bottom: 1px solid var(--border);
  margin-bottom: 14px;
}
.brand h1 { font-size: 16px; font-weight: 700; letter-spacing: -0.02em; color: #fff; }
.brand .ver { font-family: var(--mono); font-size: 11px; color: var(--muted); margin-top: 2px; }
nav { display: flex; flex-direction: column; gap: 4px; flex: 1; }
.nav-btn {
  background: transparent;
  border: 1px solid transparent;
  color: var(--muted);
  text-align: left;
  padding: 9px 12px;
  border-radius: 8px;
  font-size: 13.5px;
  font-weight: 500;
  cursor: pointer;
  display: flex;
  justify-content: space-between;
  align-items: center;
  transition: background 0.12s, color 0.12s;
}
.nav-btn:hover { background: var(--panel-2); color: var(--text); }
.nav-btn.active { background: var(--accent-bg); color: var(--accent); border-color: rgba(122, 162, 247, 0.25); }
.sidebar-foot {
  border-top: 1px solid var(--border);
  padding-top: 12px;
  font-family: var(--mono);
  font-size: 11px;
  color: var(--muted);
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 8px;
  border-radius: 999px;
  background: var(--panel-2);
  border: 1px solid var(--border);
  font-family: var(--mono);
  font-size: 11px;
  color: var(--text);
}
.dot { width: 7px; height: 7px; border-radius: 50%; background: var(--muted); }
.dot.ok { background: var(--ok); }
.dot.warn { background: var(--warn); }
main {
  flex: 1;
  padding: 22px 26px;
  overflow-y: auto;
  max-width: 1180px;
}
.tab { display: none; }
.tab.active { display: block; }
h2 { font-size: 18px; font-weight: 600; color: #fff; margin-bottom: 14px; letter-spacing: -0.01em; }
.grid-2 { display: grid; grid-template-columns: 1.08fr 0.92fr; gap: 18px; align-items: start; }
@media (max-width: 920px) { .grid-2 { grid-template-columns: 1fr; } }
.card {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 16px;
  margin-bottom: 16px;
}
.card-title {
  font-size: 12px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--muted);
  margin-bottom: 12px;
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.seg {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
  margin-bottom: 14px;
}
.seg button {
  background: var(--panel-2);
  border: 1px solid var(--border);
  color: var(--muted);
  padding: 7px 12px;
  border-radius: 7px;
  font-size: 13px;
  cursor: pointer;
}
.seg button.active {
  background: var(--accent-bg);
  color: var(--accent);
  border-color: var(--accent);
}
.dict-grid {
  display: grid;
  grid-template-columns: repeat(2, 1fr);
  gap: 8px;
  margin-bottom: 14px;
}
.dict-card {
  background: var(--panel-2);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 9px 11px;
  cursor: pointer;
  transition: border-color 0.12s, background 0.12s;
}
.dict-card:hover { border-color: var(--muted); }
.dict-card.active { border-color: var(--accent); background: var(--accent-bg); }
.dict-card .d-top { display: flex; justify-content: space-between; font-weight: 600; font-size: 13px; color: #fff; }
.dict-card .d-cnt { font-family: var(--mono); font-size: 11px; color: var(--ok); }
.dict-card .d-desc { font-size: 11.5px; color: var(--muted); margin-top: 2px; }
.field { margin-bottom: 11px; }
.field label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 4px; }
.row { display: grid; grid-template-columns: repeat(2, 1fr); gap: 10px; }
.row-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; }
input[type="text"], input[type="number"], input[type="password"], select, textarea {
  width: 100%;
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 7px;
  color: var(--text);
  padding: 8px 10px;
  font-size: 13px;
  font-family: var(--mono);
  outline: none;
}
input:focus, select:focus, textarea:focus { border-color: var(--accent); }
.btn-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 10px; }
.btn {
  background: var(--panel-2);
  border: 1px solid var(--border);
  color: var(--text);
  padding: 8px 14px;
  border-radius: 7px;
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
}
.btn:hover { border-color: var(--muted); }
.btn.primary { background: var(--accent); border-color: var(--accent); color: #0f1117; font-weight: 600; }
.btn.primary:hover { filter: brightness(1.08); }
.btn.danger { background: rgba(247, 118, 142, 0.16); border-color: var(--err); color: var(--err); }
.btn:disabled { opacity: 0.45; cursor: not-allowed; }
.prog-wrap { background: var(--bg); border: 1px solid var(--border); border-radius: 999px; height: 10px; overflow: hidden; margin: 10px 0; }
.prog-bar { height: 100%; width: 0%; background: var(--ok); transition: width 0.15s ease; }
.metrics {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 8px;
  margin-top: 10px;
}
.m-box {
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 8px 10px;
}
.m-box .ml { font-size: 11px; color: var(--muted); }
.m-box .mv { font-family: var(--mono); font-size: 15px; font-weight: 600; color: #fff; margin-top: 2px; }
.mv.ok { color: var(--ok); }
.mv.acc { color: var(--accent); }
.mv.warn { color: var(--warn); }
.mv.err { color: var(--err); }
.hit-list {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  max-height: 290px;
  overflow-y: auto;
  margin-top: 10px;
}
.hit-chip {
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 5px 9px;
  font-family: var(--mono);
  font-size: 12.5px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.hit-chip:hover { border-color: var(--accent); }
.t-S { color: var(--gold); font-weight: 700; }
.t-A { color: var(--ok); font-weight: 700; }
.t-B { color: var(--accent); font-weight: 700; }
.t-C { color: var(--muted); font-weight: 700; }
.log-box {
  margin-top: 10px;
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 9px 11px;
  font-family: var(--mono);
  font-size: 12px;
  color: var(--muted);
  min-height: 76px;
}
.vault-grid { display: grid; grid-template-columns: 260px 1fr; gap: 16px; }
@media (max-width: 820px) { .vault-grid { grid-template-columns: 1fr; } }
.file-item {
  padding: 9px 11px;
  border-radius: 7px;
  border: 1px solid transparent;
  cursor: pointer;
  display: flex;
  justify-content: space-between;
  font-family: var(--mono);
  font-size: 12px;
}
.file-item:hover { background: var(--panel-2); }
.file-item.active { background: var(--accent-bg); border-color: var(--accent); color: #fff; }
table { width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 12.5px; }
th, td { text-align: left; padding: 8px 6px; border-bottom: 1px solid var(--border); }
th { color: var(--muted); font-weight: 500; font-size: 11px; text-transform: uppercase; }
.chk { display: flex; align-items: center; gap: 8px; font-size: 13px; color: var(--text); cursor: pointer; margin: 6px 0; }
.toast {
  position: fixed;
  right: 20px;
  bottom: 20px;
  background: var(--panel-2);
  border: 1px solid var(--accent);
  color: #fff;
  padding: 10px 14px;
  border-radius: 8px;
  font-size: 13px;
  opacity: 0;
  pointer-events: none;
  transition: opacity 0.18s;
}
.toast.show { opacity: 1; }
.muted { color: var(--muted); font-size: 12px; }
</style>
</head>
<body>
<aside>
  <div class="brand">
    <h1>dc-checker</h1>
    <div class="ver" id="verText">v0.5.0-beta</div>
  </div>
  <nav>
    <button class="nav-btn active" data-tab="scan">Scan</button>
    <button class="nav-btn" data-tab="watch">Watchlist</button>
    <button class="nav-btn" data-tab="results">Results Vault <span class="muted" id="navHits">0</span></button>
    <button class="nav-btn" data-tab="settings">Settings</button>
  </nav>
  <div class="sidebar-foot">
    <div class="pill"><span class="dot" id="proxyDot"></span><span id="proxyPill">direct</span></div>
    <div id="engineFoot">engine: loading</div>
    <div id="cacheFoot">taken cache: 0</div>
    <button class="btn" id="shutdownBtn" style="margin-top:4px;font-size:12px;">Quit Server</button>
  </div>
</aside>

<main>
  <section id="tab-scan" class="tab active">
    <h2>Username Scanner</h2>
    <div class="grid-2">
      <div class="card">
        <div class="card-title">Scan Configuration</div>
        <div class="seg" id="modeSeg">
          <button class="active" data-mode="dictionary">Dictionary</button>
          <button data-mode="pattern">Pattern</button>
          <button data-mode="length">Length</button>
          <button data-mode="specific">Specific</button>
          <button data-mode="wordlist">Wordlist</button>
        </div>

        <div id="mode-dictionary">
          <div class="dict-grid" id="dictGrid"></div>
          <div class="row-3">
            <div class="field"><label>Min Length</label><input type="number" id="dMin" value="2" min="2" max="32" /></div>
            <div class="field"><label>Max Length</label><input type="number" id="dMax" value="32" min="2" max="32" /></div>
            <div class="field">
              <label>Variant</label>
              <select id="dVariant"></select>
            </div>
          </div>
          <div class="field"><label>Batch Count</label><input type="number" id="dCount" value="200" min="1" max="50000" /></div>
        </div>

        <div id="mode-pattern" style="display:none;">
          <div class="field">
            <label>Preset</label>
            <select id="pPreset"></select>
          </div>
          <div class="field">
            <label>Mask (K=clean cons, C=cons, V=vowel, L=letter, D=digit, W=a-z0-9, A=all)</label>
            <input type="text" id="pMask" value="KVCKV" />
          </div>
          <div class="field"><label>Batch Count</label><input type="number" id="pCount" value="200" min="1" max="50000" /></div>
        </div>

        <div id="mode-length" style="display:none;">
          <div class="row">
            <div class="field"><label>Length (2-32)</label><input type="number" id="lLen" value="4" min="2" max="32" /></div>
            <div class="field">
              <label>Charset Keys (1=a-z, 2=0-9, 3=_, 4=.)</label>
              <input type="text" id="lCharset" value="123" />
            </div>
          </div>
          <div class="field"><label>Batch Count</label><input type="number" id="lCount" value="200" min="1" max="50000" /></div>
        </div>

        <div id="mode-specific" style="display:none;">
          <div class="field">
            <label>Usernames (comma or newline separated)</label>
            <textarea id="sNames" rows="4" placeholder="name1, name2, name3"></textarea>
          </div>
        </div>

        <div id="mode-wordlist" style="display:none;">
          <div class="field">
            <label>Wordlist File Path (or pick from wordlists/)</label>
            <input type="text" id="wPath" list="wlSuggestions" placeholder="wordlists/my_words.txt" />
            <datalist id="wlSuggestions"></datalist>
          </div>
          <div class="field"><label>Batch Count (0 = all unchecked)</label><input type="number" id="wCount" value="500" min="0" max="100000" /></div>
        </div>

        <div id="checkAllWrap">
          <label class="chk" style="color:var(--accent);font-weight:500;"><input type="checkbox" id="checkAll" /> Check ALL possible combinations (exhaustive, auto-resumes via cache)</label>
          <div id="allEstimate" class="muted" style="display:none;margin:2px 0 8px 22px;font-family:var(--mono);font-size:11.5px;"></div>
        </div>
        <label class="chk" id="skipBurnedWrap"><input type="checkbox" id="skipBurned" checked /> Skip burned common words (exact dictionary)</label>
        <label class="chk"><input type="checkbox" id="ignoreTaken" /> Re-check already-taken usernames (ignore taken cache)</label>
        <label class="chk"><input type="checkbox" id="forceDirect" /> Bypass proxy for this batch (direct IP)</label>
        <div class="btn-row">
          <button class="btn primary" id="startScanBtn">Start Scan</button>
          <button class="btn danger" id="stopScanBtn" disabled>Stop</button>
          <span class="muted" id="scanStatusText">Idle</span>
        </div>
      </div>

      <div class="card">
        <div class="card-title">
          <span>Live Telemetry</span>
          <span class="muted" id="teleMeta">ready</span>
        </div>
        <div class="prog-wrap"><div class="prog-bar" id="progBar"></div></div>
        <div style="display:flex;justify-content:space-between;font-family:var(--mono);font-size:12px;color:var(--muted);">
          <span id="progCount">0 / 0</span>
          <span id="progTime">0.0s • eta 0.0s</span>
        </div>
        <div class="metrics">
          <div class="m-box"><div class="ml">Available</div><div class="mv ok" id="mAvail">0</div></div>
          <div class="m-box"><div class="ml">Taken</div><div class="mv" id="mTaken">0</div></div>
          <div class="m-box"><div class="ml">Rate</div><div class="mv acc" id="mRate">0.0/s</div></div>
          <div class="m-box"><div class="ml">Avg Ping</div><div class="mv" id="mPing">0ms</div></div>
          <div class="m-box"><div class="ml">Errors</div><div class="mv err" id="mErr">0</div></div>
          <div class="m-box"><div class="ml">Retries</div><div class="mv warn" id="mRet">0</div></div>
          <div class="m-box"><div class="ml">Traffic</div><div class="mv" id="mMb">0.00MB</div></div>
          <div class="m-box"><div class="ml">Est Cost</div><div class="mv" id="mCost">$0.000</div></div>
        </div>
        <div class="card-title" style="margin-top:14px;margin-bottom:4px;">
          <span>Available Hits (click to copy)</span>
        </div>
        <div class="hit-list" id="liveHits"><span class="muted">No hits yet.</span></div>
        <div class="log-box" id="liveEvents">Waiting for scan...</div>
      </div>
    </div>
  </section>

  <section id="tab-watch" class="tab">
    <h2>Watchlist Drop Monitor</h2>
    <div class="card">
      <div class="row">
        <div class="field"><label>Targets (comma-separated, max 10)</label><input type="text" id="watchTargets" placeholder="name1, name2" /></div>
        <div class="field"><label>Poll Interval (seconds)</label><input type="number" id="watchInterval" value="60" min="15" max="3600" /></div>
      </div>
      <div class="btn-row">
        <button class="btn primary" id="startWatchBtn">Start Monitor</button>
        <button class="btn danger" id="stopWatchBtn" disabled>Stop Monitor</button>
        <span class="muted" id="watchMeta">Idle</span>
      </div>
    </div>
    <div class="card">
      <table>
        <thead><tr><th>Username</th><th>Status</th><th>Last Checked</th></tr></thead>
        <tbody id="watchBody"><tr><td colspan="3" class="muted">Not monitoring any targets.</td></tr></tbody>
      </table>
    </div>
  </section>

  <section id="tab-results" class="tab">
    <h2>Results Vault</h2>
    <div class="vault-grid">
      <div class="card">
        <div class="card-title"><span>Files</span><button class="btn" id="refreshVaultBtn" style="padding:3px 8px;font-size:11px;">Refresh</button></div>
        <div id="vaultFiles"><span class="muted">Loading...</span></div>
      </div>
      <div class="card">
        <div class="card-title">
          <span id="vaultSelected">Select a file</span>
          <div class="btn-row" style="margin:0;">
            <button class="btn" id="copyVaultBtn" disabled>Copy All</button>
            <button class="btn" id="csvVaultBtn" disabled>Export CSV</button>
            <button class="btn" id="jsonVaultBtn" disabled>Export JSON</button>
          </div>
        </div>
        <div class="row" style="margin-bottom:10px;">
          <input type="text" id="vaultSearch" placeholder="Filter usernames..." />
          <div class="seg" id="tierFilter" style="margin:0;">
            <button class="active" data-tier="ALL">All</button>
            <button data-tier="S">S</button>
            <button data-tier="A">A</button>
            <button data-tier="B">B</button>
            <button data-tier="C">C</button>
          </div>
        </div>
        <div class="hit-list" id="vaultHits" style="max-height:460px;"><span class="muted">Pick a result file on the left.</span></div>
      </div>
    </div>
  </section>

  <section id="tab-settings" class="tab">
    <h2>Settings</h2>
    <div class="grid-2">
      <div class="card">
        <div class="card-title">Proxy &amp; Webhook</div>
        <div class="field">
          <label>Proxy Mode</label>
          <select id="cfgProxyMode">
            <option value="none">direct (no proxy)</option>
            <option value="gateway">gateway (rotating residential)</option>
            <option value="list">list (proxies.txt)</option>
          </select>
        </div>
        <div class="field">
          <label>Rotating Gateway URL (leave blank to keep current: <span id="gwMasked">not set</span>)</label>
          <input type="password" id="cfgGateway" placeholder="http://user:pass@gw.dataimpulse.com:823" />
        </div>
        <div class="field">
          <label>Summary Webhook URL (batch reports • leave blank to keep: <span id="whMasked">not set</span>)</label>
          <input type="password" id="cfgWebhook" placeholder="https://discord.com/api/webhooks/..." />
        </div>
        <div class="field">
          <label style="color:var(--ok);">Hits-Only Live Webhook (raw available usernames only • auto-sends all saved on save • current: <span id="hitsWhMasked">not set</span>)</label>
          <input type="password" id="cfgHitsWebhook" placeholder="https://discord.com/api/webhooks/..." />
        </div>
        <div class="btn-row">
          <button class="btn" id="testProxyBtn">Test Proxy (3 IPs)</button>
          <button class="btn" id="testWebhookBtn">Test Summary Hook</button>
          <button class="btn" id="syncHitsWhBtn">Send All Saved Hits</button>
          <button class="btn danger" id="clearHitsWhBtn">Clear Hits Hook</button>
          <button class="btn" id="cacheDictBtn">Cache 370k Dict</button>
        </div>
        <div class="log-box" id="testOut" style="min-height:48px;">Test output will appear here.</div>
      </div>

      <div class="card">
        <div class="card-title">Performance, Budget &amp; Startup</div>
        <div class="row-3">
          <div class="field"><label>Gateway Workers</label><input type="number" id="cfgWorkers" min="1" max="100" /></div>
          <div class="field"><label>Burst / IP</label><input type="number" id="cfgBurst" min="1" max="15" /></div>
          <div class="field"><label>Timeout (s)</label><input type="number" id="cfgTimeout" min="4" max="30" step="1" /></div>
        </div>
        <div class="row">
          <div class="field"><label>Max MB / Batch (0=unlimited)</label><input type="number" id="cfgMaxMb" min="0" step="1" /></div>
          <div class="field"><label>Proxy Cost ($ / GB)</label><input type="number" id="cfgPrice" min="0" step="0.1" /></div>
        </div>
        <div class="field">
          <label>Default Startup Interface</label>
          <select id="cfgUiPref">
            <option value="ask">Ask every time</option>
            <option value="tui">Always Terminal (TUI)</option>
            <option value="gui">Always Desktop GUI</option>
          </select>
        </div>
        <label class="chk"><input type="checkbox" id="cfgDoubleVerify" /> Smart double-verify short hits on fresh IP</label>
        <label class="chk"><input type="checkbox" id="cfgInstantWh" /> Send instant Discord webhook ping per hit</label>
        <div class="btn-row">
          <button class="btn primary" id="saveCfgBtn">Save Settings</button>
        </div>
        <div class="card-title" style="margin-top:16px;">Global Taken Cache (<span id="cfgCacheStats">0 taken</span>)</div>
        <div class="row">
          <div class="field"><label>Reset Taken Older Than (days)</label><input type="number" id="resetDays" value="7" min="1" step="1" /></div>
          <div class="field" style="display:flex;align-items:flex-end;">
            <button class="btn" id="resetOldTakenBtn" style="width:100%;">Reset Old Takens</button>
          </div>
        </div>
        <div class="btn-row" style="margin-top:4px;">
          <button class="btn danger" id="resetAllTakenBtn">Reset ALL Takens</button>
          <button class="btn danger" id="clearHistBtn">Clear All Cache</button>
        </div>
      </div>
    </div>
  </section>
</main>

<div class="toast" id="toast"></div>

<script>
const $ = (id) => document.getElementById(id);
let activeMode = "dictionary";
let selectedDict = "goth";
let currentVaultFile = "";
let currentVaultRows = [];
let activeTierFilter = "ALL";

function toast(msg) {
  const el = $("toast");
  el.textContent = msg;
  el.classList.add("show");
  clearTimeout(window._tTimer);
  window._tTimer = setTimeout(() => el.classList.remove("show"), 2400);
}

async function api(path, opts = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function copyText(text) {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(() => toast(`Copied: ${text.slice(0, 32)}`)).catch(() => {});
  }
}

document.querySelectorAll(".nav-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".nav-btn").forEach((b) => b.classList.remove("active"));
    document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
    btn.classList.add("active");
    $(`tab-${btn.dataset.tab}`).classList.add("active");
    if (btn.dataset.tab === "results") loadVaultFiles();
  });
});

document.querySelectorAll("#modeSeg button").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("#modeSeg button").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    activeMode = btn.dataset.mode;
    ["dictionary", "pattern", "length", "specific", "wordlist"].forEach((m) => {
      $(`mode-${m}`).style.display = m === activeMode ? "block" : "none";
    });
    $("checkAllWrap").style.display = activeMode === "specific" ? "none" : "block";
    $("skipBurnedWrap").style.display = activeMode === "dictionary" ? "flex" : "none";
    if ($("checkAll").checked) updateEstimate();
  });
});

function buildScanPayload() {
  const payload = {
    mode: activeMode,
    force_direct: $("forceDirect").checked,
    ignore_taken: $("ignoreTaken").checked,
    skip_burned: $("skipBurned").checked,
    check_all: $("checkAll").checked && activeMode !== "specific",
  };
  if (activeMode === "dictionary") {
    payload.category = selectedDict;
    payload.min_len = parseInt($("dMin").value, 10) || 2;
    payload.max_len = parseInt($("dMax").value, 10) || 32;
    payload.variant = $("dVariant").value;
    payload.count = parseInt($("dCount").value, 10) || 200;
  } else if (activeMode === "pattern") {
    payload.mask = $("pMask").value.trim();
    payload.count = parseInt($("pCount").value, 10) || 200;
  } else if (activeMode === "length") {
    payload.length = parseInt($("lLen").value, 10) || 4;
    payload.charset = $("lCharset").value.trim() || "123";
    payload.count = parseInt($("lCount").value, 10) || 200;
  } else if (activeMode === "specific") {
    payload.names = $("sNames").value;
  } else if (activeMode === "wordlist") {
    payload.path = $("wPath").value.trim();
    payload.count = parseInt($("wCount").value, 10) || 0;
  }
  return payload;
}

function syncCountInputs() {
  const isAll = $("checkAll").checked;
  ["dCount", "pCount", "lCount", "wCount"].forEach((id) => {
    $(id).disabled = isAll;
  });
  $("allEstimate").style.display = isAll && activeMode !== "specific" ? "block" : "none";
  if (isAll && activeMode !== "specific") updateEstimate();
}

async function updateEstimate() {
  if (!$("checkAll").checked || activeMode === "specific") return;
  const box = $("allEstimate");
  box.style.display = "block";
  box.style.color = "var(--muted)";
  box.textContent = "Calculating remaining combinations...";
  try {
    const r = await api("/api/estimate", { method: "POST", body: JSON.stringify(buildScanPayload()) });
    const capNote = r.max_mb > 0 && r.est_mb > r.max_mb ? ` • MB cap (${r.max_mb}MB) will auto-stop safely` : "";
    box.style.color = r.remaining > 0 ? "var(--ok)" : "var(--warn)";
    box.textContent = `All remaining: ${r.remaining.toLocaleString()} / ${r.total.toLocaleString()} (~${r.est_mb.toLocaleString()} MB • ~$${r.est_cost.toFixed(3)})${capNote}`;
  } catch (e) {
    box.style.color = "var(--err)";
    box.textContent = e.message;
  }
}

$("checkAll").onchange = syncCountInputs;
["dMin", "dMax", "dVariant", "pMask", "pPreset", "lLen", "lCharset", "wPath", "skipBurned", "ignoreTaken"].forEach((id) => {
  $(id).addEventListener("change", () => { if ($("checkAll").checked) updateEstimate(); });
});

document.querySelectorAll("#tierFilter button").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("#tierFilter button").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    activeTierFilter = btn.dataset.tier;
    renderVaultHits();
  });
});

function renderScanState(s, fromBootstrap = false) {
  if (!s || s.status === "idle") return;
  const running = s.status === "running";
  $("startScanBtn").disabled = running;
  $("stopScanBtn").disabled = !running;
  $("scanStatusText").textContent = s.stop_reason ? `${s.status}: ${s.stop_reason}` : s.status;

  const done = s.done || 0;
  const total = s.total || 0;
  const pct = total > 0 ? Math.min(100, (done / total) * 100) : 0;
  $("progBar").style.width = `${pct.toFixed(1)}%`;
  $("progCount").textContent = `${done.toLocaleString()} / ${total.toLocaleString()}`;
  $("progTime").textContent = `${s.elapsed_sec || 0}s • eta ${s.eta_sec || 0}s`;
  $("teleMeta").textContent = s.engine ? `${s.engine} • ${s.workers || 1}w • b${s.burst_limit || 1}` : (s.proxy_mode || "");

  $("mAvail").textContent = (s.available || 0).toLocaleString();
  $("mTaken").textContent = (s.taken || 0).toLocaleString();
  $("mRate").textContent = `${s.rate_rps || 0}/s`;
  $("mPing").textContent = `${s.avg_ms || 0}ms`;
  $("mErr").textContent = (s.errors || 0).toLocaleString();
  $("mRet").textContent = (s.retries || 0).toLocaleString();
  $("mMb").textContent = `${(s.mb_used || 0).toFixed(2)}MB`;
  $("mCost").textContent = `$${(s.cost_usd || 0).toFixed(3)}`;

  const hits = s.live_hits || [];
  if (hits.length > 0) {
    $("liveHits").innerHTML = "";
    hits.slice().reverse().forEach((h) => {
      const chip = document.createElement("div");
      chip.className = "hit-chip";
      chip.innerHTML = `<span class="t-${h.tier}">[${h.tier}]</span><span>${h.username}</span>`;
      chip.onclick = () => copyText(h.username);
      $("liveHits").appendChild(chip);
    });
  } else if (running) {
    $("liveHits").innerHTML = `<span class="muted">Scanning for available hits...</span>`;
  } else {
    $("liveHits").innerHTML = `<span class="muted">No available hits in this batch.</span>`;
  }

  if (s.recent_events && s.recent_events.length) {
    $("liveEvents").textContent = s.recent_events.join("\n");
  } else if (s.saved_file) {
    const wh = s.webhook ? ` • webhook: ${s.webhook}` : "";
    $("liveEvents").textContent = `Saved +${s.new_saved || 0} new (${s.total_saved || 0} total) to results/${s.saved_file}${wh}`;
    if (!fromBootstrap) bootstrap();
  }
}

function renderWatchState(w) {
  const running = Boolean(w.running);
  $("startWatchBtn").disabled = running;
  $("stopWatchBtn").disabled = !running;
  $("watchMeta").textContent = running ? `Round ${w.round} • every ${w.interval}s` : "Idle";
  const body = $("watchBody");
  if (!w.items || !w.items.length) return;
  body.innerHTML = "";
  w.items.forEach((it) => {
    const tr = document.createElement("tr");
    const col = it.status === "AVAILABLE" ? "var(--ok)" : (it.status === "taken" || it.status === "pending" ? "var(--muted)" : "var(--warn)");
    tr.innerHTML = `<td>${it.username}</td><td style="color:${col};font-weight:600;">${it.status}</td><td class="muted">${it.checked_at}</td>`;
    body.appendChild(tr);
  });
}

async function bootstrap() {
  const d = await api("/api/bootstrap");
  $("verText").textContent = `v${d.version}`;
  $("engineFoot").textContent = `engine: ${d.engine}`;
  $("navHits").textContent = d.vault.hits.toLocaleString();
  if (d.cache) {
    $("cacheFoot").textContent = `taken cache: ${d.cache.taken.toLocaleString()}`;
    $("cfgCacheStats").textContent = `${d.cache.taken.toLocaleString()} taken • ${d.cache.invalid.toLocaleString()} invalid`;
  }

  const pm = d.config.proxy_mode;
  $("proxyDot").className = "dot " + (pm === "none" ? "warn" : "ok");
  $("proxyPill").textContent = pm === "gateway" ? `gateway • ${d.config.concurrency_gateway}w • b${d.config.burst_per_ip}` : pm;

  const grid = $("dictGrid");
  grid.innerHTML = "";
  d.dictionaries.forEach((cat) => {
    const card = document.createElement("div");
    card.className = "dict-card" + (cat.id === selectedDict ? " active" : "");
    const rem = typeof cat.remaining === "number" ? cat.remaining : cat.count;
    const cntCol = rem > 0 ? "var(--ok)" : "var(--muted)";
    card.innerHTML = `<div class="d-top"><span>${cat.name}</span><span class="d-cnt" style="color:${cntCol};">${rem.toLocaleString()} / ${cat.count.toLocaleString()}</span></div><div class="d-desc">${cat.desc}</div>`;
    card.onclick = () => {
      selectedDict = cat.id;
      document.querySelectorAll(".dict-card").forEach((c) => c.classList.remove("active"));
      card.classList.add("active");
      if ($("checkAll").checked) updateEstimate();
    };
    grid.appendChild(card);
  });

  if ($("dVariant").options.length === 0) {
    d.variants.forEach((v) => {
      const opt = document.createElement("option");
      opt.value = v.id;
      opt.textContent = v.label;
      $("dVariant").appendChild(opt);
    });
  }
  if ($("pPreset").options.length === 0) {
    d.patterns.forEach((p) => {
      const opt = document.createElement("option");
      opt.value = p.mask;
      opt.textContent = `${p.mask} — ${p.desc}`;
      $("pPreset").appendChild(opt);
    });
    $("pPreset").onchange = () => { $("pMask").value = $("pPreset").value; };
  }

  $("wlSuggestions").innerHTML = "";
  d.wordlists.forEach((w) => {
    const opt = document.createElement("option");
    opt.value = w;
    $("wlSuggestions").appendChild(opt);
  });

  $("cfgProxyMode").value = d.config.proxy_mode;
  $("gwMasked").textContent = d.config.gateway_masked;
  $("whMasked").textContent = d.config.webhook_masked;
  $("hitsWhMasked").textContent = d.config.hits_webhook_masked || "not set";
  $("cfgWorkers").value = d.config.concurrency_gateway;
  $("cfgBurst").value = d.config.burst_per_ip;
  $("cfgTimeout").value = d.config.gateway_timeout;
  $("cfgMaxMb").value = d.config.max_mb_per_batch;
  $("cfgPrice").value = d.config.price_per_gb;
  $("cfgUiPref").value = d.config.ui_preference;
  $("cfgDoubleVerify").checked = Boolean(d.config.double_verify);
  $("cfgInstantWh").checked = Boolean(d.config.instant_hit_webhook);

  renderScanState(d.scan_state, true);
  renderWatchState(d.watch_state);
}

$("startScanBtn").onclick = async () => {
  try {
    const payload = buildScanPayload();
    $("liveHits").innerHTML = `<span class="muted">Starting scan...</span>`;
    $("liveEvents").textContent = "Initializing workers...";
    const r = await api("/api/scan/start", { method: "POST", body: JSON.stringify(payload) });
    toast(r.skipped_taken ? `Started (${r.count.toLocaleString()} queued, skipped ${r.skipped_taken} taken)` : `Scan started (${r.count.toLocaleString()} queued)`);
  } catch (e) {
    toast(e.message);
  }
};

$("stopScanBtn").onclick = async () => {
  await api("/api/scan/stop", { method: "POST" });
  toast("Stopping scan & saving partial results...");
};

$("startWatchBtn").onclick = async () => {
  try {
    await api("/api/watch/start", {
      method: "POST",
      body: JSON.stringify({
        targets: $("watchTargets").value,
        interval: parseInt($("watchInterval").value, 10) || 60,
      }),
    });
    toast("Watchlist monitor started");
  } catch (e) {
    toast(e.message);
  }
};

$("stopWatchBtn").onclick = async () => {
  await api("/api/watch/stop", { method: "POST" });
  toast("Watchlist stopped");
};

async function loadVaultFiles() {
  const data = await api("/api/results");
  const box = $("vaultFiles");
  box.innerHTML = "";
  if (!data.files.length) {
    box.innerHTML = `<span class="muted">No result files yet.</span>`;
    return;
  }
  data.files.forEach((f) => {
    const el = document.createElement("div");
    el.className = "file-item" + (f.name === currentVaultFile ? " active" : "");
    el.innerHTML = `<span>${f.name}</span><span style="color:var(--ok);">${f.hits}</span>`;
    el.onclick = () => openVaultFile(f.name);
    box.appendChild(el);
  });
}

async function openVaultFile(name) {
  currentVaultFile = name;
  const data = await api(`/api/results/${encodeURIComponent(name)}`);
  currentVaultRows = data.rows || [];
  $("vaultSelected").textContent = `${name} (${currentVaultRows.length} hits)`;
  $("copyVaultBtn").disabled = !currentVaultRows.length;
  $("csvVaultBtn").disabled = !currentVaultRows.length;
  $("jsonVaultBtn").disabled = !currentVaultRows.length;
  loadVaultFiles();
  renderVaultHits();
}

function renderVaultHits() {
  const q = $("vaultSearch").value.trim().toLowerCase();
  const box = $("vaultHits");
  box.innerHTML = "";
  const filtered = currentVaultRows.filter((r) => {
    if (activeTierFilter !== "ALL" && r.tier !== activeTierFilter) return false;
    if (q && !r.username.includes(q)) return false;
    return true;
  });
  if (!filtered.length) {
    box.innerHTML = `<span class="muted">No matching hits.</span>`;
    return;
  }
  filtered.slice(0, 400).forEach((r) => {
    const chip = document.createElement("div");
    chip.className = "hit-chip";
    chip.innerHTML = `<span class="t-${r.tier}">[${r.tier}]</span><span>${r.username}</span>`;
    chip.onclick = () => copyText(r.username);
    box.appendChild(chip);
  });
}

$("vaultSearch").oninput = renderVaultHits;
$("refreshVaultBtn").onclick = loadVaultFiles;
$("copyVaultBtn").onclick = () => {
  const text = currentVaultRows.map((r) => r.username).join("\n") + "\n";
  copyText(text);
};
$("csvVaultBtn").onclick = async () => {
  const r = await api(`/api/results/${encodeURIComponent(currentVaultFile)}/export`, {
    method: "POST",
    body: JSON.stringify({ format: "csv" }),
  });
  toast(`Exported ${r.file}`);
};
$("jsonVaultBtn").onclick = async () => {
  const r = await api(`/api/results/${encodeURIComponent(currentVaultFile)}/export`, {
    method: "POST",
    body: JSON.stringify({ format: "json" }),
  });
  toast(`Exported ${r.file}`);
};

$("saveCfgBtn").onclick = async () => {
  try {
    const hasNewHitsHook = Boolean($("cfgHitsWebhook").value.trim());
    if (hasNewHitsHook) $("testOut").textContent = "Saving hits webhook & sending all saved available hits...";
    const r = await api("/api/settings", {
      method: "POST",
      body: JSON.stringify({
        proxy_mode: $("cfgProxyMode").value,
        gateway_url: $("cfgGateway").value.trim(),
        webhook_url: $("cfgWebhook").value.trim(),
        hits_webhook_url: $("cfgHitsWebhook").value.trim(),
        concurrency_gateway: parseInt($("cfgWorkers").value, 10) || 35,
        burst_per_ip: parseInt($("cfgBurst").value, 10) || 1,
        gateway_timeout: parseFloat($("cfgTimeout").value) || 8.0,
        max_mb_per_batch: parseFloat($("cfgMaxMb").value) || 0.0,
        price_per_gb: parseFloat($("cfgPrice").value) || 1.0,
        ui_preference: $("cfgUiPref").value,
        double_verify: $("cfgDoubleVerify").checked,
        instant_hit_webhook: $("cfgInstantWh").checked,
      }),
    });
    $("cfgGateway").value = "";
    $("cfgWebhook").value = "";
    $("cfgHitsWebhook").value = "";
    await bootstrap();
    const msg = r.message || "Settings saved";
    if (hasNewHitsHook) $("testOut").textContent = msg;
    toast(msg);
  } catch (e) {
    toast(e.message);
  }
};

$("testProxyBtn").onclick = async () => {
  $("testOut").textContent = "Probing proxy...";
  try {
    const r = await api("/api/test/proxy", { method: "POST" });
    $("testOut").textContent = `${r.status} • ${r.ms}ms • ${r.note}`;
  } catch (e) {
    $("testOut").textContent = e.message;
  }
};

$("syncHitsWhBtn").onclick = async () => {
  $("testOut").textContent = "Sending all saved available hits...";
  try {
    const r = await api("/api/hits-webhook/sync", { method: "POST" });
    $("testOut").textContent = r.message;
    toast(r.message);
  } catch (e) {
    $("testOut").textContent = e.message;
    toast(e.message);
  }
};

$("clearHitsWhBtn").onclick = async () => {
  try {
    await api("/api/hits-webhook/clear", { method: "POST" });
    await bootstrap();
    toast("Hits-only webhook cleared");
  } catch (e) {
    toast(e.message);
  }
};

$("testWebhookBtn").onclick = async () => {
  $("testOut").textContent = "Sending test webhook...";
  try {
    const r = await api("/api/test/webhook", { method: "POST" });
    $("testOut").textContent = r.ok ? `OK • ${r.message}` : `ERR • ${r.message}`;
  } catch (e) {
    $("testOut").textContent = e.message;
  }
};

$("cacheDictBtn").onclick = async () => {
  $("testOut").textContent = "Checking/downloading 370k English dictionary...";
  try {
    const r = await api("/api/dictionary/download", { method: "POST" });
    $("testOut").textContent = `${r.message} (${r.count.toLocaleString()} words)`;
    bootstrap();
  } catch (e) {
    $("testOut").textContent = e.message;
  }
};

$("resetAllTakenBtn").onclick = async () => {
  const r = await api("/api/cache/reset-taken", { method: "POST", body: JSON.stringify({ days: null }) });
  toast(`Reset ${r.removed.toLocaleString()} taken username(s)`);
  bootstrap();
};

$("resetOldTakenBtn").onclick = async () => {
  const days = parseFloat($("resetDays").value) || 7;
  const r = await api("/api/cache/reset-taken", { method: "POST", body: JSON.stringify({ days }) });
  toast(`Reset ${r.removed.toLocaleString()} taken older than ${days}d`);
  bootstrap();
};

$("clearHistBtn").onclick = async () => {
  const r = await api("/api/history/clear", { method: "POST" });
  toast(`Cleared ${r.removed.toLocaleString()} cached entries`);
  bootstrap();
};

$("shutdownBtn").onclick = async () => {
  try { await api("/api/shutdown", { method: "POST" }); } catch (_) {}
  document.body.innerHTML = `<div style="margin:auto;font-family:var(--mono);color:var(--muted);">dc-checker GUI server stopped. You can close this window.</div>`;
};

const es = new EventSource("/api/stream");
es.addEventListener("scan", (ev) => renderScanState(JSON.parse(ev.data)));
es.addEventListener("watch", (ev) => renderWatchState(JSON.parse(ev.data)));

bootstrap();
</script>
</body>
</html>"""


def _make_handler(bus: EventBus, jobs: JobManager, server_ref: List[Optional[ThreadingHTTPServer]]) -> Any:
    class GuiHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, data: Dict[str, Any], status: int = HTTPStatus.OK) -> None:
            raw = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/":
                body = GUI_HTML.encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/api/stream":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                sub = bus.subscribe()
                try:
                    while True:
                        try:
                            chunk = sub.get(timeout=15.0)
                            self.wfile.write(chunk)
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                except Exception:
                    pass
                finally:
                    bus.unsubscribe(sub)
                return

            if path == "/api/bootstrap":
                cfg = load_config()
                f_cnt, h_cnt, c_cnt = get_cached_stats()
                eng = ("curl_cffi" if HAS_CURL_CFFI else "httpx") + " + " + ("uvloop" if HAS_UVLOOP else "asyncio")
                self._send_json(
                    {
                        "version": VERSION,
                        "engine": eng,
                        "vault": {"files": f_cnt, "hits": h_cnt, "checked": c_cnt},
                        "cache": get_cache_counts(),
                        "dictionaries": get_dictionary_stats(skip_burned=True),
                        "variants": [{"id": k, "label": v[0]} for k, v in VARIANT_MODES.items()],
                        "patterns": [{"mask": v[0], "desc": v[1]} for v in PATTERN_PRESETS.values()],
                        "wordlists": [f"wordlists/{f.name}" for f in sorted(WORDLISTS_DIR.glob("*.txt"))],
                        "config": {
                            "proxy_mode": cfg.get("proxy_mode", "none"),
                            "gateway_masked": mask_url(cfg.get("gateway_url", "")),
                            "webhook_masked": mask_url(cfg.get("webhook_url", "")),
                            "hits_webhook_masked": mask_url(cfg.get("hits_webhook_url", "")),
                            "concurrency_gateway": int(cfg.get("concurrency_gateway", 35)),
                            "burst_per_ip": int(cfg.get("burst_per_ip", 1)),
                            "gateway_timeout": float(cfg.get("gateway_timeout", 8.0)),
                            "max_mb_per_batch": float(cfg.get("max_mb_per_batch", 25.0)),
                            "price_per_gb": float(cfg.get("price_per_gb", 1.0)),
                            "double_verify": bool(cfg.get("double_verify", True)),
                            "instant_hit_webhook": bool(cfg.get("instant_hit_webhook", False)),
                            "ui_preference": cfg.get("ui_preference", "ask"),
                        },
                        "scan_state": jobs.scan_state,
                        "watch_state": jobs.watch_state,
                    }
                )
                return

            if path == "/api/results":
                files = []
                for f in sorted(RESULTS_DIR.glob("*.txt")):
                    hits = read_hits_file(f)
                    files.append(
                        {
                            "name": f.name,
                            "hits": len(hits),
                            "updated": datetime.fromtimestamp(f.stat().st_mtime).strftime("%Y-%m-%d %H:%M"),
                        }
                    )
                self._send_json({"files": files})
                return

            if path.startswith("/api/results/"):
                fname = Path(unquote(path[len("/api/results/"):])).name
                fpath = RESULTS_DIR / fname
                if not fname.endswith(".txt") or not fpath.is_file():
                    self._send_json({"error": "File not found"}, HTTPStatus.NOT_FOUND)
                    return
                ranked = sort_by_rarity(read_hits_file(fpath))
                rows = [
                    {"username": u, "tier": score_username(u)[0], "score": score_username(u)[1], "length": len(u)}
                    for u in ranked
                ]
                self._send_json({"file": fname, "rows": rows})
                return

            self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
            except Exception:
                self._send_json({"error": "Invalid JSON body"}, HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/scan/stop":
                jobs.stop_scan()
                self._send_json({"ok": True})
                return

            if path == "/api/watch/stop":
                jobs.stop_watch()
                self._send_json({"ok": True})
                return

            if path == "/api/shutdown":
                jobs.stop_all()
                self._send_json({"ok": True})
                srv = server_ref[0]
                if srv is not None:
                    threading.Thread(target=srv.shutdown, daemon=True).start()
                return

            if path == "/api/estimate":
                cfg = load_config()
                mode = str(body.get("mode", "")).strip().lower()
                ignore_taken = bool(body.get("ignore_taken", False))
                skip_burned = bool(body.get("skip_burned", True))
                burst = int(cfg.get("burst_per_ip", 1))
                price = float(cfg.get("price_per_gb", 1.0))
                max_mb = float(cfg.get("max_mb_per_batch", 0.0))

                if mode == "dictionary":
                    cat_id = str(body.get("category", "goth")).strip().lower()
                    min_len = int(body.get("min_len", 2))
                    max_len = int(body.get("max_len", 32))
                    variant = str(body.get("variant", "exact"))
                    tot, rem, err = estimate_dictionary_pool(
                        cat_id, min_len=min_len, max_len=max_len, variant_mode=variant, ignore_taken=ignore_taken, skip_burned=skip_burned
                    )
                    if err:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                elif mode == "pattern":
                    mask = str(body.get("mask", "")).strip()
                    ok, slots, err = parse_pattern(mask)
                    if not ok:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                    tot = count_pattern_combinations(slots)
                    blocked = load_checked_history("", include_taken=not ignore_taken)
                    rem = max(0, tot - count_blocked_for_pattern(slots, blocked))
                elif mode == "length":
                    length = int(body.get("length", 4))
                    if not (2 <= length <= 32):
                        self._send_json({"error": "Length must be 2-32."}, HTTPStatus.BAD_REQUEST)
                        return
                    parsed_cs, err = parse_charset_selection(str(body.get("charset", "123")))
                    if parsed_cs is None:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                    charset, _, _ = parsed_cs
                    tot = max_valid_combinations(length, charset)
                    blocked = load_checked_history("", include_taken=not ignore_taken)
                    rem = max(0, tot - count_blocked_for_length(length, charset, blocked))
                elif mode == "wordlist":
                    raw_path = str(body.get("path", "")).strip()
                    if not raw_path:
                        self._send_json({"error": "Enter a wordlist file path."}, HTTPStatus.BAD_REQUEST)
                        return
                    wpath = Path(raw_path).expanduser()
                    if not wpath.is_absolute():
                        wpath = (WORDLISTS_DIR.parent / raw_path).resolve()
                    if not wpath.is_file():
                        self._send_json({"error": f"Wordlist not found: {raw_path}"}, HTTPStatus.BAD_REQUEST)
                        return
                    valid_pool, _, _ = load_wordlist_file(wpath)
                    blocked = load_checked_history("", include_taken=not ignore_taken)
                    tot = len(valid_pool)
                    rem = sum(1 for u in valid_pool if u not in blocked)
                else:
                    self._send_json({"error": "Unsupported mode for estimate."}, HTTPStatus.BAD_REQUEST)
                    return

                est_mb, est_cost = estimate_bandwidth(rem, burst, price)
                self._send_json({
                    "total": tot,
                    "remaining": rem,
                    "est_mb": round(est_mb, 2),
                    "est_cost": round(est_cost, 4),
                    "max_mb": max_mb,
                })
                return

            if path == "/api/scan/start":
                cfg = load_config()
                mode = str(body.get("mode", "")).strip().lower()
                force_direct = bool(body.get("force_direct", False))
                ignore_taken = bool(body.get("ignore_taken", False))
                skip_burned = bool(body.get("skip_burned", True))
                check_all = bool(body.get("check_all", False))
                pm = "none" if force_direct else cfg.get("proxy_mode", "none")

                candidates: Iterable[str] = []
                total_expected = 0
                skipped_taken_n = 0
                meta: Optional[BatchMeta] = None

                if mode == "dictionary":
                    cat_id = str(body.get("category", "goth")).strip().lower()
                    min_len = int(body.get("min_len", 2))
                    max_len = int(body.get("max_len", 32))
                    variant = str(body.get("variant", "exact"))
                    count = 0 if check_all else max(1, int(body.get("count", 200)))
                    cands, _, rem, pkey, err = get_dictionary_candidates(
                        cat_id,
                        count,
                        min_len=min_len,
                        max_len=max_len,
                        variant_mode=variant,
                        shuffle=True,
                        ignore_taken=ignore_taken,
                        skip_burned=skip_burned,
                        check_all=check_all,
                    )
                    if err:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                    if not cands or rem <= 0:
                        self._send_json({"error": "0 unchecked words left here. Try Clean mix, uncheck Skip burned, or Reset Takens in Settings."}, HTTPStatus.BAD_REQUEST)
                        return
                    candidates = cands
                    total_expected = len(cands)
                    cat_meta = get_category_meta(cat_id)
                    cat_name = cat_meta["name"] if cat_meta else cat_id
                    var_lbl = VARIANT_MODES.get(variant, ("Exact", ""))[0]
                    meta = BatchMeta(f"Dictionary ({cat_name})", f"{var_lbl} • {min_len}-{max_len}ch", pkey, total_expected, pm, False)

                elif mode == "pattern":
                    mask = str(body.get("mask", "")).strip()
                    ok, slots, err = parse_pattern(mask)
                    if not ok:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                    safe_mask = re.sub(r"[^A-Za-z0-9_.-]+", "", mask)
                    pkey = f"pattern_{safe_mask}"
                    already = load_checked_history(pkey, include_taken=not ignore_taken)
                    tot_possible = count_pattern_combinations(slots)
                    remaining = max(0, tot_possible - count_blocked_for_pattern(slots, already))
                    if remaining <= 0:
                        self._send_json({"error": "0 unchecked candidates left (reset takens or enable Re-check)."}, HTTPStatus.BAD_REQUEST)
                        return
                    if check_all:
                        if tot_possible <= 150000:
                            cands, _, _ = generate_pattern_candidates(slots, remaining, already)
                            candidates = cands
                            total_expected = len(cands)
                        else:
                            candidates = iter_pattern_candidates(slots, already)
                            total_expected = remaining
                    else:
                        count = max(1, min(int(body.get("count", 200)), remaining))
                        cands, _, _ = generate_pattern_candidates(slots, count, already)
                        candidates = cands
                        total_expected = len(cands)
                    if total_expected <= 0:
                        self._send_json({"error": "0 unchecked candidates left (reset takens or enable Re-check)."}, HTTPStatus.BAD_REQUEST)
                        return
                    meta = BatchMeta(f"Pattern ({mask})", f"Mask {mask}", pkey, total_expected, pm, False)

                elif mode == "length":
                    length = int(body.get("length", 4))
                    if not (2 <= length <= 32):
                        self._send_json({"error": "Length must be 2-32."}, HTTPStatus.BAD_REQUEST)
                        return
                    parsed_cs, err = parse_charset_selection(str(body.get("charset", "123")))
                    if parsed_cs is None:
                        self._send_json({"error": err}, HTTPStatus.BAD_REQUEST)
                        return
                    charset, charset_label, charset_slug = parsed_cs
                    pkey = f"{length}char_{charset_slug}"
                    already = load_checked_history(pkey, include_taken=not ignore_taken)
                    tot_possible = max_valid_combinations(length, charset)
                    remaining = max(0, tot_possible - count_blocked_for_length(length, charset, already))
                    if remaining <= 0:
                        self._send_json({"error": "0 unchecked candidates left (reset takens or enable Re-check)."}, HTTPStatus.BAD_REQUEST)
                        return
                    if check_all:
                        if tot_possible <= 150000:
                            cands, _, _ = generate_candidates(length, charset, remaining, already)
                            candidates = cands
                            total_expected = len(cands)
                        else:
                            candidates = iter_length_candidates(length, charset, already)
                            total_expected = remaining
                    else:
                        count = max(1, min(int(body.get("count", 200)), remaining))
                        cands, _, _ = generate_candidates(length, charset, count, already)
                        candidates = cands
                        total_expected = len(cands)
                    if total_expected <= 0:
                        self._send_json({"error": "0 unchecked candidates left (reset takens or enable Re-check)."}, HTTPStatus.BAD_REQUEST)
                        return
                    meta = BatchMeta(f"{length}-character", charset_label, pkey, total_expected, pm, False)

                elif mode == "specific":
                    raw_names = str(body.get("names", ""))
                    raw_parts = [p.strip() for p in re.split(r"[\n,]+", raw_names) if p.strip()]
                    cands, skipped_taken, _ = filter_specific_usernames(raw_parts, force_recheck=ignore_taken)
                    skipped_taken_n = len(skipped_taken)
                    if not cands:
                        if skipped_taken_n > 0:
                            self._send_json({"error": f"All {skipped_taken_n} username(s) are already in your Taken cache. Check Re-check already-taken to force."}, HTTPStatus.BAD_REQUEST)
                        else:
                            self._send_json({"error": "Enter at least one valid username."}, HTTPStatus.BAD_REQUEST)
                        return
                    candidates = cands
                    total_expected = len(cands)
                    meta = BatchMeta("Specific username(s)", "User-provided", "specific_usernames", total_expected, pm, True)

                elif mode == "wordlist":
                    raw_path = str(body.get("path", "")).strip()
                    wpath = Path(raw_path).expanduser()
                    if not wpath.is_absolute():
                        wpath = (WORDLISTS_DIR.parent / raw_path).resolve()
                    if not wpath.is_file():
                        self._send_json({"error": f"Wordlist not found: {raw_path}"}, HTTPStatus.BAD_REQUEST)
                        return
                    valid_pool, _, pkey = load_wordlist_file(wpath)
                    already = load_checked_history(pkey, include_taken=not ignore_taken)
                    remaining_list = [u for u in valid_pool if u not in already]
                    if not remaining_list:
                        self._send_json({"error": "0 unchecked usernames left in wordlist (reset takens or enable Re-check)."}, HTTPStatus.BAD_REQUEST)
                        return
                    req_cnt = int(body.get("count", 0))
                    cands = remaining_list if (check_all or req_cnt <= 0) else remaining_list[:req_cnt]
                    candidates = cands
                    total_expected = len(cands)
                    meta = BatchMeta(f"Wordlist ({wpath.name})", "File", pkey, total_expected, pm, False)
                else:
                    self._send_json({"error": f"Unknown mode: {mode}"}, HTTPStatus.BAD_REQUEST)
                    return

                assert meta is not None
                ok, msg = jobs.start_scan(candidates, meta, cfg, force_direct=force_direct, total_expected=total_expected)
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.CONFLICT)
                    return
                self._send_json({"ok": True, "count": total_expected, "skipped_taken": skipped_taken_n})
                return

            if path == "/api/watch/start":
                cfg = load_config()
                raw_t = str(body.get("targets", ""))
                targets: List[str] = []
                for p in re.split(r"[\n,]+", raw_t):
                    if not p.strip():
                        continue
                    ok, clean, _ = validate_username(p)
                    if ok and clean not in targets:
                        targets.append(clean)
                targets = targets[:10]
                if not targets:
                    self._send_json({"error": "Enter at least one valid username to watch."}, HTTPStatus.BAD_REQUEST)
                    return
                iv = max(15, int(body.get("interval", 60)))
                ok, msg = jobs.start_watch(targets, iv, cfg)
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.CONFLICT)
                    return
                self._send_json({"ok": True})
                return

            if path == "/api/settings":
                cfg = load_config()
                pm = str(body.get("proxy_mode", cfg.get("proxy_mode", "none")))
                if pm in ("none", "gateway", "list"):
                    cfg["proxy_mode"] = pm
                gw = str(body.get("gateway_url", "")).strip()
                if gw:
                    norm = normalize_proxy_line(gw)
                    if not norm:
                        self._send_json({"error": "Invalid gateway URL format."}, HTTPStatus.BAD_REQUEST)
                        return
                    cfg["gateway_url"] = norm
                wh = str(body.get("webhook_url", "")).strip()
                if wh:
                    if not is_valid_webhook_url(wh):
                        self._send_json({"error": "Invalid Discord summary webhook URL."}, HTTPStatus.BAD_REQUEST)
                        return
                    cfg["webhook_url"] = wh
                hwh = str(body.get("hits_webhook_url", "")).strip()
                if hwh:
                    if not is_valid_webhook_url(hwh):
                        self._send_json({"error": "Invalid Hits-Only Discord webhook URL."}, HTTPStatus.BAD_REQUEST)
                        return
                    cfg["hits_webhook_url"] = hwh
                    if cfg.get("webhook_url", "").strip() == hwh:
                        cfg["webhook_url"] = ""
                cfg["concurrency_gateway"] = max(1, min(int(body.get("concurrency_gateway", 35)), 100))
                cfg["burst_per_ip"] = max(1, min(int(body.get("burst_per_ip", 1)), 15))
                cfg["gateway_timeout"] = max(4.0, min(float(body.get("gateway_timeout", 8.0)), 30.0))
                cfg["max_mb_per_batch"] = max(0.0, float(body.get("max_mb_per_batch", 25.0)))
                cfg["price_per_gb"] = max(0.0, float(body.get("price_per_gb", 1.0)))
                cfg["double_verify"] = bool(body.get("double_verify", True))
                cfg["instant_hit_webhook"] = bool(body.get("instant_hit_webhook", False))
                pref = str(body.get("ui_preference", "ask"))
                if pref in ("ask", "tui", "gui"):
                    cfg["ui_preference"] = pref
                save_config(cfg)
                msg = "Settings saved"
                if hwh:
                    hits = sort_by_rarity(get_all_saved_hits())
                    if hits:
                        ok_s, s_msg, sent_n = run_coro(send_plain_hits_webhook(hwh, hits))
                        msg = f"Saved • Sent {sent_n:,}/{len(hits):,} saved hits" if ok_s else f"Saved • Backfill error: {s_msg}"
                    else:
                        msg = "Hits-only webhook saved (0 saved hits to send)"
                self._send_json({"ok": True, "message": msg})
                return

            if path == "/api/test/proxy":
                cfg = load_config()
                mode = cfg.get("proxy_mode", "none")
                if mode == "gateway" and cfg.get("gateway_url"):
                    st, ms, note = run_coro(probe_gateway_multi(cfg["gateway_url"], attempts=3))
                else:
                    p_opt = load_proxy_list()[0] if (mode == "list" and load_proxy_list()) else None
                    st, ms, note = run_coro(probe_single_proxy(p_opt))
                self._send_json({"status": st, "ms": ms, "note": note})
                return

            if path == "/api/hits-webhook/sync":
                cfg = load_config()
                hwh = cfg.get("hits_webhook_url", "").strip()
                if not hwh:
                    self._send_json({"error": "No Hits-Only webhook configured."}, HTTPStatus.BAD_REQUEST)
                    return
                hits = sort_by_rarity(get_all_saved_hits())
                if not hits:
                    self._send_json({"ok": True, "message": "No saved available hits to send.", "sent": 0})
                    return
                ok_s, s_msg, sent_n = run_coro(send_plain_hits_webhook(hwh, hits))
                if not ok_s:
                    self._send_json({"error": f"Sent {sent_n}/{len(hits)} before error: {s_msg}"}, HTTPStatus.BAD_GATEWAY)
                    return
                self._send_json({"ok": True, "message": f"Sent all {sent_n:,} saved available hits", "sent": sent_n})
                return

            if path == "/api/hits-webhook/clear":
                cfg = load_config()
                cfg["hits_webhook_url"] = ""
                save_config(cfg)
                self._send_json({"ok": True})
                return

            if path == "/api/test/webhook":
                cfg = load_config()
                ok, msg = run_coro(send_webhook_test(cfg.get("webhook_url", ""), cfg))
                self._send_json({"ok": ok, "message": msg})
                return

            if path == "/api/dictionary/download":
                ok, msg, cnt = ensure_full_english_dict()
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.BAD_GATEWAY)
                    return
                self._send_json({"ok": True, "message": msg, "count": cnt})
                return

            if path == "/api/cache/reset-taken":
                days = body.get("days", None)
                d_val = float(days) if days not in (None, "") else None
                removed = reset_taken(older_than_days=d_val)
                self._send_json({"ok": True, "removed": removed, "counts": get_cache_counts()})
                return

            if path == "/api/history/clear":
                removed = clear_all_cache()
                self._send_json({"ok": True, "removed": removed, "counts": get_cache_counts()})
                return

            if path.startswith("/api/results/") and path.endswith("/export"):
                inner = path[len("/api/results/") : -len("/export")]
                fname = Path(unquote(inner)).name
                fpath = RESULTS_DIR / fname
                if not fname.endswith(".txt") or not fpath.is_file():
                    self._send_json({"error": "File not found"}, HTTPStatus.NOT_FOUND)
                    return
                ranked = sort_by_rarity(read_hits_file(fpath))
                scored = [(u, *score_username(u)) for u in ranked]
                fmt = str(body.get("format", "csv")).lower()
                out = export_hits_json(fpath, scored) if fmt == "json" else export_hits_csv(fpath, scored)
                self._send_json({"ok": True, "file": f"results/{out.name}"})
                return

            self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

    return GuiHandler


def _open_app_window(url: str) -> None:
    for browser in ("chromium", "google-chrome", "brave", "brave-browser", "vivaldi", "microsoft-edge"):
        exe = shutil.which(browser)
        if exe:
            try:
                subprocess.Popen(
                    [exe, f"--app={url}", "--window-size=1180,760"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    start_new_session=True,
                )
                return
            except Exception:
                pass
    xdg = shutil.which("xdg-open")
    if xdg:
        try:
            subprocess.Popen(
                [xdg, url],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            return
        except Exception:
            pass
    webbrowser.open(url)


def create_gui_server(port: int = 0) -> Tuple[ThreadingHTTPServer, str, JobManager]:
    bus = EventBus()
    jobs = JobManager(bus)
    server_ref: List[Optional[ThreadingHTTPServer]] = [None]
    handler = _make_handler(bus, jobs, server_ref)
    srv = ThreadingHTTPServer(("127.0.0.1", port), handler)
    server_ref[0] = srv
    actual_port = srv.server_address[1]
    return srv, f"http://127.0.0.1:{actual_port}", jobs


def launch_gui(port: int = 0, open_browser: bool = True) -> None:
    srv, url, jobs = create_gui_server(port=port)
    print(f"dc-checker v{VERSION} GUI listening on {url} (Ctrl+C to stop)")
    if open_browser:
        threading.Timer(0.25, _open_app_window, args=(url,)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        jobs.stop_all()
        srv.server_close()
