"""Sleek Rich Terminal UI for dc-checker v0.5.0-beta."""

import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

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
from urllib.parse import quote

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
    load_proxy_list,
    mask_url,
    normalize_proxy_line,
    read_hits_file,
    save_config,
    save_proxy_list,
)
from core.dictionaries import (
    DICT_CATEGORIES,
    ensure_full_english_dict,
    get_dictionary_candidates,
    get_dictionary_stats,
)
from core.engine import (
    HAS_CURL_CFFI,
    HAS_UVLOOP,
    BatchMeta,
    BatchResult,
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
    CHARSET_OPTIONS,
    PATTERN_PRESETS,
    VARIANT_MODES,
    clear_checked_history,
    count_blocked_for_length,
    count_blocked_for_pattern,
    count_pattern_combinations,
    filter_specific_usernames,
    generate_candidates,
    estimate_bandwidth,
    generate_pattern_candidates,
    iter_length_candidates,
    iter_pattern_candidates,
    load_checked_history,
    load_wordlist_file,
    max_valid_combinations,
    parse_charset_selection,
    parse_pattern,
    score_username,
    sort_by_rarity,
    validate_username,
)

# Tokyo Night palette
C_ACCENT = "#7AA2F7"
C_OK = "#9ECE6A"
C_WARN = "#E0AF68"
C_ERR = "#F7768E"
C_MUTED = "#565F89"
C_TEXT = "#C0CAF5"
C_BORDER = "#3B4252"
C_GOLD = "#F5C2E7"

console = Console()


def ui_width() -> int:
    return max(70, min(console.width, 88))


def pause() -> None:
    console.input(f"\n[{C_MUTED}]press enter...[/{C_MUTED}]")


def tier_color(tier: str) -> str:
    if tier == "S":
        return C_GOLD
    if tier == "A":
        return C_OK
    if tier == "B":
        return C_ACCENT
    return C_MUTED


def render_header(cfg: Dict[str, Any]) -> None:
    console.clear()
    w = ui_width()
    proxy_mode = cfg.get("proxy_mode", "none")
    gw_masked = mask_url(cfg.get("gateway_url", ""))
    wh_masked = mask_url(cfg.get("webhook_url", ""))
    plist_len = len(load_proxy_list())
    file_count, saved_hits, hist_total = get_cached_stats()
    burst = int(cfg.get("burst_per_ip", 1))
    gw_w = int(cfg.get("concurrency_gateway", 35))

    if proxy_mode == "gateway":
        proxy_val = f"[{C_OK}]gateway[/{C_OK}] [{C_MUTED}]({gw_masked} • {gw_w}w • b{burst})[/{C_MUTED}]"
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
    hwh_url = cfg.get("hits_webhook_url", "").strip()
    if hwh_url:
        hwh_val = f"[{C_OK}]on[/{C_OK}] [{C_MUTED}]({mask_url(hwh_url)})[/{C_MUTED}]"
        grid.add_row("hits hook", hwh_val)
    grid.add_row("webhook", wh_val)
    taken_cached = get_cache_counts()["taken"]
    grid.add_row(
        "vault",
        f"[bold white]{saved_hits:,}[/bold white] [{C_MUTED}]hits across[/{C_MUTED}] "
        f"[bold white]{file_count}[/bold white] [{C_MUTED}]files  •  {taken_cached:,} taken cached[/{C_MUTED}]",
    )

    console.print(
        Panel(
            grid,
            title=f"[bold {C_ACCENT}]dc-checker[/bold {C_ACCENT}] [{C_MUTED}]v{VERSION}[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
            padding=(0, 1),
        )
    )


def execute_batch_tui(
    candidates: Iterable[str],
    meta: BatchMeta,
    cfg: Dict[str, Any],
    workers_override: Optional[int] = None,
    burst_override: Optional[int] = None,
    max_mb_override: Optional[float] = None,
    force_direct: bool = False,
    total_expected: Optional[int] = None,
) -> None:
    console.print("")
    total_n = total_expected if total_expected is not None else (len(candidates) if isinstance(candidates, (list, tuple, set)) else meta.requested_count)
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
    task_id = progress.add_task("scan", total=total_n)
    snap_box: List[Dict[str, Any]] = [
        {
            "engine": "chrome-h2" if HAS_CURL_CFFI else "httpx",
            "workers": 1,
            "burst_limit": int(cfg.get("burst_per_ip", 1)),
            "done": 0,
            "available": 0,
            "taken": 0,
            "errors": 0,
            "retries": 0,
            "rate_rps": 0.0,
            "avg_ms": 0,
            "mb_used": 0.0,
            "cost_usd": 0.0,
            "live_hits": [],
            "recent_events": [],
        }
    ]

    def on_update(snap: Dict[str, Any]) -> None:
        snap_box[0] = snap
        progress.update(task_id, completed=snap["done"])

    def render_hud() -> Panel:
        s = snap_box[0]
        w = ui_width()
        stats = Table.grid(expand=True)
        stats.add_column()
        stats.add_column(justify="right")
        stats.add_row(
            f"[bold {C_TEXT}]{meta.mode_label}[/bold {C_TEXT}] [{C_MUTED}]• {meta.charset_label}[/{C_MUTED}]",
            f"[{C_MUTED}]{s['engine']} • {s['workers']}w • b{s['burst_limit']}[/{C_MUTED}]",
        )

        err_n = s["errors"]
        ret_n = s["retries"]
        metrics = Table.grid(padding=(0, 2))
        metrics.add_row(
            f"[{C_MUTED}]avail[/{C_MUTED}] [bold {C_OK}]{s['available']:,}[/bold {C_OK}]",
            f"[{C_MUTED}]taken[/{C_MUTED}] [{C_TEXT}]{s['taken']:,}[/{C_TEXT}]",
            f"[{C_MUTED}]err[/{C_MUTED}] [{C_ERR if err_n else C_MUTED}]{err_n:,}[/{C_ERR if err_n else C_MUTED}]",
            f"[{C_MUTED}]ret[/{C_MUTED}] [{C_WARN if ret_n else C_MUTED}]{ret_n:,}[/{C_WARN if ret_n else C_MUTED}]",
            f"[{C_MUTED}]rate[/{C_MUTED}] [{C_ACCENT}]{s['rate_rps']:.1f}/s[/{C_ACCENT}]",
            f"[{C_MUTED}]ping[/{C_MUTED}] [{C_TEXT}]{s['avg_ms']}ms[/{C_TEXT}]",
            f"[{C_TEXT}]{s['mb_used']:.2f}MB[/{C_TEXT}] [{C_MUTED}](${s['cost_usd']:.3f})[/{C_MUTED}]",
        )

        parts: List[Any] = [stats, Text(""), progress, Text(""), metrics]
        hits = s.get("live_hits", [])[-8:]
        events = s.get("recent_events", [])[-4:]
        if hits:
            parts.append(Rule(style=C_BORDER))
            hit_lines = Text()
            for idx, h in enumerate(hits):
                if idx > 0:
                    hit_lines.append("\n")
                t = h["tier"]
                hit_lines.append(f"  [{t}] ", style=f"bold {tier_color(t)}")
                hit_lines.append(h["username"], style="bold white")
            parts.append(hit_lines)
        elif events:
            parts.append(Rule(style=C_BORDER))
            ev_lines = Text()
            for idx, ev in enumerate(events):
                if idx > 0:
                    ev_lines.append("\n")
                ev_lines.append(f"  {ev}", style=C_MUTED)
            parts.append(ev_lines)

        return Panel(
            Group(*parts),
            title=f"[bold {C_ACCENT}]dc-checker v{VERSION}[/bold {C_ACCENT}] [{C_MUTED}]ctrl+c to stop & save[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
            padding=(0, 1),
        )

    async def runner() -> Tuple[BatchResult, Any]:
        with Live(get_renderable=render_hud, console=console, refresh_per_second=8, transient=False) as live:
            res, writer = await run_batch(
                candidates,
                meta,
                cfg,
                workers_override=workers_override,
                burst_override=burst_override,
                max_mb_override=max_mb_override,
                force_direct=force_direct,
                on_update=on_update,
                install_sigint=True,
                total_expected=total_n,
            )
            live.refresh()
            return res, writer

    res, writer = run_coro(runner())
    print_summary(meta, res, writer.filepath, writer.new_saved, writer.total_saved)
    if cfg.get("webhook_url"):
        ok, msg = run_coro(
            send_webhook_report(
                cfg["webhook_url"], meta, res, writer.filepath, writer.new_saved, writer.total_saved
            )
        )
        console.print(f"  [{C_OK if ok else C_ERR}]webhook: {msg}[/{C_OK if ok else C_ERR}]")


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
    tbl.add_row("pool", meta.charset_label)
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


def execute_watchlist_tui(targets: List[str], interval_sec: int, cfg: Dict[str, Any]) -> None:
    snap_box: List[Dict[str, Any]] = [
        {"round": 0, "interval": interval_sec, "items": [{"username": u, "status": "pending", "checked_at": "-"} for u in targets]}
    ]
    seen_avail: Set[str] = set()

    def on_update(snap: Dict[str, Any]) -> None:
        snap_box[0] = snap
        for item in snap.get("items", []):
            if item["status"] == "AVAILABLE" and item["username"] not in seen_avail:
                seen_avail.add(item["username"])
                sys.stdout.write("\a")
                sys.stdout.flush()

    def render_watch() -> Panel:
        s = snap_box[0]
        w = ui_width()
        tbl = Table(box=box.SIMPLE, width=w - 4, show_edge=False)
        tbl.add_column("Username", style="bold white")
        tbl.add_column("Status", width=16)
        tbl.add_column("Checked", style=C_MUTED, justify="right", width=12)
        for item in s["items"]:
            st = item["status"]
            if st == "AVAILABLE":
                st_fmt = f"[bold {C_OK}]AVAILABLE[/bold {C_OK}]"
            elif st in ("taken", "pending"):
                st_fmt = f"[{C_MUTED}]{st}[/{C_MUTED}]"
            else:
                st_fmt = f"[{C_WARN}]{st}[/{C_WARN}]"
            tbl.add_row(item["username"], st_fmt, item["checked_at"])
        rnd = s["round"]
        return Panel(
            tbl,
            title=f"[bold {C_ACCENT}]watchlist[/bold {C_ACCENT}] [{C_MUTED}]round {rnd} • every {interval_sec}s • ctrl+c to stop[/{C_MUTED}]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )

    async def runner() -> None:
        with Live(get_renderable=render_watch, console=console, refresh_per_second=4) as live:
            await run_watchlist_monitor(targets, interval_sec, cfg, on_update=on_update, install_sigint=True)
            live.refresh()

    run_coro(runner())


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
        res, err = parse_charset_selection(raw)
        if res is not None:
            return res
        console.print(f"[{C_ERR}]{err}[/{C_ERR}]")


def prompt_count(
    remaining: int,
    total_possible: int,
    already_n: int,
    proxy_mode: str,
    cfg: Optional[Dict[str, Any]] = None,
) -> int:
    console.print(
        f"  [{C_MUTED}]pool[/{C_MUTED}] {total_possible:,}  •  "
        f"[{C_MUTED}]checked[/{C_MUTED}] {already_n:,}  •  "
        f"[{C_MUTED}]left[/{C_MUTED}] [{C_OK}]{remaining:,}[/{C_OK}]"
    )
    if proxy_mode == "none":
        console.print(f"  [{C_WARN}]direct mode: keep batches small (1-15) to avoid IP rate limits[/{C_WARN}]")
    while True:
        raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] count (1-{remaining:,}, or all): ").strip().lower()
        if raw == "all":
            if remaining > 5000:
                burst = int(cfg.get("burst_per_ip", 1)) if cfg else 1
                price = float(cfg.get("price_per_gb", 1.0)) if cfg else 1.0
                cap = float(cfg.get("max_mb_per_batch", 0.0)) if cfg else 0.0
                mb, cost = estimate_bandwidth(remaining, burst, price)
                cap_note = f"MB cap ({cap:.0f} MB) will auto-stop & save progress." if cap > 0 else "WARNING: MB cap is unlimited."
                console.print(
                    f"  [{C_WARN}]exhaustive all: {remaining:,} combos (~{mb:,.1f} MB • ~${cost:,.2f}). {cap_note}[/{C_WARN}]"
                )
                ans = console.input(f"  [{C_WARN}]proceed? (y/N): [/{C_WARN}]").strip().lower()
                if ans != "y":
                    continue
            return remaining
        if not raw.isdigit():
            console.print(f"[{C_ERR}]enter a positive number or all[/{C_ERR}]")
            continue
        val = int(raw)
        if val <= 0:
            console.print(f"[{C_ERR}]must be at least 1[/{C_ERR}]")
            continue
        if val > remaining:
            console.print(f"[{C_WARN}]capped to {remaining:,} remaining[/{C_WARN}]")
            return remaining
        return val


def prompt_dictionary(proxy_mode: str) -> Optional[Tuple[List[str], BatchMeta]]:
    w = ui_width()
    stats = get_dictionary_stats()
    tbl = Table(box=box.SIMPLE, show_header=True, header_style=C_MUTED, width=w - 4, show_edge=False)
    tbl.add_column("key", style=f"bold {C_ACCENT}", width=4)
    tbl.add_column("category", style="bold white", width=26)
    tbl.add_column("left / total", style=C_OK, justify="right", width=15)
    tbl.add_column("notes", style=C_MUTED)
    for idx, row in enumerate(stats, 1):
        cnt = int(row["count"])
        rem = int(row.get("remaining", cnt))
        col = C_OK if rem > 0 else C_MUTED
        tbl.add_row(str(idx), str(row["name"]), f"[{col}]{rem:,}[/{col}] [{C_MUTED}]/ {cnt:,}[/{C_MUTED}]", str(row["desc"]))

    console.print(
        Panel(
            tbl,
            title="[bold white]english dictionary[/bold white]",
            title_align="left",
            border_style=C_BORDER,
            box=box.ROUNDED,
            width=w,
        )
    )
    pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] category (1-{len(stats)}, blank to cancel): ").strip().lower()
    if not pick:
        return None
    cat_id = ""
    cat_name = ""
    if pick.isdigit() and 1 <= int(pick) <= len(stats):
        chosen = stats[int(pick) - 1]
        cat_id = str(chosen["id"])
        cat_name = str(chosen["name"])
    else:
        for row in stats:
            if pick == str(row["id"]):
                cat_id = str(row["id"])
                cat_name = str(row["name"])
                break
    if not cat_id:
        console.print(f"[{C_ERR}]invalid category[/{C_ERR}]")
        pause()
        return None

    if cat_id == "all":
        console.print(f"  [{C_MUTED}]loading full English dictionary (~370k words)...[/{C_MUTED}]")
        ok, msg, _ = ensure_full_english_dict()
        if not ok:
            console.print(f"[{C_ERR}]{msg}[/{C_ERR}]")
            pause()
            return None

    len_raw = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] length filter (e.g. 4-7, enter for any): ").strip()
    min_len, max_len = 2, 32
    if len_raw:
        if "-" in len_raw:
            parts = len_raw.split("-", 1)
            if parts[0].strip().isdigit() and parts[1].strip().isdigit():
                min_len, max_len = int(parts[0].strip()), int(parts[1].strip())
        elif len_raw.isdigit():
            min_len = max_len = int(len_raw)

    var_keys = list(VARIANT_MODES.keys())
    console.print(f"  [{C_MUTED}]variants:[/{C_MUTED}]")
    for idx, vk in enumerate(var_keys, 1):
        label, desc = VARIANT_MODES[vk]
        console.print(f"    [{C_ACCENT}]{idx}[/{C_ACCENT}] {label:12s} [{C_MUTED}]{desc}[/{C_MUTED}]")
    v_pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] variant [1]: ").strip()
    variant_mode = var_keys[int(v_pick) - 1] if (v_pick.isdigit() and 1 <= int(v_pick) <= len(var_keys)) else "exact"

    probe_cands, total_pool, remaining, profile_key, err = get_dictionary_candidates(
        cat_id, 1, min_len=min_len, max_len=max_len, variant_mode=variant_mode, shuffle=False
    )
    if err:
        console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
        pause()
        return None
    if remaining <= 0 or not probe_cands:
        console.print(f"[{C_WARN}]all {total_pool:,} words in this filter are already checked[/{C_WARN}]")
        pause()
        return None

    count = prompt_count(remaining, total_pool, total_pool - remaining, proxy_mode)
    candidates, _, _, profile_key, err = get_dictionary_candidates(
        cat_id, count, min_len=min_len, max_len=max_len, variant_mode=variant_mode, shuffle=True
    )
    if err or not candidates:
        console.print(f"[{C_ERR}]{err or 'no candidates generated'}[/{C_ERR}]")
        pause()
        return None

    var_lbl = VARIANT_MODES[variant_mode][0]
    len_lbl = "any len" if (min_len == 2 and max_len == 32) else f"{min_len}-{max_len}ch"
    meta = BatchMeta(
        mode_label=f"Dictionary ({cat_name})",
        charset_label=f"{var_lbl} • {len_lbl}",
        profile_key=profile_key,
        requested_count=len(candidates),
        proxy_mode=proxy_mode,
        is_specific=False,
    )
    return candidates, meta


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
    path = files[int(pick) - 1] if (pick.isdigit() and 1 <= int(pick) <= len(files)) else Path(pick).expanduser()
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
                    title="[bold white]results vault[/bold white]",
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
            hits = read_hits_file(f)
            mtime = datetime.fromtimestamp(f.stat().st_mtime).strftime("%Y-%m-%d %H:%M")
            tbl.add_row(str(idx), f.name, str(len(hits)), mtime)
            file_hits.append((f, hits))

        console.print(
            Panel(
                tbl,
                title=f"[bold white]results vault[/bold white] [{C_MUTED}]{RESULTS_DIR}[/{C_MUTED}]",
                title_align="left",
                border_style=C_BORDER,
                box=box.ROUNDED,
                width=w,
            )
        )
        pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] file # to inspect (enter to go back): ").strip().lower()
        if pick in ("", "b", "back", "q"):
            return
        if pick.isdigit() and 1 <= int(pick) <= len(file_hits):
            fpath, hits = file_hits[int(pick) - 1]
            ranked = sort_by_rarity(hits)
            scored = [(u, *score_username(u)) for u in ranked]
            console.print(Rule(f"[bold white]{fpath.name}[/bold white] ({len(ranked)} sorted best-first)", style=C_BORDER))
            if not ranked:
                console.print(f"  [{C_MUTED}]empty[/{C_MUTED}]")
                pause()
                continue
            if len(ranked) > 80:
                console.print(f"  [{C_MUTED}]showing top 80 of {len(ranked)}:[/{C_MUTED}]")
            for u, tier, _ in scored[:80]:
                console.print(f"  [bold {tier_color(tier)}][{tier}][/bold {tier_color(tier)}] {u}")
            act = console.input(
                f"\n[{C_MUTED}][c] copy all  [v] export csv  [j] export json  [enter] back:[/{C_MUTED}] "
            ).strip().lower()
            if act == "c":
                ok, msg = copy_to_clipboard("\n".join(ranked) + "\n")
                console.print(f"  [{C_OK if ok else C_ERR}]{msg}[/{C_OK if ok else C_ERR}]")
                pause()
            elif act == "v":
                out = export_hits_csv(fpath, scored)
                console.print(f"  [{C_OK}]exported {out}[/{C_OK}]")
                pause()
            elif act == "j":
                out = export_hits_json(fpath, scored)
                console.print(f"  [{C_OK}]exported {out}[/{C_OK}]")
                pause()


def settings_menu(cfg: Dict[str, Any]) -> None:
    while True:
        console.clear()
        w = ui_width()
        proxy_count = len(load_proxy_list())
        pm = cfg.get("proxy_mode", "none")
        gw_w = int(cfg.get("concurrency_gateway", 35))
        pl_w = int(cfg.get("concurrency_list", 5))
        burst = int(cfg.get("burst_per_ip", 1))
        gw_to = float(cfg.get("gateway_timeout", 8.0))
        max_mb = float(cfg.get("max_mb_per_batch", 25.0))
        price = float(cfg.get("price_per_gb", 1.0))
        dv = "on" if cfg.get("double_verify", True) else "off"
        ih = "on" if cfg.get("instant_hit_webhook", False) else "off"
        ui_pref = cfg.get("ui_preference", "ask")
        cap_str = f"{max_mb:.1f} MB" if max_mb > 0 else "unlimited"

        stbl = Table.grid(padding=(0, 2))
        stbl.add_column(style=C_MUTED, width=18)
        stbl.add_column()
        stbl.add_row("proxy mode", f"[bold white]{pm}[/bold white]")
        stbl.add_row("gateway", mask_url(cfg.get("gateway_url", "")))
        stbl.add_row("proxies.txt", f"{proxy_count} valid loaded")
        stbl.add_row("webhook", mask_url(cfg.get("webhook_url", "")))
        stbl.add_row("hits webhook", mask_url(cfg.get("hits_webhook_url", "")))
        stbl.add_row("workers / burst", f"gateway={gw_w} (burst {burst}/IP • {gw_to:.0f}s)  •  list={pl_w}")
        stbl.add_row("budget guard", f"cap={cap_str}  •  rate=${price:.2f}/GB")
        stbl.add_row("verify / ping", f"double-verify={dv}  •  instant-ping={ih}")
        stbl.add_row("startup ui", f"[bold white]{ui_pref}[/bold white]")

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
        mtbl.add_row("3", "Set Discord summary webhook URL")
        mtbl.add_row("h", "Set Hits-Only live webhook (raw hits only + auto-send saved)")
        mtbl.add_row("4", "Test Discord webhook")
        mtbl.add_row("5", "Test current proxy / Chrome TLS connection (3 IPs)")
        mtbl.add_row("6", "Validate all proxies in proxies.txt (+ prune dead)")
        mtbl.add_row("7", "Tune workers, burst-per-IP & timeout")
        mtbl.add_row("8", "Set bandwidth MB cap & $/GB cost rate")
        mtbl.add_row("9", f"Toggle smart double-verify (currently {dv})")
        mtbl.add_row("i", f"Toggle instant webhook ping per hit (currently {ih})")
        mtbl.add_row("u", f"Set default startup UI (ask / tui / gui — now {ui_pref})")
        mtbl.add_row("t", "Reset ALL taken usernames (re-check for drops)")
        mtbl.add_row("o", "Reset taken usernames older than X days")
        mtbl.add_row("0", "Clear ENTIRE cache (taken + invalid)")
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
                    cfg["gateway_url"] = f"http://{quote(user, safe='')}:{quote(pwd, safe='')}@{host}:{port}"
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
        elif choice == "h":
            url = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] hits-only webhook URL (blank to disable): ").strip()
            if url and not is_valid_webhook_url(url):
                console.print(f"[{C_ERR}]invalid Discord webhook URL[/{C_ERR}]")
                pause()
                continue
            cfg["hits_webhook_url"] = url
            if url and cfg.get("webhook_url", "").strip() == url:
                cfg["webhook_url"] = ""
                console.print(f"[{C_WARN}]cleared duplicate summary webhook so this channel stays raw-hits only[/{C_WARN}]")
            save_config(cfg)
            if not url:
                console.print(f"[{C_WARN}]hits-only webhook disabled[/{C_WARN}]")
                pause()
                continue
            hits = sort_by_rarity(get_all_saved_hits())
            if hits:
                console.print(f"[{C_MUTED}]sending {len(hits):,} saved available username(s)...[/{C_MUTED}]")
                ok, msg, sent_n = run_coro(send_plain_hits_webhook(url, hits))
                console.print(f"[{C_OK if ok else C_ERR}]saved • sent {sent_n:,}/{len(hits):,} ({msg})[/{C_OK if ok else C_ERR}]")
            else:
                console.print(f"[{C_OK}]hits-only webhook saved[/{C_OK}]")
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
                p_opt: Optional[str] = None
                if mode == "list":
                    pl = load_proxy_list()
                    p_opt = pl[0] if pl else None
                st, ms, note = run_coro(probe_single_proxy(p_opt))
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
            gw = console.input(f"  gateway workers [{gw_w}, 1-100]: ").strip()
            if gw.isdigit() and 1 <= int(gw) <= 100:
                cfg["concurrency_gateway"] = int(gw)
            b_in = console.input(f"  HTTP/2 checks per IP before rotate [{burst}, 1-15]: ").strip()
            if b_in.isdigit() and 1 <= int(b_in) <= 15:
                cfg["burst_per_ip"] = int(b_in)
            to_in = console.input(f"  gateway timeout seconds [{gw_to:.0f}, 4-30]: ").strip()
            if to_in:
                try:
                    tv = float(to_in)
                    if 4.0 <= tv <= 30.0:
                        cfg["gateway_timeout"] = tv
                except ValueError:
                    pass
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
        elif choice == "u":
            console.print(
                f"  [{C_ACCENT}]1[/{C_ACCENT}] ask every launch\n"
                f"  [{C_ACCENT}]2[/{C_ACCENT}] always start in Terminal (TUI)\n"
                f"  [{C_ACCENT}]3[/{C_ACCENT}] always start in Desktop GUI"
            )
            u_pick = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] preference: ").strip()
            u_map = {"1": "ask", "2": "tui", "3": "gui"}
            if u_pick in u_map:
                cfg["ui_preference"] = u_map[u_pick]
                save_config(cfg)
                console.print(f"[{C_OK}]startup UI set to {u_map[u_pick]}[/{C_OK}]")
            pause()
        elif choice == "t":
            tk_now = get_cache_counts()["taken"]
            confirm = console.input(f"[{C_WARN}]reset all {tk_now:,} cached taken usernames? (y/N): [/{C_WARN}]").strip().lower()
            if confirm == "y":
                removed = reset_taken(None)
                console.print(f"[{C_OK}]unlocked {removed:,} taken username(s)[/{C_OK}]")
            pause()
        elif choice == "o":
            raw_d = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] reset taken older than how many days (e.g. 7): ").strip()
            try:
                days = float(raw_d)
                if days > 0:
                    removed = reset_taken(days)
                    console.print(f"[{C_OK}]unlocked {removed:,} taken username(s) older than {days:g}d[/{C_OK}]")
            except ValueError:
                console.print(f"[{C_ERR}]enter a positive number[/{C_ERR}]")
            pause()
        elif choice == "0":
            confirm = console.input(f"[{C_WARN}]clear ALL cached taken and invalid usernames? (y/N): [/{C_WARN}]").strip().lower()
            if confirm == "y":
                removed = clear_all_cache()
                console.print(f"[{C_OK}]cleared {removed:,} cached entries[/{C_OK}]")
            pause()
        elif choice in ("b", "back", "q", ""):
            return


def prompt_startup_choice(cfg: Dict[str, Any]) -> str:
    """Return tui | gui | quit."""
    while True:
        console.clear()
        w = ui_width()
        tbl = Table.grid(padding=(0, 2))
        tbl.add_column(style=f"bold {C_ACCENT}", width=4)
        tbl.add_column(style="bold white", width=22)
        tbl.add_column(style=C_MUTED)
        tbl.add_row("1", "Terminal (TUI)", "keyboard-driven Rich HUD in foot")
        tbl.add_row("2", "Desktop GUI", "clean local web app on 127.0.0.1")
        tbl.add_row("", "", "")
        tbl.add_row("d", "Set default", f"currently: {cfg.get('ui_preference', 'ask')}")
        tbl.add_row("q", "Quit", "")

        console.print(
            Panel(
                tbl,
                title=f"[bold {C_ACCENT}]dc-checker[/bold {C_ACCENT}] [{C_MUTED}]v{VERSION} • choose interface[/{C_MUTED}]",
                title_align="left",
                border_style=C_BORDER,
                box=box.ROUNDED,
                width=w,
                padding=(0, 1),
            )
        )
        ans = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] ").strip().lower()
        if ans in ("1", "t", "tui", "terminal"):
            return "tui"
        if ans in ("2", "g", "gui", "web"):
            return "gui"
        if ans == "d":
            p = console.input("  default (ask / tui / gui): ").strip().lower()
            if p in ("ask", "tui", "gui"):
                cfg["ui_preference"] = p
                save_config(cfg)
                console.print(f"[{C_OK}]saved default: {p}[/{C_OK}]")
                pause()
        if ans in ("q", "quit", "exit"):
            return "quit"


def run_tui(cfg: Dict[str, Any]) -> str:
    """Interactive TUI main loop. Returns quit | launch_gui."""
    while True:
        render_header(cfg)
        w = ui_width()
        proxy_mode = cfg.get("proxy_mode", "none")

        menu = Table.grid(padding=(0, 2))
        menu.add_column(style=f"bold {C_ACCENT}", width=4)
        menu.add_column(style="bold white", width=25)
        menu.add_column(style=C_MUTED)

        menu.add_row("1", "2-character", "multi-choice charset + count")
        menu.add_row("2", "3-character", "multi-choice charset + count")
        menu.add_row("3", "4-character", "multi-choice charset + count")
        menu.add_row("4", "English Dictionary", "niche, goth, com, cyber, myth, all ~370k")
        menu.add_row("5", "Pattern / Pronounceable", "KVKV, KVCKV, KVK_, L.LL, custom masks")
        menu.add_row("6", "Specific username(s)", "instant check (comma-separated)")
        menu.add_row("7", "Wordlist file", "scan .txt list with auto-resume")
        menu.add_row("8", "Watchlist monitor", "poll targets + instant drop alert")
        menu.add_row("9", "Custom length (5-32)", "any valid Discord length")
        menu.add_row("", "", "")
        menu.add_row("g", "Open Desktop GUI", "switch to clean local web interface")
        menu.add_row("r", "Results Vault", "ranked [S/A/B/C] + copy + CSV/JSON")
        menu.add_row("s", "Settings", "proxy, burst, MB cap, webhook, speed")
        menu.add_row("q", "Quit", "")

        console.print(Panel(menu, border_style=C_BORDER, box=box.ROUNDED, width=w, padding=(0, 1)))
        choice = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] ").strip().lower()

        if choice in ("q", "quit", "exit"):
            return "quit"
        if choice in ("g", "gui"):
            return "launch_gui"
        if choice in ("r", "results"):
            results_viewer()
            continue
        if choice in ("s", "settings"):
            settings_menu(cfg)
            continue

        if choice == "8":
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
            execute_watchlist_tui(targets, iv, cfg)
            pause()
            continue

        candidates: List[str] = []
        meta: Optional[BatchMeta] = None

        if choice == "4":
            picked_d = prompt_dictionary(proxy_mode)
            if not picked_d:
                continue
            candidates, meta = picked_d
        elif choice == "6":
            raw_names = console.input(f"[{C_ACCENT}]›[/{C_ACCENT}] username(s) (comma-separated): ").strip()
            if not raw_names:
                continue
            raw_parts = [p.strip() for p in raw_names.split(",") if p.strip()]
            candidates, skipped_taken, skipped_invalid = filter_specific_usernames(raw_parts, force_recheck=False)
            for bad_u, err in skipped_invalid:
                console.print(f"  [{C_ERR}]skip {bad_u}: {err}[/{C_ERR}]")
            if skipped_taken:
                preview_tk = ", ".join(skipped_taken[:6])
                console.print(f"  [{C_WARN}]skipped {len(skipped_taken)} already-taken: {preview_tk}[/{C_WARN}]")
                rechk = console.input(f"  [{C_MUTED}]re-check already-taken anyway? (y/N): [/{C_MUTED}]").strip().lower()
                if rechk == "y":
                    candidates.extend(skipped_taken)
            if not candidates:
                pause()
                continue
            meta = BatchMeta("Specific username(s)", "User-provided", "specific_usernames", len(candidates), proxy_mode, True)
        elif choice == "5":
            parsed = prompt_pattern()
            if not parsed:
                continue
            mask, slots = parsed
            safe_mask = re.sub(r"[^A-Za-z0-9_.-]+", "", mask)
            profile_key = f"pattern_{safe_mask}"
            already = load_checked_history(profile_key)
            total_possible = count_pattern_combinations(slots)
            matched_n = count_blocked_for_pattern(slots, already)
            remaining = max(0, total_possible - matched_n)
            if remaining <= 0:
                console.print(f"[{C_WARN}]all {total_possible:,} combinations for {mask} already checked[/{C_WARN}]")
                pause()
                continue
            count = prompt_count(remaining, total_possible, matched_n, proxy_mode, cfg)
            if count >= remaining and total_possible > 150000:
                candidates = iter_pattern_candidates(slots, already)
                total_exp = remaining
            else:
                c_list, _, _ = generate_pattern_candidates(slots, count, already)
                if not c_list:
                    pause()
                    continue
                candidates = c_list
                total_exp = len(c_list)
            meta = BatchMeta(f"Pattern ({mask})", f"Mask {mask}", profile_key, total_exp, proxy_mode, False)
        elif choice == "7":
            picked_w = prompt_wordlist(proxy_mode)
            if not picked_w:
                continue
            candidates, meta = picked_w
        elif choice in ("1", "2", "3", "9"):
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
            matched_n = count_blocked_for_length(length, charset, already)
            remaining = max(0, total_possible - matched_n)
            if remaining <= 0:
                console.print(f"[{C_WARN}]all {total_possible:,} combinations already checked[/{C_WARN}]")
                pause()
                continue
            count = prompt_count(remaining, total_possible, matched_n, proxy_mode, cfg)
            if count >= remaining and total_possible > 150000:
                candidates = iter_length_candidates(length, charset, already)
                total_exp = remaining
            else:
                c_list, _, _ = generate_candidates(length, charset, count, already)
                if not c_list:
                    pause()
                    continue
                candidates = c_list
                total_exp = len(c_list)
            meta = BatchMeta(f"{length}-character", charset_label, profile_key, total_exp, proxy_mode, False)
        else:
            continue

        assert meta is not None
        execute_batch_tui(candidates, meta, cfg, total_expected=meta.requested_count)
        pause()
