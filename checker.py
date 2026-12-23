#!/usr/bin/env python3
"""
dc-checker v0.8.0-beta - High-throughput Discord username checker.
Dual interface: sleek Rich Terminal UI + zero-dependency localhost Desktop GUI.
Engine: curl_cffi (Chrome TLS/HTTP2) + uvloop + Global SQLite Cache + Live Hits-Only Webhook.
"""

import argparse
import re
import sys
from pathlib import Path
from typing import Iterable, List, Optional

from core.cache import get_cache_counts, reset_taken
from core.config import (
    VERSION,
    ensure_dirs,
    get_all_saved_hits,
    is_valid_webhook_url,
    load_config,
    save_config,
)
from core.dictionaries import get_category_meta, get_dictionary_candidates
from core.engine import BatchMeta, run_coro, send_plain_hits_webhook
from core.generators import (
    VARIANT_MODES,
    count_blocked_for_length,
    count_blocked_for_pattern,
    count_pattern_combinations,
    filter_specific_usernames,
    generate_candidates,
    generate_pattern_candidates,
    iter_length_candidates,
    iter_pattern_candidates,
    load_checked_history,
    load_wordlist_file,
    max_valid_combinations,
    parse_charset_selection,
    parse_pattern,
    sort_by_rarity,
    validate_username,
)
from ui.gui import launch_gui
from ui.tui import (
    C_ERR,
    C_OK,
    C_WARN,
    console,
    execute_batch_tui,
    execute_watchlist_tui,
    prompt_startup_choice,
    run_tui,
)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="dc-checker", description="High-throughput Discord username checker")
    p.add_argument("-v", "--version", action="version", version=f"dc-checker {VERSION}")
    p.add_argument("--tui", action="store_true", help="Launch Terminal UI directly")
    p.add_argument("--gui", action="store_true", help="Launch Desktop GUI (localhost web app) directly")
    p.add_argument("--port", type=int, default=0, help="Localhost port for GUI (default: auto)")
    p.add_argument("--no-browser", action="store_true", help="Do not auto-open browser window in --gui mode")

    p.add_argument("--set-hits-webhook", dest="set_hits_webhook", help="Set Hits-Only live webhook URL and immediately send all saved available hits")
    p.add_argument("--sync-hits-webhook", dest="sync_hits_webhook", action="store_true", help="Send all saved available hits to the configured Hits-Only webhook")

    p.add_argument("--dict", dest="dict_cat", help="English dictionary category: niche, goth, com, cyber, myth, nature, romaji, all")
    p.add_argument("--min-len", type=int, default=2, help="Minimum word length for --dict")
    p.add_argument("--max-len", type=int, default=32, help="Maximum word length for --dict")
    p.add_argument("--variant", default="exact", help="Word variant for --dict: exact, suffix_underscore, prefix_underscore, suffix_dot, clean_mix")
    p.add_argument("--include-burned", action="store_true", help="Include ultra-common burned words on exact dictionary scans")

    p.add_argument("--check", help="Comma-separated specific usernames to check")
    p.add_argument("--pattern", help="Pattern mask (e.g. KVKV, KVCKV, KVK_, L.LL)")
    p.add_argument("--length", type=int, help="Random username length (2-32)")
    p.add_argument("--charset", default="1", help="Charset keys for --length (1, 12, 123, all)")
    p.add_argument("--wordlist", help="Path to .txt wordlist file")
    p.add_argument("--watch", help="Comma-separated usernames to monitor for drops")
    p.add_argument("--interval", type=int, default=60, help="Watchlist poll interval in seconds")
    p.add_argument("--count", type=int, help="Number of usernames to check")
    p.add_argument("--all", dest="check_all", action="store_true", help="Check ALL remaining possible combinations for the selected mode")
    p.add_argument("--workers", type=int, help="Override worker concurrency")
    p.add_argument("--burst", type=int, help="Override HTTP/2 checks per IP before rotating (1-15)")
    p.add_argument("--max-mb", type=float, dest="max_mb", help="Hard proxy bandwidth cap in MB")
    p.add_argument("--direct", action="store_true", help="Bypass proxy for this single run")
    p.add_argument("--force", action="store_true", help="Re-check usernames even if already cached as taken")
    p.add_argument("--reset-taken", action="store_true", help="Reset ALL cached taken usernames and exit")
    p.add_argument("--reset-taken-days", type=float, dest="reset_taken_days", help="Reset cached taken usernames older than N days and exit")
    return p


def handle_cli_args(args: argparse.Namespace, cfg: dict) -> bool:
    if args.set_hits_webhook is not None:
        url = args.set_hits_webhook.strip()
        if url and not is_valid_webhook_url(url):
            console.print(f"[{C_ERR}]invalid Discord webhook URL[/{C_ERR}]")
            return True
        cfg["hits_webhook_url"] = url
        cleared_summary = False
        if url and cfg.get("webhook_url", "").strip() == url:
            cfg["webhook_url"] = ""
            cleared_summary = True
        save_config(cfg)
        if not url:
            console.print(f"[{C_WARN}]hits-only webhook disabled[/{C_WARN}]")
            return True
        if cleared_summary:
            console.print(f"[{C_WARN}]cleared duplicate summary webhook so this channel only receives raw hits[/{C_WARN}]")
        hits = sort_by_rarity(get_all_saved_hits())
        if not hits:
            console.print(f"[{C_OK}]hits-only webhook saved (0 saved hits to backfill)[/{C_OK}]")
            return True
        console.print(f"[{C_OK}]hits-only webhook saved — sending {len(hits):,} existing available username(s)...[/{C_OK}]")
        ok, msg, sent_n = run_coro(send_plain_hits_webhook(url, hits))
        console.print(f"[{C_OK if ok else C_ERR}]sent {sent_n:,}/{len(hits):,} ({msg})[/{C_OK if ok else C_ERR}]")
        return True

    if args.sync_hits_webhook:
        url = cfg.get("hits_webhook_url", "").strip()
        if not url:
            console.print(f"[{C_ERR}]no hits-only webhook configured — use --set-hits-webhook URL first[/{C_ERR}]")
            return True
        hits = sort_by_rarity(get_all_saved_hits())
        if not hits:
            console.print(f"[{C_WARN}]no saved available hits to send[/{C_WARN}]")
            return True
        ok, msg, sent_n = run_coro(send_plain_hits_webhook(url, hits))
        console.print(f"[{C_OK if ok else C_ERR}]sent {sent_n:,}/{len(hits):,} ({msg})[/{C_OK if ok else C_ERR}]")
        return True

    if args.reset_taken:
        removed = reset_taken(None)
        console.print(f"[{C_OK}]reset {removed:,} cached taken username(s)[/{C_OK}]")
        return True

    if args.reset_taken_days is not None:
        removed = reset_taken(args.reset_taken_days)
        left = get_cache_counts()["taken"]
        console.print(f"[{C_OK}]reset {removed:,} taken username(s) older than {args.reset_taken_days:g}d ({left:,} still cached)[/{C_OK}]")
        return True

    proxy_mode = "none" if args.direct else cfg.get("proxy_mode", "none")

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
        execute_watchlist_tui(targets[:10], max(min_iv, int(args.interval or 60)), cfg)
        return True

    candidates: Iterable[str] = []
    total_expected = 0
    meta: Optional[BatchMeta] = None

    if args.dict_cat:
        cat_id = args.dict_cat.strip().lower()
        count = 0 if args.check_all else max(1, int(args.count or 100))
        cands, _, rem, pkey, err = get_dictionary_candidates(
            cat_id,
            count,
            min_len=args.min_len,
            max_len=args.max_len,
            variant_mode=args.variant,
            shuffle=True,
            ignore_taken=args.force,
            skip_burned=not args.include_burned,
            check_all=args.check_all,
        )
        if err:
            console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
            return True
        if not cands or rem <= 0:
            console.print(f"[{C_WARN}]0 unchecked words left for {cat_id} (try --variant clean_mix, --force, or --reset-taken)[/{C_WARN}]")
            return True
        candidates = cands
        total_expected = len(cands)
        cat_meta = get_category_meta(cat_id)
        cat_name = cat_meta["name"] if cat_meta else cat_id
        var_lbl = VARIANT_MODES.get(args.variant, ("Exact", ""))[0]
        meta = BatchMeta(f"Dictionary ({cat_name})", f"{var_lbl} • {args.min_len}-{args.max_len}ch", pkey, total_expected, proxy_mode, False)

    elif args.check:
        raw_parts = [p.strip() for p in args.check.split(",") if p.strip()]
        cands, skipped_taken, skipped_invalid = filter_specific_usernames(raw_parts, force_recheck=args.force)
        for bad_u, reason in skipped_invalid:
            console.print(f"[{C_ERR}]skip {bad_u}: {reason}[/{C_ERR}]")
        if skipped_taken:
            preview = ", ".join(skipped_taken[:6])
            more = f" +{len(skipped_taken) - 6} more" if len(skipped_taken) > 6 else ""
            console.print(f"[{C_WARN}]skipped {len(skipped_taken)} already-taken ({preview}{more}) — pass --force to re-check[/{C_WARN}]")
        if not cands:
            return True
        candidates = cands
        total_expected = len(cands)
        meta = BatchMeta("Specific username(s)", "User-provided", "specific_usernames", total_expected, proxy_mode, True)

    elif args.pattern:
        ok, slots, err = parse_pattern(args.pattern)
        if not ok:
            console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
            return True
        safe_mask = re.sub(r"[^A-Za-z0-9_.-]+", "", args.pattern)
        pkey = f"pattern_{safe_mask}"
        already = load_checked_history(pkey, include_taken=not args.force)
        total_possible = count_pattern_combinations(slots)
        matched_n = count_blocked_for_pattern(slots, already)
        remaining = max(0, total_possible - matched_n)
        if remaining <= 0:
            console.print(f"[{C_WARN}]no unchecked candidates remaining for {args.pattern}[/{C_WARN}]")
            return True
        if args.check_all:
            if total_possible <= 150000:
                cands, _, _ = generate_pattern_candidates(slots, remaining, already)
                candidates = cands
                total_expected = len(cands)
            else:
                candidates = iter_pattern_candidates(slots, already)
                total_expected = remaining
        else:
            count = max(1, min(int(args.count or 25), remaining))
            cands, _, _ = generate_pattern_candidates(slots, count, already)
            candidates = cands
            total_expected = len(cands)
        if total_expected <= 0:
            console.print(f"[{C_WARN}]no unchecked candidates remaining for {args.pattern}[/{C_WARN}]")
            return True
        meta = BatchMeta(f"Pattern ({args.pattern})", f"Mask {args.pattern}", pkey, total_expected, proxy_mode, False)

    elif args.length:
        length = int(args.length)
        if not (2 <= length <= 32):
            console.print(f"[{C_ERR}]--length must be 2-32[/{C_ERR}]")
            return True
        parsed_cs, err = parse_charset_selection(args.charset or "1")
        if parsed_cs is None:
            console.print(f"[{C_ERR}]{err}[/{C_ERR}]")
            return True
        charset, charset_label, charset_slug = parsed_cs
        pkey = f"{length}char_{charset_slug}"
        already = load_checked_history(pkey, include_taken=not args.force)
        total_possible = max_valid_combinations(length, charset)
        matched_n = count_blocked_for_length(length, charset, already)
        remaining = max(0, total_possible - matched_n)
        if remaining <= 0:
            console.print(f"[{C_WARN}]no unchecked candidates remaining[/{C_WARN}]")
            return True
        if args.check_all:
            if total_possible <= 150000:
                cands, _, _ = generate_candidates(length, charset, remaining, already)
                candidates = cands
                total_expected = len(cands)
            else:
                candidates = iter_length_candidates(length, charset, already)
                total_expected = remaining
        else:
            count = max(1, min(int(args.count or 25), remaining))
            cands, _, _ = generate_candidates(length, charset, count, already)
            candidates = cands
            total_expected = len(cands)
        if total_expected <= 0:
            console.print(f"[{C_WARN}]no unchecked candidates remaining[/{C_WARN}]")
            return True
        meta = BatchMeta(f"{length}-character", charset_label, pkey, total_expected, proxy_mode, False)

    elif args.wordlist:
        path = Path(args.wordlist).expanduser()
        if not path.is_file():
            console.print(f"[{C_ERR}]file not found: {path}[/{C_ERR}]")
            return True
        valid_pool, _, pkey = load_wordlist_file(path)
        already = load_checked_history(pkey, include_taken=not args.force)
        remaining_list = [u for u in valid_pool if u not in already]
        if not remaining_list:
            console.print(f"[{C_WARN}]no unchecked names left in {path.name}[/{C_WARN}]")
            return True
        if args.check_all or not args.count:
            cands = remaining_list
        else:
            cands = remaining_list[: max(1, min(int(args.count), len(remaining_list)))]
        candidates = cands
        total_expected = len(cands)
        meta = BatchMeta(f"Wordlist ({path.name})", "File", pkey, total_expected, proxy_mode, False)
    else:
        return False

    assert meta is not None
    execute_batch_tui(
        candidates,
        meta,
        cfg,
        workers_override=args.workers,
        burst_override=args.burst,
        max_mb_override=args.max_mb,
        force_direct=args.direct,
        total_expected=total_expected,
    )
    return True


def main() -> None:
    ensure_dirs()
    cfg = load_config()
    args = build_arg_parser().parse_args()

    if handle_cli_args(args, cfg):
        return

    if args.gui:
        launch_gui(port=args.port, open_browser=not args.no_browser)
        return

    if args.tui:
        mode = "tui"
    else:
        pref = cfg.get("ui_preference", "ask")
        mode = pref if pref in ("tui", "gui") else prompt_startup_choice(cfg)

    if mode == "quit":
        return
    if mode == "gui":
        launch_gui(port=args.port, open_browser=not args.no_browser)
        return

    nxt = run_tui(cfg)
    if nxt == "launch_gui":
        launch_gui(port=args.port, open_browser=not args.no_browser)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
