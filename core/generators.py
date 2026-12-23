"""Username validation, rarity scoring, generators, variants, and history."""

import random
import re
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Set, Tuple

from core.config import HISTORY_DIR, invalidate_stats_cache

VALID_RE = re.compile(r"^[a-z0-9_.]+$")
RESERVED_EXACT = {"everyone", "here"}
VOWELS = set("aeiou")
CLEAN_CONSONANTS = "bcdfghklmnprstvz"

CHARSET_OPTIONS: Dict[str, Tuple[str, str, str, str]] = {
    "1": ("letters", "Letters (a-z)", "abcdefghijklmnopqrstuvwxyz", "26"),
    "2": ("numbers", "Numbers (0-9)", "0123456789", "10"),
    "3": ("underscore", "Underscore (_)", "_", "1"),
    "4": ("dot", "Period (.)", ".", "1"),
}

PATTERN_TOKENS: Dict[str, str] = {
    "K": CLEAN_CONSONANTS,
    "C": "bcdfghjklmnpqrstvwxyz",
    "V": "aeiou",
    "L": "abcdefghijklmnopqrstuvwxyz",
    "D": "0123456789",
    "W": "abcdefghijklmnopqrstuvwxyz0123456789",
    "A": "abcdefghijklmnopqrstuvwxyz0123456789_.",
}

PATTERN_PRESETS: Dict[str, Tuple[str, str]] = {
    "1": ("KVKV", "4-char clean pronounceable (kavo, nori, melo)"),
    "2": ("KVCKV", "5-char clean brandable (kalvo, mertu, zento)"),
    "3": ("KVK_", "4-char clean + underscore (kav_, nor_)"),
    "4": ("L.LL", "4-char dot split (k.va, m.lo)"),
    "5": ("LL_D", "4-char letters + _ + digit (ka_7, nx_4)"),
    "6": ("CVCV", "4-char full consonant-vowel (11,025 pool)"),
}

VARIANT_MODES: Dict[str, Tuple[str, str]] = {
    "exact": ("Exact word", "Check pure dictionary words only (e.g. vesper)"),
    "suffix_underscore": ("Trailing _", "Append underscore (e.g. vesper_)"),
    "prefix_underscore": ("Leading _", "Prepend underscore (e.g. _vesper)"),
    "suffix_dot": ("Trailing .", "Append period (e.g. vesper.)"),
    "clean_mix": ("Clean mix", "Exact + word_ + _word + word. (highest hit rate)"),
}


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


def score_username(u: str) -> Tuple[str, int]:
    """Score aesthetic and rarity value of a username -> (tier, points)."""
    pts = 0
    n = len(u)
    if n == 2:
        pts += 100
    elif n == 3:
        pts += 84
    elif n == 4:
        pts += 64
    elif n == 5:
        pts += 48
    elif n <= 7:
        pts += 34
    elif n <= 9:
        pts += 22
    else:
        pts += 12

    is_alpha = u.isalpha()
    has_digit = any(c.isdigit() for c in u)
    has_sym = ("_" in u) or ("." in u)

    if is_alpha:
        pts += 24
    elif not has_digit and has_sym and (u.count("_") + u.count(".") == 1):
        pts += 14
    elif not has_sym:
        pts += 10

    if not has_digit:
        pts += 6
    if not has_sym:
        pts += 6

    if n >= 3 and u == u[::-1]:
        pts += 14
    elif n == 4 and u[:2] == u[2:]:
        pts += 12

    if is_alpha and n <= 8:
        v_count = sum(1 for c in u if c in VOWELS)
        if 1 <= v_count <= max(1, n - 1):
            alternations = sum(
                1 for i in range(n - 1) if (u[i] in VOWELS) != (u[i + 1] in VOWELS)
            )
            if alternations >= n - 2:
                pts += 12
        if all(c in (CLEAN_CONSONANTS + "aeiou") for c in u):
            pts += 5

    if pts >= 90:
        return "S", pts
    if pts >= 72:
        return "A", pts
    if pts >= 52:
        return "B", pts
    return "C", pts


def sort_by_rarity(usernames: List[str]) -> List[str]:
    return sorted(usernames, key=lambda u: (-score_username(u)[1], len(u), u))


def apply_word_variants(words: List[str], variant_mode: str = "exact") -> List[str]:
    mode = variant_mode if variant_mode in VARIANT_MODES else "exact"
    seen: Set[str] = set()
    out: List[str] = []

    def add_if_valid(cand: str) -> None:
        ok, clean, _ = validate_username(cand)
        if ok and clean not in seen:
            seen.add(clean)
            out.append(clean)

    for w in words:
        if mode == "exact":
            add_if_valid(w)
        elif mode == "suffix_underscore":
            add_if_valid(f"{w}_")
        elif mode == "prefix_underscore":
            add_if_valid(f"_{w}")
        elif mode == "suffix_dot":
            add_if_valid(f"{w}.")
        elif mode == "clean_mix":
            add_if_valid(w)
            add_if_valid(f"{w}_")
            add_if_valid(f"_{w}")
            add_if_valid(f"{w}.")
    return out


def parse_charset_selection(raw: str) -> Tuple[Optional[Tuple[str, str, str]], str]:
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
        return None, "pick at least one of 1, 2, 3, 4"
    if picked_keys == ["4"]:
        return None, "periods alone are invalid (.. is banned)"

    slugs = [CHARSET_OPTIONS[k][0] for k in picked_keys]
    labels = [CHARSET_OPTIONS[k][1] for k in picked_keys]
    chars = "".join(CHARSET_OPTIONS[k][2] for k in picked_keys)
    return (chars, ", ".join(labels), "-".join(slugs)), ""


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


def count_blocked_for_length(length: int, charset: str, blocked: Set[str]) -> int:
    cset = set(charset)
    return sum(1 for u in blocked if len(u) == length and all(c in cset for c in u))


def count_blocked_for_pattern(slots: List[str], blocked: Set[str]) -> int:
    n = len(slots)
    slot_sets = [set(s) for s in slots]
    return sum(
        1 for u in blocked
        if len(u) == n and all(u[i] in slot_sets[i] for i in range(n))
    )


def filter_specific_usernames(
    raw_names: List[str], force_recheck: bool = False
) -> Tuple[List[str], List[str], List[Tuple[str, str]]]:
    from core.cache import get_invalid_set, get_taken_set
    taken_set = set() if force_recheck else get_taken_set()
    invalid_set = get_invalid_set()
    to_check: List[str] = []
    skipped_taken: List[str] = []
    skipped_invalid: List[Tuple[str, str]] = []
    seen: Set[str] = set()
    for raw in raw_names:
        s = raw.strip()
        if not s:
            continue
        ok, clean, err = validate_username(s)
        if not ok:
            skipped_invalid.append((s, err))
            continue
        if clean in seen:
            continue
        seen.add(clean)
        if clean in invalid_set:
            skipped_invalid.append((clean, "previously rejected by Discord"))
            continue
        if clean in taken_set:
            skipped_taken.append(clean)
            continue
        to_check.append(clean)
    return to_check, skipped_taken, skipped_invalid


def load_checked_history(profile_key: str = "", include_taken: bool = True) -> Set[str]:
    from core.cache import get_blocked_set
    return get_blocked_set(include_taken=include_taken, include_available=True)


def append_checked_history(profile_key: str, usernames: List[str]) -> None:
    from core.cache import record_batch
    record_batch([(u, "taken") for u in usernames], source=profile_key)


def clear_checked_history() -> int:
    from core.cache import clear_all_cache
    return clear_all_cache()


def iter_pattern_candidates(
    slots: List[str],
    already_checked: Set[str],
    limit: Optional[int] = None,
    shuffle_slots: bool = True,
) -> Iterator[str]:
    '''Zero-RAM exhaustive generator over all valid combinations for pattern slots.'''
    if not slots:
        return
    pools: List[List[str]] = []
    for raw_pool in slots:
        uniq = list(dict.fromkeys(raw_pool.lower()))
        if shuffle_slots:
            random.shuffle(uniq)
        pools.append(uniq)

    n = len(pools)
    yielded = 0

    def _walk(idx: int, buf: List[str]) -> Iterator[str]:
        nonlocal yielded
        if limit is not None and yielded >= limit:
            return
        if idx == n:
            cand = "".join(buf)
            if cand in RESERVED_EXACT or "discord" in cand or cand in already_checked:
                return
            yielded += 1
            yield cand
            return
        prev_dot = bool(idx > 0 and buf[-1] == ".")
        for ch in pools[idx]:
            if prev_dot and ch == ".":
                continue
            buf.append(ch)
            yield from _walk(idx + 1, buf)
            buf.pop()
            if limit is not None and yielded >= limit:
                return

    yield from _walk(0, [])


def iter_length_candidates(
    length: int,
    charset: str,
    already_checked: Set[str],
    limit: Optional[int] = None,
    shuffle_slots: bool = True,
) -> Iterator[str]:
    '''Zero-RAM exhaustive generator over all valid combinations for length + charset.'''
    if length < 2 or length > 32 or not charset:
        return
    slots = [charset for _ in range(length)]
    yield from iter_pattern_candidates(slots, already_checked, limit=limit, shuffle_slots=shuffle_slots)


def estimate_bandwidth(count: int, burst_per_ip: int = 1, price_per_gb: float = 1.0) -> Tuple[float, float]:
    '''Estimate (mb_used, cost_usd) for a batch size.'''
    if count <= 0:
        return 0.0, 0.0
    b = max(1, int(burst_per_ip))
    bytes_per_check = (5600.0 / b) + 1200.0
    mb = (count * bytes_per_check) / (1024.0 * 1024.0)
    cost = (mb / 1024.0) * max(0.0, float(price_per_gb))
    return mb, cost
