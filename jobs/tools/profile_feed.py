#!/usr/bin/env python3
r"""
profile_feed.py - Phase 1 diagnosis of the Kloud Kart shopper-event feed.

Reads every events_*.csv in the landing folder, in sequence order, and counts
every problem it can find. Every row is placed in exactly one bucket, so the
totals reconcile:

    data rows read = clean + duplicate (exact) + duplicate (event_id reused)
                   + would-quarantine

The "would-quarantine" rules here are a FIRST PROPOSAL for discussion in
data_findings.md, not the final pipeline rules.

Standard library only, so it runs inside the Spark container as-is:

    # first look: every column described, no rules applied (run this first)
    docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py --columns

    # full profile: measure each problem, reconcile every row
    docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py

    # watch the folder while the generator runs, to catch files that are
    # still being written after they appear under their final name
    docker compose exec spark python3 /opt/kloudkart/jobs/tools/profile_feed.py --watch 120

    # product catalogue as SQL for product_catalog: SQL on stdout, summary on
    # stderr (-T keeps docker from turning newlines into CRLF). Command for
    # Windows PowerShell: Out-File -Encoding utf8 is used instead of ">"
    # because ">" in Windows PowerShell writes UTF-16, which PostgreSQL
    # can't read.
    docker compose exec -T spark python3 /opt/kloudkart/jobs/tools/profile_feed.py --catalog-sql | Out-File -Encoding utf8 sql\055_product_catalog_data.sql

It never modifies the landing folder.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import re
import statistics
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

# --------------------------------------------------------- feed contract
# The documented schema of the feed and the reference values the profiler
# checks against. HEADER is the expected column order; I maps a column name
# to its index so rows (plain lists) can be read by name.
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]
N = len(HEADER)
I = {name: i for i, name in enumerate(HEADER)}

# Canonical category names; raw values are normalised (case, spacing, '&')
# and matched against these.
CANON_CATEGORIES = ["Phones and Accessories", "Appliances", "Fashion", "Groceries"]
# Every event_type spelling seen in the feed, mapped to its canonical type.
# Anything not listed here is treated as an unknown event_type.
EVENT_TYPE_MAP = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
EVENT_ID_RE = re.compile(r"^e-[0-9a-f]{13}$")
# Landing file names: events_<6-digit sequence>_<UTC write time>.csv
FILE_RE = re.compile(r"^events_(\d{6})_(\d{8}T\d{6})\.csv$")


# ----------------------------------------------------------------- parsing
# Lenient parsers for the messy fields. Each one returns the parsed value
# plus a label saying HOW it was read (or why it failed), so the report can
# count every format variant rather than only pass/fail.
def parse_time(raw: str):
    """Return (datetime in UTC, format label) or (None, reason)."""
    s = raw.strip()
    if s == "":
        return None, "blank"
    if re.fullmatch(r"\d{13}", s):
        return dt.datetime.fromtimestamp(int(s) / 1000, dt.timezone.utc).replace(tzinfo=None), "epoch_millis"
    for fmt, label in (("%Y-%m-%d %H:%M:%S", "iso_space"),
                       ("%Y-%m-%dT%H:%M:%S+00:00", "iso_T_utc_offset"),
                       ("%d/%m/%Y %H:%M", "dd/mm/yyyy_hh:mm (no seconds)")):
        try:
            return dt.datetime.strptime(s, fmt), label
        except ValueError:
            pass
    return None, f"unparseable: {s!r}"


def norm_category(raw: str):
    """Return the canonical category for a raw value, or None if unknown.
    Ignores case, extra whitespace and '&' vs 'and'."""
    key = raw.strip().lower().replace("&", "and")
    key = re.sub(r"\s+", " ", key)
    for c in CANON_CATEGORIES:
        if c.lower() == key:
            return c
    return None


def parse_price(raw: str):
    """Return (float, label). label says how it had to be read."""
    s = raw.strip()
    if s == "" or s.lower() in ("n/a", "null", "none", "nan"):
        return None, f"missing ({s!r})"
    if re.fullmatch(r"-?\d+(\.\d+)?", s):
        return float(s), "plain"
    m = re.fullmatch(r"GHS\s*([\d,]+(\.\d+)?)", s, re.I)
    if m:
        return float(m.group(1).replace(",", "")), "currency_prefix"
    if re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?", s):
        return float(s.replace(",", "")), "thousands_separator"
    return None, f"unparseable ({s!r})"


def file_time(name: str):
    """The write time encoded in a landing file's name (used to measure how
    late each event arrived), or None if the name does not match."""
    m = FILE_RE.match(name)
    if not m:
        return None
    return dt.datetime.strptime(m.group(2), "%Y%m%dT%H%M%S")


# ------------------------------------------------------------------ watch
# --watch mode: does the generator write files atomically (write to
# .partial, then rename) or can a reader see a file while it is still being
# written? inotify gives an exact answer; polling is a best-effort fallback.
# inotify event mask bits (from <sys/inotify.h>)
IN_CLOSE_WRITE, IN_MOVED_TO, IN_CREATE = 0x8, 0x80, 0x100


def watch(folder: Path, seconds: float):
    """Ask Linux to report every file event in the folder (inotify, via the
    standard library's ctypes). A file that appears by RENAME was complete
    before anyone could see it. A file that is CREATED under its final name
    was visible while it was still being written: a streaming reader could
    pick it up half-finished. Falls back to polling if inotify is missing."""
    import ctypes
    import select
    import struct
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        fd = libc.inotify_init1(0)
        if fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1 failed")
        folder.mkdir(parents=True, exist_ok=True)
        wd = libc.inotify_add_watch(fd, str(folder).encode(),
                                    IN_CREATE | IN_MOVED_TO | IN_CLOSE_WRITE)
        if wd < 0:
            raise OSError(ctypes.get_errno(), "inotify_add_watch failed")
    except OSError as exc:
        print(f"inotify unavailable ({exc}); falling back to polling", file=sys.stderr)
        return watch_poll(folder, seconds)

    # Read raw inotify events until the time is up and sort each final-name
    # file into "arrived by rename" (safe) or "created in place" (unsafe).
    renamed_in, created_in_place, partial_created = set(), [], 0
    end = time.time() + seconds
    print(f"watching {folder} for {seconds:g}s with inotify...", file=sys.stderr)
    while time.time() < end:
        ready, _, _ = select.select([fd], [], [], min(1.0, max(0.0, end - time.time())))
        if not ready:
            continue
        buf = os.read(fd, 65536)
        i = 0
        while i < len(buf):
            _wd, mask, _cookie, length = struct.unpack_from("iIII", buf, i)
            name = buf[i + 16:i + 16 + length].rstrip(b"\0").decode()
            i += 16 + length
            if name.endswith(".partial"):
                if mask & IN_CREATE:
                    partial_created += 1
                continue
            if not FILE_RE.match(name):
                continue
            if mask & IN_MOVED_TO:
                renamed_in.add(name)
            elif mask & IN_CREATE:
                created_in_place.append(name)
    os.close(fd)

    total = len(renamed_in) + len(created_in_place)
    print("# Watch report (inotify)\n")
    print(f"- events_*.csv files that appeared: {total}")
    print(f"- appeared by rename from a .partial file (safe, complete when visible): "
          f"{len(renamed_in)}")
    print(f"- CREATED directly under the final name (visible while being written): "
          f"{len(created_in_place)}"
          + (f" ({100 * len(created_in_place) / total:.1f}%)" if total else ""))
    for name in created_in_place:
        print(f"    {name}")
    print(f"- .partial temp files created: {partial_created}")
    print("\nA file created in place can be listed by a streaming reader before "
          "its last row is written; that reader may load it half-finished and "
          "never come back for the rest.")


def watch_poll(folder: Path, seconds: float):
    """Poll the folder and report files that kept growing after they first
    appeared under their final events_*.csv name (non-atomic writes)."""
    first_size: dict[str, int] = {}
    last_size: dict[str, int] = {}
    partial_seen = set()
    grew = set()
    empty_at_first_sight = set()
    end = time.time() + seconds
    print(f"watching {folder} for {seconds:g}s (poll every 50 ms)...", file=sys.stderr)
    while time.time() < end:
        try:
            entries = list(os.scandir(folder))
        except FileNotFoundError:
            entries = []
        for e in entries:
            if e.name.endswith(".partial"):
                partial_seen.add(e.name)
                continue
            if not FILE_RE.match(e.name):
                continue
            try:
                size = e.stat().st_size
            except FileNotFoundError:
                continue
            if e.name not in first_size:
                first_size[e.name] = size
                if size == 0:
                    empty_at_first_sight.add(e.name)
            elif size != last_size.get(e.name):
                grew.add(e.name)
            last_size[e.name] = size
        time.sleep(0.05)
    new_files = len(first_size)
    print("# Watch report\n")
    print(f"- new events_*.csv files seen: {new_files}")
    print(f"- .partial temp files seen (atomic write in progress): {len(partial_seen)}")
    print(f"- files that CHANGED SIZE after appearing under their final name: {len(grew)}")
    print(f"- files that were empty when first seen: {len(empty_at_first_sight)}")
    for name in sorted(grew | empty_at_first_sight):
        print(f"    {name}: first seen {first_size[name]} bytes, final {last_size[name]} bytes")
    print("\nA file that grows after appearing can be read half-written by a "
          "streaming reader that lists the folder at that moment.")


# ------------------------------------------------------------- first look
# --columns mode: an assumption-free description of every column (blanks,
# distinct values, numeric ranges, value "shapes"). Meant to be read before
# any rules are written, so the rules come from the data, not from guesses.
def shape(value: str) -> str:
    """The 'shape' of a value: digits become 9, letters become a (lower) or
    A (upper), anything else is kept. Runs of the same letter class are
    collapsed. '2026-12-18 11:30:02' -> '9999-99-99 99:99:99'."""
    out = []
    for ch in value:
        if ch.isdigit():
            c = "9"
        elif ch.isalpha():
            c = "A" if ch.isupper() else "a"
        else:
            c = ch
        if c in "aA" and out and out[-1] == c:
            continue
        out.append(c)
    return "".join(out)


def as_number(value: str):
    """float(value), or None if it is not a plain number."""
    try:
        return float(value)
    except ValueError:
        return None


def first_look(folder: Path):
    """Column-by-column profile that assumes nothing except the documented
    header. Read this BEFORE the full profile and write down what looks odd."""
    files = sorted((p for p in folder.iterdir() if FILE_RE.match(p.name)),
                   key=lambda p: int(FILE_RE.match(p.name).group(1)))
    if not files:
        sys.exit(f"no events_*.csv files in {folder}")

    header_lines = Counter()
    widths = Counter()
    hashes = Counter()
    first_lines_not_header = 0
    columns: dict[int, Counter] = defaultdict(Counter)
    rows = 0

    # Pass 1: tally every raw value per column position, plus file-level
    # facts (header present?, identical files, row widths).
    for path in files:
        raw = path.read_bytes()
        hashes[hashlib.sha256(raw).hexdigest()] += 1
        lines = list(csv.reader(raw.decode("utf-8").splitlines()))
        if not lines:
            continue
        if lines[0][:1] == ["event_id"]:
            header_lines[",".join(lines[0])] += 1
            lines = lines[1:]
        else:
            first_lines_not_header += 1
        for row in lines:
            rows += 1
            widths[len(row)] += 1
            for i, v in enumerate(row):
                columns[i][v] += 1

    # Pass 2: turn the tallies into a markdown report, one section per column.
    out = []
    p = out.append
    p(f"# First look: {folder}")
    p(f"_generated {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M:%S} UTC. "
      "No rules applied: this only describes what is there._\n")
    p("## Files")
    p(f"- files: {len(files)}, data rows (lines after any header): {rows:,}")
    p(f"- files whose first line is NOT a header: {first_lines_not_header}")
    p("- distinct header lines:")
    for h, c in header_lines.most_common():
        p(f"    - ({c} files) {h}")
    p(f"- files whose content exactly matches another file: "
      f"{sum(c - 1 for c in hashes.values() if c > 1)}")
    p(f"- fields per row: {dict(sorted(widths.items()))}\n")

    for i in sorted(columns):
        counts = columns[i]
        name = HEADER[i] if i < N else f"extra column {i + 1}"
        filled = sum(c for v, c in counts.items() if v.strip() != "")
        blank = sum(c for v, c in counts.items() if v.strip() == "")
        total = filled + blank
        p(f"## {i + 1}. {name}")
        p(f"- values present: {total:,} rows ({rows - total:,} rows too short to have it)")
        p(f"- blank: {blank:,} ({100 * blank / max(total, 1):.1f}%)")
        p(f"- distinct values: {len(counts):,}")
        lead = [v for v in counts if v != v.strip()]
        if lead:
            p(f"- values with leading/trailing spaces: "
              f"{', '.join(repr(v) for v in lead[:8])}")
        nums = [(as_number(v), c) for v, c in counts.items() if v.strip()]
        numeric = sum(c for n, c in nums if n is not None)
        if filled and numeric / filled > 0.5:
            vals = sorted(n for n, c in nums if n is not None for _ in range(c))
            p(f"- numeric: {100 * numeric / filled:.1f}% of non-blank values; "
              f"min {vals[0]:g}, median {statistics.median(vals):g}, max {vals[-1]:g}")
            non_num = Counter({v: c for v, c in counts.items()
                               if v.strip() and as_number(v) is None})
            if non_num:
                p(f"- NOT numeric: " + ", ".join(f"{v!r}: {c}" for v, c in non_num.most_common(10)))
            small = Counter({v: c for v, c in counts.items()
                             if (n := as_number(v)) is not None and n <= 0})
            if small:
                p(f"- zero or negative: " + ", ".join(f"{v!r}: {c}" for v, c in small.most_common(10)))
        shapes = Counter()
        for v, c in counts.items():
            shapes[shape(v.strip())] += c
        id_like = len(shapes) > 50   # random ids: shapes are noise, lengths say more
        if id_like:
            lengths = Counter()
            prefixes = Counter()
            for v, c in counts.items():
                lengths[len(v)] += c
                prefixes[v[:2]] += c
            p(f"- looks like an identifier (too many shapes to list); "
              f"lengths: {dict(sorted(lengths.items()))}; "
              f"first two characters: {dict(prefixes.most_common(5))}")
        else:
            p(f"- distinct shapes: {len(shapes)}; most common: "
              + ", ".join(f"{s!r}: {c}" for s, c in shapes.most_common(8)))
        repeated = sum(1 for v, c in counts.items() if v.strip() and c > 1)
        if id_like:
            p(f"- values that appear more than once: {repeated:,}")
        if len(counts) <= 40:
            p("- every value: " + ", ".join(f"{v!r}: {c}" for v, c in counts.most_common()))
        else:
            p("- most common: " + ", ".join(f"{v!r}: {c}" for v, c in counts.most_common(8)))
            rare_shapes = [s for s, c in shapes.items() if c <= max(5, total // 1000)]
            if rare_shapes and not id_like:
                examples = []
                for v in counts:
                    if shape(v.strip()) in rare_shapes and len(examples) < 12:
                        examples.append(v)
                p("- values with a RARE shape: " + ", ".join(repr(v) for v in examples))
        p("")

    p("## What to do with this")
    p("Write down every column where something looks odd: unexpected blanks, "
      "several spellings of one thing, several shapes of one kind of value, "
      "numbers that cannot be right. Then run the full profile to measure them.")
    print("\n".join(out))


# ------------------------------------------------- purchase deep-dives
# Extra sections appended to the full profile that focus on purchases:
# whether 'checkout' really means a purchase, and how much each data problem
# moves the revenue figure when it is left unfixed.
def read_data_rows(files):
    """Every data row (header removed) from the files, in sequence order."""
    rows = []
    for path in files:
        lines = list(csv.reader(path.read_text(encoding="utf-8").splitlines()))
        if lines and lines[0][:1] == ["event_id"]:
            lines = lines[1:]
        rows.extend(lines)
    return rows


def first_seen(rows):
    """Yield rows with all 12 fields that are neither an exact copy of an
    earlier row nor reuse an earlier row's event_id."""
    seen_k, seen_e = set(), set()
    for row in rows:
        if len(row) < N:
            continue
        key = tuple(row[:N])
        eid = row[I["event_id"]].strip()
        dup = key in seen_k or (eid and eid in seen_e)
        seen_k.add(key)
        if dup:
            continue
        if eid:
            seen_e.add(eid)
        yield row


def checkout_analysis(rows):
    """Section 'Is checkout a purchase?'. Returns (report lines, json dict).

    Compares 'checkout' with the other purchase spellings on two kinds of
    evidence: their quantity distributions, and whether an add-to-cart came
    earlier in the same session. If checkout looks like the others, mapping
    it to 'purchase' is justified."""
    # Group events by session and tally quantities per spelling.
    qty_by_group = defaultdict(Counter)   # group label -> raw quantity -> count
    sessions = defaultdict(list)          # session_id -> [(time, canonical, spelling)]
    for row in first_seen(rows):
        sid = row[I["session_id"]].strip()
        ts, _ = parse_time(row[I["event_time"]])
        if sid == "" or ts is None:
            continue
        spelling = row[I["event_type"]].strip()
        canon = EVENT_TYPE_MAP.get(spelling.lower())
        qty = row[I["quantity"]].strip()
        if canon == "purchase":
            qty_by_group[spelling][qty] += 1
        elif canon in ("add_to_cart", "view"):
            qty_by_group[f"{canon} (all spellings)"][qty] += 1
        sessions[sid].append((ts, canon, spelling))

    # Per session: count purchases, and check each purchase for an earlier
    # add-to-cart.
    purchase_spellings = sorted({g for g in qty_by_group if "(all spellings)" not in g})
    per_session = Counter()
    both_sessions = 0
    cart_before = defaultdict(Counter)    # 'checkout'/'other purchase spellings' -> outcome
    for events in sessions.values():
        purch = [e for e in events if e[1] == "purchase"]
        per_session[len(purch)] += 1
        spellings = {e[2] for e in purch}
        if "checkout" in spellings and spellings - {"checkout"}:
            both_sessions += 1
        cart_times = [e[0] for e in events if e[1] == "add_to_cart"]
        for ts, _, spelling in purch:
            group = "checkout" if spelling == "checkout" else "other purchase spellings"
            cart_before[group]["total"] += 1
            if any(t < ts for t in cart_times):
                cart_before[group]["add-to-cart strictly earlier"] += 1
            elif any(t == ts for t in cart_times):
                cart_before[group]["add-to-cart only at the same time"] += 1
            else:
                cart_before[group]["no earlier add-to-cart"] += 1

    def qty_sort(item):
        try:
            return (0, int(item[0]))
        except ValueError:
            return (1, item[0])

    out = []
    p = out.append
    p("## Is checkout a purchase?")
    p("_First-seen rows only: exact copies and reused event_ids skipped, as are rows "
      f"with fewer than {N} fields, a blank session_id or an unparseable event_time._\n")
    p("Quantity distribution (raw value: rows):")
    for g in purchase_spellings + ["add_to_cart (all spellings)", "view (all spellings)"]:
        c = qty_by_group.get(g, Counter())
        dist = ", ".join(f"{q!r}: {n:,}" for q, n in sorted(c.items(), key=qty_sort))
        p(f"- **{g}** ({sum(c.values()):,} rows): {dist or '-'}")
    p(f"\n- sessions: {len(sessions):,}")
    p(f"- sessions containing 'checkout' AND another purchase spelling: {both_sessions:,}")
    p("- purchase-type events per session: "
      + ", ".join(f"{k}: {v:,}" for k, v in sorted(per_session.items())))
    p("\nAdd-to-cart (any spelling) earlier in the same session, by event_time:")
    p("| purchase spelling | events | add-to-cart strictly earlier | only at the same time | none earlier |")
    p("| --- | ---: | ---: | ---: | ---: |")
    for g in ("checkout", "other purchase spellings"):
        c = cart_before[g]
        tot = c["total"]
        def pct(n):
            return f"{n:,} ({100 * n / tot:.1f}%)" if tot else "0"
        p(f"| {g} | {tot:,} | {pct(c['add-to-cart strictly earlier'])} | "
          f"{pct(c['add-to-cart only at the same time'])} | {pct(c['no earlier add-to-cart'])} |")
    p("")

    data = {
        "quantity_by_spelling": {g: dict(c) for g, c in qty_by_group.items()},
        "sessions": len(sessions),
        "sessions_with_checkout_and_other_purchase_spelling": both_sessions,
        "purchase_events_per_session": {str(k): v for k, v in sorted(per_session.items())},
        "add_to_cart_before_purchase": {g: dict(c) for g, c in cart_before.items()},
    }
    return out, data


def purchase_revenue(rows, dedupe=True, ghp_div=True, exact_spelling=False,
                     junk_prices=False, nonpositive_qty=False):
    """Purchase revenue under the corrected rules, with one rule switchable.
    Returns (revenue in GHS, purchase count)."""
    source = first_seen(rows) if dedupe else (r for r in rows if len(r) >= N)
    total, n = 0.0, 0
    for row in source:
        et_raw = row[I["event_type"]]
        if exact_spelling:
            if et_raw != "purchase":
                continue
        elif EVENT_TYPE_MAP.get(et_raw.strip().lower()) != "purchase":
            continue
        try:
            q = int(row[I["quantity"]].strip())
        except ValueError:
            continue
        if q <= 0 and not nonpositive_qty:
            continue
        ts, _ = parse_time(row[I["event_time"]])
        if ts is None:
            continue
        pr, label = parse_price(row[I["unit_price"]])
        if pr is None or (label != "plain" and not junk_prices):
            continue
        if ghp_div and row[I["currency"]].strip() == "GHp":
            pr /= 100
        total += q * pr
        n += 1
    return total, n


def revenue_impact(rows):
    """Section 'Revenue impact of each problem, one at a time'.

    Computes the corrected baseline, then re-runs it with exactly one rule
    switched off per scenario, so each problem's effect on revenue is
    isolated."""
    base, base_n = purchase_revenue(rows)
    scenarios = [
        ("no dedupe", dict(dedupe=False)),
        ("GHp taken at face value", dict(ghp_div=False)),
        ("only the exact spelling 'purchase'", dict(exact_spelling=True)),
        ("junk-format prices accepted ('GHS 240.00', '1,240.00')", dict(junk_prices=True)),
        ("quantity <= 0 accepted", dict(nonpositive_qty=True)),
    ]
    out = []
    p = out.append
    p("## Revenue impact of each problem, one at a time")
    p("_Corrected baseline: duplicates removed (exact row or seen event_id), all purchase "
      "spellings via EVENT_TYPE_MAP, GHp / 100, quantity > 0, valid event_time, plain "
      "numeric prices only. Each line changes ONE of those rules._\n")
    p(f"- corrected baseline: {base_n:,} purchases, GHS {base:,.2f}\n")
    p("| change | revenue (GHS) | difference (GHS) | % difference | purchases | count difference |")
    p("| --- | ---: | ---: | ---: | ---: | ---: |")
    data = {"baseline": {"revenue": base, "purchases": base_n}, "scenarios": {}}
    for label, kw in scenarios:
        rev, n = purchase_revenue(rows, **kw)
        diff = rev - base
        pct = f"{100 * diff / base:+.2f}%" if base else "-"
        p(f"| {label} | {rev:,.2f} | {diff:+,.2f} | {pct} | {n:,} | {n - base_n:+,} |")
        data["scenarios"][label] = {
            "revenue": rev, "purchases": n, "revenue_diff": diff,
            "pct_diff": (100 * diff / base) if base else None,
            "purchase_diff": n - base_n,
        }
    p("")
    return out, data


# ---------------------------------------------------------------- profile
def profile(folder: Path, as_json: Path | None):
    """Default mode: the full profile.

    Outline:
      1. list the landing folder (data files, leftover .partial, anything else)
      2. per file: file-level checks (header, extra columns, identical content)
      3. per row: place it in exactly one bucket, in this order:
           short row -> exact duplicate -> reused event_id -> field checks
         Field checks collect hard 'reasons' (quarantine) and 'soft' issues
         (fixable by normalising, row stays clean).
      4. cross-row checks: product catalogue, category and price consistency
      5. naive vs corrected purchase revenue
      6. write the markdown report (plus deep-dive sections), optional JSON
    """
    # ---- 1. what is in the landing folder
    all_entries = sorted(p.name for p in folder.iterdir())
    files = sorted((folder / n for n in all_entries if FILE_RE.match(n)),
                   key=lambda p: int(FILE_RE.match(p.name).group(1)))
    leftovers = [n for n in all_entries if n.endswith(".partial")]
    other = [n for n in all_entries if not FILE_RE.match(n) and not n.endswith(".partial")]

    if not files:
        sys.exit(f"no events_*.csv files in {folder}")

    # ---- accumulators filled in by the main loop
    f_stats = Counter()
    content_hash_first: dict[str, str] = {}
    identical_files: list[tuple[str, str]] = []
    seqs = []

    rows_read = 0
    bucket = Counter()               # every row lands in exactly one
    quarantine_reason = Counter()    # primary reason, quarantined rows only
    all_issue = Counter()            # every issue seen, a row can have several
    variants = defaultdict(Counter)  # field -> raw spelling -> count
    time_formats = Counter()
    lag_seconds = []
    lag_bucket = Counter()
    width = Counter()

    seen_rows: dict[tuple, tuple[str, int]] = {}   # 12-field key -> (file, seq)
    seen_ids: dict[str, tuple] = {}                # event_id -> key of first row
    id_status: dict[str, str] = {}                 # event_id -> bucket of first row
    dup_within, dup_across = 0, 0
    reused_id_original_quarantined = 0
    reused_id_same_file_twin = 0

    product_cat = defaultdict(Counter)
    product_price = defaultdict(Counter)
    rows_for_price_check = []  # (product_id, value, label)
    cat_variant_rows = []      # (product_id, normalised category, raw)

    revenue = Counter()
    purchases = Counter()

    # ---- 2. + 3. main loop: files in sequence order, then rows in file order
    for path in files:
        name = path.name
        seqs.append(int(FILE_RE.match(name).group(1)))
        raw = path.read_bytes()
        h = hashlib.sha256(raw).hexdigest()
        if h in content_hash_first:
            identical_files.append((name, content_hash_first[h]))
        else:
            content_hash_first[h] = name
        ftime = file_time(name)
        f_stats["files"] += 1
        if raw.endswith(b"\n") is False and raw:
            f_stats["no trailing newline"] += 1

        lines = list(csv.reader(raw.decode("utf-8").splitlines()))
        if not lines:
            f_stats["empty file"] += 1
            continue
        has_header = lines[0][:1] == ["event_id"]
        if has_header:
            hdr = lines[0]
            if hdr[:N] != HEADER:
                f_stats["header in unexpected order"] += 1
            if len(hdr) > N:
                f_stats["header with extra column(s)"] += 1
                for extra in hdr[N:]:
                    variants["extra header column"][extra] += 1
            body = lines[1:]
        else:
            f_stats["no header"] += 1
            body = lines
            if any(len(r) > N for r in body):
                f_stats["no header AND extra column"] += 1

        # First sweep of the file: count widths and remember each row's content
        # minus event_id, to spot "same row, different id" twins later.
        file_content_keys = Counter()
        file_rows = []
        for row in body:
            rows_read += 1
            width[len(row)] += 1
            if len(row) > N:
                variants["ab_variant value"][row[N]] += 1
            file_rows.append(row)
            if len(row) >= N:
                file_content_keys[tuple(row[1:N])] += 1

        for row in file_rows:
            # 1. structure
            if len(row) < N:
                bucket["quarantine"] += 1
                quarantine_reason[f"short row ({len(row)} of {N} fields)"] += 1
                all_issue["short row"] += 1
                continue

            key = tuple(row[:N])
            eid = row[I["event_id"]].strip()

            # 2. exact duplicate of a row already seen
            if key in seen_rows:
                bucket["duplicate: exact copy"] += 1
                if seen_rows[key][0] == name:
                    dup_within += 1
                else:
                    dup_across += 1
                continue
            seen_rows[key] = (name, 0)

            # 3. event_id already used by a different row
            if eid and eid in seen_ids:
                bucket["duplicate: event_id reused, different content"] += 1
                if id_status.get(eid) == "quarantine":
                    reused_id_original_quarantined += 1
                if file_content_keys[tuple(row[1:N])] > 1:
                    reused_id_same_file_twin += 1
                continue

            # 4. field checks
            reasons = []
            soft = []

            if not EVENT_ID_RE.match(eid):
                reasons.append("bad/blank event_id")

            ts, label = parse_time(row[I["event_time"]])
            time_formats[label if ts else "INVALID"] += 1
            if ts is None:
                reasons.append(f"bad event_time")
                variants["bad event_time"][row[I["event_time"]]] += 1
            elif ftime is not None:
                lag = (ftime - ts).total_seconds()
                lag_seconds.append(lag)
                if lag < -60:
                    lag_bucket["in the future (> 1 min ahead of file)"] += 1
                elif lag <= 30:
                    lag_bucket["0-30 s"] += 1
                elif lag <= 120:
                    lag_bucket["30 s - 2 min"] += 1
                elif lag <= 30 * 60:
                    lag_bucket["2 - 30 min"] += 1
                elif lag <= 3600:
                    lag_bucket["30 - 60 min"] += 1
                else:
                    lag_bucket["over 1 hour"] += 1

            et_raw = row[I["event_type"]]
            variants["event_type"][et_raw] += 1
            et = EVENT_TYPE_MAP.get(et_raw.strip().lower())
            if et is None:
                reasons.append("unknown event_type")
            elif et_raw != et:
                soft.append("event_type spelling")

            cat_raw = row[I["category"]]
            variants["category"][cat_raw] += 1
            cat = norm_category(cat_raw)
            if cat is None:
                reasons.append("unknown category")
            elif cat != cat_raw:
                soft.append("category case/spacing/&")

            qty_raw = row[I["quantity"]].strip()
            try:
                qty = int(qty_raw)
            except ValueError:
                qty = None
            if qty is None:
                reasons.append("quantity not an integer")
            elif qty <= 0:
                reasons.append("quantity zero or negative")
                variants["bad quantity"][qty_raw] += 1

            cur = row[I["currency"]].strip()
            variants["currency"][cur] += 1
            price, plabel = parse_price(row[I["unit_price"]])
            if price is None:
                reasons.append("price missing/unparseable")
                variants["bad unit_price"][row[I["unit_price"]]] += 1
            else:
                if plabel != "plain":
                    soft.append(f"price written as {plabel}")
                    variants["odd unit_price"][row[I["unit_price"]]] += 1
                if cur == "GHp":
                    soft.append("price in pesewas (GHp)")
                elif cur != "GHS":
                    reasons.append(f"unknown currency")
            price_ghs = None
            if price is not None:
                price_ghs = price / 100 if cur == "GHp" else price

            pid = row[I["product_id"]].strip()
            if pid == "":
                soft.append("blank product_id")
            elif not pid.isdigit():
                soft.append("non-numeric product_id")
            if pid and cat:
                product_cat[pid][cat] += 1
                if cat != cat_raw:
                    cat_variant_rows.append((pid, cat, cat_raw))
            if pid and price_ghs is not None:
                rows_for_price_check.append((pid, price_ghs, plabel, cur))
                if plabel == "plain" and cur == "GHS":
                    product_price[pid][price_ghs] += 1

            if row[I["session_id"]].strip() == "":
                soft.append("blank session_id")
            if row[I["customer_id"]].strip() == "":
                all_issue["blank customer_id (guest?)"] += 1
            dev = row[I["device"]]
            variants["device"][dev] += 1
            city = row[I["city"]]
            variants["city"][city] += 1
            if "," in city:
                soft.append("city with region suffix")

            # 5. record issues and place the row in its final bucket
            for s in soft:
                all_issue[s] += 1
            for rsn in reasons:
                all_issue[rsn] += 1

            if eid:
                seen_ids[eid] = key
            if reasons:
                bucket["quarantine"] += 1
                quarantine_reason[reasons[0]] += 1
                id_status[eid] = "quarantine"
            else:
                bucket["clean (after normalising)"] += 1
                id_status[eid] = "clean"

    # ---- 4. cross-row checks. Treat the most common plain GHS price and the
    #      most common category of each product as its "catalogue" value, then
    #      check odd-looking prices and category spellings against it.
    known_products = {p for p in product_price}
    unknown_pid_rows = sum(1 for pid, *_ in rows_for_price_check if pid not in known_products)

    modal_price = {p: c.most_common(1)[0][0] for p, c in product_price.items()}
    price_check = Counter()
    for pid, v, label, cur in rows_for_price_check:
        if label == "plain" and cur == "GHS":
            continue
        tag = f"{label} / {cur}"
        if pid not in modal_price:
            price_check[(tag, "product unknown")] += 1
        elif abs(modal_price[pid] - v) < 0.01:
            price_check[(tag, "matches catalogue price")] += 1
        else:
            price_check[(tag, f"does NOT match catalogue price")] += 1

    multi_cat_products = {p: dict(c) for p, c in product_cat.items() if len(c) > 1}
    # the catalogue = products seen often; one-off ids are suspects
    catalogue = {p for p, c in product_cat.items() if sum(c.values()) >= 5}
    usual_cat = {p: product_cat[p].most_common(1)[0][0] for p in catalogue}
    rare_pid_rows = sum(sum(c.values()) for p, c in product_cat.items() if p not in catalogue)
    cat_variant_check = Counter()
    for pid, cat, raw_c in cat_variant_rows:
        if pid not in usual_cat:
            cat_variant_check[(raw_c, "product not in catalogue")] += 1
        elif usual_cat[pid] == cat:
            cat_variant_check[(raw_c, "same category, only spelled differently")] += 1
        else:
            cat_variant_check[(raw_c, f"WRONG category (product is really {usual_cat[pid]})")] += 1

    # ---- 5. revenue: naive reading vs deduplicated, normalised reading
    #      (a separate pass over the raw files, independent of the buckets)
    naive, correct = 0.0, 0.0
    naive_n, correct_n = 0, 0
    seen_k, seen_e = set(), set()
    for path in files:
        lines = list(csv.reader(path.read_text(encoding="utf-8").splitlines()))
        if lines and lines[0][:1] == ["event_id"]:
            lines = lines[1:]
        for row in lines:
            if len(row) < N:
                continue
            p_raw = row[I["unit_price"]]
            try:
                q = int(row[I["quantity"]])
            except ValueError:
                q = None
            # naive: exact 'purchase' only, price taken at face value, no dedupe
            if row[I["event_type"]] == "purchase" and q is not None:
                try:
                    naive += q * float(p_raw)
                    naive_n += 1
                except ValueError:
                    pass
            # correct: every purchase spelling, first copy only, GHp / 100
            key = tuple(row[:N])
            eid = row[0].strip()
            if key in seen_k or (eid and eid in seen_e):
                seen_k.add(key)
                continue
            seen_k.add(key)
            if eid:
                seen_e.add(eid)
            et = EVENT_TYPE_MAP.get(row[I["event_type"]].strip().lower())
            pr, _ = parse_price(p_raw)
            ts, _ = parse_time(row[I["event_time"]])
            if et == "purchase" and q and q > 0 and pr is not None and ts is not None:
                if row[I["currency"]].strip() == "GHp":
                    pr /= 100
                correct += q * pr
                correct_n += 1

    # ---- 6. report: markdown to stdout, then the deep-dive sections,
    #      then (optionally) the same numbers as JSON
    total_bucketed = sum(bucket.values())
    out = []
    p = out.append
    p(f"# Feed profile: {folder}")
    p(f"_generated {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M:%S} UTC_\n")

    p("## Files")
    p(f"- events_*.csv files: {f_stats['files']} (sequence {min(seqs)}-{max(seqs)})")
    gaps = sorted(set(range(min(seqs), max(seqs) + 1)) - set(seqs))
    p(f"- gaps in sequence numbers: {len(gaps)}" + (f" {gaps[:20]}" if gaps else ""))
    p(f"- files with NO header row: {f_stats['no header']}")
    p(f"- files whose header has an extra column: {f_stats['header with extra column(s)']}"
      + (f" ({dict(variants['extra header column'])})" if variants['extra header column'] else ""))
    p(f"- header-less files that also carry an extra column: {f_stats['no header AND extra column']}")
    p(f"- files byte-for-byte identical to an earlier file (re-uploads): {len(identical_files)}")
    for a, b in identical_files[:10]:
        p(f"    {a} == {b}")
    if len(identical_files) > 10:
        p(f"    ... and {len(identical_files) - 10} more")
    p(f"- leftover .partial files: {len(leftovers)}; other unexpected files: {len(other)}\n")

    p("## Row reconciliation")
    p("| bucket | rows | % |")
    p("| --- | ---: | ---: |")
    for k, v in sorted(bucket.items(), key=lambda kv: -kv[1]):
        p(f"| {k} | {v:,} | {100 * v / rows_read:.2f} |")
    p(f"| **total** | **{total_bucketed:,}** | |")
    p(f"\nData rows read: {rows_read:,}. Reconciles: "
      f"{'YES' if total_bucketed == rows_read else 'NO, CHECK THE SCRIPT'}\n")
    p(f"- exact copies inside the same file: {dup_within:,}")
    p(f"- exact copies of a row from an earlier file: {dup_across:,}")
    p(f"- event_id reused by a different row: "
      f"{bucket['duplicate: event_id reused, different content']:,}")
    p(f"    - of those, the row's other fields match another row in the same file "
      f"(a copy wearing an old id): {reused_id_same_file_twin:,}")
    p(f"    - of those, the id's FIRST row was itself quarantined "
      f"(dedupe on clean rows only would let the copy in): {reused_id_original_quarantined:,}\n")

    p("## Would-quarantine rows by primary reason")
    for k, v in quarantine_reason.most_common():
        p(f"- {k}: {v:,}")
    p("")

    p("## Every issue seen (a row can have more than one; duplicates excluded)")
    for k, v in all_issue.most_common():
        p(f"- {k}: {v:,}")
    p("")

    p("## Event time")
    p("Formats:")
    for k, v in time_formats.most_common():
        p(f"- {k}: {v:,}")
    p("\nLateness = file name timestamp minus event_time "
      "(assumes both are UTC; check the median below looks like a few seconds):")
    order = ["in the future (> 1 min ahead of file)", "0-30 s", "30 s - 2 min",
             "2 - 30 min", "30 - 60 min", "over 1 hour"]
    for k in order:
        if lag_bucket[k]:
            p(f"- {k}: {lag_bucket[k]:,}")
    if lag_seconds:
        qs = statistics.quantiles(lag_seconds, n=100)
        p(f"- median {statistics.median(lag_seconds):.0f} s, p95 {qs[94]:.0f} s, "
          f"p99 {qs[98]:.0f} s, max {max(lag_seconds) / 3600:.1f} h")
    p("")

    p("## Spellings and values")
    for field in ["event_type", "category", "currency", "device", "city",
                  "bad event_time", "bad unit_price", "odd unit_price",
                  "bad quantity", "ab_variant value"]:
        if variants[field]:
            vals = ", ".join(f"{k!r}: {v}" for k, v in variants[field].most_common(15))
            p(f"- **{field}**: {vals}")
    p(f"- **row widths**: {dict(sorted(width.items()))}\n")

    p("## Products and prices")
    p(f"- catalogue (product_ids seen 5+ times): {len(catalogue)} products, ids "
      f"{min(catalogue, key=int) if catalogue else '-'}-{max(catalogue, key=int) if catalogue else '-'}")
    rare = sorted(p_ for p_ in product_cat if p_ not in catalogue)
    p(f"- product_ids seen fewer than 5 times (not in catalogue): {len(rare)} ids, "
      f"{rare_pid_rows} rows, e.g. {rare[:8]}")
    p(f"- products seen with more than one price at face value: "
      f"{sum(1 for c in product_price.values() if len(c) > 1)}")
    p(f"- catalogue products seen under more than one category: "
      f"{sum(1 for p_ in multi_cat_products if p_ in catalogue)}")
    p("- rows whose category was spelled unusually, checked against the product's usual category:")
    for (raw_c, verdict), v in sorted(cat_variant_check.items()):
        p(f"    - {raw_c!r}: {verdict}: {v}")
    p("- odd prices checked against the product's usual price:")
    for (tag, verdict), v in sorted(price_check.items()):
        p(f"    - {tag}: {verdict}: {v}")
    p("")

    p("## Purchase revenue: what a naive load would report")
    p(f"- naive (event_type == 'purchase' exactly, price at face value, no dedupe): "
      f"{naive_n:,} purchases, GHS {naive:,.2f}")
    p(f"- corrected (all purchase spellings, GHp / 100, duplicates removed, bad rows out): "
      f"{correct_n:,} purchases, GHS {correct:,.2f}")
    if correct:
        p(f"- naive is off by GHS {naive - correct:,.2f} ({100 * (naive - correct) / correct:+.1f}%)")
    p("\n_Both are diagnostics, not the Finance figure. The pipeline's own count is what "
      "has to match Finance._\n")

    data_rows = read_data_rows(files)
    checkout_lines, checkout_data = checkout_analysis(data_rows)
    impact_lines, impact_data = revenue_impact(data_rows)
    out.extend(checkout_lines)
    out.extend(impact_lines)

    text = "\n".join(out)
    print(text)
    if as_json:
        as_json.write_text(json.dumps({
            "files": dict(f_stats), "identical_files": identical_files,
            "rows_read": rows_read, "buckets": dict(bucket),
            "quarantine_reasons": dict(quarantine_reason),
            "issues": dict(all_issue), "time_formats": dict(time_formats),
            "lateness": dict(lag_bucket),
            "variants": {k: dict(v) for k, v in variants.items()},
            "revenue": {"naive": naive, "naive_n": naive_n,
                        "correct": correct, "correct_n": correct_n},
            "checkout_analysis": checkout_data,
            "revenue_impact": impact_data,
        }, indent=2, default=str))


# ------------------------------------------------------------ catalog sql
# --catalog-sql mode: derive the product -> category table from the feed and
# write it as SQL for product_catalog (sql/050_product_catalog.sql). The SQL
# goes to stdout and the human summary to stderr, so stdout can be redirected
# straight into a .sql file.
CATALOG_MIN_ROWS = 5          # same threshold as the full profile's catalogue
PG_INT_MAX = 2**31 - 1        # product_id is a Postgres integer
CATALOG_SQL_TARGET = "sql/055_product_catalog_data.sql"


def catalog_sql(folder: Path):
    """Write INSERTs for product_catalog to stdout, built from the feed.

    Only first-seen rows whose product_id is ASCII digits and whose category
    text is EXACTLY a canonical category count as evidence. Per product:
    rows_seen = rows counted, category = the most common one (ties broken
    alphabetically, so the output is stable), agreement_pct = its share."""
    from decimal import Decimal, ROUND_HALF_UP

    # ---- read the feed exactly as the full profile does
    files = sorted((p for p in folder.iterdir() if FILE_RE.match(p.name)),
                   key=lambda p: int(FILE_RE.match(p.name).group(1)))
    if not files:
        sys.exit(f"no events_*.csv files in {folder}; nothing written")

    # ---- count category texts per product, strict rows only
    per_product: dict[int, Counter] = defaultdict(Counter)
    first_seen_rows = rows_used = out_of_range = 0
    for row in first_seen(read_data_rows(files)):
        first_seen_rows += 1
        pid_raw = row[I["product_id"]]
        cat = row[I["category"]]
        if not re.fullmatch(r"[0-9]+", pid_raw) or cat not in CANON_CATEGORIES:
            continue
        pid = int(pid_raw)      # '007' and '7' are the same integer key
        if pid > PG_INT_MAX:
            out_of_range += 1
            continue
        per_product[pid][cat] += 1
        rows_used += 1

    # ---- one catalogue row per product with enough evidence
    catalog = []                # (product_id, category, rows_seen, agreement_pct)
    left_out = {}               # product_id -> rows_seen
    for pid in sorted(per_product):
        counts = per_product[pid]
        seen = sum(counts.values())
        if seen < CATALOG_MIN_ROWS:
            left_out[pid] = seen
            continue
        cat, top = min(counts.items(), key=lambda kv: (-kv[1], kv[0]))
        pct = (Decimal(100 * top) / Decimal(seen)).quantize(Decimal("0.01"), ROUND_HALF_UP)
        catalog.append((pid, cat, seen, pct))

    if not catalog:
        sys.exit(f"no product_id has {CATALOG_MIN_ROWS}+ qualifying rows "
                 f"({rows_used:,} qualifying rows, {len(per_product)} products); "
                 "nothing written")

    # ---- the SQL file, to stdout
    def ascii_text(s: str) -> str:
        """Keep a value safe inside a one-line SQL comment."""
        return s.encode("ascii", "backslashreplace").decode().replace("\n", " ")

    landing = ascii_text(str(folder))
    target = CATALOG_SQL_TARGET.replace("/", "\\")
    command = (f"docker compose exec -T spark python3 /opt/kloudkart/jobs/tools/"
               f"profile_feed.py --catalog-sql --landing {landing}"
               f" | Out-File -Encoding utf8 {target}")
    # left-out list as comment lines of about 74 characters, never splitting
    # an entry such as "123 (4)" across lines
    left_out_lines, line = [], ""
    for pid, n in left_out.items():
        entry = f"{pid} ({n})"
        if line and len(line) + 2 + len(entry) > 74:
            left_out_lines.append(line + ",")
            line = entry
        else:
            line = f"{line}, {entry}" if line else entry
    left_out_lines.append(line or "none")

    out = []
    p = out.append
    p("-- product_catalog: the category of each product_id, derived from the feed.")
    p("--")
    p("-- GENERATED by jobs/tools/profile_feed.py --catalog-sql. Do not edit by hand:")
    p("-- regenerate it instead.")
    p("--")
    p(f"-- generated:       {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
    p(f"-- landing folder:  {landing}")
    p(f"-- files read:      {len(files)}")
    p(f"-- rows considered: {rows_used:,} (first-seen rows with an all-digit "
      f"product_id and an exact category, out of {first_seen_rows:,} first-seen rows)")
    p(f"-- products written: {len(catalog)} (only products with "
      f"{CATALOG_MIN_ROWS}+ such rows)")
    p(f"-- left out, fewer than {CATALOG_MIN_ROWS} rows, product_id (rows): "
      f"{len(left_out)} products")
    for line in left_out_lines:
        p(f"--   {line}")
    p("--")
    p("-- regenerate with:")
    p(f"--   {command}")
    p("")
    p("INSERT INTO product_catalog (product_id, category, rows_seen, agreement_pct) VALUES")
    p(",\n".join(f"    ({pid}, '{cat}', {seen}, {pct})" for pid, cat, seen, pct in catalog))
    p("ON CONFLICT (product_id) DO UPDATE SET")
    p("    category      = EXCLUDED.category,")
    p("    rows_seen     = EXCLUDED.rows_seen,")
    p("    agreement_pct = EXCLUDED.agreement_pct;")
    sys.stdout.write("\n".join(out) + "\n")

    # ---- human summary, to stderr
    by_cat = defaultdict(lambda: [0, 0])          # category -> [products, rows]
    for _, cat, seen, _ in catalog:
        by_cat[cat][0] += 1
        by_cat[cat][1] += seen
    err = sys.stderr
    print(f"product_catalog: {len(catalog)} products written, ids "
          f"{catalog[0][0]}-{catalog[-1][0]}", file=err)
    for cat in CANON_CATEGORIES:
        prods, rows = by_cat.get(cat, (0, 0))
        print(f"  {cat}: {prods} products, {rows:,} rows", file=err)
    print(f"  left out (fewer than {CATALOG_MIN_ROWS} rows): {len(left_out)} products", file=err)
    if out_of_range:
        print(f"  skipped {out_of_range} rows whose product_id is too large "
              "for a Postgres integer", file=err)
    for pid, cat, seen, pct in catalog:
        if pct < 100:
            print(f"WARNING: product {pid} -> {cat} agrees in only {pct}% "
                  f"of its {seen} rows: {dict(per_product[pid])}", file=err)


# ------------------------------------------------------------------ entry
def main():
    """Parse arguments and run one of the four modes: --columns (first
    look), --watch N (atomic-write check), --catalog-sql (product_catalog
    as SQL) or, by default, the full profile."""
    ap =argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--landing", type=Path,
                    default=Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")))
    ap.add_argument("--watch", type=float, default=0,
                    help="instead of profiling, watch the folder for N seconds "
                         "and report files written non-atomically")
    ap.add_argument("--json", type=Path, help="also write the numbers as JSON here")
    ap.add_argument("--columns", action="store_true",
                    help="first look: describe every column with no rules applied")
    ap.add_argument("--catalog-sql", action="store_true",
                    help="write product_catalog INSERTs derived from the feed to "
                         "stdout (summary on stderr)")
    args = ap.parse_args()
    if args.columns:
        first_look(args.landing)
    elif args.catalog_sql:
        catalog_sql(args.landing)
    elif args.watch:
        watch(args.landing, args.watch)
    else:
        profile(args.landing, args.json)


if __name__ == "__main__":
    main()