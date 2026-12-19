"""Cleaning rules for one line of the shopper-event feed.

Plain Python with no Spark inside: stream_job.py applies clean_line() to every
line as a Spark UDF (decision 3.2). Keeping the rules here means they can be
tested with plain unittest on real feed lines (jobs/tests/test_cleaning.py).

The rules follow jobs/tools/profile_feed.py, the script that produced the
Phase 1 findings, and run in the same order, so the pipeline's quarantine
counts can be compared with data_findings.md. Where a rule deliberately
differs from the profiler, its docstring says so.

Order of checks; the first one a line fails is its quarantine reason
(decision 3.3):
    header line (dropped, not data)
    short_row / too_many_fields
    missing_event_id
    invalid_event_time
    unknown_event_type
    invalid_quantity / non_positive_quantity
    invalid_price           (price text not a plain number)
    unknown_currency
    invalid_price           (amount not exact to the pesewa, or too large)

The remaining fields never send a row to quarantine; they are only tidied
(decision 3.5): blanks become None, the ", Greater Accra" suffix is removed
from city, an unusable product ID becomes None (counted), and ab_variant is
kept whatever its value.

Category is NOT decided here. It needs the live product_catalog and
categories tables, so it is looked up in PostgreSQL during the write
(decision 2.7; piece 3).
"""

from __future__ import annotations

import csv
import datetime as dt
import re
from decimal import Decimal

# Column order of the feed (event_generator.py HEADER). Files are read by
# position, never by header, because 11 of 600 files had no header
# (finding 8).
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]
N_FIELDS = len(HEADER)                        # 12
HEADER_WITH_VARIANT = HEADER + ["ab_variant"] # 10 of 600 files (finding 15)

# Same pattern as profile_feed.py: the generator writes "e-" plus 13 hex
# digits. A blank or malformed ID cannot be used to spot duplicates.
EVENT_ID_RE = re.compile(r"^e-[0-9a-f]{13}$")

# The three text formats seen in the feed, tried in order (finding 11). Each
# is fixed exactly, never guessed:
#   - the ISO form only accepts the literal "+00:00" offset, the only one
#     seen; another offset is quarantined rather than assumed (as in
#     profile_feed.py);
#   - dd/mm/yyyy is day first, always. The 18th proved the order in Phase 1,
#     and a fixed format means 05/12 is 5 December, never 12 May.
TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",          # 2026-12-18 11:30:02
    "%Y-%m-%dT%H:%M:%S+00:00",    # 2026-12-18T11:30:02+00:00
    "%d/%m/%Y %H:%M",             # 18/12/2026 11:30 (no seconds)
)
EPOCH_MILLIS_RE = re.compile(r"^\d{13}$")   # 1797593402000
UNIX_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)

# Every event_type spelling seen in the feed, lowercased, mapped to the one
# name raw_events accepts (finding 3). Same map as profile_feed.py.
# checkout counts as a purchase (decision 1.1). Anything else is
# unknown_event_type: a new event type is quarantined, never guessed
# (decision 2.11).
EVENT_TYPE_MAP = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}

# Quantity: ASCII digits only, optional minus sign. Stricter than Python's
# int(), which also accepts "1_000", "+1" and non-ASCII digits.
QUANTITY_RE = re.compile(r"^-?[0-9]+$")
# raw_events.quantity is a PostgreSQL integer; a larger value would fail the
# whole batch with "out of range", so it is quarantined instead.
MAX_QUANTITY = 2_147_483_647

# Price: digits with an optional decimal part, nothing else. No sign (a
# negative price would break raw_events' CHECK >= 0 and fail the batch), no
# "GHS " prefix and no thousands commas: those were junk values in the feed,
# not real prices (finding 5; decision 3.4).
PRICE_RE = re.compile(r"^[0-9]+(\.[0-9]+)?$")
CURRENCY_DIVISOR = {"GHS": Decimal(1), "GHp": Decimal(100)}  # GHp = pesewas
ONE_PESEWA = Decimal("0.01")
# raw_events.unit_price_ghs is numeric(12,2): at most 9,999,999,999.99.
PRICE_LIMIT_GHS = Decimal("10000000000")

# Product ID: raw_events.product_id is a PostgreSQL integer. Anything that is
# not a whole number in range is treated like a blank product: the event is
# kept and its product_id is None (decisions 1.3 and 3.5).
PRODUCT_ID_RE = re.compile(r"^[0-9]+$")
MAX_PRODUCT_ID = 2_147_483_647

# The wrong region the feed appends to city names (finding 14).
CITY_SUFFIX = ", Greater Accra"

# What clean_line() can say about a line.
KIND_HEADER = "header"           # a header line: dropped, counted per batch
KIND_QUARANTINE = "quarantine"   # broken: goes to the quarantine table
KIND_CLEAN = "clean"             # valid: goes on to raw_events

# Every result has exactly these keys, whatever its kind, because Spark turns
# the result into a struct with a fixed set of columns. Keys that don't apply
# are None.
RESULT_KEYS = (
    "kind", "reason",
    "event_id", "event_time", "session_id", "customer_id",
    "product_id", "product_id_unusable", "category_text",
    "event_type", "quantity", "unit_price_ghs", "currency",
    "device", "city", "ab_variant",
)


def split_line(line: str) -> list[str]:
    """Split one feed line into fields.

    Uses Python's csv module because the generator writes with csv.writer:
    csv.reader undoes exactly what it did, including quoted commas such as
    "Kumasi, Greater Accra" (finding 14), which stays one field.
    A trailing empty field is kept (",Accra," gives 13 fields), so a blank
    ab_variant still counts as a 13th column.
    An empty line gives [] and so becomes a short_row.
    csv.Error is deliberately not caught: Phase 1 saw no line that triggers
    it, and guessing what such a line means would be worse than the batch
    failing loudly (decision 2.1).
    """
    return next(csv.reader([line.rstrip("\r\n")]), [])


def is_header(fields: list[str]) -> bool:
    """True if the line is a header, with or without ab_variant.

    Header lines are not data, so they are dropped. Because files are read
    by position, a headerless file's first line is just data (finding 8).
    """
    names = [f.strip() for f in fields]
    return names == HEADER or names == HEADER_WITH_VARIANT


def shape_reason(fields: list[str]) -> str | None:
    """Quarantine reason if the line has the wrong number of fields, else None.

    12 fields is normal; 13 means the optional ab_variant column (finding 15).
    Fewer than 12: the row was cut short and values would land in the wrong
    columns (finding 10). More than 13: a new column or an unquoted comma;
    keeping the first 13 would silently load shifted values (decision 3.3).
    """
    if len(fields) < N_FIELDS:
        return "short_row"
    if len(fields) > N_FIELDS + 1:
        return "too_many_fields"
    return None


def valid_event_id(raw: str) -> str | None:
    """The event ID if it has the generator's format, else None.

    Surrounding spaces are ignored, as in profile_feed.py.
    """
    event_id = raw.strip()
    return event_id if EVENT_ID_RE.match(event_id) else None


def parse_event_time(raw: str) -> dt.datetime | None:
    """The event time as a UTC datetime, or None if it can't be read.

    Accepts the four formats of finding 11. The feed's times are UTC (the
    13-second median gap between file and event times in Phase 1 confirmed
    it), so the three text formats are marked as UTC.
    Deliberate differences from profile_feed.py:
      - the result is timezone-aware (UTC), so Spark and PostgreSQL can't
        read it in another time zone;
      - epoch milliseconds are added as whole milliseconds to 1970-01-01,
        instead of dividing by 1000, so no floating-point rounding is
        possible.
    Values that only look like dates are caught by parsing them:
    "0000-00-00 00:00:00" and "2026-13-45 99:99:99" have the right shape
    but no real date (finding 10).
    """
    s = raw.strip()
    if EPOCH_MILLIS_RE.match(s):
        return UNIX_EPOCH + dt.timedelta(milliseconds=int(s))
    for fmt in TIME_FORMATS:
        try:
            return dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc)
        except ValueError:
            pass
    return None


def map_event_type(raw: str) -> str | None:
    """view, add_to_cart or purchase; None for a spelling not in the map."""
    return EVENT_TYPE_MAP.get(raw.strip().lower())


def parse_quantity(raw: str) -> tuple[int | None, str | None]:
    """(quantity, None) if valid, else (None, quarantine reason).

    Zero and negative quantities (0, -1, -2 in the feed) are
    non_positive_quantity (finding 10). Anything that is not a whole number
    (abc, 1.5, blank) is invalid_quantity (decision 3.3), as is a number too
    large for raw_events' integer column.
    """
    s = raw.strip()
    if not QUANTITY_RE.match(s):
        return None, "invalid_quantity"
    quantity = int(s)
    if quantity <= 0:
        return None, "non_positive_quantity"
    if quantity > MAX_QUANTITY:
        return None, "invalid_quantity"
    return quantity, None


def parse_price(raw_price: str, raw_currency: str) -> tuple[Decimal | None, str | None, str | None]:
    """(price in cedis, currency, None) if valid, else (None, None, reason).

    Three steps, in profile_feed.py's order (price before currency):
      1. The price text must be a plain number, else invalid_price. That
         quarantines blank, N/A and null (finding 10), the junk values
         "GHS 240.00" and "1,240.00" (finding 5) and negative prices.
         Deliberate difference from profile_feed.py, which accepted the junk
         values and negative numbers: none of the junk values matched the
         product's usual price, so reformatting them would load wrong prices
         that look valid (decision 3.4).
      2. The currency must be exactly GHS or GHp, else unknown_currency.
      3. GHp is divided by 100 (finding 1). The amount in cedis must be exact
         to the pesewa and fit numeric(12,2), else invalid_price. Otherwise
         PostgreSQL would silently round (8500.5 GHp = 85.005 GHS) or fail the
         batch.
    Decimal is used throughout, never float: float can't hold 85.01 exactly,
    and money must be exact (decision 2.2).
    """
    s = raw_price.strip()
    if not PRICE_RE.match(s):
        return None, None, "invalid_price"

    currency = raw_currency.strip()
    if currency not in CURRENCY_DIVISOR:
        return None, None, "unknown_currency"

    price = Decimal(s) / CURRENCY_DIVISOR[currency]
    if price >= PRICE_LIMIT_GHS or price != price.quantize(ONE_PESEWA):
        return None, None, "invalid_price"
    return price.quantize(ONE_PESEWA), currency, None


def blank_to_none(raw: str) -> str | None:
    """The value with surrounding spaces removed, or None if that leaves
    nothing. raw_events stores blank as NULL, never '' (decision 2.2)."""
    s = raw.strip()
    return s or None


def parse_product_id(raw: str) -> tuple[int | None, bool]:
    """(product_id, unusable).

    A whole number in range gives (number, False); unknown 5-digit IDs are
    kept like any other (decision 1.3). Blank gives (None, False). Anything
    else (abc, -5, a number too large for the integer column) gives
    (None, True): the event is kept like one with a blank product, as
    profile_feed.py did ("non-numeric product_id" was a soft issue), and the
    flag lets each batch log how many were turned into None, so the change
    is counted, never silent. The original value stays in raw_line.
    """
    s = raw.strip()
    if s == "":
        return None, False
    if PRODUCT_ID_RE.match(s) and int(s) <= MAX_PRODUCT_ID:
        return int(s), False
    return None, True


def clean_city(raw: str) -> str | None:
    """City without the wrong ", Greater Accra" suffix (finding 14).

    Only that exact suffix is removed, so "Kumasi, Greater Accra" becomes
    "Kumasi" and nothing else is changed. Lagos is a real city (decision 1.5).
    """
    s = raw.strip()
    if s.endswith(CITY_SUFFIX):
        s = s[: -len(CITY_SUFFIX)].strip()
    return s or None


def category_text(raw: str) -> str | None:
    """The category text exactly as written; None only if completely empty.

    Deliberately NOT trimmed or tidied. It is only trusted when it is exactly
    one of the real categories (decision 2.7), and odd spellings such as
    "Groceries " (trailing space) named the wrong category about 2 times in
    3 (finding 6). Trimming would turn a suspect value into a trusted one.
    """
    return raw if raw != "" else None


def _result(kind: str, **values) -> dict:
    """A result with every key of RESULT_KEYS; keys not given are None."""
    result = dict.fromkeys(RESULT_KEYS)
    result["kind"] = kind
    result.update(values)
    return result


def _quarantine(reason: str, event_id: str | None) -> dict:
    """A quarantine result.

    The event ID is kept whenever it is valid, even when another part of the
    row is broken, because a quarantined ID must block later copies of the
    same event (decision 2.4).
    """
    return _result(KIND_QUARANTINE, reason=reason, event_id=event_id)


def clean_line(line: str) -> dict:
    """Classify and clean one raw feed line.

    Returns a dict with every key in RESULT_KEYS. "kind" is header,
    quarantine (with "reason" and, when valid, "event_id") or clean (with
    every cleaned field).
    """
    fields = split_line(line)
    if is_header(fields):
        return _result(KIND_HEADER)

    # Read the ID first, so even a short row keeps it (decision 2.4).
    event_id = valid_event_id(fields[0]) if fields else None

    reason = shape_reason(fields)
    if reason is not None:
        return _quarantine(reason, event_id)

    if event_id is None:
        return _quarantine("missing_event_id", None)

    event_time = parse_event_time(fields[1])
    if event_time is None:
        return _quarantine("invalid_event_time", event_id)

    event_type = map_event_type(fields[6])
    if event_type is None:
        return _quarantine("unknown_event_type", event_id)

    quantity, reason = parse_quantity(fields[7])
    if reason is not None:
        return _quarantine(reason, event_id)

    unit_price_ghs, currency, reason = parse_price(fields[8], fields[9])
    if reason is not None:
        return _quarantine(reason, event_id)

    product_id, product_id_unusable = parse_product_id(fields[4])
    # ab_variant only exists in 13-field rows (finding 15); any value is kept.
    ab_variant = blank_to_none(fields[12]) if len(fields) == N_FIELDS + 1 else None

    return _result(
        KIND_CLEAN,
        event_id=event_id,
        event_time=event_time,
        session_id=blank_to_none(fields[2]),     # blank = flagged (decision 1.4)
        customer_id=blank_to_none(fields[3]),    # blank = guest shopper
        product_id=product_id,
        product_id_unusable=product_id_unusable,
        category_text=category_text(fields[5]),
        event_type=event_type,
        quantity=quantity,
        unit_price_ghs=unit_price_ghs,
        currency=currency,
        device=blank_to_none(fields[10]),
        city=clean_city(fields[11]),
        ab_variant=ab_variant,
    )
