"""Tests of the writer's SQL against the real PostgreSQL database.

Each test runs the whole chain except Spark, on lines shaped like the feed:
    file text -> split_file_lines -> clean_line -> first_copies
              -> write_batch_rows (the SQL in jobs/common/writer.py)
then checks what landed in the tables, and ROLLS BACK, so nothing is left
behind and the tests are safe on a database that already holds real data.
Test rows use event IDs starting "e-7e57", stream name "test-writer" and
batch IDs below 0, so they can't be mistaken for real ones.
The scoreboard recount reads EVERY raw_events row in a touched minute, real
ones included, so the scoreboard tests use event times and file landing
times in 1999 (as sql/tests/test_constraints.sql does): they can never meet
real rows.

Needs the tables from sql/*.sql (scripts/init_db.ps1). Connects with the
PG* environment variables the Spark container already has (no password in
code). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_writer_db.py -v
"""

import csv
import datetime as dt
import io
import sys
import unittest
from collections import Counter
from decimal import Decimal
from pathlib import Path

import psycopg

# Make jobs/ importable, so "common.*" resolves when the file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.batch import first_copies, split_file_lines  # noqa: E402
from common.cleaning import HEADER, KIND_HEADER, clean_line  # noqa: E402
from common.writer import Counts, write_batch_rows  # noqa: E402

UTC = dt.timezone.utc
READY = "file:///opt/kloudkart/landing/ready/"
F10 = READY + "events_9000010_20261219T163956.csv"
F13 = READY + "events_9000013_20261219T164005.csv"
# Scoreboard test files, all landing on 1999-01-01 (see the docstring).
G1 = READY + "events_9000101_19990101T120340.csv"      # 12:03:40
G2 = READY + "events_9000102_19990101T120350.csv"      # 12:03:50
G_REUPLOAD = READY + "events_9000103_19990101T120500.csv"   # 12:05:00
G_LATE = READY + "events_9000104_19990101T123400.csv"  # 12:34:00
G_OUTAGE = READY + "events_9000105_19990101T140010.csv"     # 14:00:10


def t1999(h, m, s=0):
    """A UTC time on 1999-01-01."""
    return dt.datetime(1999, 1, 1, h, m, s, tzinfo=UTC)


LANDED = {F10: dt.datetime(2026, 12, 19, 16, 39, 56, tzinfo=UTC),
          F13: dt.datetime(2026, 12, 19, 16, 40, 5, tzinfo=UTC),
          G1: t1999(12, 3, 40), G2: t1999(12, 3, 50),
          G_REUPLOAD: t1999(12, 5, 0), G_LATE: t1999(12, 34, 0),
          G_OUTAGE: t1999(14, 0, 10)}
STREAM = "test-writer"
PHONES = "Phones and Accessories"

# Every scoreboard row in the 1999 test range (value_ghs last, so r[:4] is
# still minute, category, type and count).
SCOREBOARD_1999 = """
SELECT window_start, category, event_type, event_count, updated_at, value_ghs
FROM scoreboard
WHERE window_start >= '1999-01-01 00:00:00+00' AND window_start < '2000-01-01 00:00:00+00'
ORDER BY 1, 2, 3
"""


def eid(n):
    """A valid test event ID: "e-7e57" plus 9 hex digits (13 in total)."""
    return f"e-7e57{n:09x}"


def line(event_id, product_id="9003", category="Phones and Accessories",
         event_type="view", quantity="1", unit_price="85.00", currency="GHS",
         event_time="2026-12-19 16:40:02"):
    """One feed line, written by csv.writer as the generator does."""
    buf = io.StringIO()
    csv.writer(buf).writerow([event_id, event_time, "s-7e57", "",
                              product_id, category, event_type, quantity,
                              unit_price, currency, "android", "Accra"])
    return buf.getvalue()


def batch(files):
    """Turn {path: [lines]} into what the job will have for one batch:
    (files with their landing times, kept rows, in-batch duplicates)."""
    rows = []
    for path, lines in files.items():
        text = "".join(lines)
        for line_no, raw in enumerate(split_file_lines(text), start=1):
            result = clean_line(raw)
            if result["kind"] == KIND_HEADER:
                continue
            rows.append(dict(result, raw_line=raw, source_file=path,
                             file_landed_at=LANDED[path], line_no=line_no))
    kept, duplicates = first_copies(rows)
    return {p: LANDED[p] for p in files}, kept, duplicates


class WriterDbTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(connect_timeout=10)   # PG* env vars
        self.cur = self.conn.cursor()
        self.cur.execute("SET LOCAL statement_timeout = '30s'")

    def tearDown(self):
        self.conn.rollback()      # leave no trace
        self.conn.close()

    def write(self, batch_id, files, batch_started_at=None):
        """Run the writer's SQL for one batch. In the real job every batch
        has its own transaction, which drops the staging table at commit;
        here all batches of a test share one rolled-back transaction, so the
        staging table is dropped between them."""
        files_landed, kept, duplicates = batch(files)
        started = batch_started_at or dt.datetime.now(UTC)
        result = write_batch_rows(self.cur, STREAM, batch_id,
                                  started, files_landed, kept, duplicates)
        self.cur.execute("DROP TABLE stage")
        return result

    def one(self, sql, *params):
        self.cur.execute(sql, params)
        return self.cur.fetchone()

    def scoreboard(self):
        """Every 1999 scoreboard row, updated_at included."""
        self.cur.execute(SCOREBOARD_1999)
        return self.cur.fetchall()

    def cell(self, window_start, category, event_type):
        """One scoreboard cell's count, or None if the cell has no row."""
        row = self.one("SELECT event_count FROM scoreboard WHERE window_start = %s "
                       "AND category = %s AND event_type = %s",
                       window_start, category, event_type)
        return None if row is None else row[0]

    def value(self, window_start, category, event_type):
        """One scoreboard cell's value_ghs, or None if the cell has no row."""
        row = self.one("SELECT value_ghs FROM scoreboard WHERE window_start = %s "
                       "AND category = %s AND event_type = %s",
                       window_start, category, event_type)
        return None if row is None else row[0]

    def test_the_worked_example(self):
        # earlier batch loads Y; then X new, Y again, Z broken, W unknown text
        x, y, z, w = eid(1), eid(2), eid(3), eid(4)
        self.write(-1, {F10: [line(y, product_id="9015", category="Fashion")]})
        result = self.write(-2, {F13: [
            ",".join(HEADER) + "\r\n",
            line(x),
            line(y, product_id="9015", category="Fashion"),
            line(z, unit_price="N/A"),
            line(w, product_id="", category="unknown"),
        ]})
        self.assertEqual(result["batch"], Counts(read=4, inserted=2, duplicate=1, quarantined=1))
        self.assertEqual(self.one("SELECT category, category_source FROM raw_events WHERE event_id = %s", x),
                         ("Phones and Accessories", "product"))
        # the 'unknown' trap: literal text "unknown" must give source none
        self.assertEqual(self.one("SELECT category, category_source FROM raw_events WHERE event_id = %s", w),
                         ("unknown", "none"))
        self.assertEqual(self.one("SELECT reason FROM quarantine WHERE event_id = %s", z),
                         ("invalid_price",))
        self.assertEqual(self.one("SELECT loaded_batch_id FROM raw_events WHERE event_id = %s", y),
                         (-1,))   # still the first load, not overwritten

    def test_category_decision(self):
        # decision 2.7: catalogue, then exact text, then unknown
        cases = {
            eid(11): (dict(product_id="9003", category="Groceries"), ("Phones and Accessories", "product")),
            eid(12): (dict(product_id="50016", category="Fashion"), ("Fashion", "text")),
            eid(13): (dict(product_id="", category="Appliances"), ("Appliances", "text")),
            eid(14): (dict(product_id="", category="Groceries "), ("unknown", "none")),
            eid(15): (dict(product_id="50016", category="fashion"), ("unknown", "none")),
            eid(16): (dict(product_id="abc", category=""), ("unknown", "none")),
        }
        self.write(-1, {F13: [line(e, **kw) for e, (kw, _) in cases.items()]})
        for e, (kw, expected) in cases.items():
            with self.subTest(event=kw):
                self.assertEqual(self.one("SELECT category, category_source FROM raw_events "
                                          "WHERE event_id = %s", e), expected)

    def test_quarantined_id_blocks_a_later_clean_row(self):
        # decision 2.4, across batches: broken X first, clean-looking X later
        x = eid(21)
        self.write(-1, {F10: [line(x, quantity="0")]})
        result = self.write(-2, {F13: [line(x)]})
        self.assertEqual(result["batch"], Counts(read=1, duplicate=1))
        self.assertIsNone(self.one("SELECT 1 FROM raw_events WHERE event_id = %s", x))

    def test_fake_in_a_later_file_of_the_same_batch_loses(self):
        # decision 3.6: real view in file 10, fake purchase in file 13
        x = eid(31)
        result = self.write(-1, {
            F13: [line(x, event_type="purchase", unit_price="850.00")],
            F10: [line(x)],
        })
        self.assertEqual(result["batch"], Counts(read=2, inserted=1, duplicate=1))
        self.assertEqual(result["per_file"][F13], Counts(read=1, duplicate=1))
        self.assertEqual(self.one("SELECT event_type, source_file FROM raw_events WHERE event_id = %s", x),
                         ("view", F10))

    def test_rerun_of_the_same_batch_adds_nothing(self):
        # Drill 1: the same batch again inserts 0 and records its own attempt
        files = {F13: [line(eid(41)), line(eid(42), quantity="-1"), line("", unit_price="x")]}
        first = self.write(-1, files)
        again = self.write(-1, files)
        self.assertEqual(first["batch"], Counts(read=3, inserted=1, quarantined=2))
        self.assertEqual(again["batch"], Counts(read=3, duplicate=3))
        self.assertEqual(self.one("SELECT count(*) FROM pipeline_metrics "
                                  "WHERE stream_name = %s AND batch_id = -1", STREAM), (2,))

    def test_metrics_rows(self):
        # every file gets a row (even a header-only one); committed_at last
        result = self.write(-1, {F10: [",".join(HEADER) + "\r\n"],
                                 F13: [line(eid(51)), line(eid(51))]})
        metric_id = result["metric_id"]
        self.assertEqual(self.one("SELECT files, rows_read, rows_inserted, rows_duplicate, "
                                  "rows_quarantined FROM pipeline_metrics WHERE metric_id = %s",
                                  metric_id), (2, 2, 1, 1, 0))
        self.cur.execute("SELECT source_file, rows_read, rows_inserted, rows_duplicate "
                         "FROM pipeline_file_metrics WHERE metric_id = %s ORDER BY source_file",
                         (metric_id,))
        self.assertEqual(self.cur.fetchall(), [(F10, 0, 0, 0), (F13, 2, 1, 1)])
        committed_at, started_at, oldest, newest = self.one(
            "SELECT committed_at, batch_started_at, oldest_file_landed_at, newest_file_landed_at "
            "FROM pipeline_metrics WHERE metric_id = %s", metric_id)
        self.assertEqual(committed_at, result["committed_at"])
        self.assertGreaterEqual(committed_at, started_at)
        self.assertEqual((oldest, newest), (LANDED[F10], LANDED[F13]))
        # Phase 7 time split: the three database steps, each timed (no
        # COMMIT here: the test rolls back)
        self.assertEqual(set(result["timings_ms"]), {"write", "recount", "metrics_commit"})
        self.assertTrue(all(ms >= 0 for ms in result["timings_ms"].values()))

    def test_values_arrive_exactly(self):
        # pesewas converted, Decimal kept exact, time stored as UTC
        x = eid(61)
        self.write(-1, {F13: [line(x, unit_price="608335", currency="GHp", quantity="2")]})
        self.assertEqual(self.one("SELECT unit_price_ghs, currency, quantity, event_time "
                                  "FROM raw_events WHERE event_id = %s", x),
                         (Decimal("6083.35"), "GHp", 2,
                          dt.datetime(2026, 12, 19, 16, 40, 2, tzinfo=UTC)))

    # ------------------------------------------------- scoreboard (Phase 4)

    def test_scoreboard_counts_new_events(self):
        # decision 4.1: the touched minute is recounted from raw_events
        first = self.write(-1, {G1: [
            line(eid(101), event_time="1999-01-01 12:03:14"),
            line(eid(102), event_time="1999-01-01 12:03:31"),
        ]})
        self.assertEqual(first["scoreboard_minutes"], 1)
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 2)
        second = self.write(-2, {G2: [
            line(eid(103), event_time="1999-01-01 12:03:20"),
            line(eid(104), product_id="9016", category="Fashion", event_type="purchase",
                 unit_price="850.00", event_time="1999-01-01 12:03:30"),
        ]})
        self.assertEqual(second["scoreboard_minutes"], 1)
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 3)
        self.assertEqual(self.cell(t1999(12, 3), "Fashion", "purchase"), 1)

    def test_reupload_changes_nothing(self):
        # the same lines under a NEW file name (later sequence number)
        lines = [line(eid(111), event_time="1999-01-01 12:03:14"),
                 line(eid(112), product_id="9016", category="Fashion",
                      event_type="purchase", unit_price="850.00",
                      event_time="1999-01-01 12:03:30")]
        self.write(-1, {G1: lines})
        before = self.scoreboard()
        again = self.write(-2, {G_REUPLOAD: lines})
        self.assertEqual(again["batch"], Counts(read=2, duplicate=2))
        self.assertEqual(again["scoreboard_minutes"], 0)
        after = self.scoreboard()
        self.assertEqual(len(before), 2)
        self.assertEqual(after, before)       # counts AND updated_at unchanged

    def test_rerun_changes_nothing(self):
        # Drill 1: the same batch twice
        files = {G1: [line(eid(121), event_time="1999-01-01 12:03:14"),
                      line(eid(122), event_time="1999-01-01 12:03:20")]}
        self.write(-1, files)
        before = self.scoreboard()
        again = self.write(-1, files)
        self.assertEqual(again["scoreboard_minutes"], 0)
        after = self.scoreboard()
        self.assertEqual(before[0][3], 2)
        self.assertEqual(before[0][5], Decimal("170.00"))   # 2 views at 85.00
        self.assertEqual(after, before)       # count, value and updated_at unchanged

    def test_scoreboard_value_is_quantity_times_price(self):
        # the cell's value is the sum of quantity * unit price (in cedis) of
        # exactly the events it counts: a GHp price is converted, a quantity
        # above 1 multiplies
        self.write(-1, {G1: [
            line(eid(181), event_time="1999-01-01 12:03:10"),                  # 1 x 85.00
            line(eid(182), quantity="3", unit_price="12.50",
                 event_time="1999-01-01 12:03:11"),                            # 3 x 12.50
            line(eid(183), unit_price="8550", currency="GHp",
                 event_time="1999-01-01 12:03:12"),                            # 1 x 85.50
            line(eid(184), product_id="9016", category="Fashion", event_type="purchase",
                 quantity="2", unit_price="60835", currency="GHp",
                 event_time="1999-01-01 12:03:13"),                            # 2 x 608.35
        ]})
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 3)
        self.assertEqual(self.value(t1999(12, 3), PHONES, "view"), Decimal("208.00"))
        self.assertEqual(self.cell(t1999(12, 3), "Fashion", "purchase"), 1)
        self.assertEqual(self.value(t1999(12, 3), "Fashion", "purchase"), Decimal("1216.70"))
        # the view shows the purchase value as revenue
        self.assertEqual(self.one("SELECT views, purchases, revenue_ghs, cart_value_ghs "
                                  "FROM scoreboard_by_minute WHERE window_start = %s "
                                  "AND category = 'Fashion'", t1999(12, 3)),
                         (0, 1, Decimal("1216.70"), 0))

    def test_too_late_event_adds_to_neither_count_nor_value(self):
        # all in minute 12:03. G1 (landed 12:03:40) and G2 (12:03:50) hold
        # on-time events; G_LATE landed 12:34:00, so its 12:03:20 event is
        # 30:40 late. The second batch's on-time event makes the minute be
        # recounted while the late row is already in raw_events: the late
        # row is left out of both the count and the value.
        self.write(-1, {G1: [line(eid(191), quantity="2", unit_price="10.00",
                                  event_time="1999-01-01 12:03:10")]})
        result = self.write(-2, {
            G_LATE: [line(eid(192), quantity="5", unit_price="99.00",
                          event_time="1999-01-01 12:03:20")],
            G2: [line(eid(193), event_time="1999-01-01 12:03:30")],
        })
        self.assertEqual(result["batch"], Counts(read=2, inserted=2, too_late=1))
        self.assertEqual(result["scoreboard_minutes"], 1)
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 2)
        self.assertEqual(self.value(t1999(12, 3), PHONES, "view"), Decimal("105.00"))

    def test_late_event_stored_but_not_counted(self):
        # decision 4.2: file landed 12:34:00; 12:03:00 is 31 min late,
        # 12:04:00 is exactly 30 min late and so on time
        late, on_time = eid(131), eid(132)
        result = self.write(-1, {G_LATE: [
            line(late, event_time="1999-01-01 12:03:00"),
            line(on_time, event_time="1999-01-01 12:04:00"),
        ]})
        self.assertEqual(result["batch"], Counts(read=2, inserted=2, too_late=1))
        self.assertEqual(result["scoreboard_minutes"], 1)
        self.assertIsNotNone(self.one("SELECT 1 FROM raw_events WHERE event_id = %s", late))
        self.assertIsNone(self.cell(t1999(12, 3), PHONES, "view"))
        self.assertEqual(self.cell(t1999(12, 4), PHONES, "view"), 1)
        self.assertEqual(self.one("SELECT rows_too_late FROM pipeline_metrics "
                                  "WHERE metric_id = %s", result["metric_id"]), (1,))
        self.assertEqual(self.one("SELECT rows_too_late FROM pipeline_file_metrics "
                                  "WHERE metric_id = %s AND source_file = %s",
                                  result["metric_id"], G_LATE), (1,))

    def test_outage_does_not_make_events_late(self):
        # the file landed 10 s after its event; the job only got to it 2 hours
        # later. Lateness is measured to landing, so it is on time.
        result = self.write(-1, {G_OUTAGE: [line(eid(141), event_time="1999-01-01 14:00:00")]},
                            batch_started_at=t1999(16, 0, 10))
        self.assertEqual(result["batch"], Counts(read=1, inserted=1, too_late=0))
        self.assertEqual(self.cell(t1999(14, 0), PHONES, "view"), 1)
        self.assertEqual(self.one("SELECT rows_too_late FROM pipeline_metrics "
                                  "WHERE metric_id = %s", result["metric_id"]), (0,))

    def test_recount_repairs_a_wrong_cell(self):
        # a wrong cell is overwritten with the true count the next time its
        # minute is touched (set, not add)
        self.write(-1, {G1: [line(eid(151), event_time="1999-01-01 12:03:14")]})
        self.cur.execute("UPDATE scoreboard SET event_count = 99 WHERE window_start = %s "
                         "AND category = %s AND event_type = 'view'", (t1999(12, 3), PHONES))
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 99)
        self.write(-2, {G2: [line(eid(152), event_time="1999-01-01 12:03:40")]})
        true_count = self.one("SELECT count(*) FROM raw_events WHERE event_time >= %s "
                              "AND event_time < %s AND category = %s AND event_type = 'view'",
                              t1999(12, 3), t1999(12, 4), PHONES)
        self.assertEqual(true_count, (2,))
        self.assertEqual(self.cell(t1999(12, 3), PHONES, "view"), 2)

    def test_scoreboard_equals_recount(self):
        # on-time, late, duplicate (across and within batches) and
        # quarantined rows mixed over three batches
        self.write(-1, {G1: [
            line(eid(161), event_time="1999-01-01 12:03:01"),
            line(eid(162), event_time="1999-01-01 12:03:02"),
            line(eid(163), unit_price="N/A", event_time="1999-01-01 12:03:03"),
            line(eid(164), product_id="9016", category="Fashion", event_type="purchase",
                 unit_price="850.00", event_time="1999-01-01 12:03:04"),
        ]})
        self.write(-2, {G_LATE: [
            line(eid(165), event_time="1999-01-01 12:03:05"),       # too late
            line(eid(166), event_time="1999-01-01 12:04:00"),       # exactly 30:00
            line(eid(161), event_time="1999-01-01 12:03:01"),       # already loaded
            line(eid(167), event_time="1999-01-01 12:04:30"),       # 29:30
            line(eid(167), event_time="1999-01-01 12:04:30"),       # same batch again
        ]})
        self.write(-3, {G2: [
            line(eid(168), event_type="add_to_cart", event_time="1999-01-01 12:03:45"),
            line(eid(169), quantity="0", event_time="1999-01-01 12:03:46"),   # quarantined
            line(eid(170), event_time="1999-01-01 12:03:47"),
        ]})
        board = [r[:4] for r in self.scoreboard()]
        self.cur.execute("""
            SELECT date_trunc('minute', event_time), category, event_type, count(*)
            FROM raw_events
            WHERE event_time >= '1999-01-01 00:00:00+00' AND event_time < '2000-01-01 00:00:00+00'
              AND file_landed_at - event_time <= interval '30 minutes'
            GROUP BY 1, 2, 3
            ORDER BY 1, 2, 3""")
        recount = self.cur.fetchall()
        self.assertEqual(board, recount)
        self.assertEqual(board, [
            (t1999(12, 3), "Fashion", "purchase", 1),
            (t1999(12, 3), PHONES, "add_to_cart", 1),
            (t1999(12, 3), PHONES, "view", 3),
            (t1999(12, 4), PHONES, "view", 2),
        ])


if __name__ == "__main__":
    unittest.main()
