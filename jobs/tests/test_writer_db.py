"""Tests of the writer's SQL against the real PostgreSQL database.

Each test runs the whole chain except Spark, on lines shaped like the feed:
    file text -> split_file_lines -> clean_line -> first_copies
              -> write_batch_rows (the SQL in jobs/common/writer.py)
then checks what landed in the tables, and ROLLS BACK, so nothing is left
behind and the tests are safe on a database that already holds real data.
Test rows use event IDs starting "e-7e57", stream name "test-writer" and
batch IDs below 0, so they can't be mistaken for real ones.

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
LANDED = {F10: dt.datetime(2026, 12, 19, 16, 39, 56, tzinfo=UTC),
          F13: dt.datetime(2026, 12, 19, 16, 40, 5, tzinfo=UTC)}
STREAM = "test-writer"


def eid(n):
    """A valid test event ID: "e-7e57" plus 9 hex digits (13 in total)."""
    return f"e-7e57{n:09x}"


def line(event_id, product_id="9003", category="Phones and Accessories",
         event_type="view", quantity="1", unit_price="85.00", currency="GHS"):
    """One feed line, written by csv.writer as the generator does."""
    buf = io.StringIO()
    csv.writer(buf).writerow([event_id, "2026-12-19 16:40:02", "s-7e57", "",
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

    def write(self, batch_id, files):
        """Run the writer's SQL for one batch. In the real job every batch
        has its own transaction, which drops the staging table at commit;
        here all batches of a test share one rolled-back transaction, so the
        staging table is dropped between them."""
        files_landed, kept, duplicates = batch(files)
        result = write_batch_rows(self.cur, STREAM, batch_id,
                                  dt.datetime.now(UTC), files_landed, kept, duplicates)
        self.cur.execute("DROP TABLE stage")
        return result

    def one(self, sql, *params):
        self.cur.execute(sql, params)
        return self.cur.fetchone()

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

    def test_values_arrive_exactly(self):
        # pesewas converted, Decimal kept exact, time stored as UTC
        x = eid(61)
        self.write(-1, {F13: [line(x, unit_price="608335", currency="GHp", quantity="2")]})
        self.assertEqual(self.one("SELECT unit_price_ghs, currency, quantity, event_time "
                                  "FROM raw_events WHERE event_id = %s", x),
                         (Decimal("6083.35"), "GHp", 2,
                          dt.datetime(2026, 12, 19, 16, 40, 2, tzinfo=UTC)))


if __name__ == "__main__":
    unittest.main()
