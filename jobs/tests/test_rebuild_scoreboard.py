"""Tests of jobs/tools/rebuild_scoreboard.py against the real PostgreSQL
database.

Each test runs the rebuild's steps (rebuild(), everything but the COMMIT) on
its own connection, checks the scoreboard, and ROLLS BACK, so nothing is left
behind and the tests are safe on a database that already holds real data.
The rebuild recounts every real minute too, inside the rolled-back
transaction; the test rows use event times and landing times in 1999 (as
jobs/tests/test_writer_db.py does), so they can never meet real rows. Test
event IDs start "e-7eb1".

Needs the tables from sql/*.sql, including sql/035_scoreboard_value.sql.
Connects with the PG* environment variables. Run inside the container, with
no job running (the rebuild locks the scoreboard until the rollback):

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_rebuild_scoreboard.py -v
"""

import datetime as dt
import sys
import unittest
from decimal import Decimal
from pathlib import Path

import psycopg

# Make jobs/ and jobs/tools/ importable when the file is run directly.
JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from rebuild_scoreboard import rebuild  # noqa: E402

UTC = dt.timezone.utc
FASHION = "Fashion"


def t1999(h, m, s=0):
    """A UTC time on 1999-01-01."""
    return dt.datetime(1999, 1, 1, h, m, s, tzinfo=UTC)


def eid(n):
    """A valid test event ID: "e-7eb1" plus 9 hex digits (13 in total)."""
    return f"e-7eb1{n:09x}"


INSERT_EVENT = """
INSERT INTO raw_events (
    event_id, event_time, category, category_source, event_type, quantity,
    unit_price_ghs, currency, raw_line, source_file, file_landed_at, loaded_batch_id)
VALUES (%s, %s, 'Fashion', 'text', %s, %s, %s, 'GHS', %s,
        'file:/opt/kloudkart/landing/ready/events_9000201_19990101T120340.csv', %s, -1)
"""

SET_CELL = """
INSERT INTO scoreboard (window_start, category, event_type, event_count, value_ghs)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (window_start, category, event_type)
DO UPDATE SET event_count = EXCLUDED.event_count, value_ghs = EXCLUDED.value_ghs
"""


class RebuildScoreboardTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(connect_timeout=10)   # PG* env vars
        self.cur = self.conn.cursor()
        self.cur.execute("SET LOCAL statement_timeout = '30s'")

    def tearDown(self):
        self.conn.rollback()      # leave no trace
        self.conn.close()

    def event(self, n, event_time, landed, quantity=1, price="10.00", event_type="view"):
        self.cur.execute(INSERT_EVENT, (eid(n), event_time, event_type, quantity,
                                        Decimal(price), f"TEST-ONLY {eid(n)}", landed))

    def cell(self, window_start, category, event_type):
        """(count, value) of one cell, or None if it has no row."""
        self.cur.execute("SELECT event_count, value_ghs FROM scoreboard WHERE window_start = %s "
                         "AND category = %s AND event_type = %s",
                         (window_start, category, event_type))
        return self.cur.fetchone()

    def test_wrong_cell_is_put_right(self):
        landed = t1999(12, 3, 40)
        self.event(1, t1999(12, 3, 10), landed, quantity=2, price="10.00")    # 20.00
        self.event(2, t1999(12, 3, 20), landed, quantity=1, price="5.50")     # 5.50
        self.event(3, t1999(12, 3, 30), t1999(12, 34), quantity=9, price="99.00")  # too late
        self.cur.execute(SET_CELL, (t1999(12, 3), FASHION, "view", 99, Decimal("1.00")))
        self.assertEqual(self.cell(t1999(12, 3), FASHION, "view"), (99, Decimal("1.00")))

        result = rebuild(self.cur)

        self.assertEqual(self.cell(t1999(12, 3), FASHION, "view"), (2, Decimal("25.50")))
        self.assertGreaterEqual(result["minutes"], 1)
        self.assertGreaterEqual(result["cells_written"], 1)
        stale_1999 = [s for s in result["stale"] if s[0].year == 1999]
        self.assertEqual(stale_1999, [])

    def test_missing_cell_is_created(self):
        self.event(11, t1999(12, 5, 1), t1999(12, 5, 30), quantity=3, price="2.00",
                   event_type="add_to_cart")
        self.assertIsNone(self.cell(t1999(12, 5), FASHION, "add_to_cart"))
        rebuild(self.cur)
        self.assertEqual(self.cell(t1999(12, 5), FASHION, "add_to_cart"), (1, Decimal("6.00")))

    def test_cell_without_events_is_reported_not_deleted(self):
        self.cur.execute(SET_CELL, (t1999(13, 0), FASHION, "purchase", 4, Decimal("40.00")))
        result = rebuild(self.cur)
        stale_1999 = [s[:5] for s in result["stale"] if s[0].year == 1999]
        self.assertEqual(stale_1999, [(t1999(13, 0), FASHION, "purchase", 4, Decimal("40.00"))])
        self.assertEqual(self.cell(t1999(13, 0), FASHION, "purchase"), (4, Decimal("40.00")))

    def test_running_twice_gives_the_same_scoreboard(self):
        landed = t1999(12, 3, 40)
        self.event(21, t1999(12, 3, 10), landed, quantity=2, price="10.00")
        first = rebuild(self.cur)
        second = rebuild(self.cur)
        self.assertEqual(second["after"], first["after"])
        self.assertEqual(second["before"], first["after"])
        self.assertEqual(self.cell(t1999(12, 3), FASHION, "view"), (1, Decimal("20.00")))


if __name__ == "__main__":
    unittest.main()
