"""The cart alert against the real PostgreSQL database and the real Mailpit.

Inside ONE transaction that is ROLLED BACK, it inserts scoreboard cells on
1999-01-01 (as the writer DB tests use 1999, so they can never meet real
rows): a normal hour (12:00 to 12:59), 20 minutes of broken checkout (13:00
to 13:19: carts keep filling, no purchases), then recovery (13:20 to 14:29).
It then runs a check every minute from 12:40:30 to 14:30:30, as --now would,
with the real query (cart_alert.fetch, on the test's own connection, so it
sees the uncommitted rows), the real decision and state machine, the state in
a temporary file (written and read back at every check, as a restart would),
and real emails to Mailpit. Every subject carries "[TEST 1999 <run id>]".

Expected: exactly one FIRE and one RESOLVED, in that order, in Mailpit for
this run id, and the tables unchanged afterwards.

Needs the tables from sql/*.sql and Mailpit running:
    docker compose --profile alerts up -d mailpit
Run inside the container, with no job running:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_cart_alert_db.py -v
"""

import datetime as dt
import json
import logging
import sys
import tempfile
import time
import unittest
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

import psycopg

JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from cart_alert import (  # noqa: E402
    FIRE, RESOLVED, Settings, fetch, read_state, run_check, send_email, write_state,
)

UTC = dt.timezone.utc
MAILPIT_API = "http://mailpit:8025/api/v1"
PHONES, FASHION = "Phones and Accessories", "Fashion"

COUNTS = """
SELECT (SELECT count(*) FROM scoreboard), (SELECT count(*) FROM raw_events),
       (SELECT count(*) FROM pipeline_metrics), (SELECT count(*) FROM quarantine),
       (SELECT count(*) FROM pipeline_file_metrics)
"""


def t1999(h, m, s=0):
    return dt.datetime(1999, 1, 1, h, m, s, tzinfo=UTC)


def minutes(start, end):
    """Every minute from start up to (not including) end."""
    t = start
    while t < end:
        yield t
        t += dt.timedelta(minutes=1)


def cells(minute, broken):
    """One minute's scoreboard cells: per category 10 views, 2 add-to-carts
    (4 in all per minute, so 60 in a 15-minute window) and, unless checkout is
    broken, 1 purchase. Cart value GHS 5,000 per category, revenue GHS 1,500:
    ratio 0.30."""
    rows = []
    for cat in (PHONES, FASHION):
        rows.append((minute, cat, "view", 10, 0))
        rows.append((minute, cat, "add_to_cart", 2, 5000))
        if not broken:
            rows.append((minute, cat, "purchase", 1, 1500))
    return rows


def mailpit(path):
    with urllib.request.urlopen(MAILPIT_API + path, timeout=10) as r:
        return json.loads(r.read().decode("utf-8"))


class CartAlertDbTest(unittest.TestCase):

    def setUp(self):
        try:
            mailpit("/messages?limit=1")
        except OSError as exc:
            self.fail(f"Mailpit is not reachable at {MAILPIT_API} ({exc}); start it with "
                      f"docker compose --profile alerts up -d mailpit")
        self.run_id = uuid.uuid4().hex[:8]
        self.tag = f"[TEST 1999 {self.run_id}] "
        with psycopg.connect(connect_timeout=10) as c:
            self.before = c.execute(COUNTS).fetchone()
            c.rollback()
        self.conn = psycopg.connect(connect_timeout=10)   # PG* env vars
        self.cur = self.conn.cursor()
        self.cur.execute("SET LOCAL statement_timeout = '30s'")
        self.tmp = tempfile.TemporaryDirectory()
        self.log = logging.getLogger("kloudkart.cart_alert")
        self.log.disabled = True

    def tearDown(self):
        self.conn.rollback()      # leave no trace
        self.conn.close()
        self.tmp.cleanup()
        self.log.disabled = False

    def test_broken_checkout_fires_once_and_resolves_once(self):
        rows = []
        for m in minutes(t1999(12, 0), t1999(13, 0)):
            rows += cells(m, broken=False)
        for m in minutes(t1999(13, 0), t1999(13, 20)):
            rows += cells(m, broken=True)
        for m in minutes(t1999(13, 20), t1999(14, 30)):
            rows += cells(m, broken=False)
        self.cur.executemany(
            "INSERT INTO scoreboard (window_start, category, event_type, event_count, "
            "value_ghs) VALUES (%s, %s, %s, %s, %s)", rows)

        settings = Settings(subject_tag=self.tag,
                            state_file=Path(self.tmp.name) / "alerts" / "cart_alert_state.json")
        sent = []                                      # (check time, kind, subject)

        def send_and_record(email, s):
            send_email(email, s)                       # the real SMTP send, to Mailpit
            sent.append((self._now, email.kind, email.subject))

        statuses = []
        for m in minutes(t1999(12, 40), t1999(14, 31)):
            self._now = (m + dt.timedelta(seconds=30)).timestamp()
            state = read_state(settings.state_file)    # as after a restart, every check
            obs = fetch(self.cur, self._now, settings)
            state, ev = run_check(state, settings, self._now, obs, send=send_and_record,
                                  clock=lambda: self._now)
            write_state(settings.state_file, state)
            if not statuses or statuses[-1][1] != ev.status:
                statuses.append((m + dt.timedelta(seconds=30), ev.status,
                                 None if ev.ratio_w is None else round(ev.ratio_w, 4),
                                 None if ev.ratio_b is None else round(ev.ratio_b, 4)))

        print(f"\nrun id {self.run_id}; status changes (check time UTC, status, ratio W, ratio B):")
        for t, st, rw, rb in statuses:
            print(f"  {t.isoformat()}  {st:<11} {rw}  {rb}")
        print("emails sent (check time UTC, kind, subject):")
        for t, kind, subj in sent:
            print(f"  {dt.datetime.fromtimestamp(t, UTC).isoformat()}  {kind:<8} {subj}")

        self.assertEqual([k for _, k, _ in sent], [FIRE, RESOLVED])
        fire_t, resolved_t = sent[0][0], sent[1][0]
        self.assertTrue(t1999(13, 0).timestamp() < fire_t < t1999(13, 20).timestamp())
        self.assertTrue(t1999(13, 20).timestamp() < resolved_t < t1999(14, 0).timestamp())

        # Mailpit holds exactly these two for this run id.
        time.sleep(1)
        q = urllib.parse.quote(f'subject:"TEST 1999 {self.run_id}"')
        found = mailpit(f"/search?query={q}")
        subjects = sorted(msg["Subject"] for msg in found["messages"])
        print(f"Mailpit search for 'TEST 1999 {self.run_id}': {found['messages_count']} "
              f"message(s); IDs {[msg['ID'] for msg in found['messages']]}")
        self.assertEqual(found["messages_count"], 2, subjects)
        self.assertTrue(any("[FIRING]" in s for s in subjects))
        self.assertTrue(any("[RESOLVED]" in s for s in subjects))

    def test_tables_unchanged_afterwards(self):
        """Runs after the scenario test (alphabetical order): the rolled-back
        rows are gone, every table holds what it held before."""
        self.conn.rollback()
        with psycopg.connect(connect_timeout=10) as c:
            after = c.execute(COUNTS).fetchone()
            in1999 = c.execute("SELECT count(*) FROM scoreboard WHERE window_start >= "
                               "'1999-01-01' AND window_start < '2000-01-01'").fetchone()[0]
            c.rollback()
        print(f"\ncounts (scoreboard, raw_events, pipeline_metrics, quarantine, "
              f"pipeline_file_metrics): before {self.before}, after {after}; "
              f"scoreboard rows in 1999: {in1999}")
        self.assertEqual(after, self.before)
        self.assertEqual(in1999, 0)


if __name__ == "__main__":
    unittest.main()
