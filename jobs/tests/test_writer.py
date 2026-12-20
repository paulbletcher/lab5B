"""Unit tests for the counting step of jobs/common/writer.py (count_outcomes,
total), the late-data rule (is_too_late, touched_minutes; decision 4.2) and
the per-batch time split (StepTimer, format_time_split, write_batch's
timings_ms; Phase 7). Pure Python: no database is needed (write_batch runs
against a fake connection). The SQL itself is tested against PostgreSQL
separately.

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_writer.py -v
"""

import datetime as dt
import sys
import unittest
from collections import Counter
from pathlib import Path

# Make jobs/ importable, so "common.writer" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.writer import (STAMP_COMMITTED_AT, TIMING_STEPS,  # noqa: E402
                           Counts, StepTimer, count_outcomes,
                           format_time_split, is_too_late, total,
                           touched_minutes, write_batch)

UTC = dt.timezone.utc
LATE = dt.timedelta(minutes=30)

F10 = "file:///opt/kloudkart/landing/ready/events_000010_20261219T163956.csv"
F13 = "file:///opt/kloudkart/landing/ready/events_000013_20261219T164005.csv"


def row(source_file, event_id, kind="clean", raw_line=None):
    """A kept row, cut down to what count_outcomes looks at."""
    return {"source_file": source_file, "event_id": event_id, "kind": kind,
            "raw_line": raw_line or f"{event_id},..."}


class CountOutcomesTests(unittest.TestCase):
    def test_the_worked_example(self):
        # X new, Y already loaded in an earlier batch, Z broken, W new
        kept = [row(F13, "X"), row(F13, "Y"), row(F13, "Z", kind="quarantine"),
                row(F13, "W")]
        counts = count_outcomes([F13], kept, Counter(),
                                inserted={("id", "X"), ("id", "W")},
                                quarantined={("id", "Z")}, too_late=set())
        self.assertEqual(counts[F13], Counts(read=4, inserted=2, duplicate=1, quarantined=1))

    def test_in_batch_duplicates_are_read_and_duplicate(self):
        # rows first_copies dropped still count as read, then as duplicates
        counts = count_outcomes([F13], [row(F13, "X")], Counter({F13: 2}),
                                inserted={("id", "X")}, quarantined=set(), too_late=set())
        self.assertEqual(counts[F13], Counts(read=3, inserted=1, duplicate=2, quarantined=0))

    def test_broken_row_whose_id_is_already_loaded_is_a_duplicate(self):
        # decision 2.4: quarantine skipped it because raw_events has the ID
        counts = count_outcomes([F13], [row(F13, "X", kind="quarantine")], Counter(),
                                inserted=set(), quarantined=set(), too_late=set())
        self.assertEqual(counts[F13], Counts(read=1, duplicate=1))

    def test_broken_row_without_an_id_is_matched_by_its_line(self):
        kept = [row(F13, None, kind="quarantine", raw_line=",broken one"),
                row(F13, None, kind="quarantine", raw_line=",broken two")]
        counts = count_outcomes([F13], kept, Counter(), inserted=set(),
                                quarantined={("line", ",broken one")}, too_late=set())
        # ",broken two" was already quarantined in an earlier batch
        self.assertEqual(counts[F13], Counts(read=2, duplicate=1, quarantined=1))

    def test_a_clean_row_is_never_counted_as_quarantined(self):
        # outcomes are matched by kind as well as key
        counts = count_outcomes([F13], [row(F13, "X")], Counter(),
                                inserted=set(), quarantined={("id", "X")}, too_late=set())
        self.assertEqual(counts[F13], Counts(read=1, duplicate=1))

    def test_file_with_no_rows_still_gets_counts(self):
        # a file with only a header (or empty) still gets a metrics row
        counts = count_outcomes([F10, F13], [row(F13, "X")], Counter(),
                                inserted={("id", "X")}, quarantined=set(), too_late=set())
        self.assertEqual(counts[F10], Counts())
        self.assertEqual(counts[F13], Counts(read=1, inserted=1))

    def test_rerun_of_a_committed_batch_inserts_nothing(self):
        # Drill 1: crash after COMMIT, before Spark's checkpoint; the re-run
        # finds every ID already used, so everything is a duplicate
        kept = [row(F13, "X"), row(F13, "Z", kind="quarantine")]
        counts = count_outcomes([F13], kept, Counter(), inserted=set(),
                                quarantined=set(), too_late=set())
        self.assertEqual(counts[F13], Counts(read=2, duplicate=2))

    def test_totals_add_up_over_files(self):
        kept = [row(F10, "A"), row(F10, "B", kind="quarantine"), row(F13, "C"),
                row(F13, "D")]
        counts = count_outcomes([F10, F13], kept, Counter({F13: 1}),
                                inserted={("id", "A"), ("id", "C")},
                                quarantined={("id", "B")}, too_late=set())
        batch = total(counts)
        self.assertEqual(batch, Counts(read=5, inserted=2, duplicate=2, quarantined=1))
        for c in list(counts.values()) + [batch]:
            self.assertTrue(c.adds_up())

    def test_too_late_row_is_inserted_and_too_late(self):
        # decision 4.2: stored in raw_events, so still "inserted"; too_late
        # is the part of inserted left off the scoreboard
        counts = count_outcomes([F13], [row(F13, "X"), row(F13, "Y")], Counter(),
                                inserted={("id", "X"), ("id", "Y")},
                                quarantined=set(), too_late={("id", "X")})
        self.assertEqual(counts[F13], Counts(read=2, inserted=2, too_late=1))
        self.assertTrue(counts[F13].adds_up())
        self.assertTrue(counts[F13].too_late_fits())

    def test_duplicate_or_quarantined_row_is_never_too_late(self):
        # only an inserted clean row can be too late, even if its key is in
        # the too_late set
        kept = [row(F13, "X"), row(F13, "Z", kind="quarantine")]
        counts = count_outcomes([F13], kept, Counter({F13: 1}), inserted=set(),
                                quarantined={("id", "Z")},
                                too_late={("id", "X"), ("id", "Z")})
        self.assertEqual(counts[F13], Counts(read=3, duplicate=2, quarantined=1))

    def test_too_late_per_file_and_batch_totals(self):
        kept = [row(F10, "A"), row(F10, "B"), row(F13, "C"), row(F13, "D"),
                row(F13, "E", kind="quarantine")]
        counts = count_outcomes([F10, F13], kept, Counter(),
                                inserted={("id", "A"), ("id", "B"), ("id", "C")},
                                quarantined={("id", "E")},
                                too_late={("id", "A"), ("id", "C")})
        self.assertEqual(counts[F10], Counts(read=2, inserted=2, too_late=1))
        self.assertEqual(counts[F13], Counts(read=3, inserted=1, duplicate=1,
                                             quarantined=1, too_late=1))
        batch = total(counts)
        self.assertEqual(batch, Counts(read=5, inserted=3, duplicate=1,
                                       quarantined=1, too_late=2))
        for c in list(counts.values()) + [batch]:
            self.assertTrue(c.adds_up())
            self.assertTrue(c.too_late_fits())

    def test_too_late_cannot_exceed_inserted(self):
        self.assertFalse(Counts(read=1, inserted=1, too_late=2).too_late_fits())
        self.assertFalse(Counts(too_late=-1).too_late_fits())
        self.assertTrue(Counts(read=1, inserted=1, too_late=1).too_late_fits())

    def test_drill1_rerun_touches_no_minutes(self):
        # Drill 1 re-run: every ID already used, so nothing is inserted, no
        # row is too late and no scoreboard minute is recounted
        kept = [row(F13, "X"), row(F13, "Z", kind="quarantine")]
        counts = count_outcomes([F13], kept, Counter(), inserted=set(),
                                quarantined=set(), too_late=set())
        self.assertEqual(counts[F13], Counts(read=2, duplicate=2, too_late=0))
        self.assertEqual(touched_minutes([], LATE), [])


class IsTooLateTests(unittest.TestCase):
    """Decision 4.2: lateness = file_landed_at - event_time; more than 30
    minutes is too late, exactly 30 minutes is on time."""
    EVENT = dt.datetime(1999, 1, 1, 12, 3, 0, tzinfo=UTC)

    def late_by(self, **delta):
        return is_too_late(self.EVENT, self.EVENT + dt.timedelta(**delta), LATE)

    def test_29_59_is_on_time(self):
        self.assertFalse(self.late_by(minutes=29, seconds=59))

    def test_exactly_30_00_is_on_time(self):
        self.assertFalse(self.late_by(minutes=30))

    def test_30_01_is_too_late(self):
        self.assertTrue(self.late_by(minutes=30, seconds=1))

    def test_event_after_landing_is_on_time(self):
        # negative lateness (clock skew): never too late
        self.assertFalse(self.late_by(minutes=-5))


class TouchedMinutesTests(unittest.TestCase):
    @staticmethod
    def at(h, m, s):
        return dt.datetime(1999, 1, 1, h, m, s, tzinfo=UTC)

    def test_on_time_rows_give_their_minutes_once_sorted(self):
        rows = [(self.at(12, 4, 2), self.at(12, 4, 10)),
                (self.at(12, 3, 14), self.at(12, 4, 10)),
                (self.at(12, 3, 51), self.at(12, 4, 10))]
        self.assertEqual(touched_minutes(rows, LATE),
                         [self.at(12, 3, 0), self.at(12, 4, 0)])

    def test_microseconds_and_other_time_zones_are_truncated_in_utc(self):
        # psycopg returns times in the session time zone; the minute is UTC
        plus_one = dt.timezone(dt.timedelta(hours=1))
        event = dt.datetime(1999, 1, 1, 13, 3, 14, 999999, tzinfo=plus_one)
        result = touched_minutes([(event, event)], LATE)
        self.assertEqual(result, [self.at(12, 3, 0)])
        self.assertEqual(result[0].utcoffset(), dt.timedelta(0))

    def test_too_late_row_touches_nothing(self):
        rows = [(self.at(12, 3, 0), self.at(12, 34, 0))]   # 31 minutes late
        self.assertEqual(touched_minutes(rows, LATE), [])

    def test_no_rows_touch_nothing(self):
        self.assertEqual(touched_minutes([], LATE), [])


# ------------------------------------------------ the time split (Phase 7)

class FakeClock:
    """A perf_counter stand-in that returns the given readings in order."""

    def __init__(self, *readings):
        self.readings = list(readings)

    def __call__(self):
        return self.readings.pop(0)


class StepTimerTests(unittest.TestCase):
    def test_laps_are_milliseconds_since_the_previous_lap(self):
        timer = StepTimer(FakeClock(10.0, 10.25, 10.3))
        timer.lap("write")
        timer.lap("recount")
        self.assertAlmostEqual(timer.ms["write"], 250.0)
        self.assertAlmostEqual(timer.ms["recount"], 50.0)

    def test_the_same_step_twice_adds_up(self):
        timer = StepTimer(FakeClock(0.0, 0.010, 0.012))
        timer.lap("metrics_commit")
        timer.lap("metrics_commit")
        self.assertAlmostEqual(timer.ms["metrics_commit"], 12.0)


class FormatTimeSplitTests(unittest.TestCase):
    def test_whole_milliseconds_in_a_fixed_order(self):
        text = format_time_split(812.4, {"write": 95.6, "recount": 14.0,
                                         "metrics_commit": 6.2})
        self.assertEqual(text, "split ms: driver 812, write 96, recount 14, "
                               "metrics+commit 6")

    def test_a_missing_step_shows_as_zero(self):
        self.assertEqual(format_time_split(1.0, {}),
                         "split ms: driver 1, write 0, recount 0, metrics+commit 0")

    def test_the_steps_are_the_ones_the_writer_times(self):
        self.assertEqual(TIMING_STEPS, ("write", "recount", "metrics_commit"))


class FakeCursor:
    """Just enough of a psycopg cursor for write_batch on an empty batch:
    every INSERT reports nothing back, the metrics row gets ID 7."""

    def __init__(self, committed_at):
        self.committed_at = committed_at
        self.last_sql = ""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.last_sql = sql

    def executemany(self, sql, rows):
        self.last_sql = sql

    def copy(self, sql):
        cursor = self

        class Copy:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def write_row(self, row):
                cursor.last_sql = "COPY"
        return Copy()

    def fetchall(self):
        return []

    def fetchone(self):
        if self.last_sql == STAMP_COMMITTED_AT:
            return (self.committed_at,)
        return (7,)


class FakeConnection:
    """A connection whose transaction() 'commits' on leaving the with-block;
    the commit is when the test's fake clock is read for the last lap."""

    def __init__(self, committed_at):
        self.cur = FakeCursor(committed_at)
        self.committed = False

    def cursor(self):
        return self.cur

    def transaction(self):
        conn = self

        class Transaction:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, *exc):
                conn.committed = exc_type is None
                return False
        return Transaction()


class WriteBatchTimingTests(unittest.TestCase):
    def test_timings_cover_the_three_database_steps_and_the_commit(self):
        committed_at = dt.datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
        conn = FakeConnection(committed_at)
        # readings: timer made, write lap, recount lap, metrics lap (inside
        # the transaction), and the COMMIT lap after it closed
        clock = FakeClock(100.0, 100.040, 100.050, 100.056, 100.059)
        result = write_batch(conn, "raw_events_v1", 1, committed_at,
                             {F13: committed_at}, [], Counter(), clock=clock)
        self.assertTrue(conn.committed)
        self.assertEqual(set(result["timings_ms"]), set(TIMING_STEPS))
        self.assertAlmostEqual(result["timings_ms"]["write"], 40.0)
        self.assertAlmostEqual(result["timings_ms"]["recount"], 10.0)
        # 6 ms of metrics inside the transaction + 3 ms of COMMIT
        self.assertAlmostEqual(result["timings_ms"]["metrics_commit"], 9.0)
        # the counts are unchanged by timing: an empty file, nothing read
        self.assertEqual(result["batch"], Counts())
        self.assertEqual(result["committed_at"], committed_at)


if __name__ == "__main__":
    unittest.main()
