"""Unit tests for the counting step of jobs/common/writer.py (count_outcomes,
total). Pure Python: no database is needed. The SQL itself is tested against
PostgreSQL separately.

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_writer.py -v
"""

import sys
import unittest
from collections import Counter
from pathlib import Path

# Make jobs/ importable, so "common.writer" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.writer import Counts, count_outcomes, total  # noqa: E402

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
                                quarantined={("id", "Z")})
        self.assertEqual(counts[F13], Counts(read=4, inserted=2, duplicate=1, quarantined=1))

    def test_in_batch_duplicates_are_read_and_duplicate(self):
        # rows first_copies dropped still count as read, then as duplicates
        counts = count_outcomes([F13], [row(F13, "X")], Counter({F13: 2}),
                                inserted={("id", "X")}, quarantined=set())
        self.assertEqual(counts[F13], Counts(read=3, inserted=1, duplicate=2, quarantined=0))

    def test_broken_row_whose_id_is_already_loaded_is_a_duplicate(self):
        # decision 2.4: quarantine skipped it because raw_events has the ID
        counts = count_outcomes([F13], [row(F13, "X", kind="quarantine")], Counter(),
                                inserted=set(), quarantined=set())
        self.assertEqual(counts[F13], Counts(read=1, duplicate=1))

    def test_broken_row_without_an_id_is_matched_by_its_line(self):
        kept = [row(F13, None, kind="quarantine", raw_line=",broken one"),
                row(F13, None, kind="quarantine", raw_line=",broken two")]
        counts = count_outcomes([F13], kept, Counter(), inserted=set(),
                                quarantined={("line", ",broken one")})
        # ",broken two" was already quarantined in an earlier batch
        self.assertEqual(counts[F13], Counts(read=2, duplicate=1, quarantined=1))

    def test_a_clean_row_is_never_counted_as_quarantined(self):
        # outcomes are matched by kind as well as key
        counts = count_outcomes([F13], [row(F13, "X")], Counter(),
                                inserted=set(), quarantined={("id", "X")})
        self.assertEqual(counts[F13], Counts(read=1, duplicate=1))

    def test_file_with_no_rows_still_gets_counts(self):
        # a file with only a header (or empty) still gets a metrics row
        counts = count_outcomes([F10, F13], [row(F13, "X")], Counter(),
                                inserted={("id", "X")}, quarantined=set())
        self.assertEqual(counts[F10], Counts())
        self.assertEqual(counts[F13], Counts(read=1, inserted=1))

    def test_rerun_of_a_committed_batch_inserts_nothing(self):
        # Drill 1: crash after COMMIT, before Spark's checkpoint; the re-run
        # finds every ID already used, so everything is a duplicate
        kept = [row(F13, "X"), row(F13, "Z", kind="quarantine")]
        counts = count_outcomes([F13], kept, Counter(), inserted=set(), quarantined=set())
        self.assertEqual(counts[F13], Counts(read=2, duplicate=2))

    def test_totals_add_up_over_files(self):
        kept = [row(F10, "A"), row(F10, "B", kind="quarantine"), row(F13, "C"),
                row(F13, "D")]
        counts = count_outcomes([F10, F13], kept, Counter({F13: 1}),
                                inserted={("id", "A"), ("id", "C")},
                                quarantined={("id", "B")})
        batch = total(counts)
        self.assertEqual(batch, Counts(read=5, inserted=2, duplicate=2, quarantined=1))
        for c in list(counts.values()) + [batch]:
            self.assertTrue(c.adds_up())


if __name__ == "__main__":
    unittest.main()
