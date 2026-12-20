"""Unit tests for jobs/tools/reconcile.py: the five checks on small in-memory
feeds and table rows, no database.

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_reconcile.py -v
"""

import csv
import io
import sys
import unittest
from decimal import Decimal
from pathlib import Path

# Make jobs/ and jobs/tools/ importable when the file is run directly.
JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from common.batch import split_file_lines  # noqa: E402
from common.cleaning import HEADER, HEADER_WITH_VARIANT  # noqa: E402
from reconcile import (  # noqa: E402
    EXIT_FAIL, EXIT_PASS, EXIT_PASS_SO_FAR, decode_feed, exit_code, file_name,
    first_field, format_report, is_header_line, result_line, run_checks,
    split_lines,
)

READY = "file:/opt/kloudkart/landing/ready/"
A = "events_000001_20261220T020641.csv"
B = "events_000002_20261220T020646.csv"
C = "events_000003_20261220T020651.csv"
STREAM = "raw_events_v1"
PHONES = "Phones and Accessories"


def eid(n):
    """An ID shaped like the feed's: "e-" plus 13 hex digits."""
    return f"e-{n:013x}"


def row(fields):
    """One line as the generator writes it (csv.writer, CRLF ending)."""
    buf = io.StringIO()
    csv.writer(buf).writerow(fields)
    return buf.getvalue()


def line(event_id, unit_price="85.00"):
    return row([event_id, "2026-12-20 02:06:40", "s-1", "", "9003",
                "Phones and Accessories", "view", "1", unit_price, "GHS",
                "android", "Accra"])


HEAD = row(HEADER)
HEAD_VARIANT = row(HEADER_WITH_VARIANT)


def raw(event_id, name):
    return {"event_id": event_id, "source_file": READY + name}


def quar(event_id, raw_line, name):
    return {"event_id": event_id, "raw_line": raw_line, "source_file": READY + name}


def attempt(name, read, inserted, quarantined, duplicate, metric_id=1, batch_id=0):
    return {"metric_id": metric_id, "stream_name": STREAM, "batch_id": batch_id,
            "source_file": READY + name, "rows_read": read, "rows_inserted": inserted,
            "rows_quarantined": quarantined, "rows_duplicate": duplicate,
            "rows_too_late": 0}


def scoreboard(raw_rows, diff=(), too_late=0, metrics_too_late=0, total=None,
               value_by_type=None):
    """Scoreboard SQL results consistent with raw_rows unless told otherwise."""
    n = len(raw_rows)
    return {"diff_cells": list(diff), "cells": 1,
            "scoreboard_total": n - too_late if total is None else total,
            "raw_events_rows": n, "too_late": too_late,
            "metrics_too_late": metrics_too_late,
            "value_by_type": value_by_type or {"view": Decimal("85.00") * n}}


def check(result, number):
    return next(c for c in result.checks if c.number == number)


def summary(result, key):
    return dict(result.summary)[key]


# The worked example: header, two good lines, a bad price with an ID, a
# repeat of the first ID, and a line with no usable ID.
WORKED = (HEAD + line(eid(1)) + line(eid(2)) + line(eid(3), unit_price="N/A")
          + line(eid(1)) + "abc,\r\n")
WORKED_RAW = [raw(eid(1), A), raw(eid(2), A)]
WORKED_QUAR = [quar(eid(3), line(eid(3), unit_price="N/A").rstrip("\r\n"), A),
               quar(None, "abc,", A)]
WORKED_METRICS = [attempt(A, 5, 2, 2, 1)]


def worked(**changes):
    args = dict(feed={A: WORKED}, raw_rows=list(WORKED_RAW),
                quarantine_rows=list(WORKED_QUAR), file_metrics=list(WORKED_METRICS))
    args.update(changes)
    args.setdefault("scoreboard", scoreboard(args["raw_rows"]))
    return run_checks(**args)


class WorkedExampleTests(unittest.TestCase):
    def test_all_checks_pass(self):
        result = worked()
        self.assertEqual(result.failed_checks, [], [c.failures for c in result.checks])
        self.assertEqual(result_line(result), "RESULT: PASS")

    def test_summary_value_line(self):
        values = {"view": Decimal("1234.5"), "purchase": Decimal("850.00")}
        result = worked(scoreboard=scoreboard(WORKED_RAW, value_by_type=values))
        self.assertEqual(summary(result, "scoreboard value (GHS)"),
                         "view 1,234.50; add_to_cart 0.00; purchase 850.00")

    def test_summary_numbers(self):
        result = worked()
        self.assertEqual(summary(result, "data lines in finished files"), "5")
        self.assertEqual(summary(result, "header lines in finished files"), "1")
        self.assertEqual(summary(result, "distinct events in finished files"), "4")
        self.assertEqual(summary(result, "duplicates in the feed"), "1")
        self.assertEqual(summary(result, "raw_events + quarantine = distinct events"),
                         "4 = 4: yes")
        self.assertEqual(summary(result, "files with re-run attempts"), "0")


class FailureTests(unittest.TestCase):
    def test_lost_line_names_file_and_line(self):
        result = worked(feed={A: WORKED + line(eid(99))})
        c1 = check(result, "1")
        self.assertFalse(c1.passed)
        self.assertEqual(len(c1.failures), 1)
        self.assertIn(A, c1.failures[0])
        self.assertIn("line 7", c1.failures[0])
        self.assertIn(eid(99), c1.failures[0])
        # the file now has one more data line than the attempt read
        self.assertFalse(check(result, "4").passed)
        self.assertTrue(result_line(result).startswith("RESULT: FAIL (checks: 1, 4"))

    def test_lost_line_is_not_a_duplicate(self):
        result = worked(feed={A: WORKED + line(eid(99))})
        self.assertEqual(summary(result, "data lines in finished files"), "6")
        self.assertEqual(summary(result, "distinct events in finished files"), "4")
        self.assertEqual(summary(result, "duplicates in the feed"), "1")
        self.assertEqual(summary(result, "lost data lines (see check 1)"), "1")
        self.assertEqual(summary(result, "data lines = distinct + duplicates + lost"),
                         "6 = 4 + 1 + 1")

    def test_problem_word_singular_and_plural(self):
        one = format_report(worked(feed={A: WORKED + line(eid(99))}), [])
        self.assertIn(" 1 problem; all:", one)
        two = format_report(worked(feed={A: WORKED + line(eid(98)) + line(eid(99))}), [])
        self.assertIn(" 2 problems; all:", two)

    def test_invented_raw_events_row(self):
        rows = WORKED_RAW + [raw(eid(50), A)]
        result = worked(raw_rows=rows,
                        file_metrics=[attempt(A, 5, 3, 2, 0)])
        c3 = check(result, "3")
        self.assertFalse(c3.passed)
        self.assertTrue(any(eid(50) in f for f in c3.failures))

    def test_invented_quarantine_row_without_id(self):
        result = worked(quarantine_rows=WORKED_QUAR + [quar(None, "zzz", A)],
                        file_metrics=[attempt(A, 5, 2, 3, 0)])
        self.assertFalse(check(result, "3").passed)

    def test_row_from_a_file_not_in_the_feed(self):
        rows = WORKED_RAW + [raw(eid(60), B)]
        result = worked(raw_rows=rows)
        c3 = check(result, "3")
        self.assertFalse(c3.passed)
        self.assertTrue(any(B in f and "not in the feed" in f for f in c3.failures))

    def test_metrics_for_a_file_not_in_the_feed(self):
        result = worked(file_metrics=WORKED_METRICS + [attempt(B, 0, 0, 0, 0, metric_id=2)])
        self.assertFalse(check(result, "3").passed)

    def test_id_in_both_tables(self):
        result = worked(quarantine_rows=WORKED_QUAR + [quar(eid(1), "x", A)])
        c2 = check(result, "2")
        self.assertFalse(c2.passed)
        self.assertTrue(any(eid(1) in f and "raw_events and in quarantine" in f
                            for f in c2.failures))

    def test_id_or_line_twice_in_quarantine(self):
        result = worked(quarantine_rows=WORKED_QUAR + [quar(eid(3), "abc,", A)])
        c2 = check(result, "2")
        self.assertFalse(c2.passed)
        self.assertEqual(len(c2.failures), 2)     # the ID twice, the line twice

    def test_half_read_file(self):
        result = worked(file_metrics=[attempt(A, 4, 2, 2, 0)])
        c4 = check(result, "4")
        self.assertFalse(c4.passed)
        self.assertIn("read 4 rows, the file has 5 data lines", c4.failures[0])

    def test_inserted_count_differs_from_table(self):
        result = worked(file_metrics=[attempt(A, 5, 1, 2, 2)])
        self.assertFalse(check(result, "4").passed)

    def test_scoreboard_cell_wrong_and_totals(self):
        diff = [("2026-12-20 02:06:00+00", "Fashion", "view", 3, 2,
                 Decimal("255.00"), Decimal("170.00"))]
        result = worked(scoreboard=scoreboard(WORKED_RAW, diff=diff, total=3))
        c5 = check(result, "5")
        self.assertFalse(c5.passed)
        self.assertTrue(any(f.startswith("5a") for f in c5.failures))
        self.assertTrue(any(f.startswith("5b") for f in c5.failures))

    def test_scoreboard_value_differs_with_count_equal(self):
        diff = [("2026-12-20 02:06:00+00", PHONES, "purchase", 2, 2,
                 Decimal("170.00"), Decimal("170.50"))]
        result = worked(scoreboard=scoreboard(WORKED_RAW, diff=diff))
        c5 = check(result, "5")
        self.assertFalse(c5.passed)
        self.assertEqual(len(c5.failures), 1)
        self.assertIn("scoreboard count 2 value 170.00, recount count 2 value 170.50",
                      c5.failures[0])
        self.assertIn("5a cells wrong or extra: 1", c5.counts[0])

    def test_too_late_metrics_differ(self):
        result = worked(scoreboard=scoreboard(WORKED_RAW, too_late=1, metrics_too_late=0))
        c5 = check(result, "5")
        self.assertFalse(c5.passed)
        self.assertTrue(any(f.startswith("5c") for f in c5.failures))

    def test_undecodable_file_fails(self):
        feed, errors = decode_feed({A: b"\xff\xfe bad"})
        self.assertEqual(feed, {})
        self.assertIn(A, errors)
        result = run_checks(feed, [], [], [attempt(A, 1, 0, 0, 1)], scoreboard([]),
                            unreadable=errors)
        self.assertFalse(check(result, "4").passed)


class PassingShapesTests(unittest.TestCase):
    def test_drill_rerun_attempt_passes_and_is_listed(self):
        metrics = WORKED_METRICS + [attempt(A, 5, 0, 0, 5, metric_id=2, batch_id=0)]
        result = worked(file_metrics=metrics)
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(result.rerun_files, [(A, 2)])
        self.assertEqual(summary(result, "files with re-run attempts"), "1")

    def test_cross_file_duplicate(self):
        feed = {A: HEAD + line(eid(1)), B: HEAD + line(eid(2)) + line(eid(1))}
        result = run_checks(feed, [raw(eid(1), A), raw(eid(2), B)], [],
                            [attempt(A, 1, 1, 0, 0, metric_id=1),
                             attempt(B, 2, 1, 0, 1, metric_id=2)],
                            scoreboard([1, 2]))
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(summary(result, "duplicates in the feed"), "1")

    def test_two_identical_lines_without_id(self):
        feed = {A: "abc,\nabc,\n"}
        result = run_checks(feed, [], [quar(None, "abc,", A)],
                            [attempt(A, 2, 0, 1, 1)], scoreboard([]))
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(summary(result, "distinct events in finished files"), "1")

    def test_pending_file_not_checked(self):
        feed = {A: WORKED, B: HEAD + line(eid(77))}      # B: in no table
        result = worked(feed=feed, ages={A: 100.0, B: 42.4})
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(result.pending, [(B, 42.4)])
        self.assertEqual(exit_code(bool(result.failed_checks), len(result.pending)),
                         EXIT_PASS_SO_FAR)
        self.assertEqual(result_line(result),
                         "RESULT: PASS SO FAR (1 files pending, oldest landed 42 s ago)")
        self.assertEqual(summary(result, "feed files"), "2 (finished 1, pending 1)")

    def test_pending_file_not_read_at_all(self):
        # As in a real run: a pending file's text is never read.
        result = worked(ages={A: 100.0, B: 5.0})
        self.assertEqual(result.failed_checks, [])
        self.assertEqual([n for n, _ in result.pending], [B])

    def test_headers_with_and_without_variant_are_not_data(self):
        feed = {A: HEAD + line(eid(1)), B: HEAD_VARIANT + line(eid(2))}
        result = run_checks(feed, [raw(eid(1), A), raw(eid(2), B)], [],
                            [attempt(A, 1, 1, 0, 0, metric_id=1),
                             attempt(B, 1, 1, 0, 0, metric_id=1)],
                            scoreboard([1, 2]))
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(summary(result, "header lines in finished files"), "2")
        self.assertEqual(summary(result, "data lines in finished files"), "2")

    def test_file_without_header_counts_every_line(self):
        feed = {A: line(eid(1)) + line(eid(2))}
        result = run_checks(feed, [raw(eid(1), A), raw(eid(2), A)], [],
                            [attempt(A, 2, 2, 0, 0)], scoreboard([1, 2]))
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(summary(result, "data lines in finished files"), "2")

    def test_header_only_file(self):
        result = run_checks({A: HEAD}, [], [], [attempt(A, 0, 0, 0, 0)], scoreboard([]))
        self.assertEqual(result.failed_checks, [])
        self.assertEqual(result_line(result), "RESULT: PASS")


class FeedReadingTests(unittest.TestCase):
    CASES = {
        "crlf endings": "a,b\r\nc,d\r\n",
        "no final newline": "a,b\nc,d",
        "empty line in the middle": "a,b\n\nc,d\n",
        "empty text": "",
        "form feed and line separator": "a,\x0cb\u2028c\nd\n",
        "only a newline": "\n",
        "lone carriage return kept": "a\rb\n",
    }

    def test_split_agrees_with_the_job(self):
        for label, text in self.CASES.items():
            with self.subTest(label):
                self.assertEqual(split_lines(text), split_file_lines(text))

    def test_form_feed_and_line_separator_do_not_split(self):
        self.assertEqual(split_lines("a,\x0cb\u2028c\nd\n"), ["a,\x0cb\u2028c", "d"])

    def test_header_detection(self):
        self.assertTrue(is_header_line(HEAD.rstrip("\r\n")))
        self.assertTrue(is_header_line(HEAD_VARIANT.rstrip("\r\n")))
        self.assertTrue(is_header_line(" event_id , " + ",".join(HEADER[1:])))
        self.assertFalse(is_header_line(""))
        self.assertFalse(is_header_line(line(eid(1)).rstrip("\r\n")))

    def test_first_field(self):
        self.assertEqual(first_field(" " + eid(5) + " ,x"), eid(5))
        self.assertEqual(first_field("abc,"), "abc")
        self.assertEqual(first_field(""), "")
        self.assertEqual(first_field('"e-1,2",x'), "e-1,2")

    def test_file_name_from_uri(self):
        self.assertEqual(file_name(READY + A), A)
        self.assertEqual(file_name(A), A)


class ExitCodeTests(unittest.TestCase):
    def test_exit_codes(self):
        self.assertEqual(exit_code(False, 0), EXIT_PASS)
        self.assertEqual(exit_code(True, 0), EXIT_FAIL)
        self.assertEqual(exit_code(True, 3), EXIT_FAIL)
        self.assertEqual(exit_code(False, 2), EXIT_PASS_SO_FAR)
        self.assertEqual((EXIT_PASS, EXIT_FAIL, EXIT_PASS_SO_FAR), (0, 1, 3))


if __name__ == "__main__":
    unittest.main()
