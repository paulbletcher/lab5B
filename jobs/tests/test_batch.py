"""Unit tests for jobs/common/batch.py: splitting files into numbered lines and
ordering files within a batch (decision 3.6).

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_batch.py -v
"""

import datetime as dt
import sys
import unittest
from pathlib import Path

# Make jobs/ importable, so "common.batch" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.batch import (  # noqa: E402
    as_utc, assemble_batch, file_name, file_order_key, file_sequence,
    first_copies, parse_file, row_key, split_file_lines,
)
from common.cleaning import HEADER  # noqa: E402

UTC = dt.timezone.utc

READY = "file:///opt/kloudkart/landing/ready/"


class SplitFileLinesTests(unittest.TestCase):
    def test_lines_in_order_without_line_endings(self):
        self.assertEqual(split_file_lines("header\nrow1\nrow2\n"),
                         ["header", "row1", "row2"])

    def test_windows_line_endings(self):
        # csv.writer ends lines with \r\n
        self.assertEqual(split_file_lines("header\r\nrow1\r\nrow2\r\n"),
                         ["header", "row1", "row2"])

    def test_last_line_without_newline_is_kept(self):
        # a half-written file: the cut-off last line is kept for clean_line
        self.assertEqual(split_file_lines("row1\nrow2,cut sh"), ["row1", "row2,cut sh"])

    def test_empty_file_has_no_lines(self):
        self.assertEqual(split_file_lines(""), [])

    def test_empty_line_in_the_middle_is_kept(self):
        # kept as "", so clean_line counts it (short_row), never skips it
        self.assertEqual(split_file_lines("row1\n\nrow2\n"), ["row1", "", "row2"])

    def test_only_newline_characters_split_lines(self):
        # str.splitlines() would split on these too and cut one row in two
        text = "a,b\x0cc\u2028d\n"
        self.assertEqual(split_file_lines(text), ["a,b\x0cc\u2028d"])

    def test_quoted_comma_is_untouched(self):
        line = 'e-0a1b2c3d4e5f6,x,"Kumasi, Greater Accra"'
        self.assertEqual(split_file_lines(line + "\r\n"), [line])

    def test_line_numbers_follow_the_file(self):
        # line i of the file is element i-1
        lines = split_file_lines("header\r\nfirst\r\nsecond\r\n")
        numbered = {n: line for n, line in enumerate(lines, start=1)}
        self.assertEqual(numbered, {1: "header", 2: "first", 3: "second"})


class FileOrderTests(unittest.TestCase):
    def test_file_name_from_spark_path(self):
        self.assertEqual(file_name(READY + "events_000013_20261219T164005.csv"),
                         "events_000013_20261219T164005.csv")

    def test_sequence_number(self):
        self.assertEqual(file_sequence(READY + "events_000013_20261219T164005.csv"), 13)

    def test_names_that_are_not_generator_files(self):
        for name in ["notes.csv", ".events_000013_20261219T164005.csv.partial",
                     "events_000013.csv", "events_abc_20261219T164005.csv"]:
            with self.subTest(name=name):
                self.assertIsNone(file_sequence(READY + name))

    def test_files_sort_by_sequence_number_not_text(self):
        # re-uploads continue the sequence; 1000000 comes after 999999
        paths = [READY + "events_1000000_20261219T170000.csv",
                 READY + "events_000013_20261219T164005.csv",
                 READY + "events_999999_20261219T165959.csv",
                 READY + "events_000010_20261219T163956.csv"]
        ordered = [file_sequence(p) for p in sorted(paths, key=file_order_key)]
        self.assertEqual(ordered, [10, 13, 999999, 1000000])

    def test_other_files_come_last_in_name_order(self):
        paths = [READY + "zz_manual.csv", READY + "events_000013_20261219T164005.csv",
                 READY + "aa_manual.csv"]
        ordered = [file_name(p) for p in sorted(paths, key=file_order_key)]
        self.assertEqual(ordered, ["events_000013_20261219T164005.csv",
                                   "aa_manual.csv", "zz_manual.csv"])


FILE_10 = READY + "events_000010_20261219T163956.csv"
FILE_13 = READY + "events_000013_20261219T164005.csv"


def r(source_file, line_no, event_id, kind="clean", note="", raw_line=None):
    """A row as the job will have it after clean_line, cut down to what
    first_copies looks at, plus a note to tell copies apart."""
    if raw_line is None:
        raw_line = f"{event_id},line {line_no} of {source_file}"
    return {"source_file": source_file, "line_no": line_no,
            "event_id": event_id, "kind": kind, "note": note,
            "raw_line": raw_line}


class FirstCopiesTests(unittest.TestCase):
    def test_the_worked_example(self):
        # decision 3.6: X real in file 10, fake in file 13; Y copied in file 13
        rows = [r(FILE_13, 5, "X", note="fake purchase"),
                r(FILE_13, 20, "Y", note="first Y"),
                r(FILE_13, 33, "Y", note="copy of Y"),
                r(FILE_10, 40, "X", note="real view")]
        kept, duplicates = first_copies(rows)
        self.assertEqual([row["note"] for row in kept], ["real view", "first Y"])
        self.assertEqual(duplicates, {FILE_13: 2})

    def test_result_does_not_depend_on_the_order_spark_hands_rows_over(self):
        rows = [r(FILE_10, 40, "X", note="real"), r(FILE_13, 5, "X", note="fake")]
        for given in (rows, list(reversed(rows))):
            with self.subTest(order=[row["note"] for row in given]):
                kept, _ = first_copies(given)
                self.assertEqual([row["note"] for row in kept], ["real"])

    def test_within_a_file_the_earlier_line_wins(self):
        rows = [r(FILE_13, 33, "Y", note="line 33"), r(FILE_13, 20, "Y", note="line 20")]
        kept, duplicates = first_copies(rows)
        self.assertEqual([row["note"] for row in kept], ["line 20"])
        self.assertEqual(duplicates, {FILE_13: 1})

    def test_a_broken_first_copy_still_uses_up_the_id(self):
        # decision 2.4, the Phase 1 "1 in 102" case inside one batch: the
        # first copy is quarantined, the later clean-looking one is a duplicate
        rows = [r(FILE_10, 7, "X", kind="quarantine", note="broken first"),
                r(FILE_13, 5, "X", kind="clean", note="clean-looking fake")]
        kept, duplicates = first_copies(rows)
        self.assertEqual([row["note"] for row in kept], ["broken first"])
        self.assertEqual(duplicates, {FILE_13: 1})

    def test_different_rows_without_an_id_are_all_kept(self):
        rows = [r(FILE_10, 3, None, kind="quarantine", raw_line=",broken one"),
                r(FILE_13, 3, None, kind="quarantine", raw_line=",broken two")]
        kept, duplicates = first_copies(rows)
        self.assertEqual(len(kept), 2)
        self.assertEqual(duplicates, {})

    def test_identical_rows_without_an_id_keep_the_first(self):
        # same rule as the database's md5(raw_line) index, applied first, so
        # every outcome can be matched back to one row and its file
        rows = [r(FILE_13, 3, None, kind="quarantine", raw_line=",broken", note="later"),
                r(FILE_10, 9, None, kind="quarantine", raw_line=",broken", note="first")]
        kept, duplicates = first_copies(rows)
        self.assertEqual([row["note"] for row in kept], ["first"])
        self.assertEqual(duplicates, {FILE_13: 1})

    def test_row_key(self):
        self.assertEqual(row_key(r(FILE_10, 1, "X")), ("id", "X"))
        self.assertEqual(row_key(r(FILE_10, 1, None, raw_line=",bad")), ("line", ",bad"))

    def test_every_row_is_kept_or_counted_once(self):
        # decision 2.3: rows read = kept + duplicates, per file
        rows = [r(FILE_10, n, f"e{n % 4}") for n in range(1, 11)] + \
               [r(FILE_13, n, f"e{n % 6}") for n in range(1, 11)] + \
               [r(FILE_13, 11, None, kind="quarantine")]
        kept, duplicates = first_copies(rows)
        for f in (FILE_10, FILE_13):
            with self.subTest(file=f):
                read = sum(1 for row in rows if row["source_file"] == f)
                kept_here = sum(1 for row in kept if row["source_file"] == f)
                self.assertEqual(read, kept_here + duplicates[f])

    def test_empty_batch(self):
        self.assertEqual(first_copies([]), ([], {}))


GOOD_LINE = ("e-0a1b2c3d4e5f6,2026-12-19 16:40:02,s-41f2,,9003,"
             "Phones and Accessories,view,1,85.00,GHS,android,Accra")


class ParseFileTests(unittest.TestCase):
    def test_lines_are_numbered_and_cleaned(self):
        text = ",".join(HEADER) + "\r\n" + GOOD_LINE + "\r\n" + "e-0a1b2c3d4e5f8,short\r\n"
        lines = parse_file(text)
        self.assertEqual([(l["line_no"], l["kind"]) for l in lines],
                         [(1, "header"), (2, "clean"), (3, "quarantine")])
        self.assertEqual(lines[1]["raw_line"], GOOD_LINE)
        self.assertEqual(lines[1]["event_id"], "e-0a1b2c3d4e5f6")
        self.assertEqual(lines[2]["reason"], "short_row")

    def test_empty_or_missing_text_gives_no_lines(self):
        self.assertEqual(parse_file(""), [])
        self.assertEqual(parse_file(None), [])


def collected(source_file, line, landed=dt.datetime(2026, 12, 19, 16, 40, 5)):
    """One row as Spark's collect() hands it back: naive times, as Spark
    returns them, plus the file's path and landing time."""
    if line is None:   # a file with no lines (explode_outer)
        fields = dict.fromkeys(["line_no", "raw_line", "kind", "event_time",
                                "product_id_unusable"])
    else:
        fields = dict(line)
        if fields["event_time"] is not None:
            fields["event_time"] = fields["event_time"].replace(tzinfo=None)
    return dict(fields, source_file=source_file, file_landed_at=landed)


class AssembleBatchTests(unittest.TestCase):
    def test_headers_counted_and_dropped_rows_kept(self):
        lines = parse_file(",".join(HEADER) + "\r\n" + GOOD_LINE + "\r\n")
        batch = assemble_batch([collected(FILE_13, l) for l in lines])
        self.assertEqual(batch.headers, {FILE_13: 1})
        self.assertEqual([r["line_no"] for r in batch.rows], [2])

    def test_empty_file_is_still_in_the_batch(self):
        batch = assemble_batch([collected(FILE_10, None)])
        self.assertIn(FILE_10, batch.files)
        self.assertEqual(batch.rows, [])

    def test_unusable_product_ids_are_counted_and_kept(self):
        lines = parse_file(GOOD_LINE.replace(",9003,", ",abc,") + "\n")
        batch = assemble_batch([collected(FILE_13, l) for l in lines])
        self.assertEqual(batch.unusable_product_ids, {FILE_13: 1})
        self.assertEqual(len(batch.rows), 1)

    def test_times_are_marked_as_utc(self):
        lines = parse_file(GOOD_LINE + "\n")
        batch = assemble_batch([collected(FILE_13, l)
                                for l in lines])
        row = batch.rows[0]
        self.assertEqual(row["event_time"], dt.datetime(2026, 12, 19, 16, 40, 2, tzinfo=UTC))
        self.assertEqual(row["file_landed_at"], dt.datetime(2026, 12, 19, 16, 40, 5, tzinfo=UTC))
        self.assertEqual(batch.files[FILE_13].utcoffset(), dt.timedelta(0))

    def test_as_utc(self):
        self.assertIsNone(as_utc(None))
        plus_one = dt.timezone(dt.timedelta(hours=1))
        self.assertEqual(as_utc(dt.datetime(2026, 12, 19, 17, 0, tzinfo=plus_one)),
                         dt.datetime(2026, 12, 19, 16, 0, tzinfo=UTC))


if __name__ == "__main__":
    unittest.main()
