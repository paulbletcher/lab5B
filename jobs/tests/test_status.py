"""Unit tests for jobs/tools/status.py: checkpoint folders, in-flight
batches, the current stream, warnings, waiting files and the verdict, on
temporary folders shaped like real checkpoints. No Spark, no database.

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_status.py -v
"""

import datetime as dt
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

# Make jobs/ and jobs/tools/ importable when the file is run directly.
JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from common.config import DEFAULT_STREAM_NAME  # noqa: E402
from status import (  # noqa: E402
    BEHIND, EXIT_CANNOT_RUN, EXIT_HEALTHY, EXIT_NOT_HEALTHY, HEALTHY, STOPPED, STUCK, batch_files,
    current_stream, exit_code, in_flight_committed, latest_batch, list_checkpoints,
    list_processes, parse_source_log, stream_name_from_args, stream_warnings, verdict,
    waiting_files,
)

READY = "file:///opt/kloudkart/landing/ready/"
UTC = dt.timezone.utc


def source_log(entries):
    """A file-source log as Spark writes it: "v1", then one JSON per file."""
    lines = ["v1"] + [json.dumps({"path": READY + name, "timestamp": 1797792699371,
                                  "batchId": b}) for name, b in entries]
    return "\n".join(lines)


class CheckpointFolders(unittest.TestCase):
    """Checkpoint folders laid out as in the real raw_events_v2: offsets/N,
    commits/N, hidden .N.crc files, sources/0/N and sources/0/N.compact."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def make(self, name, offsets, commits, sources=None):
        cp = self.root / name
        for sub in ("offsets", "commits", "sources/0"):
            (cp / sub).mkdir(parents=True)
        (cp / "metadata").write_text('{"id":"x"}')
        for n in offsets:
            (cp / "offsets" / str(n)).write_text('v1\n{}\n{"logOffset":%d}' % n)
            (cp / "offsets" / f".{n}.crc").write_text("crc")
        for n in commits:
            (cp / "commits" / str(n)).write_text('v1\n{"nextBatchWatermarkMs":0}')
            (cp / "commits" / f".{n}.crc").write_text("crc")
        for fname, entries in (sources or {}).items():
            (cp / "sources" / "0" / fname).write_text(source_log(entries))
        return cp

    def test_latest_offsets_and_commits(self):
        cp = self.make("raw_events_v2", range(0, 73), range(0, 73))
        self.assertEqual(latest_batch(cp / "offsets"), 72)
        self.assertEqual(latest_batch(cp / "commits"), 72)
        (only,) = list_checkpoints(self.root)
        self.assertEqual((only.latest_offset, only.latest_commit, only.in_flight), (72, 72, None))
        self.assertIsNone(only.in_flight_files)

    def test_latest_batch_ignores_hidden_and_temp_files(self):
        cp = self.make("raw_events_v2", [3], [])
        (cp / "offsets" / ".99.crc").write_text("crc")
        (cp / "offsets" / "100.tmp").write_text("x")
        self.assertEqual(latest_batch(cp / "offsets"), 3)
        self.assertIsNone(latest_batch(cp / "commits"))
        self.assertIsNone(latest_batch(cp / "missing"))

    def test_in_flight_from_plain_source_log(self):
        self.make("raw_events_v2", range(0, 15), range(0, 14),
                  {"13": [("a.csv", 13)],
                   "14": [("events_000025_20261220T174355.csv", 14)]})
        (cp,) = list_checkpoints(self.root)
        self.assertEqual(cp.in_flight, 14)
        self.assertEqual(cp.in_flight_files, ["events_000025_20261220T174355.csv"])

    def test_in_flight_from_compact_file(self):
        # Every 10th batch Spark writes N.compact holding all entries so far.
        self.make("raw_events_v2", range(0, 20), range(0, 19),
                  {"19.compact": [("old.csv", 0), ("b.csv", 19), ("a.csv", 19)]})
        (cp,) = list_checkpoints(self.root)
        self.assertEqual(cp.in_flight, 19)
        self.assertEqual(cp.in_flight_files, ["a.csv", "b.csv"])

    def test_batch_files_found_in_a_later_compact_file(self):
        cp = self.make("s", [], [], {"29.compact": [("x.csv", 25), ("y.csv", 29)]})
        self.assertEqual(batch_files(cp / "sources" / "0", 25), ["x.csv"])
        self.assertIsNone(batch_files(cp / "sources" / "0", 30))

    def test_first_batch_in_flight_has_no_commits(self):
        self.make("raw_events_v3", [0], [], {"0": [("a.csv", 0)]})
        (cp,) = list_checkpoints(self.root)
        self.assertEqual((cp.latest_commit, cp.in_flight, cp.in_flight_files),
                         (None, 0, ["a.csv"]))

    def test_retired_folder_never_in_flight(self):
        self.make("raw_events_v1.retired-20261220T1845Z", range(0, 5), range(0, 4),
                  {"4": [("a.csv", 4)]})
        (cp,) = list_checkpoints(self.root)
        self.assertTrue(cp.retired)
        self.assertIsNone(cp.in_flight_files)

    def test_logs_and_hidden_folders_ignored(self):
        self.make("raw_events_v2", [0], [0])
        (self.root / "logs").mkdir()
        (self.root / "logs" / "drill2.log").write_text("x")
        (self.root / ".hidden").mkdir()
        self.assertEqual([cp.name for cp in list_checkpoints(self.root)], ["raw_events_v2"])

    def test_parse_source_log(self):
        text = source_log([("a.csv", 7), ("b.csv", 7)]) + "\n"
        self.assertEqual(parse_source_log(text),
                         [(READY + "a.csv", 7), (READY + "b.csv", 7)])


class InFlightCommitted(unittest.TestCase):
    def test_row_after_offsets_written_means_committed(self):
        self.assertTrue(in_flight_committed([1000.5], 1000.0))

    def test_no_row_means_not_committed(self):
        self.assertFalse(in_flight_committed([], 1000.0))

    def test_older_row_with_same_batch_id_does_not_count(self):
        self.assertFalse(in_flight_committed([500.0], 1000.0))


class Processes(unittest.TestCase):
    def test_stream_name_from_command_line(self):
        py = ["python3", "/opt/kloudkart/jobs/stream_job.py"]
        self.assertEqual(stream_name_from_args(py + ["--stream-name", "raw_events_v2"]),
                         "raw_events_v2")
        self.assertEqual(stream_name_from_args(py + ["--stream-name=raw_events_v3"]),
                         "raw_events_v3")
        self.assertEqual(stream_name_from_args(py), DEFAULT_STREAM_NAME)

    def test_not_the_job(self):
        self.assertIsNone(stream_name_from_args(["python3", "/opt/kloudkart/jobs/tools/status.py"]))
        self.assertIsNone(stream_name_from_args(
            ["sh", "-c", "spark-submit /opt/kloudkart/jobs/stream_job.py"]))
        self.assertIsNone(stream_name_from_args(
            ["/opt/java/openjdk/bin/java", "org.apache.spark.deploy.SparkSubmit",
             "/opt/kloudkart/jobs/stream_job.py"]))
        self.assertIsNone(stream_name_from_args([]))

    def test_list_processes_skips_itself(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)

            def fake(pid, args):
                (proc / str(pid)).mkdir()
                (proc / str(pid) / "cmdline").write_bytes(
                    b"\0".join(a.encode() for a in args) + b"\0")

            fake(10, ["python3", "/opt/kloudkart/jobs/stream_job.py", "--stream-name",
                      "raw_events_v2"])
            fake(11, ["java", "org.apache.spark.deploy.SparkSubmit",
                      "/opt/kloudkart/jobs/stream_job.py"])
            fake(12, ["python3", "-m", "pyspark.daemon"])
            fake(13, ["python3", "/opt/kloudkart/jobs/stream_job.py"])   # "itself"
            (proc / "self").mkdir()
            jobs, spark = list_processes(proc, self_pid=13)
        self.assertEqual(jobs, [(10, "raw_events_v2")])
        self.assertEqual(spark, [11, 12])


class CurrentStreamAndWarnings(unittest.TestCase):
    def test_current_is_latest_commit(self):
        t = dt.datetime(2026, 12, 20, 18, 0, tzinfo=UTC)
        commits = {"raw_events_v1": t, "raw_events_v2": t + dt.timedelta(minutes=7)}
        self.assertEqual(current_stream(commits), "raw_events_v2")
        self.assertIsNone(current_stream({}))

    def test_no_warning_when_all_agrees(self):
        self.assertEqual(stream_warnings(["raw_events_v2"], "raw_events_v2",
                                         ["raw_events_v2"]), [])
        self.assertEqual(stream_warnings([], "raw_events_v2", ["raw_events_v2"]), [])

    def test_warning_when_running_stream_differs(self):
        (w,) = stream_warnings(["raw_events_v1"], "raw_events_v2", ["raw_events_v1",
                                                                    "raw_events_v2"])
        self.assertIn("running job uses stream raw_events_v1", w)
        self.assertIn("--stream-name raw_events_v2", w)

    def test_warning_when_current_checkpoint_missing(self):
        (w,) = stream_warnings([], "raw_events_v1",
                               ["raw_events_v1.retired-20261220T1845Z", "raw_events_v2"])
        self.assertIn("raw_events_v1 has no checkpoint folder", w)
        self.assertIn("raw_events_v1.retired-20261220T1845Z", w)

    def test_warning_when_two_jobs_run(self):
        ws = stream_warnings(["raw_events_v2", "raw_events_v2"], "raw_events_v2",
                             ["raw_events_v2"])
        self.assertEqual(len(ws), 1)
        self.assertIn("2 stream jobs are running", ws[0])

    def test_no_current_stream_no_name_warnings(self):
        self.assertEqual(stream_warnings(["raw_events_v1"], None, []), [])


class WaitingFiles(unittest.TestCase):
    NOW = 10_000.0

    def test_unsettled_unprocessed_and_partial(self):
        landing = {"a.csv": self.NOW - 100, "b.csv": self.NOW - 50, "c.csv": self.NOW - 3,
                   ".events_000009.csv.partial": self.NOW - 1,
                   ".events_000010.csv.partial": self.NOW - 900}
        ready = {"a.csv": self.NOW - 100, "b.csv": self.NOW - 50}
        w = waiting_files(landing, ready, processed={"a.csv"}, now=self.NOW)
        self.assertEqual(w.unsettled, [("c.csv", 3.0)])
        self.assertEqual(w.unprocessed, [("b.csv", 50.0)])
        self.assertEqual(w.partial, 2)
        self.assertEqual(w.oldest_age, 50.0)   # .partial files are never waiting

    def test_nothing_waiting(self):
        w = waiting_files({"a.csv": 1.0}, {"a.csv": 1.0}, {"a.csv"}, self.NOW)
        self.assertEqual((w.unsettled, w.unprocessed, w.partial, w.oldest_age),
                         ([], [], 0, None))


class Verdict(unittest.TestCase):
    def test_stopped(self):
        self.assertEqual(verdict(False, None)[0], STOPPED)
        self.assertEqual(verdict(False, 500.0)[0], STOPPED)

    def test_boundaries(self):
        self.assertEqual(verdict(True, None)[0], HEALTHY)
        self.assertEqual(verdict(True, 29.0)[0], HEALTHY)
        self.assertEqual(verdict(True, 30.0)[0], BEHIND)
        self.assertEqual(verdict(True, 120.0)[0], BEHIND)
        self.assertEqual(verdict(True, 121.0)[0], STUCK)

    def test_exit_codes(self):
        self.assertEqual(exit_code(HEALTHY), EXIT_HEALTHY)
        for v in (STOPPED, BEHIND, STUCK):
            self.assertEqual(exit_code(v), EXIT_NOT_HEALTHY)
        self.assertEqual((EXIT_HEALTHY, EXIT_NOT_HEALTHY, EXIT_CANNOT_RUN), (0, 1, 2))


if __name__ == "__main__":
    unittest.main()
