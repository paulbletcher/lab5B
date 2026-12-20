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
    BEHIND, EXIT_CANNOT_RUN, EXIT_HEALTHY, EXIT_NOT_HEALTHY, HEALTHY, STOPPED, STUCK, LastRun,
    batch_files, classify_processes, current_stream, describe_job_processes, exit_code,
    how_job_ended, in_flight_committed, is_job_launcher, is_pyspark_process, job_lines,
    latest_batch, list_checkpoints, list_processes, parse_source_log, read_log_tail, read_ppid,
    stream_name_from_args, stream_warnings, verdict, waiting_files,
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

    def test_alert_state_folder_ignored(self):
        """The freshness alert's state folder is not a stream checkpoint."""
        self.make("raw_events_v1", [0], [0])
        (self.root / "alerts").mkdir()
        (self.root / "alerts" / "freshness_state.json").write_text("{}")
        self.assertEqual([cp.name for cp in list_checkpoints(self.root)], ["raw_events_v1"])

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


# The real tree while the job ran a batch (evidence/phase5/
# spark_processes_while_running.txt): SparkSubmit 429 (parent 0) starts
# the driver 481 and the PySpark daemon 603, which forks workers 606 and
# 673. The generator 551 and a docker exec shell 848 are not Spark.
JAVA = ["/opt/java/openjdk/bin/java", "-cp",
        "/opt/spark/conf:/opt/spark/jars/slf4j-api-2.0.17.jar:/opt/spark/jars/*", "-Xmx2g",
        "org.apache.spark.deploy.SparkSubmit", "/opt/kloudkart/jobs/stream_job.py",
        "--stream-name", "raw_events_v2"]
DRIVER = ["python3", "/opt/kloudkart/jobs/stream_job.py", "--stream-name", "raw_events_v2"]
WORKER = ["python3", "-m", "pyspark.daemon", "pyspark.worker"]
GENERATOR = ["python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1",
             "--out", "/opt/kloudkart/landing", "--minutes", "1"]


def real_tree():
    return {1: (0, ["sleep", "infinity"]), 429: (0, JAVA), 481: (429, DRIVER),
            551: (0, GENERATOR), 603: (429, WORKER), 606: (603, WORKER),
            673: (603, WORKER), 848: (0, ["sh", "-c", "ps -eo pid,ppid,args 2>&1"]),
            854: (848, ["ps", "-eo", "pid,ppid,args"])}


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

    @staticmethod
    def fake_proc(proc, pid, args, ppid=None):
        (proc / str(pid)).mkdir()
        (proc / str(pid) / "cmdline").write_bytes(b"\0".join(a.encode() for a in args) + b"\0")
        if ppid is not None:
            comm = Path(args[0]).name[:15]
            (proc / str(pid) / "stat").write_text(f"{pid} ({comm}) S {ppid} {pid} 0 0 -1\n")

    def test_list_processes_skips_itself(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            self.fake_proc(proc, 10, ["python3", "/opt/kloudkart/jobs/stream_job.py",
                                      "--stream-name", "raw_events_v2"], ppid=11)
            self.fake_proc(proc, 11, ["java", "org.apache.spark.deploy.SparkSubmit",
                                      "/opt/kloudkart/jobs/stream_job.py"], ppid=0)
            self.fake_proc(proc, 12, ["python3", "-m", "pyspark.daemon"], ppid=11)
            self.fake_proc(proc, 13, ["python3", "/opt/kloudkart/jobs/stream_job.py"])  # "itself"
            (proc / "self").mkdir()
            p = list_processes(proc, self_pid=13)
        self.assertEqual(p.jobs, [(10, "raw_events_v2")])
        self.assertEqual(p.launchers, [11])
        self.assertEqual((p.children, p.pyspark_children, p.leftovers), ([12], 1, []))

    def test_launcher_is_part_of_the_job(self):
        # the SparkSubmit process spark-submit starts for the running job:
        # never "other Spark processes"
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            self.fake_proc(proc, 20345, [
                "/opt/java/openjdk/bin/java", "-cp", "/opt/spark/conf/:/opt/spark/jars/*",
                "-Xmx1g", "org.apache.spark.deploy.SparkSubmit",
                "/opt/kloudkart/jobs/stream_job.py", "--stream-name", "raw_events_v2"], ppid=0)
            self.fake_proc(proc, 20397, ["python3", "/opt/kloudkart/jobs/stream_job.py",
                                         "--stream-name", "raw_events_v2"], ppid=20345)
            p = list_processes(proc, self_pid=1)
        self.assertEqual(p.jobs, [(20397, "raw_events_v2")])
        self.assertEqual(p.launchers, [20345])
        self.assertEqual((p.children, p.leftovers), ([], []))

    def test_real_tree_is_entirely_the_job(self):
        p = classify_processes(real_tree())
        self.assertEqual(p.jobs, [(481, "raw_events_v2")])
        self.assertEqual(p.launchers, [429])
        self.assertEqual(p.children, [603, 606, 673])
        self.assertEqual(p.pyspark_children, 3)
        self.assertEqual(p.leftovers, [])
        self.assertEqual(describe_job_processes(p), "5 (driver, launcher, 3 PySpark workers)")

    def test_real_tree_read_from_proc(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            for pid, (ppid, args) in real_tree().items():
                self.fake_proc(proc, pid, args, ppid=ppid)
            p = list_processes(proc, self_pid=2)
        self.assertEqual((p.jobs, p.launchers, p.children, p.leftovers),
                         ([(481, "raw_events_v2")], [429], [603, 606, 673], []))

    def test_lone_pyspark_daemon_is_leftover(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            self.fake_proc(proc, 30, ["python3", "-m", "pyspark.daemon"], ppid=0)
            p = list_processes(proc, self_pid=1)
        self.assertEqual((p.jobs, p.launchers, p.children, p.leftovers), ([], [], [], [30]))

    def test_leftover_tree_of_a_dead_job(self):
        # the job's driver and launcher are gone; the daemon and its worker remain
        tree = {603: (0, WORKER), 606: (603, WORKER)}
        self.assertEqual(classify_processes(tree).leftovers, [603, 606])

    def test_pyspark_process_of_no_job_while_a_job_runs(self):
        tree = real_tree()
        tree[900] = (0, WORKER)          # not below the running job
        p = classify_processes(tree)
        self.assertEqual(p.children, [603, 606, 673])
        self.assertEqual(p.leftovers, [900])

    def test_no_parent_links_means_no_descendants(self):
        # /proc/<pid>/stat unreadable: a worker can't be tied to the job
        p = classify_processes({429: (None, JAVA), 481: (None, DRIVER),
                                603: (None, WORKER)})
        self.assertEqual((p.children, p.leftovers), ([], [603]))

    def test_read_ppid(self):
        self.assertEqual(read_ppid("603 (python3) S 429 603 0 0 -1 4194560"), 429)
        self.assertEqual(read_ppid("7 (odd) name) (x) R 5 7 0"), 5)
        self.assertIsNone(read_ppid("garbage"))

    def test_launcher_and_pyspark_rules(self):
        launcher = ["java", "org.apache.spark.deploy.SparkSubmit", "/opt/kloudkart/jobs/stream_job.py"]
        self.assertTrue(is_job_launcher(launcher))
        self.assertFalse(is_pyspark_process(launcher))
        # a SparkSubmit for something else is not this job's launcher
        self.assertFalse(is_job_launcher(["java", "org.apache.spark.deploy.SparkSubmit",
                                          "/opt/other.py"]))
        self.assertTrue(is_pyspark_process(["python3", "-m", "pyspark.daemon"]))
        self.assertFalse(is_pyspark_process(["python3", "/opt/kloudkart/jobs/tools/status.py"]))


class JobSection(unittest.TestCase):
    """The report's Job lines: kill advice only with no job running."""
    LOG = Path("/opt/kloudkart/checkpoints/logs/stream_job.log")

    def lines(self, tree, running):
        p = classify_processes(tree)
        last = LastRun("running" if running else "stopped cleanly at 2026-12-20T19:34:59Z",
                       "2026-12-20T19:34:10Z INFO ...", "2026-12-20T19:34:10Z")
        lines, warnings = job_lines(p, last, self.LOG)
        return "\n".join(lines), "\n".join(warnings)

    def test_running_job_with_workers_has_no_leftovers_and_no_kill_advice(self):
        text, warns = self.lines(real_tree(), running=True)
        self.assertIn("job processes:", text)
        self.assertIn("5 (driver, launcher, 3 PySpark workers)", text)
        self.assertNotIn("other Spark processes", text)
        self.assertEqual(warns, "")
        self.assertNotIn("kill", (text + warns).lower())

    def test_running_job_and_a_stray_pyspark_process_still_no_kill_advice(self):
        tree = real_tree()
        tree[900] = (0, WORKER)
        text, warns = self.lines(tree, running=True)
        self.assertIn("other Spark processes:", text)
        self.assertIn("not part of the running job", text)
        self.assertNotIn("pkill", warns)
        self.assertIn("Don't kill anything while a job runs", warns)

    def test_no_job_and_a_lone_daemon_gets_kill_advice(self):
        text, warns = self.lines({30: (0, WORKER)}, running=False)
        self.assertIn("stream job running:", text)
        self.assertIn("left over from a job that ended", text)
        self.assertNotIn("job processes:", text)
        self.assertIn("pkill -KILL -f pyspark", warns)

    def test_no_job_no_processes(self):
        text, warns = self.lines({}, running=False)
        self.assertNotIn("other Spark processes", text)
        self.assertEqual(warns, "")


LOG = Path("/opt/kloudkart/checkpoints/logs/stream_job.log")
START = ["2026-12-20T19:10:52Z INFO kloudkart.stream: starting raw_events_v2: landing "
         "/opt/kloudkart/landing, reading /opt/kloudkart/landing/ready, checkpoint "
         "/opt/kloudkart/checkpoints/raw_events_v2, trigger 5s",
         "2026-12-20T19:10:55Z INFO kloudkart.settler: settler started: ...",
         "2026-12-20T19:10:57Z INFO kloudkart.stream: stream raw_events_v2 started",
         "2026-12-20T19:11:05Z INFO kloudkart.stream: batch 73: 1 file(s), 74 rows read = "
         "74 inserted + 0 duplicate + 0 quarantined"]
CLEAN_STOP = ["2026-12-20T19:11:23Z INFO kloudkart.stream: stop requested: stopping the stream",
              "2026-12-20T19:11:23Z INFO kloudkart.settler: settler stopped",
              "2026-12-20T19:11:24Z INFO kloudkart.stream: stream raw_events_v2 stopped "
              "(exit code 0)"]


def log_text(lines):
    return "\n".join(lines) + "\n"


class HowTheJobEnded(unittest.TestCase):
    """The four endings of the job's log, and a missing log."""

    def test_running(self):
        r = how_job_ended(log_text(START), True, LOG)
        self.assertEqual(r.sentence, "running")
        self.assertEqual(r.last_time, "2026-12-20T19:11:05Z")

    def test_stopped_cleanly(self):
        r = how_job_ended(log_text(START + CLEAN_STOP), False, LOG)
        self.assertEqual(r.sentence, "stopped cleanly at 2026-12-20T19:11:24Z")
        self.assertEqual(r.last_line, CLEAN_STOP[-1])
        self.assertEqual(r.last_time, "2026-12-20T19:11:24Z")

    def test_failed_with_exit_code_1(self):
        # as in the Drill 1 rehearsal: an ERROR over several lines, then the stop line
        lines = START + [
            "2026-12-20T17:45:31Z ERROR kloudkart.stream: stream raw_events_v2 failed: "
            ".../commits/..20.x.tmp.crc (Permission denied)",
            "=== Streaming Query ===",
            "Current Committed Offsets: {...}",
            "2026-12-20T17:45:32Z INFO kloudkart.stream: stream raw_events_v2 stopped "
            "(exit code 1)"]
        r = how_job_ended(log_text(lines), False, LOG)
        self.assertTrue(r.sentence.startswith("failed at 2026-12-20T17:45:32Z"), r.sentence)
        self.assertIn("read the end of the log", r.sentence)

    def test_failed_log_ends_with_an_error(self):
        lines = START + ["2026-12-20T19:12:00Z ERROR kloudkart.stream: stream raw_events_v2 "
                         "failed: connection refused",
                         "Traceback (most recent call last):",
                         "  ..."]
        r = how_job_ended(log_text(lines), False, LOG)
        self.assertEqual(r.sentence, "failed at 2026-12-20T19:12:00Z: read the end of the log")
        self.assertEqual(r.last_time, "2026-12-20T19:12:00Z")

    def test_killed_no_stop_line(self):
        r = how_job_ended(log_text(START), False, LOG)
        self.assertEqual(r.sentence, "killed (no stop line in the log): the last thing it "
                                     "logged was at 2026-12-20T19:11:05Z")

    def test_only_the_last_run_counts(self):
        # an earlier run stopped cleanly; the next one was killed
        r = how_job_ended(log_text(START + CLEAN_STOP + START[:3]), False, LOG)
        self.assertTrue(r.sentence.startswith("killed"), r.sentence)
        # an earlier run failed; the next one stopped cleanly
        failed = ["2026-12-20T17:45:31Z ERROR kloudkart.stream: stream raw_events_v2 failed: x",
                  "2026-12-20T17:45:32Z INFO kloudkart.stream: stream raw_events_v2 stopped "
                  "(exit code 1)"]
        r = how_job_ended(log_text(START + failed + START + CLEAN_STOP), False, LOG)
        self.assertEqual(r.sentence, "stopped cleanly at 2026-12-20T19:11:24Z")

    def test_missing_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "logs" / "stream_job.log"
            self.assertIsNone(read_log_tail(path))
            r = how_job_ended(read_log_tail(path), False, path)
        self.assertTrue(r.sentence.startswith("no log file yet at"), r.sentence)
        self.assertIsNone(r.last_line)

    def test_empty_log(self):
        r = how_job_ended("", False, LOG)
        self.assertIn("no log lines yet", r.sentence)

    def test_read_log_tail_drops_the_cut_off_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stream_job.log"
            path.write_text(log_text(START + CLEAN_STOP))
            self.assertEqual(read_log_tail(path), log_text(START + CLEAN_STOP))
            tail = read_log_tail(path, max_bytes=len(log_text(CLEAN_STOP)) + 5)
        self.assertEqual(tail, log_text(CLEAN_STOP))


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
