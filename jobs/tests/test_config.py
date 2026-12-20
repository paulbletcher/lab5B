"""Unit tests for jobs/common/config.py (the job's settings).

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_config.py -v
"""

import contextlib
import datetime as dt
import io
import sys
import unittest
from pathlib import Path

# Make jobs/ importable, so "common.config" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import LATE_THRESHOLD, parse_settings  # noqa: E402

ENV = {"LANDING_DIR": "/opt/kloudkart/landing", "CHECKPOINT_DIR": "/opt/kloudkart/checkpoints"}


class ConfigTests(unittest.TestCase):
    def test_defaults(self):
        s = parse_settings([], ENV)
        self.assertEqual(s.stream_name, "raw_events_v1")
        self.assertEqual(s.trigger_seconds, 5)               # decision 3.9
        self.assertEqual(s.ready_dir, Path("/opt/kloudkart/landing/ready"))
        self.assertEqual(s.checkpoint_dir, Path("/opt/kloudkart/checkpoints/raw_events_v1"))

    def test_new_stream_name_gets_its_own_checkpoint(self):
        # Drill 2: a checkpoint-breaking change runs under a new name
        s = parse_settings(["--stream-name", "raw_events_v2", "--trigger-seconds", "10"], ENV)
        self.assertEqual(s.checkpoint_dir, Path("/opt/kloudkart/checkpoints/raw_events_v2"))
        self.assertEqual(s.trigger_seconds, 10)

    def test_bad_values_are_refused(self):
        for argv in (["--trigger-seconds", "0"], ["--trigger-seconds", "61"],
                     ["--stream-name", "Raw Events"], ["--stream-name", "../x"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    parse_settings(argv, ENV)

    def test_log_file_defaults_to_the_fixed_log(self):
        # one fixed place, so on-call can always find the last job's log
        self.assertEqual(parse_settings([], ENV).log_file,
                         Path("/opt/kloudkart/checkpoints/logs/stream_job.log"))
        # the same for every stream name: one log, not one per stream
        s = parse_settings(["--stream-name", "raw_events_v2"], ENV)
        self.assertEqual(s.log_file, Path("/opt/kloudkart/checkpoints/logs/stream_job.log"))

    def test_log_file_follows_checkpoint_dir(self):
        s = parse_settings([], dict(ENV, CHECKPOINT_DIR="/tmp/cp"))
        self.assertEqual(s.log_file, Path("/tmp/cp/logs/stream_job.log"))

    def test_log_file_override(self):
        s = parse_settings(["--log-file", "/opt/kloudkart/checkpoints/logs/run.log"], ENV)
        self.assertEqual(s.log_file, Path("/opt/kloudkart/checkpoints/logs/run.log"))

    def test_no_secrets_in_settings(self):
        # brief: no password in code; psycopg reads PG* variables itself
        s = parse_settings([], dict(ENV, PGPASSWORD="secret"))
        self.assertNotIn("secret", repr(s))

    def test_late_threshold_is_30_minutes(self):
        # decision 4.2 (ADR-003): a constant, not an option, so the live
        # update, the Drill 2 rebuild and the reconcile all use one value
        self.assertEqual(LATE_THRESHOLD, dt.timedelta(minutes=30))


if __name__ == "__main__":
    unittest.main()
