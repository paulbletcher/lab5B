"""Unit tests for jobs/common/settler.py, in a temporary folder with file
times set by hand, so no real feed and no waiting are needed (except two
short thread tests).

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_settler.py -v
"""

import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

# Make jobs/ importable, so "common.settler" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.settler import Settler, settle_once  # noqa: E402

NOW = 1_800_000_000.0     # a fixed "now", so file ages are exact


class SettleOnceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.landing = Path(self.tmp.name) / "landing"
        self.ready = self.landing / "ready"      # inside landing, as in the job
        self.ready.mkdir(parents=True)

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, name, age_seconds, text="event_id,...\r\n"):
        """A file in landing/ last modified age_seconds before NOW."""
        path = self.landing / name
        path.write_text(text)
        os.utime(path, (NOW - age_seconds, NOW - age_seconds))
        return path

    def test_settled_file_is_linked(self):
        original = self.put("events_000001_20261219T164000.csv", age_seconds=5)
        self.assertEqual(settle_once(self.landing, self.ready, NOW),
                         ["events_000001_20261219T164000.csv"])
        linked = self.ready / original.name
        # a hard link: the same file, with the same modification time
        self.assertTrue(os.path.samefile(original, linked))
        self.assertEqual(linked.stat().st_mtime, original.stat().st_mtime)

    def test_original_stays_in_landing(self):
        # so --replay ./landing and the generator's sequence numbers still work
        original = self.put("events_000001_20261219T164000.csv", age_seconds=5)
        settle_once(self.landing, self.ready, NOW)
        self.assertTrue(original.exists())

    def test_file_still_changing_waits(self):
        # finding 9: modified 1 s ago, so it may still be being written
        path = self.put("events_000002_20261219T164003.csv", age_seconds=1)
        self.assertEqual(settle_once(self.landing, self.ready, NOW), [])
        self.assertFalse((self.ready / path.name).exists())
        # 2 s of quiet later, it is linked
        self.assertEqual(settle_once(self.landing, self.ready, NOW + 1.0), [path.name])

    def test_exactly_two_seconds_is_settled(self):
        self.put("events_000003_20261219T164006.csv", age_seconds=2)
        self.assertEqual(len(settle_once(self.landing, self.ready, NOW)), 1)

    def test_partial_and_other_files_are_ignored(self):
        self.put(".events_000004_20261219T164009.csv.partial", age_seconds=60)
        self.put(".hidden.csv", age_seconds=60)
        self.put("notes.txt", age_seconds=60)
        (self.landing / "subfolder.csv").mkdir()
        self.assertEqual(settle_once(self.landing, self.ready, NOW), [])

    def test_already_linked_file_is_not_linked_again(self):
        self.put("events_000001_20261219T164000.csv", age_seconds=5)
        settle_once(self.landing, self.ready, NOW)
        self.assertEqual(settle_once(self.landing, self.ready, NOW), [])

    def test_files_are_linked_in_sequence_order(self):
        for name in ["events_000012_20261219T164100.csv",
                     "events_000003_20261219T164006.csv",
                     "events_000010_20261219T164050.csv"]:
            self.put(name, age_seconds=5)
        self.assertEqual(settle_once(self.landing, self.ready, NOW),
                         ["events_000003_20261219T164006.csv",
                          "events_000010_20261219T164050.csv",
                          "events_000012_20261219T164100.csv"])

    def test_replayed_copy_gets_its_own_link(self):
        # a re-upload has a new name, so it is linked like any new file;
        # deciding it's a duplicate is the database's job, not the settler's
        self.put("events_000001_20261219T164000.csv", age_seconds=60)
        settle_once(self.landing, self.ready, NOW)
        self.put("events_000401_20261219T170000.csv", age_seconds=5)
        self.assertEqual(settle_once(self.landing, self.ready, NOW),
                         ["events_000401_20261219T170000.csv"])


class SettlerThreadTests(unittest.TestCase):
    def test_thread_links_files_and_stops(self):
        with tempfile.TemporaryDirectory() as tmp:
            landing = Path(tmp) / "landing"
            landing.mkdir()
            path = landing / "events_000001_20261219T164000.csv"
            path.write_text("x\n")
            old = time.time() - 10
            os.utime(path, (old, old))
            settler = Settler(landing, landing / "ready", on_failure=lambda exc: None,
                              poll_seconds=0.05)
            settler.start()
            deadline = time.time() + 5
            while not (landing / "ready" / path.name).exists() and time.time() < deadline:
                time.sleep(0.05)
            settler.stop()
            settler.join(timeout=5)
            self.assertTrue((landing / "ready" / path.name).exists())
            self.assertFalse(settler.is_alive())
            self.assertIsNone(settler.error)

    def test_failure_calls_on_failure(self):
        # decision 3.1: a broken settler must stop the job, never fail quietly
        with tempfile.TemporaryDirectory() as tmp:
            failed = threading.Event()
            missing = Path(tmp) / "no_such_landing"
            settler = Settler(missing, Path(tmp) / "ready",
                              on_failure=lambda exc: failed.set(), poll_seconds=0.05)
            # the failure must also be logged loudly (and the log is captured
            # here, so the expected traceback doesn't clutter the test output)
            with self.assertLogs("kloudkart.settler", level="ERROR") as logs:
                settler.start()
                self.assertTrue(failed.wait(timeout=5))
                settler.join(timeout=5)
            self.assertIsInstance(settler.error, FileNotFoundError)
            self.assertIn("settler failed", logs.output[0])


if __name__ == "__main__":
    unittest.main()
