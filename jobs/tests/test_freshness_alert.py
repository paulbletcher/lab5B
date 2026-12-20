"""Unit tests for jobs/tools/freshness_alert.py: the decision rule (fire
once, reminders, resolve, restart, database failures, SMTP failures), the
waiting-file scan on a temporary folder, the atomic state file and the
email text. No database, no SMTP server, no Spark.

Plain unittest (built into Python). Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_freshness_alert.py -v
"""

import json
import logging
import os
import sys
import tempfile
import unittest
from pathlib import Path

# Make jobs/ and jobs/tools/ importable when the file is run directly.
JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from freshness_alert import (  # noqa: E402
    DB_REASON, FIRE, REMINDER, RESOLVED, STATUS_CMD, Observation, Settings, State, decide,
    is_breached, list_landing, mark_sent, observe_files, parse_settings, read_state, run_check,
    state_from_json, state_to_json, write_state,
)

S = Settings()                     # the defaults: 30 s threshold, 2 checks, 30 min
T0 = 1_797_800_000.0               # an arbitrary "now", epoch seconds

HEALTHY = Observation(ok=True)
FAILED = Observation(ok=False, error=f"{DB_REASON}: connection refused")


def stale(age=45.0, name="events_000123.csv", waiting=3, now=T0):
    return Observation(ok=True, waiting=waiting, oldest_name=name, oldest_age_s=age,
                       oldest_landed_at=now - age)


def step(state, obs, now, sent_ok=True):
    """decide, then mark every email sent (as if SMTP accepted it) unless
    sent_ok is False. Returns (state, [kinds])."""
    new, emails = decide(state, obs, now, S)
    if sent_ok:
        for e in emails:
            new = mark_sent(new, e, now)
    return new, [e.kind for e in emails]


class DefaultsTest(unittest.TestCase):

    def test_defaults(self):
        s = parse_settings([], environ={})
        self.assertEqual((s.interval_s, s.threshold_s, s.resolve_checks, s.reminder_minutes),
                         (15, 30, 2, 30))
        self.assertEqual((s.smtp_host, s.smtp_port), ("mailpit", 1025))
        self.assertEqual(s.to_addr, "oncall-data@kloudkart.example")
        self.assertEqual(s.from_addr, "pipeline-alerts@kloudkart.example")
        self.assertEqual(str(s.state_file),
                         "/opt/kloudkart/checkpoints/alerts/freshness_state.json")
        self.assertEqual(str(s.log_file), "/opt/kloudkart/checkpoints/logs/freshness_alert.log")
        self.assertFalse(s.once)

    def test_landing_from_environment(self):
        self.assertEqual(str(parse_settings([], environ={"LANDING_DIR": "/x"}).landing), "/x")


class DecideTest(unittest.TestCase):

    def test_idle_feed_is_healthy(self):
        s, kinds = step(State(), HEALTHY, T0)
        self.assertEqual(kinds, [])
        self.assertFalse(s.firing)

    def test_at_threshold_is_not_a_breach(self):
        self.assertFalse(is_breached(stale(age=30.0), 30))
        self.assertTrue(is_breached(stale(age=30.1), 30))
        _, kinds = step(State(), stale(age=29.0), T0)
        self.assertEqual(kinds, [])

    def test_fires_once_and_not_again_on_next_breached_check(self):
        s, kinds = step(State(), stale(), T0)
        self.assertEqual(kinds, [FIRE])
        self.assertTrue(s.firing)
        self.assertEqual(s.since, T0)
        self.assertEqual(s.fire_sent_at, T0)
        for i in range(1, 20):                      # 19 more checks, 15 s apart
            s, kinds = step(s, stale(age=45 + 15 * i), T0 + 15 * i)
            self.assertEqual(kinds, [], f"check {i}")

    def test_reminder_only_after_30_minutes(self):
        s, _ = step(State(), stale(), T0)
        s, kinds = step(s, stale(), T0 + 30 * 60 - 1)
        self.assertEqual(kinds, [])
        s, kinds = step(s, stale(), T0 + 30 * 60)
        self.assertEqual(kinds, [REMINDER])
        s, kinds = step(s, stale(), T0 + 30 * 60 + 15)
        self.assertEqual(kinds, [], "the next reminder waits another 30 minutes")
        s, kinds = step(s, stale(), T0 + 60 * 60)
        self.assertEqual(kinds, [REMINDER])

    def test_one_healthy_check_does_not_resolve_two_do(self):
        s, _ = step(State(), stale(), T0)
        s, kinds = step(s, HEALTHY, T0 + 15)
        self.assertEqual(kinds, [])
        self.assertTrue(s.firing)
        s, kinds = step(s, HEALTHY, T0 + 30)
        self.assertEqual(kinds, [RESOLVED])
        self.assertFalse(s.firing)
        self.assertIsNone(s.resolve_owed)
        s, kinds = step(s, HEALTHY, T0 + 45)
        self.assertEqual(kinds, [], "RESOLVED is sent once")

    def test_breach_between_healthy_checks_restarts_the_count(self):
        s, _ = step(State(), stale(), T0)
        s, _ = step(s, HEALTHY, T0 + 15)
        s, kinds = step(s, stale(), T0 + 30)
        self.assertEqual(kinds, [])
        s, kinds = step(s, HEALTHY, T0 + 45)
        self.assertEqual(kinds, [])
        self.assertTrue(s.firing)

    def test_restart_from_saved_firing_state_does_not_refire(self):
        s, _ = step(State(), stale(), T0)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "alerts" / "freshness_state.json"
            write_state(path, s)
            restored = read_state(path)                 # the process restarted
        self.assertEqual(restored, s)
        s2, kinds = step(restored, stale(age=120), T0 + 60)
        self.assertEqual(kinds, [])
        self.assertTrue(s2.firing)

    def test_db_failure_fires_only_on_second_consecutive_failure(self):
        s, kinds = step(State(), FAILED, T0)
        self.assertEqual(kinds, [])
        self.assertFalse(s.firing)
        self.assertEqual(s.consecutive_failed, 1)
        s, kinds = step(s, FAILED, T0 + 15)
        self.assertEqual(kinds, [FIRE])
        self.assertTrue(s.firing)
        self.assertEqual(s.reason, DB_REASON)

    def test_single_db_failures_between_successes_never_fire(self):
        s = State()
        for i in range(10):
            s, kinds = step(s, FAILED if i % 2 == 0 else HEALTHY, T0 + 15 * i)
            self.assertEqual(kinds, [])
        self.assertFalse(s.firing)

    def test_failed_check_is_not_healthy(self):
        s, _ = step(State(), stale(), T0)
        s, _ = step(s, HEALTHY, T0 + 15)
        s, kinds = step(s, FAILED, T0 + 30)
        self.assertEqual(kinds, [])
        self.assertEqual(s.consecutive_healthy, 0)
        s, kinds = step(s, HEALTHY, T0 + 45)
        self.assertEqual(kinds, [])
        self.assertTrue(s.firing)

    def test_smtp_failure_leaves_email_unsent_and_retries(self):
        s, kinds = step(State(), stale(), T0, sent_ok=False)
        self.assertEqual(kinds, [FIRE])
        self.assertTrue(s.firing)
        self.assertIsNone(s.fire_sent_at)
        s, kinds = step(s, stale(), T0 + 15, sent_ok=False)
        self.assertEqual(kinds, [FIRE], "retried at the next check")
        s, kinds = step(s, stale(), T0 + 30)
        self.assertEqual(kinds, [FIRE])
        self.assertEqual(s.fire_sent_at, T0 + 30)
        self.assertEqual(s.since, T0, "the breach still started at the first check")
        s, kinds = step(s, stale(), T0 + 45)
        self.assertEqual(kinds, [])

    def test_resolved_smtp_failure_retries(self):
        s, _ = step(State(), stale(), T0)
        s, _ = step(s, HEALTHY, T0 + 15)
        s, kinds = step(s, HEALTHY, T0 + 30, sent_ok=False)
        self.assertEqual(kinds, [RESOLVED])
        self.assertIsNotNone(s.resolve_owed)
        s, kinds = step(s, HEALTHY, T0 + 45)
        self.assertEqual(kinds, [RESOLVED])
        self.assertIsNone(s.resolve_owed)

    def test_no_resolved_if_fire_was_never_sent(self):
        s, _ = step(State(), stale(), T0, sent_ok=False)
        s, _ = step(s, HEALTHY, T0 + 15)
        s, kinds = step(s, HEALTHY, T0 + 30)
        self.assertEqual(kinds, [])
        self.assertFalse(s.firing)

    def test_decide_is_pure(self):
        s0 = State()
        decide(s0, stale(), T0, S)
        self.assertEqual(s0, State())


class RunCheckTest(unittest.TestCase):
    """run_check with a fake sender: an SMTP error is logged as an ERROR and
    the email stays unsent."""

    def setUp(self):
        logging.getLogger("kloudkart.alert").disabled = True

    def tearDown(self):
        logging.getLogger("kloudkart.alert").disabled = False

    def test_smtp_error_keeps_fire_unsent(self):
        sent = []

        def broken(email, settings):
            raise ConnectionRefusedError("no SMTP server")

        s = run_check(State(), S, T0, stale(), send=broken)
        self.assertTrue(s.firing)
        self.assertIsNone(s.fire_sent_at)
        s = run_check(s, S, T0 + 15, stale(), send=lambda e, _: sent.append(e))
        self.assertEqual([e.kind for e in sent], [FIRE])
        self.assertIsNotNone(s.fire_sent_at)


class WaitingFilesTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.landing = Path(self.tmp.name)
        (self.landing / "ready").mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, rel, mtime):
        p = self.landing / rel
        p.write_text("event_id\n")
        os.utime(p, (mtime, mtime))
        return p

    def scan(self, processed=(), now=T0):
        lf, rf = list_landing(self.landing)
        return observe_files(lf, rf, set(processed), now)

    def test_empty_is_healthy(self):
        obs = self.scan()
        self.assertEqual((obs.ok, obs.waiting, obs.oldest_name), (True, 0, None))
        self.assertFalse(is_breached(obs, 30))

    def test_dot_files_partial_and_folders_skipped(self):
        self.put(".events_000009.csv.partial", T0 - 500)
        self.put(".hidden.csv", T0 - 500)
        self.put("events_000010.partial", T0 - 500)
        (self.landing / "sub.csv").mkdir()
        self.put("events_000011.csv", T0 - 5)
        obs = self.scan()
        self.assertEqual(obs.waiting, 1)
        self.assertEqual(obs.oldest_name, "events_000011.csv")
        self.assertAlmostEqual(obs.oldest_age_s, 5)

    def test_file_in_landing_and_ready_counted_once(self):
        p = self.put("events_000001.csv", T0 - 40)
        os.link(p, self.landing / "ready" / "events_000001.csv")
        obs = self.scan()
        self.assertEqual(obs.waiting, 1)
        self.assertEqual(obs.oldest_name, "events_000001.csv")
        self.assertAlmostEqual(obs.oldest_age_s, 40)
        self.assertTrue(is_breached(obs, 30))

    def test_committed_names_excluded(self):
        p = self.put("events_000001.csv", T0 - 400)
        os.link(p, self.landing / "ready" / "events_000001.csv")
        self.put("events_000002.csv", T0 - 3)
        obs = self.scan(processed={"events_000001.csv"})
        self.assertEqual(obs.waiting, 1)
        self.assertEqual(obs.oldest_name, "events_000002.csv")
        self.assertFalse(is_breached(obs, 30))

    def test_all_committed_is_healthy(self):
        self.put("events_000001.csv", T0 - 400)
        obs = self.scan(processed={"events_000001.csv"})
        self.assertEqual((obs.waiting, obs.oldest_age_s), (0, None))

    def test_oldest_wins(self):
        self.put("events_000002.csv", T0 - 10)
        self.put("ready/events_000001.csv", T0 - 50)
        obs = self.scan()
        self.assertEqual((obs.waiting, obs.oldest_name), (2, "events_000001.csv"))
        self.assertAlmostEqual(obs.oldest_landed_at, T0 - 50)


class StateFileTest(unittest.TestCase):

    def test_atomic_write_leaves_no_temp_file_and_valid_json(self):
        s = State(firing=True, since=T0, reason="stale", fire_sent_at=T0, last_email_at=T0,
                  consecutive_healthy=1)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "alerts" / "freshness_state.json"
            write_state(path, s)
            write_state(path, s)                       # over an existing file too
            self.assertEqual(os.listdir(path.parent), ["freshness_state.json"])
            raw = path.read_bytes()
            data = json.loads(raw)
            self.assertTrue(data["firing"])
            self.assertEqual(data["since"], "2026-12-20T20:53:20+00:00")
            raw.decode("ascii")                        # plain ASCII
            self.assertEqual(read_state(path), s)

    def test_resolve_owed_round_trip(self):
        s = State(resolve_owed={"since": T0, "resolved_at": T0 + 90})
        self.assertEqual(state_from_json(state_to_json(s)), s)

    def test_missing_file_is_fresh_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(read_state(Path(tmp) / "nope.json"), State())

    def test_unreadable_file_is_fresh_state(self):
        logging.getLogger("kloudkart.alert").disabled = True
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "s.json"
                path.write_text("{half")
                self.assertEqual(read_state(path), State())
        finally:
            logging.getLogger("kloudkart.alert").disabled = False


class EmailTest(unittest.TestCase):

    def emails(self):
        s, (fire,) = decide(State(), stale(age=47, name="events_000123.csv", waiting=4), T0, S)
        s = mark_sent(s, fire, T0)
        _, (reminder,) = decide(s, stale(age=1847), T0 + 1800, S)
        s, _ = decide(s, HEALTHY, T0 + 1815, S)
        _, (resolved,) = decide(s, HEALTHY, T0 + 1830, S)
        return fire, reminder, resolved

    def test_subjects(self):
        fire, reminder, resolved = self.emails()
        self.assertEqual(fire.subject,
                         "[FIRING] Kloud Kart scoreboard is stale: oldest file waiting 47 s")
        self.assertEqual(reminder.subject,
                         "[STILL FIRING] Kloud Kart scoreboard is stale: oldest file waiting "
                         "1847 s")
        self.assertEqual(resolved.subject, "[RESOLVED] Kloud Kart scoreboard is fresh again")

    def test_fire_body_has_required_parts(self):
        fire, _, _ = self.emails()
        b = fire.body
        self.assertIn("not queryable", b)                       # what is wrong
        self.assertIn("Since (UTC):          2026-12-20T20:53:20+00:00", b)
        self.assertIn("events_000123.csv", b)                   # oldest file
        self.assertIn("waiting 47 s", b)                        # its age
        self.assertIn("Files waiting:        4", b)             # how many
        self.assertIn("on-call data engineer", b)               # who acts
        self.assertIn(STATUS_CMD, b)                            # first step
        self.assertIn("runbook.md", b)
        self.assertIn("Drill 1", b)

    def test_resolved_says_how_long(self):
        _, _, resolved = self.emails()
        self.assertIn("Lasted:               1830 s (30.5 min)", resolved.body)

    def test_db_breach_email(self):
        s, _ = decide(State(), FAILED, T0, S)
        _, (fire,) = decide(s, FAILED, T0 + 15, S)
        self.assertEqual(fire.subject,
                         "[FIRING] Kloud Kart scoreboard is stale: cannot reach the database")
        self.assertIn("connection refused", fire.body)
        self.assertIn(STATUS_CMD, fire.body)

    def test_all_ascii(self):
        for e in self.emails():
            e.subject.encode("ascii")
            e.body.encode("ascii")


if __name__ == "__main__":
    unittest.main()
