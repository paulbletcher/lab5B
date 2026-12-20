"""Unit tests for jobs/tools/cart_alert.py: the threshold rule (evaluate),
the alerting state machine (decide: fire once, reminders, resolve after 2
checks, no flapping, restart), the windows, the state file and the email
text. No database, no SMTP server, no Spark.

Plain unittest. Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_cart_alert.py -v
"""

import datetime as dt
import logging
import os
import sys
import tempfile
import unittest
from pathlib import Path

JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(JOBS / "tools"))

from cart_alert import (  # noqa: E402
    BREACH, CHECK_FAILED, FIRE, NO_BASELINE, NO_DATA, OK, RECOVERING, REMINDER, RESOLVED,
    WARMING_UP, Observation, Settings, State, Totals, decide, evaluate, mark_sent,
    parse_settings, read_state, run_check, state_from_json, state_to_json, windows,
    write_state,
)

S = Settings()
T0 = 1_797_800_000.0
UTC = dt.timezone.utc

# A normal minute: GHS 10,000 into carts from 20 add-to-cart events, GHS
# 3,000 of purchases: ratio 0.30.
CART, REV, ADDS = 10_000.0, 3_000.0, 20


def tot(minutes, cart=CART, rev=REV, adds=ADDS):
    """Totals over `minutes` minutes at the given per-minute values."""
    return Totals(cart_value=cart * minutes, revenue=rev * minutes,
                  cart_adds=adds * minutes, minutes=minutes)


BASE = tot(60)                    # an hour of normal baseline


def obs(w, b=BASE):
    return Observation(ok=True, w=w, b=b)


NORMAL = obs(tot(15))
BROKEN = obs(tot(15, rev=0.0))    # carts steady, revenue gone


def step(state, o, now, sent_ok=True):
    """decide, then mark every email sent (as SMTP accepting it) unless
    sent_ok is False. Returns (state, [kinds], evaluation)."""
    new, emails, ev = decide(state, o, now, S)
    if sent_ok:
        for e in emails:
            new = mark_sent(new, e, now)
    return new, [e.kind for e in emails], ev


class EvaluateTest(unittest.TestCase):

    def test_normal_minutes_are_ok(self):
        ev = evaluate(tot(15), BASE, S)
        self.assertEqual(ev.status, OK)
        self.assertFalse(ev.breach)
        self.assertTrue(ev.recovered)
        self.assertAlmostEqual(ev.ratio_w, 0.3)
        self.assertAlmostEqual(ev.ratio_b, 0.3)
        self.assertAlmostEqual(ev.b_cart_per_window, 150_000.0)

    def test_flash_sale_both_doubled_is_ok(self):
        ev = evaluate(tot(15, cart=2 * CART, rev=2 * REV, adds=2 * ADDS), BASE, S)
        self.assertEqual(ev.status, OK)
        self.assertFalse(ev.breach)

    def test_checkout_broken_breaches(self):
        ev = evaluate(tot(15, rev=0.0), BASE, S)
        self.assertEqual(ev.status, BREACH)
        self.assertTrue(ev.breach)
        self.assertAlmostEqual(ev.missing_ghs, 0.3 * 150_000)

    def test_ratio_just_under_and_at_half(self):
        under = evaluate(tot(15, rev=REV * 0.49), BASE, S)
        at = evaluate(tot(15, rev=REV * 0.5), BASE, S)
        self.assertTrue(under.breach)
        self.assertFalse(at.breach)           # < 0.5, not <=
        self.assertEqual(at.status, RECOVERING)   # between 0.5 and 0.75

    def test_warming_up_under_30_baseline_minutes(self):
        self.assertEqual(evaluate(tot(15, rev=0.0), tot(29), S).status, WARMING_UP)
        self.assertEqual(evaluate(tot(15, rev=0.0), tot(30), S).status, BREACH)

    def test_no_data_in_window(self):
        self.assertEqual(evaluate(Totals(), BASE, S).status, NO_DATA)

    def test_noise_floor_on_cart_adds(self):
        # 29 add-to-cart events in W: under the floor. Same money, 30: fires.
        w29 = Totals(cart_value=CART * 15, revenue=0.0, cart_adds=29, minutes=15)
        w30 = Totals(cart_value=CART * 15, revenue=0.0, cart_adds=30, minutes=15)
        self.assertFalse(evaluate(w29, BASE, S).breach)
        self.assertTrue(evaluate(w30, BASE, S).breach)

    def test_carts_must_still_be_filling(self):
        # Cart value in W under 0.8 x the baseline's 15-minute average: traffic
        # fell, not checkout. No breach even with revenue 0.
        low = evaluate(tot(15, cart=CART * 0.79, rev=0.0), BASE, S)
        enough = evaluate(tot(15, cart=CART * 0.8, rev=0.0), BASE, S)
        self.assertFalse(low.breach)
        self.assertTrue(enough.breach)

    def test_baseline_cart_value_zero_is_no_baseline(self):
        ev = evaluate(tot(15), Totals(cart_value=0.0, revenue=0.0, cart_adds=0, minutes=60), S)
        self.assertEqual(ev.status, NO_BASELINE)
        self.assertIsNone(ev.ratio_b)

    def test_window_cart_value_zero_no_division_error(self):
        ev = evaluate(Totals(cart_value=0.0, revenue=50.0, cart_adds=0, minutes=15), BASE, S)
        self.assertIsNone(ev.ratio_w)
        self.assertFalse(ev.breach)
        self.assertFalse(ev.recovered)
        self.assertEqual(ev.status, RECOVERING)

    def test_baseline_without_purchases_never_fires(self):
        ev = evaluate(tot(15, rev=0.0), tot(60, rev=0.0), S)
        self.assertEqual(ev.ratio_b, 0.0)
        self.assertFalse(ev.breach)


class DecideTest(unittest.TestCase):

    def test_normal_sends_nothing(self):
        s, kinds, ev = step(State(), NORMAL, T0)
        self.assertEqual(kinds, [])
        self.assertFalse(s.firing)
        self.assertEqual(s.last_status, OK)

    def test_flash_sale_sends_nothing(self):
        s, kinds, _ = step(State(), obs(tot(15, cart=2 * CART, rev=2 * REV, adds=40)), T0)
        self.assertEqual(kinds, [])
        self.assertFalse(s.firing)

    def test_broken_fires_once(self):
        s, kinds, _ = step(State(), BROKEN, T0)
        self.assertEqual(kinds, [FIRE])
        self.assertTrue(s.firing)
        self.assertEqual(s.since, T0)
        for i in range(1, 20):                       # 19 more minutes, still broken
            s, kinds, _ = step(s, BROKEN, T0 + 60 * i)
            self.assertEqual(kinds, [])

    def test_resolve_only_after_two_recovered_checks(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, kinds, _ = step(s, NORMAL, T0 + 60)
        self.assertEqual(kinds, [])
        self.assertTrue(s.firing)
        self.assertEqual(s.consecutive_recovered, 1)
        s, kinds, _ = step(s, NORMAL, T0 + 120)
        self.assertEqual(kinds, [RESOLVED])
        self.assertFalse(s.firing)
        self.assertIsNone(s.resolve_owed)
        s, kinds, _ = step(s, NORMAL, T0 + 180)
        self.assertEqual(kinds, [])

    def test_one_recovered_check_then_broken_again_resets(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, _, _ = step(s, NORMAL, T0 + 60)
        s, kinds, _ = step(s, BROKEN, T0 + 120)
        self.assertEqual(kinds, [])                  # no second FIRE
        self.assertEqual(s.consecutive_recovered, 0)
        s, kinds, _ = step(s, NORMAL, T0 + 180)
        self.assertEqual(kinds, [])                  # 1 of 2 again

    def test_flapping_around_0_6_no_second_fire(self):
        s, _, _ = step(State(), BROKEN, T0)
        # ratio(W) between 0.5x and 0.75x, dipping just under 0.5x now and then
        for i, f in enumerate([0.6, 0.62, 0.45, 0.6, 0.58, 0.48, 0.65, 0.6], start=1):
            s, kinds, _ = step(s, obs(tot(15, rev=REV * f)), T0 + 60 * i)
            self.assertEqual(kinds, [], f"check {i} (factor {f}) sent {kinds}")
            self.assertTrue(s.firing)

    def test_ratio_at_0_6_from_quiet_never_fires(self):
        s = State()
        for i in range(10):
            s, kinds, _ = step(s, obs(tot(15, rev=REV * 0.6)), T0 + 60 * i)
            self.assertEqual(kinds, [])
        self.assertFalse(s.firing)

    def test_reminder_after_30_minutes_not_before(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, kinds, _ = step(s, BROKEN, T0 + 29 * 60)
        self.assertEqual(kinds, [])
        s, kinds, _ = step(s, BROKEN, T0 + 30 * 60)
        self.assertEqual(kinds, [REMINDER])
        s, kinds, _ = step(s, BROKEN, T0 + 59 * 60)
        self.assertEqual(kinds, [])
        s, kinds, _ = step(s, BROKEN, T0 + 60 * 60)
        self.assertEqual(kinds, [REMINDER])

    def test_no_reminder_on_a_recovered_check(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, kinds, _ = step(s, NORMAL, T0 + 31 * 60)
        self.assertEqual(kinds, [])

    def test_warming_up_sends_nothing_even_if_broken(self):
        s, kinds, ev = step(State(), obs(tot(15, rev=0.0), tot(20)), T0)
        self.assertEqual((ev.status, kinds, s.firing), (WARMING_UP, [], False))

    def test_no_data_sends_nothing_and_keeps_state(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, _, _ = step(s, NORMAL, T0 + 60)           # 1 recovered check
        s2, kinds, ev = step(s, obs(Totals()), T0 + 120)
        self.assertEqual((ev.status, kinds), (NO_DATA, []))
        self.assertTrue(s2.firing)
        self.assertEqual(s2.consecutive_recovered, 1)
        self.assertEqual(s2.last_status, NO_DATA)

    def test_failed_check_sends_nothing(self):
        s, kinds, ev = step(State(), Observation(ok=False, error="cannot query"), T0)
        self.assertEqual((ev.status, kinds, s.firing), (CHECK_FAILED, [], False))

    def test_window_cart_zero_while_firing_does_not_resolve(self):
        s, _, _ = step(State(), BROKEN, T0)
        zero = obs(Totals(cart_value=0.0, revenue=0.0, cart_adds=0, minutes=15))
        for i in range(1, 4):
            s, kinds, _ = step(s, zero, T0 + 60 * i)
            self.assertEqual(kinds, [])
        self.assertTrue(s.firing)

    def test_restart_does_not_refire(self):
        s, kinds, _ = step(State(), BROKEN, T0)
        self.assertEqual(kinds, [FIRE])
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "alerts" / "cart_alert_state.json"
            write_state(p, s)
            self.assertEqual(os.listdir(p.parent), ["cart_alert_state.json"])  # no temp left
            again = read_state(p)
        self.assertEqual(again, s)
        s2, kinds, _ = step(again, BROKEN, T0 + 60)
        self.assertEqual(kinds, [])
        self.assertTrue(s2.firing)

    def test_refused_fire_is_retried_and_resolved_only_if_sent(self):
        s, kinds, _ = step(State(), BROKEN, T0, sent_ok=False)
        self.assertEqual(kinds, [FIRE])
        self.assertIsNone(s.fire_sent_at)
        s, kinds, _ = step(s, BROKEN, T0 + 60, sent_ok=False)
        self.assertEqual(kinds, [FIRE])              # due again
        s, _, _ = step(s, NORMAL, T0 + 120)
        s, kinds, _ = step(s, NORMAL, T0 + 180)
        self.assertEqual(kinds, [])                  # nobody got FIRE: no RESOLVED
        self.assertFalse(s.firing)

    def test_new_episode_after_resolve_fires_again(self):
        s, _, _ = step(State(), BROKEN, T0)
        s, _, _ = step(s, NORMAL, T0 + 60)
        s, _, _ = step(s, NORMAL, T0 + 120)
        s, kinds, _ = step(s, BROKEN, T0 + 600)
        self.assertEqual(kinds, [FIRE])
        self.assertEqual(s.since, T0 + 600)


class RunCheckTest(unittest.TestCase):

    def setUp(self):
        logging.getLogger("kloudkart.cart_alert").disabled = True

    def tearDown(self):
        logging.getLogger("kloudkart.cart_alert").disabled = False

    def test_send_failure_is_not_marked_sent(self):
        def refuse(_email, _settings):
            raise OSError("connection refused")
        s, ev = run_check(State(), S, T0, BROKEN, send=refuse)
        self.assertTrue(s.firing)
        self.assertIsNone(s.fire_sent_at)

    def test_accepted_email_is_marked_sent(self):
        sent = []
        s, ev = run_check(State(), S, T0, BROKEN, send=lambda e, _s: sent.append(e),
                          clock=lambda: T0 + 1)
        self.assertEqual([e.kind for e in sent], [FIRE])
        self.assertEqual(s.fire_sent_at, T0 + 1)


class WindowsAndSettingsTest(unittest.TestCase):

    def test_windows(self):
        now = dt.datetime(2026, 12, 21, 12, 34, 56, tzinfo=UTC).timestamp()
        day, ws, we = windows(now, S)
        self.assertEqual(day, dt.datetime(2026, 12, 21, 0, 0, tzinfo=UTC))
        self.assertEqual(ws, dt.datetime(2026, 12, 21, 12, 18, tzinfo=UTC))
        self.assertEqual(we, dt.datetime(2026, 12, 21, 12, 33, tzinfo=UTC))

    def test_windows_just_after_midnight_baseline_is_previous_day_start(self):
        now = dt.datetime(2026, 12, 21, 0, 5, 0, tzinfo=UTC).timestamp()
        day, ws, we = windows(now, S)
        self.assertEqual(ws, dt.datetime(2026, 12, 20, 23, 49, tzinfo=UTC))
        self.assertEqual(day, dt.datetime(2026, 12, 20, 0, 0, tzinfo=UTC))

    def test_defaults(self):
        s = parse_settings([])
        self.assertEqual((s.interval_s, s.window_minutes, s.settle_minutes,
                          s.min_baseline_minutes), (60, 15, 1, 30))
        self.assertEqual((s.cart_floor, s.fire_ratio, s.resolve_ratio, s.min_cart_adds,
                          s.resolve_checks, s.reminder_minutes), (0.8, 0.5, 0.75, 30, 2, 30))
        self.assertEqual(s.state_file,
                         Path("/opt/kloudkart/checkpoints/alerts/cart_alert_state.json"))
        self.assertIsNone(s.now)

    def test_now_option(self):
        s = parse_settings(["--now", "1999-01-01T13:20:30Z"])
        self.assertEqual(s.now, dt.datetime(1999, 1, 1, 13, 20, 30, tzinfo=UTC).timestamp())

    def test_bad_ratios_rejected(self):
        with self.assertRaises(SystemExit):
            parse_settings(["--fire-ratio", "0.8", "--resolve-ratio", "0.7"])


class EmailTest(unittest.TestCase):

    def test_fire_email_content(self):
        o = Observation(ok=True, w=tot(15, rev=0.0), b=BASE,
                        w_start=dt.datetime(2026, 12, 21, 12, 18, tzinfo=UTC),
                        w_end=dt.datetime(2026, 12, 21, 12, 33, tzinfo=UTC),
                        day_start=dt.datetime(2026, 12, 21, tzinfo=UTC))
        _, emails, _ = decide(State(), o, T0, S)
        (e,) = emails
        self.assertEqual(e.kind, FIRE)
        self.assertIn("carts filling, purchases not", e.subject)
        self.assertIn("[FIRING]", e.subject)
        self.assertIn("Estimated revenue missing in W: GHS 45,000.00", e.body)
        self.assertIn("Cart value in W:         GHS 150,000.00", e.body)
        self.assertIn("Revenue / cart value, B: 30.0 %", e.body)
        self.assertIn("whoever runs checkout and", e.body)
        self.assertIn("confirm that checkout and payment work", e.body)
        self.assertIn("status.py", e.body)
        e.body.encode("ascii")                        # sent as us-ascii

    def test_subject_tag_and_resolved(self):
        st = Settings(subject_tag="[TEST 1999] ")
        s, emails, _ = decide(State(), BROKEN, T0, st)
        self.assertTrue(emails[0].subject.startswith("[TEST 1999] [FIRING]"))
        s = mark_sent(s, emails[0], T0)
        s, _, _ = decide(s, NORMAL, T0 + 60, st)
        s, emails, _ = decide(s, NORMAL, T0 + 120, st)
        self.assertEqual(emails[0].kind, RESOLVED)
        self.assertTrue(emails[0].subject.startswith("[TEST 1999] [RESOLVED]"))
        self.assertIn("Lasted:             120 s", emails[0].body)

    def test_state_json_round_trip(self):
        s = State(firing=True, since=T0, fire_sent_at=T0, last_email_at=T0,
                  resolve_owed=None, consecutive_recovered=1, last_status=RECOVERING)
        self.assertEqual(state_from_json(state_to_json(s)), s)
        state_to_json(s).encode("ascii")


if __name__ == "__main__":
    unittest.main()
