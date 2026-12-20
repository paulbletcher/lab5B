#!/usr/bin/env python3
r"""
cart_alert.py - email the on-call data engineer when shoppers keep filling
carts but purchases stop: the sign of a broken checkout or payment page.

Why: if checkout breaks during a promotion, add-to-cart events keep coming,
the scoreboard still looks busy, and the freshness alert stays quiet because
the pipeline itself is fine. Revenue stops and nobody notices.

What it reads: the scoreboard_by_minute view (sql/035_scoreboard_value.sql),
minutes in UTC, on-time events only (as the scoreboard holds them):
revenue_ghs (purchases), cart_value_ghs and cart_adds (add-to-cart).

The rule, every --interval (60 s):
  - Window W: the --window-minutes (15) complete minutes that end
    --settle-minutes (1) before the current minute. The skipped minute lets
    near-real-time arrivals settle.
  - Baseline B: the same UTC day's minutes before W (the day of W's first
    minute). Fewer than --min-baseline-minutes (30) minutes with data in B:
    status WARMING_UP, no email.
  - Value ratio = revenue_ghs / cart_value_ghs.
  - FIRE (one email) when all three hold:
      (a) cart value in W >= --cart-floor (0.8) x B's average cart value per
          15 minutes (shoppers are still adding to carts),
      (b) ratio(W) < --fire-ratio (0.5) x ratio(B),
      (c) at least --min-cart-adds (30) add-to-cart events in W (noise floor).
  - RESOLVE (one email) after --resolve-checks (2) checks in a row with
    ratio(W) >= --resolve-ratio (0.75) x ratio(B). The gap between 0.5 and
    0.75 stops it flapping.
  - While still firing: at most one reminder every --reminder-minutes (30).
  - No scoreboard rows in W (job down, feed stopped): status NO_DATA, no
    email; that is the freshness alert's job. No cart value in B: status
    NO_BASELINE, no email. A failed database query: CHECK_FAILED, no email.
  - An email counts as sent only once the SMTP server accepted it; if not,
    it is logged as an ERROR and is due again at the next check.
  - The state is kept in --state-file, written atomically (temporary file,
    then rename). A restart while firing does not send a second FIRE.

Run it in its own container:

    docker compose run -d --rm --name kloudkart_cart_alert spark \
        python3 /opt/kloudkart/jobs/tools/cart_alert.py

One check, printed, nothing sent, state not touched (exit 0 OK, 1 firing
condition met, 2 could not check, 3 WARMING_UP / NO_DATA / NO_BASELINE):

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/cart_alert.py --once

--now <ISO UTC time> evaluates as if it were that time (for tests).

Stop: docker stop kloudkart_cart_alert (SIGTERM; it finishes the current
check, writes its state, logs "stopped" and exits 0).

It reuses freshness_alert.py's SMTP sender and timeout, logging set-up,
atomic file write and time helpers. Credentials: psycopg reads the PG*
environment variables; nothing here.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import asdict, dataclass, replace
from pathlib import Path

# Make jobs/ and jobs/tools/ importable when the file is run directly.
_JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_JOBS))
sys.path.insert(0, str(_JOBS / "tools"))

from freshness_alert import (  # noqa: E402
    DB_CONNECT_TIMEOUT_S, DB_STATEMENT_TIMEOUT, FIRE, REMINDER, RESOLVED, SMTP_TIMEOUT_S,
    Email, from_iso, iso, send_email, setup_logging, write_text_atomic,
)

log = logging.getLogger("kloudkart.cart_alert")

EXIT_OK = 0
EXIT_FIRING = 1
EXIT_CANNOT_CHECK = 2
EXIT_NOT_JUDGED = 3

HEARTBEAT_EVERY_S = 300
STATUS_CMD = "docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py"

# Statuses of one check.
OK, BREACH, RECOVERING = "OK", "BREACH", "RECOVERING"
WARMING_UP, NO_DATA, NO_BASELINE, CHECK_FAILED = (
    "WARMING_UP", "NO_DATA", "NO_BASELINE", "CHECK_FAILED")
NOT_JUDGED = (WARMING_UP, NO_DATA, NO_BASELINE, CHECK_FAILED)


# ------------------------------------------------------------------ settings

@dataclass(frozen=True)
class Settings:
    interval_s: float = 60
    window_minutes: int = 15
    settle_minutes: int = 1
    min_baseline_minutes: int = 30
    cart_floor: float = 0.8
    fire_ratio: float = 0.5
    resolve_ratio: float = 0.75
    min_cart_adds: int = 30
    resolve_checks: int = 2
    reminder_minutes: float = 30
    smtp_host: str = "mailpit"
    smtp_port: int = 1025
    to_addr: str = "oncall-data@kloudkart.example"
    from_addr: str = "pipeline-alerts@kloudkart.example"
    subject_tag: str = ""
    state_file: Path = Path("/opt/kloudkart/checkpoints/alerts/cart_alert_state.json")
    log_file: Path = Path("/opt/kloudkart/checkpoints/logs/cart_alert.log")
    once: bool = False
    now: float | None = None


def parse_settings(argv: list[str] | None = None) -> Settings:
    d = Settings()
    ap = argparse.ArgumentParser(description="Cart alert: email on-call when carts keep "
                                             "filling but purchases stop.")
    ap.add_argument("--interval", type=float, default=d.interval_s,
                    help=f"seconds between checks (default {d.interval_s:g})")
    ap.add_argument("--window-minutes", type=int, default=d.window_minutes)
    ap.add_argument("--settle-minutes", type=int, default=d.settle_minutes)
    ap.add_argument("--min-baseline-minutes", type=int, default=d.min_baseline_minutes)
    ap.add_argument("--cart-floor", type=float, default=d.cart_floor)
    ap.add_argument("--fire-ratio", type=float, default=d.fire_ratio)
    ap.add_argument("--resolve-ratio", type=float, default=d.resolve_ratio)
    ap.add_argument("--min-cart-adds", type=int, default=d.min_cart_adds)
    ap.add_argument("--resolve-checks", type=int, default=d.resolve_checks)
    ap.add_argument("--reminder-minutes", type=float, default=d.reminder_minutes)
    ap.add_argument("--smtp-host", default=d.smtp_host)
    ap.add_argument("--smtp-port", type=int, default=d.smtp_port)
    ap.add_argument("--to", default=d.to_addr)
    ap.add_argument("--from", dest="from_addr", default=d.from_addr)
    ap.add_argument("--subject-tag", default=d.subject_tag,
                    help="text put in front of every subject, for tests (default none)")
    ap.add_argument("--state-file", type=Path, default=d.state_file)
    ap.add_argument("--log-file", type=Path, default=d.log_file)
    ap.add_argument("--once", action="store_true",
                    help="one check, print it, exit 0 OK / 1 firing condition met / "
                         "2 could not check / 3 not judged; sends nothing, state untouched")
    ap.add_argument("--now", default=None,
                    help="evaluate as if it were this UTC time (ISO 8601), for tests")
    a = ap.parse_args(argv)
    if a.interval <= 0 or a.reminder_minutes <= 0:
        ap.error("--interval and --reminder-minutes must be over 0")
    if a.window_minutes < 1 or a.settle_minutes < 0 or a.min_baseline_minutes < 1:
        ap.error("--window-minutes and --min-baseline-minutes must be at least 1, "
                 "--settle-minutes at least 0")
    if not 0 < a.fire_ratio < a.resolve_ratio:
        ap.error("need 0 < --fire-ratio < --resolve-ratio")
    if a.resolve_checks < 1 or a.min_cart_adds < 0 or a.cart_floor < 0:
        ap.error("--resolve-checks must be at least 1; --min-cart-adds and --cart-floor "
                 "at least 0")
    now = None
    if a.now is not None:
        t = dt.datetime.fromisoformat(a.now.replace("Z", "+00:00"))
        if t.tzinfo is None:
            t = t.replace(tzinfo=dt.timezone.utc)
        now = t.timestamp()
    return Settings(interval_s=a.interval, window_minutes=a.window_minutes,
                    settle_minutes=a.settle_minutes,
                    min_baseline_minutes=a.min_baseline_minutes, cart_floor=a.cart_floor,
                    fire_ratio=a.fire_ratio, resolve_ratio=a.resolve_ratio,
                    min_cart_adds=a.min_cart_adds, resolve_checks=a.resolve_checks,
                    reminder_minutes=a.reminder_minutes, smtp_host=a.smtp_host,
                    smtp_port=a.smtp_port, to_addr=a.to, from_addr=a.from_addr,
                    subject_tag=a.subject_tag, state_file=a.state_file,
                    log_file=a.log_file, once=a.once, now=now)


# ----------------------------------------------------------------- windows

def windows(now: float, settings: Settings) -> tuple[dt.datetime, dt.datetime, dt.datetime]:
    """(baseline start, W start, W end), UTC; W is [start, end). W ends
    settle_minutes before the current minute; B runs from midnight UTC of
    W's first minute up to W's start."""
    minute = dt.datetime.fromtimestamp(now, dt.timezone.utc).replace(second=0, microsecond=0)
    w_end = minute - dt.timedelta(minutes=settings.settle_minutes)
    w_start = w_end - dt.timedelta(minutes=settings.window_minutes)
    day_start = w_start.replace(hour=0, minute=0)
    return day_start, w_start, w_end


# ------------------------------------------------------------- observation

@dataclass(frozen=True)
class Totals:
    """Sums over a range of scoreboard minutes. minutes = minutes that have
    at least one scoreboard cell."""
    cart_value: float = 0.0
    revenue: float = 0.0
    cart_adds: int = 0
    minutes: int = 0


@dataclass(frozen=True)
class Observation:
    """One check's numbers. ok=False: the query failed (error says why)."""
    ok: bool
    w: Totals = Totals()
    b: Totals = Totals()
    w_start: dt.datetime | None = None
    w_end: dt.datetime | None = None
    day_start: dt.datetime | None = None
    error: str | None = None


# B and W in one read-only query over the view. Minutes are window_start
# values; a minute counts when it has any scoreboard cell.
QUERY = """
SELECT
  COALESCE(SUM(cart_value_ghs) FILTER (WHERE window_start >= %(w_start)s), 0) AS w_cart,
  COALESCE(SUM(revenue_ghs)    FILTER (WHERE window_start >= %(w_start)s), 0) AS w_rev,
  COALESCE(SUM(cart_adds)      FILTER (WHERE window_start >= %(w_start)s), 0) AS w_adds,
  COUNT(DISTINCT window_start) FILTER (WHERE window_start >= %(w_start)s)     AS w_minutes,
  COALESCE(SUM(cart_value_ghs) FILTER (WHERE window_start <  %(w_start)s), 0) AS b_cart,
  COALESCE(SUM(revenue_ghs)    FILTER (WHERE window_start <  %(w_start)s), 0) AS b_rev,
  COALESCE(SUM(cart_adds)      FILTER (WHERE window_start <  %(w_start)s), 0) AS b_adds,
  COUNT(DISTINCT window_start) FILTER (WHERE window_start <  %(w_start)s)     AS b_minutes
FROM scoreboard_by_minute
WHERE window_start >= %(day_start)s AND window_start < %(w_end)s
"""


def fetch(cur, now: float, settings: Settings) -> Observation:
    """Run QUERY on an open cursor (the caller owns the transaction)."""
    day_start, w_start, w_end = windows(now, settings)
    cur.execute(QUERY, {"day_start": day_start, "w_start": w_start, "w_end": w_end})
    r = cur.fetchone()
    return Observation(ok=True,
                       w=Totals(float(r[0]), float(r[1]), int(r[2]), int(r[3])),
                       b=Totals(float(r[4]), float(r[5]), int(r[6]), int(r[7])),
                       w_start=w_start, w_end=w_end, day_start=day_start)


def observe(now: float, settings: Settings) -> Observation:
    """One check against the database, read-only, with timeouts."""
    try:
        import psycopg

        with psycopg.connect(connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:   # PG* env vars
            conn.read_only = True
            with conn.cursor() as cur:
                cur.execute(f"SET statement_timeout = '{DB_STATEMENT_TIMEOUT}'")
                obs = fetch(cur, now, settings)
            conn.rollback()
        return obs
    except Exception as exc:                  # psycopg.Error, OSError, timeouts
        msg = " ".join(str(exc).split()) or type(exc).__name__
        return Observation(ok=False, error=f"cannot query the scoreboard: {msg}")


# -------------------------------------------------------------- evaluation

@dataclass(frozen=True)
class Evaluation:
    """The rule applied to one observation: pure numbers, no state."""
    status: str
    ratio_w: float | None = None
    ratio_b: float | None = None
    b_cart_per_window: float | None = None   # B's average cart value per W-length
    missing_ghs: float | None = None         # ratio(B) x cart(W) - revenue(W), not below 0
    breach: bool = False                     # (a), (b) and (c) all hold
    recovered: bool = False                  # ratio(W) >= resolve_ratio x ratio(B)


def ratio(revenue: float, cart_value: float) -> float | None:
    return None if cart_value <= 0 else revenue / cart_value


def evaluate(w: Totals, b: Totals, settings: Settings) -> Evaluation:
    """The whole threshold rule, over numbers only."""
    if b.minutes < settings.min_baseline_minutes:
        return Evaluation(WARMING_UP)
    if w.minutes == 0:
        return Evaluation(NO_DATA)
    ratio_b = ratio(b.revenue, b.cart_value)
    if ratio_b is None:
        return Evaluation(NO_BASELINE)
    ratio_w = ratio(w.revenue, w.cart_value)
    per_window = b.cart_value / b.minutes * settings.window_minutes
    still_adding = w.cart_value >= settings.cart_floor * per_window
    enough_adds = w.cart_adds >= settings.min_cart_adds
    # Cart value 0 in W: no ratio, so neither breached (nobody is adding)
    # nor recovered (nothing shows purchases are back).
    low_ratio = ratio_w is not None and ratio_w < settings.fire_ratio * ratio_b
    recovered = ratio_w is not None and ratio_w >= settings.resolve_ratio * ratio_b
    breach = still_adding and enough_adds and low_ratio
    missing = max(0.0, ratio_b * w.cart_value - w.revenue)
    status = BREACH if breach else (OK if recovered else RECOVERING)
    return Evaluation(status, ratio_w=ratio_w, ratio_b=ratio_b,
                      b_cart_per_window=per_window, missing_ghs=missing,
                      breach=breach, recovered=recovered)


# ------------------------------------------------------------------- state

@dataclass(frozen=True)
class State:
    firing: bool = False
    since: float | None = None            # check that fired
    fire_sent_at: float | None = None     # None: FIRE not sent (yet) for this episode
    last_email_at: float | None = None    # last FIRE or reminder accepted by SMTP
    resolve_owed: dict | None = None      # {"since": t, "resolved_at": t}
    consecutive_recovered: int = 0
    last_status: str | None = None


TIME_FIELDS = ("since", "fire_sent_at", "last_email_at")


def state_to_json(s: State) -> str:
    d = asdict(s)
    for k in TIME_FIELDS:
        d[k] = iso(d[k])
    if d["resolve_owed"] is not None:
        d["resolve_owed"] = {k: iso(v) for k, v in d["resolve_owed"].items()}
    return json.dumps(d, indent=2, sort_keys=True) + "\n"


def state_from_json(text: str) -> State:
    d = json.loads(text)
    for k in TIME_FIELDS:
        d[k] = from_iso(d.get(k))
    if d.get("resolve_owed") is not None:
        d["resolve_owed"] = {k: from_iso(v) for k, v in d["resolve_owed"].items()}
    known = State.__dataclass_fields__
    return State(**{k: v for k, v in d.items() if k in known})


def write_state(path: Path, s: State) -> None:
    write_text_atomic(path, state_to_json(s))


def read_state(path: Path) -> State:
    """The saved state, or a fresh one if there is no file or it can't be read."""
    try:
        return state_from_json(path.read_text(encoding="ascii"))
    except FileNotFoundError:
        return State()
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        log.warning("state file %s is unreadable (%s); starting from a fresh state", path, exc)
        return State()


# ------------------------------------------------------------------ emails

def ghs(x: float | None) -> str:
    return "n/a" if x is None else f"GHS {x:,.2f}"


def pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x * 100:.1f} %"


def hm(t: dt.datetime | None) -> str:
    return "?" if t is None else t.strftime("%Y-%m-%dT%H:%MZ")


def numbers_block(obs: Observation, ev: Evaluation, settings: Settings) -> list[str]:
    return [
        f"Window W (UTC):          {hm(obs.w_start)} to {hm(obs.w_end)} "
        f"({obs.w.minutes} minute(s) with data)",
        f"Cart value in W:         {ghs(obs.w.cart_value)} ({obs.w.cart_adds} add-to-cart events)",
        f"Revenue in W:            {ghs(obs.w.revenue)}",
        f"Revenue / cart value, W: {pct(ev.ratio_w)}",
        f"Revenue / cart value, B: {pct(ev.ratio_b)} (baseline: {hm(obs.day_start)} to "
        f"{hm(obs.w_start)}, {obs.b.minutes} minute(s))",
        f"B's average cart value per {settings.window_minutes} min: "
        f"{ghs(ev.b_cart_per_window)}",
    ]


def problem_email(kind: str, state: State, obs: Observation, ev: Evaluation, now: float,
                  settings: Settings) -> Email:
    tag = "[FIRING]" if kind == FIRE else "[STILL FIRING]"
    lines = [
        "Carts are filling but purchases are not: shoppers keep adding to carts, and the",
        "money coming in from purchases has fallen well below its usual share of the",
        f"cart value. A broken checkout or payment page looks like this. The pipeline may",
        f"be fine: this alert reads the scoreboard, which is being updated.",
        "",
        f"Since (UTC):             {iso(state.since)} (the check that fired)",
        f"Checked at (UTC):        {iso(now)}",
        *numbers_block(obs, ev, settings),
        "",
        f"Estimated revenue missing in W: {ghs(ev.missing_ghs)}",
        f"    = ratio(B) x cart value(W) - revenue(W) "
        f"= {pct(ev.ratio_b)} x {ghs(obs.w.cart_value)} - {ghs(obs.w.revenue)}",
        "",
        "Who acts: the on-call data engineer, who calls whoever runs checkout and",
        "payments.",
        "First step: confirm that checkout and payment work (place a test order, or ask",
        "the checkout/payments owner). Then run",
        f"    {STATUS_CMD}",
        "to rule out the pipeline, and follow runbook.md, \"Cart alert\".",
        "",
        f"Rule: cart value in W at least {settings.cart_floor:g} x B's average, ratio(W) under "
        f"{settings.fire_ratio:g} x ratio(B), at least {settings.min_cart_adds} add-to-cart "
        f"events in W.",
        f"While this lasts you get a reminder at most every {settings.reminder_minutes:g} "
        f"minutes, and a RESOLVED email after {settings.resolve_checks} checks in a row with "
        f"ratio(W) at least {settings.resolve_ratio:g} x ratio(B).",
    ]
    subject = (f"{settings.subject_tag}{tag} Kloud Kart: carts filling, purchases not "
               f"(revenue {pct(ev.ratio_w)} of cart value vs {pct(ev.ratio_b)} usual)")
    return Email(kind, subject, "\n".join(lines) + "\n")


def resolved_email(owed: dict, obs: Observation, ev: Evaluation,
                   settings: Settings) -> Email:
    since, resolved_at = owed["since"], owed["resolved_at"]
    lasted = resolved_at - since
    lines = [
        f"Purchases are back in line with carts: ratio(W) has been at least "
        f"{settings.resolve_ratio:g} x ratio(B) for {settings.resolve_checks} checks in a row.",
        "",
        f"Alert fired (UTC):  {iso(since)}",
        f"Resolved at (UTC):  {iso(resolved_at)}",
        f"Lasted:             {lasted:.0f} s ({lasted / 60:.1f} min)",
        *numbers_block(obs, ev, settings),
        "",
        "Who acts: the on-call data engineer, to close the incident with the",
        "checkout/payments owner: note when checkout broke and when it was fixed.",
    ]
    subject = f"{settings.subject_tag}[RESOLVED] Kloud Kart: purchases back in line with carts"
    return Email(RESOLVED, subject, "\n".join(lines) + "\n")


# ---------------------------------------------------------------- decision

def decide(state: State, obs: Observation, now: float,
           settings: Settings) -> tuple[State, list[Email], Evaluation]:
    """The alerting rule, pure: no database, files or SMTP. Returns the new
    state, the emails to send now and the evaluation. Emails are marked sent
    by the caller (mark_sent) only once SMTP accepted them."""
    ev = evaluate(obs.w, obs.b, settings) if obs.ok else Evaluation(CHECK_FAILED)
    s = replace(state, last_status=ev.status)
    emails: list[Email] = []
    if ev.status in NOT_JUDGED:
        # Nothing to judge: keep firing/not firing and the counters as they are,
        # and send nothing (a RESOLVED still owed waits for a judged check).
        return s, emails, ev

    if not s.firing:
        if ev.breach:
            s = replace(s, firing=True, since=now, fire_sent_at=None, resolve_owed=None,
                        consecutive_recovered=0)
    else:
        if ev.recovered:
            s = replace(s, consecutive_recovered=s.consecutive_recovered + 1)
            if s.consecutive_recovered >= settings.resolve_checks:
                owed = ({"since": s.since, "resolved_at": now}
                        if s.fire_sent_at is not None else None)
                s = replace(s, firing=False, resolve_owed=owed, consecutive_recovered=0)
        else:
            s = replace(s, consecutive_recovered=0)

    if s.firing:
        if s.fire_sent_at is None and not ev.recovered:
            emails.append(problem_email(FIRE, s, obs, ev, now, settings))
        elif (not ev.recovered and
              now - (s.last_email_at or s.fire_sent_at) >= settings.reminder_minutes * 60):
            emails.append(problem_email(REMINDER, s, obs, ev, now, settings))
    elif s.resolve_owed is not None:
        emails.append(resolved_email(s.resolve_owed, obs, ev, settings))
    return s, emails, ev


def mark_sent(state: State, email: Email, now: float) -> State:
    if email.kind == FIRE:
        return replace(state, fire_sent_at=now, last_email_at=now)
    if email.kind == REMINDER:
        return replace(state, last_email_at=now)
    return replace(state, resolve_owed=None)


# -------------------------------------------------------------------- loop

def check_line(obs: Observation, ev: Evaluation, settings: Settings = Settings()) -> str:
    if not obs.ok:
        return f"{ev.status}: {obs.error}"
    base = (f"W {hm(obs.w_start)} to {hm(obs.w_end)}: {obs.w.minutes} min, cart "
            f"{ghs(obs.w.cart_value)} ({obs.w.cart_adds} adds), revenue {ghs(obs.w.revenue)}; "
            f"B {obs.b.minutes} min")
    if ev.status == WARMING_UP:
        return (f"{ev.status}: {base} (fewer than {settings.min_baseline_minutes} baseline "
                f"minutes with data)")
    if ev.status in (NO_DATA, NO_BASELINE):
        return f"{ev.status}: {base}"
    return (f"{ev.status}: {base}; ratio W {pct(ev.ratio_w)} vs B {pct(ev.ratio_b)}; "
            f"B cart per window {ghs(ev.b_cart_per_window)}")


def run_check(state: State, settings: Settings, now: float, obs: Observation,
              send=send_email, clock=time.time) -> tuple[State, Evaluation]:
    """Decide, log status changes, send the emails, mark those SMTP accepted."""
    new, emails, ev = decide(state, obs, now, settings)
    if ev.status != state.last_status:
        log.info("status change: %s -> %s; %s", state.last_status, ev.status,
                 check_line(obs, ev, settings))
    if new.firing and not state.firing:
        log.warning("state change: not firing -> FIRING; %s", check_line(obs, ev, settings))
    elif state.firing and not new.firing:
        log.info("state change: firing -> RESOLVED after %d recovered checks; fired at %s",
                 settings.resolve_checks, iso(state.since))
    for email in emails:
        try:
            send(email, settings)
        except Exception as exc:              # smtplib.SMTPException, OSError, timeouts
            log.error("email %s NOT sent (will retry at the next check): %s: %s",
                      email.kind, type(exc).__name__, exc)
            continue
        new = mark_sent(new, email, clock())
        log.info("email %s sent to %s: %s", email.kind, settings.to_addr, email.subject)
    return new, ev


def run_once(settings: Settings) -> int:
    started = time.monotonic()
    now = settings.now if settings.now is not None else time.time()
    obs = observe(now, settings)
    ev = evaluate(obs.w, obs.b, settings) if obs.ok else Evaluation(CHECK_FAILED)
    print(check_line(obs, ev, settings))
    print(f"check took {time.monotonic() - started:.3f} s (connect + query)")
    if ev.status == CHECK_FAILED:
        return EXIT_CANNOT_CHECK
    if ev.status in NOT_JUDGED:
        return EXIT_NOT_JUDGED
    return EXIT_FIRING if ev.breach else EXIT_OK


def run(settings: Settings) -> int:
    setup_logging(settings.log_file, log)
    stop = threading.Event()
    received: list[str] = []

    def on_signal(signum, _frame):           # only set the flag: no logging in a handler
        received.append(signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    log.info("starting cart alert: pid %d, interval %g s, window %d min ending %d min before "
             "the current minute, baseline at least %d min, fire when cart value >= %g x "
             "baseline and ratio < %g x baseline ratio and >= %d cart adds, resolve after %d "
             "checks with ratio >= %g x baseline ratio, reminder every %g min, smtp %s:%d "
             "(timeout %d s), to %s, from %s, state %s, log %s, db connect timeout %d s, "
             "statement timeout %s",
             os.getpid(), settings.interval_s, settings.window_minutes, settings.settle_minutes,
             settings.min_baseline_minutes, settings.cart_floor, settings.fire_ratio,
             settings.min_cart_adds, settings.resolve_checks, settings.resolve_ratio,
             settings.reminder_minutes, settings.smtp_host, settings.smtp_port, SMTP_TIMEOUT_S,
             settings.to_addr, settings.from_addr, settings.state_file, settings.log_file,
             DB_CONNECT_TIMEOUT_S, DB_STATEMENT_TIMEOUT)
    state = read_state(settings.state_file)
    log.info("state loaded: firing %s, since %s, FIRE sent at %s, last email at %s, "
             "RESOLVED owed %s, recovered in a row %d, last status %s",
             state.firing, iso(state.since), iso(state.fire_sent_at), iso(state.last_email_at),
             state.resolve_owed is not None, state.consecutive_recovered, state.last_status)

    last_heartbeat = None
    while not stop.is_set():
        started = time.monotonic()
        now = time.time()
        obs = observe(now, settings)
        state, ev = run_check(state, settings, now, obs)
        try:
            write_state(settings.state_file, state)
        except OSError as exc:
            log.error("could not write the state file %s: %s", settings.state_file, exc)
        if last_heartbeat is None or started - last_heartbeat >= HEARTBEAT_EVERY_S:
            log.info("alive, %s, %s", "FIRING" if state.firing else "not firing",
                     check_line(obs, ev, settings))
            last_heartbeat = started
        stop.wait(max(0.0, settings.interval_s - (time.monotonic() - started)))

    log.info("received %s: finished the current check and wrote the state",
             ", ".join(received) or "a stop request")
    log.info("stopped (exit code 0)")
    return 0


def main(argv: list[str] | None = None) -> int:
    settings = parse_settings(argv)
    if settings.once:
        return run_once(settings)
    return run(settings)


if __name__ == "__main__":
    sys.exit(main())
