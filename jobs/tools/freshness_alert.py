#!/usr/bin/env python3
r"""
freshness_alert.py - email the on-call data engineer when the scoreboard is
stale, and again when it is fresh.

What it watches: the age (now minus modification time) of the OLDEST WAITING
FILE. A waiting file is a .csv in landing/ or landing/ready/ (dot-files,
.partial files and folders skipped), counted once per name, whose name has
no pipeline_file_metrics row in any stream. That is the same definition
status.py uses (it is imported from there). No waiting files means healthy.

Why not "time since the last batch": with an idle feed there is no batch
for a long time and nothing is wrong. A waiting file that keeps getting
older is exactly "landed but not queryable": a dead, hung or slow job.

Rules (all are options, these are the defaults):
  - FIRE: one email when the oldest waiting file is older than --threshold
    (30 s).
  - A check that fails (database unreachable, landing folder missing) is a
    breach, reason "cannot reach the database", only after 2 failed checks
    in a row: if the database is down, nothing can be queryable.
  - While breached: at most one reminder every --reminder-minutes (30).
  - RESOLVE: one email after --resolve-checks (2) healthy checks in a row.
  - An email counts as sent only once the SMTP server accepted it. If it
    fails, it is logged as an ERROR and tried again at the next check.
  - The state (firing or not, since when, emails sent, counters) is kept in
    --state-file, written atomically. A restart while breached does not send
    a second FIRE.

Run it in its own container (it must see the landing volume):

    docker compose run -d --rm --name kloudkart_alert spark \
        python3 /opt/kloudkart/jobs/tools/freshness_alert.py

One check, nothing sent, state not touched (exit 0 healthy, 1 breached,
2 could not check):

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py --once

Stop: docker stop kloudkart_alert (SIGTERM; it finishes the current check,
writes its state, logs "stopped" and exits 0).

Credentials: psycopg reads the PG* environment variables; nothing here.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import signal
import smtplib
import sys
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field, replace
from email.message import EmailMessage
from pathlib import Path

# Make jobs/ and jobs/tools/ importable when the file is run directly.
_JOBS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_JOBS))
sys.path.insert(0, str(_JOBS / "tools"))

# The one definition of a waiting file, shared with status.py.
from status import PROCESSED_FILES, list_folder, waiting_files  # noqa: E402

log = logging.getLogger("kloudkart.alert")

EXIT_HEALTHY = 0
EXIT_BREACHED = 1
EXIT_CANNOT_CHECK = 2

DB_CONNECT_TIMEOUT_S = 5
DB_STATEMENT_TIMEOUT = "10s"
SMTP_TIMEOUT_S = 10
HEARTBEAT_EVERY_S = 300
FAILED_CHECKS_TO_BREACH = 2
DB_REASON = "cannot reach the database"

STATUS_CMD = "docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py"

FIRE, REMINDER, RESOLVED = "FIRE", "REMINDER", "RESOLVED"


# ------------------------------------------------------------------ settings

@dataclass(frozen=True)
class Settings:
    interval_s: float = 15
    threshold_s: float = 30
    resolve_checks: int = 2
    reminder_minutes: float = 30
    smtp_host: str = "mailpit"
    smtp_port: int = 1025
    to_addr: str = "oncall-data@kloudkart.example"
    from_addr: str = "pipeline-alerts@kloudkart.example"
    state_file: Path = Path("/opt/kloudkart/checkpoints/alerts/freshness_state.json")
    log_file: Path = Path("/opt/kloudkart/checkpoints/logs/freshness_alert.log")
    landing: Path = Path("/opt/kloudkart/landing")
    once: bool = False


def parse_settings(argv: list[str] | None = None,
                   environ: dict[str, str] | None = None) -> Settings:
    env = os.environ if environ is None else environ
    d = Settings()
    ap = argparse.ArgumentParser(description="Freshness alert: email on-call when the oldest "
                                             "waiting file is older than the threshold.")
    ap.add_argument("--interval", type=float, default=d.interval_s,
                    help=f"seconds between checks (default {d.interval_s:g})")
    ap.add_argument("--threshold", type=float, default=d.threshold_s,
                    help=f"breach when the oldest waiting file is older than this many "
                         f"seconds (default {d.threshold_s:g})")
    ap.add_argument("--resolve-checks", type=int, default=d.resolve_checks,
                    help=f"healthy checks in a row before RESOLVED (default {d.resolve_checks})")
    ap.add_argument("--reminder-minutes", type=float, default=d.reminder_minutes,
                    help=f"at most one reminder this often while breached "
                         f"(default {d.reminder_minutes:g})")
    ap.add_argument("--smtp-host", default=d.smtp_host)
    ap.add_argument("--smtp-port", type=int, default=d.smtp_port)
    ap.add_argument("--to", default=d.to_addr)
    ap.add_argument("--from", dest="from_addr", default=d.from_addr)
    ap.add_argument("--state-file", type=Path, default=d.state_file)
    ap.add_argument("--log-file", type=Path, default=d.log_file)
    ap.add_argument("--landing", type=Path,
                    default=Path(env.get("LANDING_DIR", str(d.landing))),
                    help="the landing folder (default $LANDING_DIR, else /opt/kloudkart/landing)")
    ap.add_argument("--once", action="store_true",
                    help="one check, print the result, exit 0 healthy / 1 breached / "
                         "2 could not check; sends nothing and leaves the state alone")
    a = ap.parse_args(argv)
    if a.interval <= 0 or a.threshold <= 0 or a.reminder_minutes <= 0:
        ap.error("--interval, --threshold and --reminder-minutes must be over 0")
    if a.resolve_checks < 1:
        ap.error("--resolve-checks must be at least 1")
    return Settings(interval_s=a.interval, threshold_s=a.threshold,
                    resolve_checks=a.resolve_checks, reminder_minutes=a.reminder_minutes,
                    smtp_host=a.smtp_host, smtp_port=a.smtp_port, to_addr=a.to,
                    from_addr=a.from_addr, state_file=a.state_file, log_file=a.log_file,
                    landing=a.landing, once=a.once)


# ------------------------------------------------------------- observation

@dataclass(frozen=True)
class Observation:
    """One check's result. ok=False: the check itself failed (error says
    why), and nothing is known about the waiting files."""
    ok: bool
    waiting: int = 0
    oldest_name: str | None = None
    oldest_age_s: float | None = None
    oldest_landed_at: float | None = None      # epoch seconds
    error: str | None = None


def list_landing(landing: Path) -> tuple[dict[str, float], dict[str, float]]:
    """{name: mtime} of the .csv files in landing/ and in landing/ready/.
    status.list_folder also lists .partial files; they are dropped here."""
    lf = {n: m for n, m in list_folder(landing).items() if n.endswith(".csv")}
    rf = {n: m for n, m in list_folder(landing / "ready").items() if n.endswith(".csv")}
    return lf, rf


def observe_files(landing_files: dict[str, float], ready_files: dict[str, float],
                  processed: set[str], now: float) -> Observation:
    """The waiting files, with status.waiting_files: dot-files skipped, a
    name in both landing/ and ready/ counted once, committed names out."""
    return summarise(waiting_files(landing_files, ready_files, processed, now), now)


def summarise(w, now: float) -> Observation:
    files = w.unsettled + w.unprocessed
    if not files:
        return Observation(ok=True)
    name, age = max(files, key=lambda f: (f[1], f[0]))
    return Observation(ok=True, waiting=len(files), oldest_name=name, oldest_age_s=age,
                       oldest_landed_at=now - age)


def read_processed() -> set[str]:
    """Every file name with a pipeline_file_metrics row, in any stream."""
    import psycopg

    with psycopg.connect(connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:   # PG* env vars
        conn.read_only = True
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = '{DB_STATEMENT_TIMEOUT}'")
            cur.execute(PROCESSED_FILES)
            names = {r[0] for r in cur.fetchall()}
        conn.rollback()
    return names


def observe(landing: Path) -> Observation:
    """One check. The folders are listed BEFORE the database query (as in
    status.py), so a file committed in between counts as processed, never
    as waiting."""
    if not landing.is_dir():
        return Observation(ok=False, error=f"landing folder {landing} does not exist")
    now = time.time()
    lf, rf = list_landing(landing)
    try:
        processed = read_processed()
    except Exception as exc:                  # psycopg.Error, OSError, timeouts
        msg = " ".join(str(exc).split()) or type(exc).__name__
        return Observation(ok=False, error=f"{DB_REASON}: {msg}")
    return observe_files(lf, rf, processed, now)


def is_breached(obs: Observation, threshold_s: float) -> bool:
    return obs.ok and obs.oldest_age_s is not None and obs.oldest_age_s > threshold_s


# ------------------------------------------------------------------- state

@dataclass(frozen=True)
class State:
    firing: bool = False
    since: float | None = None            # first breached check of this breach
    reason: str | None = None
    fire_sent_at: float | None = None     # None: FIRE not sent (yet) for this breach
    last_email_at: float | None = None    # last FIRE or reminder accepted by SMTP
    resolve_owed: dict | None = None      # {"since": t, "resolved_at": t}: RESOLVED not sent yet
    consecutive_healthy: int = 0
    consecutive_failed: int = 0


TIME_FIELDS = ("since", "fire_sent_at", "last_email_at")


def iso(t: float | None) -> str | None:
    if t is None:
        return None
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat(timespec="seconds")


def from_iso(s: str | None) -> float | None:
    return None if s is None else dt.datetime.fromisoformat(s).timestamp()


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
    """Atomically: a temporary file in the same folder, flushed and fsynced,
    then os.replace. A crash leaves the old file or the new one, never half."""
    write_text_atomic(path, state_to_json(s))


def write_text_atomic(path: Path, text: str) -> None:
    """Write ASCII `text` to `path` atomically (see write_state). Also used by
    cart_alert.py for its own state file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="ascii", newline="\n") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise
    try:                                       # make the rename itself durable
        dfd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


def read_state(path: Path) -> State:
    """The saved state, or a fresh one if there is no file. A file that
    can't be read is logged and replaced by a fresh state."""
    try:
        return state_from_json(path.read_text(encoding="ascii"))
    except FileNotFoundError:
        return State()
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        log.warning("state file %s is unreadable (%s); starting from a fresh state", path, exc)
        return State()


# ------------------------------------------------------------------ emails

@dataclass(frozen=True)
class Email:
    kind: str           # FIRE, REMINDER or RESOLVED
    subject: str
    body: str


def fmt_age(s: float | None) -> str:
    return "unknown" if s is None else f"{s:.0f} s"


def describe_problem(state: State, obs: Observation, settings: Settings) -> tuple[str, str]:
    """(subject tail, one-sentence problem) for FIRE and REMINDER."""
    if state.reason == DB_REASON or not obs.ok:
        return (DB_REASON,
                f"The freshness check {DB_REASON} ({FAILED_CHECKS_TO_BREACH} or more failed "
                f"checks in a row), so no new data can be queryable.")
    return (f"oldest file waiting {fmt_age(obs.oldest_age_s)}",
            f"Files have landed that are not queryable in PostgreSQL: the oldest has waited "
            f"{fmt_age(obs.oldest_age_s)}, over the {settings.threshold_s:g} s target.")


def problem_email(kind: str, state: State, obs: Observation, now: float,
                  settings: Settings) -> Email:
    tail, sentence = describe_problem(state, obs, settings)
    tag = "[FIRING]" if kind == FIRE else "[STILL FIRING]"
    if obs.ok:
        oldest = (f"{obs.oldest_name}, landed {iso(obs.oldest_landed_at)}, "
                  f"waiting {fmt_age(obs.oldest_age_s)}" if obs.oldest_name else "none")
        count = str(obs.waiting)
    else:
        oldest = count = f"unknown ({obs.error})"
    lines = [
        sentence,
        "",
        f"Since (UTC):          {iso(state.since)} (first check over the limit)",
        f"Checked at (UTC):     {iso(now)}",
        f"Oldest waiting file:  {oldest}",
        f"Files waiting:        {count}",
        "",
        "Who acts: the on-call data engineer.",
        "First step: run",
        f"    {STATUS_CMD}",
        "then follow runbook.md, \"Drill 1: the job died\".",
        "",
        f"While this lasts you get a reminder at most every {settings.reminder_minutes:g} "
        f"minutes, and a RESOLVED email after {settings.resolve_checks} healthy checks in a row.",
    ]
    return Email(kind, f"{tag} Kloud Kart scoreboard is stale: {tail}", "\n".join(lines) + "\n")


def resolved_email(owed: dict, settings: Settings) -> Email:
    since, resolved_at = owed["since"], owed["resolved_at"]
    lasted = resolved_at - since
    lines = [
        f"The Kloud Kart scoreboard is fresh again: no file has waited over "
        f"{settings.threshold_s:g} s for {settings.resolve_checks} checks in a row.",
        "",
        f"Breach started (UTC): {iso(since)}",
        f"Resolved at (UTC):    {iso(resolved_at)}",
        f"Lasted:               {lasted:.0f} s ({lasted / 60:.1f} min)",
        "",
        "Who acts: the on-call data engineer, to close the incident: run",
        f"    {STATUS_CMD}",
        "and reconcile.py as in runbook.md, \"Drill 1: the job died\", step 7.",
    ]
    return Email(RESOLVED, "[RESOLVED] Kloud Kart scoreboard is fresh again",
                 "\n".join(lines) + "\n")


# ---------------------------------------------------------------- decision

def decide(state: State, obs: Observation, now: float,
           settings: Settings) -> tuple[State, list[Email]]:
    """The whole alerting rule, pure: no files, database or SMTP. Returns the
    new state and the emails to send now. The new state never marks an email
    as sent: the caller does that with mark_sent once SMTP has accepted it,
    so a failed email is simply due again at the next check."""
    failed = 0 if obs.ok else state.consecutive_failed + 1
    if obs.ok:
        breached, reason = is_breached(obs, settings.threshold_s), "stale"
    elif failed >= FAILED_CHECKS_TO_BREACH:
        breached, reason = True, DB_REASON
    else:
        breached, reason = None, None          # one failed check: unknown, wait for the next
    s = replace(state, consecutive_failed=failed)
    emails: list[Email] = []

    if breached:
        s = replace(s, consecutive_healthy=0, reason=reason)
        if not s.firing:                       # healthy -> breached
            # A RESOLVED still owed for an earlier breach is dropped: the new
            # FIRE says more.
            s = replace(s, firing=True, since=now, fire_sent_at=None, resolve_owed=None)
        if s.fire_sent_at is None:
            emails.append(problem_email(FIRE, s, obs, now, settings))
        elif now - (s.last_email_at or s.fire_sent_at) >= settings.reminder_minutes * 60:
            emails.append(problem_email(REMINDER, s, obs, now, settings))
    elif breached is None:                     # a single failed check is not healthy
        s = replace(s, consecutive_healthy=0)
    else:                                      # healthy check
        s = replace(s, consecutive_healthy=s.consecutive_healthy + 1)
        if s.firing and s.consecutive_healthy >= settings.resolve_checks:
            # breached -> resolved. RESOLVED is owed only if FIRE went out:
            # nobody needs "resolved" for an alert they never got.
            owed = ({"since": s.since, "resolved_at": now}
                    if s.fire_sent_at is not None else None)
            s = replace(s, firing=False, reason=None, resolve_owed=owed)
        if not s.firing and s.resolve_owed is not None:
            emails.append(resolved_email(s.resolve_owed, settings))
    return s, emails


def mark_sent(state: State, email: Email, now: float) -> State:
    """The state once SMTP has accepted `email`."""
    if email.kind == FIRE:
        return replace(state, fire_sent_at=now, last_email_at=now)
    if email.kind == REMINDER:
        return replace(state, last_email_at=now)
    return replace(state, resolve_owed=None)


# -------------------------------------------------------------------- SMTP

def send_email(email: Email, settings: Settings) -> None:
    """Send one email; raises on any failure (not accepted = not sent)."""
    msg = EmailMessage()
    msg["Subject"] = email.subject
    msg["From"] = settings.from_addr
    msg["To"] = settings.to_addr
    msg.set_content(email.body, charset="us-ascii")
    with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=SMTP_TIMEOUT_S) as smtp:
        smtp.send_message(msg)


# -------------------------------------------------------------------- loop

def check_line(obs: Observation, threshold_s: float) -> str:
    if not obs.ok:
        return f"check failed: {obs.error}"
    state = "breached" if is_breached(obs, threshold_s) else "healthy"
    if obs.oldest_name is None:
        return f"{state}: no files waiting"
    return (f"{state}: {obs.waiting} file(s) waiting, oldest {obs.oldest_name} "
            f"waiting {fmt_age(obs.oldest_age_s)} (threshold {threshold_s:g} s)")


def run_check(state: State, settings: Settings, now: float, observation: Observation,
              send=send_email) -> State:
    """One check of the loop: decide, log state changes, send emails, mark
    those SMTP accepted. Returns the new state (not yet written)."""
    new, emails = decide(state, observation, now, settings)
    if not observation.ok:
        log.warning("%s (%d failed check(s) in a row)", check_line(observation, 0),
                    new.consecutive_failed)
    elif state.consecutive_failed:
        log.info("check succeeded again after %d failed check(s)", state.consecutive_failed)
    if new.firing and not state.firing:
        log.warning("state change: healthy -> BREACHED (%s); %s",
                    new.reason, check_line(observation, settings.threshold_s))
    elif state.firing and not new.firing:
        log.info("state change: breached -> RESOLVED after %d healthy checks; breach lasted "
                 "%.0f s (since %s)", new.consecutive_healthy, now - state.since,
                 iso(state.since))
    for email in emails:
        try:
            send(email, settings)
        except Exception as exc:              # smtplib.SMTPException, OSError, timeouts
            log.error("email %s NOT sent (will retry at the next check): %s: %s",
                      email.kind, type(exc).__name__, exc)
            continue
        new = mark_sent(new, email, time.time())
        log.info("email %s sent to %s: %s", email.kind, settings.to_addr, email.subject)
    return new


def setup_logging(log_file: Path | None, logger: logging.Logger | None = None) -> None:
    """UTC log lines to standard output (docker logs) and to log_file, for
    this alert's logger (default) or another one (cart_alert.py)."""
    target = log if logger is None else logger
    fmt = logging.Formatter("%(asctime)sZ %(levelname)s %(name)s: %(message)s",
                            datefmt="%Y-%m-%dT%H:%M:%S")
    fmt.converter = time.gmtime                # UTC
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]  # docker logs
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="ascii", errors="backslashreplace"))
    for h in handlers:
        h.setFormatter(fmt)
        target.addHandler(h)
    target.setLevel(logging.INFO)
    target.propagate = False


def run_once(settings: Settings) -> int:
    obs = observe(settings.landing)
    print(check_line(obs, settings.threshold_s))
    if not obs.ok:
        return EXIT_CANNOT_CHECK
    return EXIT_BREACHED if is_breached(obs, settings.threshold_s) else EXIT_HEALTHY


def run(settings: Settings) -> int:
    setup_logging(settings.log_file)
    stop = threading.Event()
    received: list[str] = []

    def on_signal(signum, _frame):           # only set the flag: no logging in a handler
        received.append(signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    log.info("starting freshness alert: pid %d, interval %g s, threshold %g s, resolve after "
             "%d healthy checks, reminder every %g min, breach on %d failed checks, smtp %s:%d "
             "(timeout %d s), to %s, from %s, state %s, log %s, landing %s, db connect "
             "timeout %d s, statement timeout %s, heartbeat every %d s",
             os.getpid(), settings.interval_s, settings.threshold_s, settings.resolve_checks,
             settings.reminder_minutes, FAILED_CHECKS_TO_BREACH, settings.smtp_host,
             settings.smtp_port, SMTP_TIMEOUT_S, settings.to_addr, settings.from_addr,
             settings.state_file, settings.log_file, settings.landing, DB_CONNECT_TIMEOUT_S,
             DB_STATEMENT_TIMEOUT, HEARTBEAT_EVERY_S)
    state = read_state(settings.state_file)
    log.info("state loaded: firing %s, since %s, FIRE sent at %s, last email at %s, "
             "RESOLVED owed %s, healthy in a row %d, failed in a row %d",
             state.firing, iso(state.since), iso(state.fire_sent_at), iso(state.last_email_at),
             state.resolve_owed is not None, state.consecutive_healthy, state.consecutive_failed)

    last_heartbeat = None
    while not stop.is_set():
        started = time.monotonic()
        obs = observe(settings.landing)
        state = run_check(state, settings, time.time(), obs)
        try:
            write_state(settings.state_file, state)
        except OSError as exc:
            log.error("could not write the state file %s: %s", settings.state_file, exc)
        if last_heartbeat is None or started - last_heartbeat >= HEARTBEAT_EVERY_S:
            last = ("check failed" if not obs.ok
                    else "breached" if is_breached(obs, settings.threshold_s) else "healthy")
            log.info("alive, last check %s, %s, oldest waiting %s, %d file(s) waiting",
                     last, "FIRING" if state.firing else "not firing",
                     fmt_age(obs.oldest_age_s), obs.waiting)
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
