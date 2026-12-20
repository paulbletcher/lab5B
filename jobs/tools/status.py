#!/usr/bin/env python3
r"""
status.py - one look at the pipeline: is the job running, which stream is
current, what was the last batch, is a batch in flight, which files are
waiting, how fresh is the data, and a one-line verdict.

Run it first, whenever you are on call and something looks wrong, and
before every start:

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py

What it prints:

  1. Job: the stream job processes running in this container and the
     --stream-name each was started with (the default name if none was
     given), the job's own Java launcher (SparkSubmit, part of the job), how
     many processes make up the job (its driver, launcher and their
     descendants, such as the PySpark workers, found by following parent
     links), any other PySpark processes (part of no job: left over; kill
     advice only when no job runs), and how the job last ended, from the end
     of its log: running, stopped cleanly, failed, or killed (no stop line in
     the log).
  2. Current stream: the stream with the most recent committed batch in
     pipeline_metrics, and whether its checkpoint folder exists. A WARNING
     if a running job uses a different stream name, or the current stream's
     checkpoint folder is missing.
  3. Last committed batch of the current stream.
  4. Checkpoints: every folder in the checkpoint directory (except logs/
     and the freshness alert's alerts/),
     whether it is retired (its name contains ".retired-"), and its latest
     offsets/N (batch planned) and commits/N (batch done).
  5. In flight: a batch planned (offsets/N) but not done (no commits/N), its
     files (from Spark's file-source log, sources/0/), and whether the
     database already has it, which says what a restart will do.
  6. Waiting files: in landing/ but not yet in ready/ (not settled yet), and
     in ready/ with no per-file metrics row (not processed yet).
  7. Freshness over the last 10 minutes, from the file_latency view.
  8. Verdict: STOPPED, HEALTHY, BEHIND or STUCK, with the reason.

Read-only: it reads /proc, the checkpoint and landing folders, the job's
log, and SELECTs
in one read-only transaction. It never changes anything, so it is safe to
run at any time, also while the job runs.

Options: --landing PATH (default $LANDING_DIR, else /opt/kloudkart/landing),
--checkpoints PATH (default $CHECKPOINT_DIR, else
/opt/kloudkart/checkpoints), --log-file PATH (the job's log; default
<checkpoints>/logs/stream_job.log, where the job logs by default) and -v
(more logging). The report goes to
standard output, log lines to standard error.

Exit codes:
    0  HEALTHY
    1  STOPPED, BEHIND or STUCK (look at the verdict line)
    2  could not run: database unreachable, a folder missing, or an
       unexpected error
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

# Make jobs/ importable, so "common.*" resolves when the file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import DEFAULT_STREAM_NAME, default_log_file  # noqa: E402

log = logging.getLogger("status")

EXIT_HEALTHY = 0
EXIT_NOT_HEALTHY = 1
EXIT_CANNOT_RUN = 2

CONNECT_TIMEOUT_S = 10
STATEMENT_TIMEOUT = "60s"

# 30 s is the freshness bar: a file should be queryable within 30 s of
# landing. A file waiting longer than that is late, but not yet a problem.
FRESHNESS_BAR_S = 30
# 120 s is comfortably more than the worst normal wait measured in the
# rehearsals (about 7.5 s per file while the job runs), plus a big first
# batch after a restart or on a fresh checkpoint. A file waiting longer than
# this while the job runs means the job is not keeping up or not working.
STUCK_AFTER_S = 120

FRESHNESS_WINDOW = "10 minutes"
RETIRED_MARK = ".retired-"
LOGS_FOLDER = "logs"
# The freshness alert keeps its state in CHECKPOINT_DIR/alerts/; not a stream.
ALERTS_FOLDER = "alerts"
NOT_STREAMS = (LOGS_FOLDER, ALERTS_FOLDER)


# ------------------------------------------------------------- processes

def stream_name_from_args(args: list[str]) -> str | None:
    """The --stream-name of a stream job's command line, the default name if
    the option is not given, or None if this is not the job's Python
    process (python... running stream_job.py)."""
    if not args or not Path(args[0]).name.startswith("python"):
        return None
    if not any(a.endswith("stream_job.py") for a in args[1:]):
        return None
    for i, a in enumerate(args):
        if a == "--stream-name" and i + 1 < len(args):
            return args[i + 1]
        if a.startswith("--stream-name="):
            return a.split("=", 1)[1]
    return DEFAULT_STREAM_NAME


def is_job_launcher(args: list[str]) -> bool:
    """The job's own Java launcher: the SparkSubmit process spark-submit
    starts, whose command line names stream_job.py. It is part of the job,
    not a leftover."""
    joined = " ".join(args)
    return "SparkSubmit" in joined and "stream_job.py" in joined


def is_pyspark_process(args: list[str]) -> bool:
    """A PySpark worker process ("python3 -m pyspark.daemon ..."). Spark's
    Java side starts the daemon when a batch first runs the cleaning UDF, and
    the daemon forks the workers; they all carry the same command line."""
    return "pyspark.daemon" in " ".join(args)


@dataclass
class Processes:
    """The Spark processes in this container, sorted out by parent links.

    A job is its Python driver (python3 stream_job.py), its Java launcher
    (SparkSubmit, the driver's parent) and every descendant of either: the
    PySpark daemon and workers are children of the launcher. Only PySpark
    processes that are part of no job are leftovers."""
    jobs: list[tuple[int, str]] = field(default_factory=list)   # (driver pid, stream name)
    launchers: list[int] = field(default_factory=list)
    children: list[int] = field(default_factory=list)   # descendants of a driver or launcher
    pyspark_children: int = 0                            # how many of them are PySpark workers
    leftovers: list[int] = field(default_factory=list)  # PySpark processes of no job

    @property
    def job_count(self) -> int:
        return len(self.jobs) + len(self.launchers) + len(self.children)


def plural(n: int, word: str, words: str | None = None) -> str:
    return f"{n} {word if n == 1 else (words or word + 's')}"


def classify_processes(procs: dict[int, tuple[int | None, list[str]]]) -> Processes:
    """Sort {pid: (parent pid or None, command line)} into the jobs'
    drivers, launchers and their descendants, and leftover PySpark
    processes. Parent links are followed from every driver and launcher
    down; a process counts once."""
    p = Processes()
    p.jobs = sorted((pid, name) for pid, (_, args) in procs.items()
                    if (name := stream_name_from_args(args)) is not None)
    drivers = {pid for pid, _ in p.jobs}
    p.launchers = sorted(pid for pid, (_, args) in procs.items()
                         if pid not in drivers and is_job_launcher(args))
    roots = drivers | set(p.launchers)
    kids: dict[int, list[int]] = {}
    for pid, (ppid, _) in procs.items():
        if ppid is not None:
            kids.setdefault(ppid, []).append(pid)
    part, todo = set(), list(roots)
    while todo:
        for child in kids.get(todo.pop(), []):
            if child not in roots and child not in part:
                part.add(child)
                todo.append(child)
    p.children = sorted(part)
    p.pyspark_children = sum(is_pyspark_process(procs[pid][1]) for pid in part)
    p.leftovers = sorted(pid for pid, (_, args) in procs.items()
                         if pid not in roots and pid not in part and is_pyspark_process(args))
    return p


def read_ppid(stat_text: str) -> int | None:
    """The parent pid from /proc/<pid>/stat: "pid (comm) state ppid ...".
    The command name can hold spaces and parentheses, so split after the
    last ")"."""
    try:
        return int(stat_text.rsplit(")", 1)[1].split()[1])
    except (IndexError, ValueError):
        return None


def list_processes(proc_root: Path = Path("/proc"), self_pid: int | None = None) -> Processes:
    """The Spark processes, from /proc/<pid>/cmdline and /proc/<pid>/stat
    (for the parent links). This process is never counted."""
    self_pid = os.getpid() if self_pid is None else self_pid
    procs: dict[int, tuple[int | None, list[str]]] = {}
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == self_pid:
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:            # the process ended while we looked
            continue
        try:
            ppid = read_ppid((entry / "stat").read_text())
        except OSError:
            ppid = None
        procs[int(entry.name)] = (ppid, [a.decode("utf-8", "replace")
                                         for a in raw.split(b"\0") if a])
    return classify_processes(procs)


def describe_job_processes(p: Processes) -> str:
    """For example "5 (driver, launcher, 3 PySpark workers)"."""
    parts = ["driver" if len(p.jobs) == 1 else plural(len(p.jobs), "driver")]
    if p.launchers:
        parts.append("launcher" if len(p.launchers) == 1 else plural(len(p.launchers), "launcher"))
    if p.pyspark_children:
        parts.append(plural(p.pyspark_children, "PySpark worker"))
    others = len(p.children) - p.pyspark_children
    if others:
        parts.append(plural(others, "other child process", "other child processes"))
    return f"{p.job_count} ({', '.join(parts)})"


LEFTOVER_KILL = ("WARNING: Spark processes are left over with no job running. "
                 "Stop them before starting a job: docker compose exec spark "
                 "pkill -KILL -f pyspark")


def job_lines(p: Processes, last_run: "LastRun", log_path: Path) -> tuple[list[str], list[str]]:
    """The report's "Job" lines and the warnings about leftover processes.
    Kill advice only when no job runs: while a job runs, its own workers are
    counted as the job, and nothing is ever to be killed."""
    lines, warnings = [], []
    if p.jobs:
        for pid, name in p.jobs:
            lines.append(row("stream job running", f"pid {pid}, --stream-name {name}"))
    else:
        lines.append(row("stream job running", "no"))
    if p.launchers:
        lines.append(row("its Java launcher (part of the job)",
                         f"pid {', '.join(map(str, p.launchers))}"))
    if p.jobs:
        lines.append(row("job processes", describe_job_processes(p)))
    lines.append(row("job log", str(log_path)))
    if last_run.last_line is not None:
        lines.append(row("last log line at (UTC)", last_run.last_time))
        lines.append(row("last log line", last_run.last_line))
    lines.append(row("how the job last ended", last_run.sentence))
    if p.leftovers:
        pids = ", ".join(map(str, p.leftovers))
        if p.jobs:
            lines.append(row("other Spark processes",
                             f"{len(p.leftovers)} (pids {pids}): not part of the running job"))
            warnings.append(f"WARNING: {plural(len(p.leftovers), 'Spark process', 'Spark processes')} "
                            "not part of the running job. Don't kill anything while a job "
                            "runs. If they are still there once the job has been stopped "
                            "gracefully, status says how to stop them.")
        else:
            lines.append(row("other Spark processes", f"{len(p.leftovers)} (pids {pids}): "
                             "left over from a job that ended"))
            warnings.append(LEFTOVER_KILL)
    return lines, warnings


# ------------------------------------------------------ how the job ended

# The job's log lines: "2026-12-20T18:52:35Z INFO kloudkart.stream: ...".
# An error message can run on over several lines with no time stamp; only
# time-stamped lines count here.
LOG_LINE_RE = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ) (\w+) (.*)$")
RUN_START_RE = re.compile(r"^kloudkart\.stream: starting \S+:")
STOP_RE = re.compile(r"^kloudkart\.stream: stream \S+ stopped \(exit code (\d+)\)$")
LOG_TAIL_BYTES = 256 * 1024


@dataclass
class LastRun:
    sentence: str                      # how the job last ended, in plain words
    last_line: str | None = None       # the last time-stamped line of the log
    last_time: str | None = None       # its time (UTC)


def read_log_tail(path: Path, max_bytes: int = LOG_TAIL_BYTES) -> str | None:
    """The end of the job's log, or None if the file does not exist."""
    try:
        with path.open("rb") as f:
            size = f.seek(0, os.SEEK_END)
            f.seek(max(0, size - max_bytes))
            data = f.read()
    except FileNotFoundError:
        return None
    text = data.decode("utf-8", "replace")
    if size > max_bytes:               # drop the first, cut-off line
        text = text.split("\n", 1)[-1]
    return text


def how_job_ended(log_text: str | None, job_running: bool, log_path: Path) -> LastRun:
    """How the job last ended, from the end of its log: running, stopped
    cleanly, failed, or killed (no stop line after its last start)."""
    if log_text is None:
        return LastRun(f"no log file yet at {log_path} (the job writes it when it "
                       "starts with the default log)")
    lines = [m.groups() for m in map(LOG_LINE_RE.match, log_text.splitlines()) if m]
    if not lines:
        return LastRun(f"the log {log_path} has no log lines yet")
    last_time, last_level, last_msg = lines[-1]
    last = LastRun("", f"{last_time} {last_level} {last_msg}", last_time)
    if job_running:
        last.sentence = "running"
        return last
    # The last run: from its "starting <name>:" line to the end of the log.
    starts = [i for i, (_, _, msg) in enumerate(lines) if RUN_START_RE.match(msg)]
    run = lines[starts[-1]:] if starts else lines
    for t, _, msg in reversed(run):
        stop = STOP_RE.match(msg)
        if stop:
            if stop.group(1) == "0":
                last.sentence = f"stopped cleanly at {t}"
            else:
                last.sentence = (f"failed at {t} (exit code {stop.group(1)}): read the end "
                                 "of the log")
            return last
    if any(level == "ERROR" for _, level, _ in run):
        last.sentence = f"failed at {last_time}: read the end of the log"
    else:
        last.sentence = (f"killed (no stop line in the log): the last thing it logged "
                         f"was at {last_time}")
    return last


# ------------------------------------------------------------ checkpoints

@dataclass
class Checkpoint:
    name: str
    retired: bool
    latest_offset: int | None          # latest offsets/N: batch N planned
    latest_commit: int | None          # latest commits/N: batch N done
    offset_written_at: float | None = None   # mtime of offsets/<latest>
    in_flight_files: list[str] | None = None  # None: not in flight

    @property
    def in_flight(self) -> int | None:
        """The batch planned but not done, or None."""
        if self.latest_offset is None:
            return None
        if self.latest_commit is None or self.latest_commit < self.latest_offset:
            return self.latest_offset
        return None


def latest_batch(folder: Path) -> int | None:
    """The highest N among the files named N in offsets/ or commits/. Hidden
    files (.N.crc) and temporary files are ignored."""
    if not folder.is_dir():
        return None
    numbers = [int(p.name) for p in folder.iterdir() if p.name.isdigit()]
    return max(numbers) if numbers else None


def parse_source_log(text: str) -> list[tuple[str, int]]:
    """[(file path, batchId)] from one of Spark's file-source log files
    (sources/0/N or sources/0/N.compact): a version line ("v1"), then one
    JSON object per file: {"path": ..., "timestamp": ..., "batchId": N}."""
    entries = []
    for line in text.splitlines()[1:]:
        line = line.strip()
        if line:
            obj = json.loads(line)
            entries.append((obj["path"], int(obj["batchId"])))
    return entries


def batch_files(sources: Path, batch: int) -> list[str] | None:
    """The names of the files batch `batch` reads, from sources/0/: the file
    named N, or N.compact (every 10th batch Spark writes a compact file that
    repeats all earlier entries), or failing those any .compact file holding
    the batch. None if the batch is not in the log (yet)."""
    candidates = [sources / str(batch), sources / f"{batch}.compact"]
    candidates += sorted(sources.glob("*.compact")) if sources.is_dir() else []
    for path in candidates:
        if path.is_file() and not path.name.startswith("."):
            names = [p.rsplit("/", 1)[-1] for p, b in parse_source_log(path.read_text())
                     if b == batch]
            if names:
                return sorted(names)
    return None


def read_checkpoint(folder: Path) -> Checkpoint:
    cp = Checkpoint(name=folder.name, retired=RETIRED_MARK in folder.name,
                    latest_offset=latest_batch(folder / "offsets"),
                    latest_commit=latest_batch(folder / "commits"))
    if cp.latest_offset is not None:
        cp.offset_written_at = (folder / "offsets" / str(cp.latest_offset)).stat().st_mtime
    # A retired checkpoint is never in flight: nothing will ever restart it.
    if not cp.retired and cp.in_flight is not None:
        cp.in_flight_files = batch_files(folder / "sources" / "0", cp.in_flight) or []
    return cp


def list_checkpoints(root: Path) -> list[Checkpoint]:
    """Every checkpoint folder under root, except logs/, alerts/ and hidden
    names."""
    return [read_checkpoint(p) for p in sorted(root.iterdir())
            if p.is_dir() and p.name not in NOT_STREAMS and not p.name.startswith(".")]


def in_flight_committed(committed_at: list[float], offset_written_at: float) -> bool:
    """Whether the database has the in-flight batch: a metrics row for
    (stream, N) committed after Spark planned the batch (wrote offsets/N).
    An older row with the same batch_id would come from an earlier run of a
    checkpoint with the same name, not from this batch."""
    return any(c >= offset_written_at for c in committed_at)


IN_FLIGHT_NOT_COMMITTED = ("killed or failed before the database COMMIT: nothing from "
                           "this batch is in the tables; on restart Spark redoes it")
IN_FLIGHT_COMMITTED = ("killed or failed after the database COMMIT: the batch is in the "
                       "tables; on restart Spark redoes it and every row comes back as a "
                       "duplicate")
IN_FLIGHT_RUNNING = "the job for this stream is running: this is the batch in progress"


# ------------------------------------------------------- current stream

def current_stream(last_commits: dict[str, dt.datetime]) -> str | None:
    """The stream with the most recent committed batch, or None."""
    if not last_commits:
        return None
    return max(last_commits, key=lambda s: last_commits[s])


def stream_warnings(job_streams: list[str], current: str | None,
                    checkpoint_names: list[str]) -> list[str]:
    """Plain-words warnings about the stream names in use."""
    warnings = []
    if len(job_streams) > 1:
        warnings.append(f"WARNING: {len(job_streams)} stream jobs are running "
                        f"({', '.join(job_streams)}). Never run two streams at once: "
                        "they would race to write the same tables. Stop all but one.")
    if current is None:
        return warnings
    for name in sorted(set(job_streams)):
        if name != current:
            warnings.append(
                f"WARNING: the running job uses stream {name}, but the current stream "
                f"(the last committed batch) is {current}. Unless {name} is a deliberate "
                f"switch-over to a new stream, stop the job and start it with "
                f"--stream-name {current}.")
    if current not in checkpoint_names:
        retired = [n for n in checkpoint_names if n.startswith(current + RETIRED_MARK)]
        where = (f" It was retired as {', '.join(retired)}." if retired else "")
        warnings.append(
            f"WARNING: the current stream {current} has no checkpoint folder.{where} "
            f"Starting it would make Spark re-read every file (every row would come "
            f"back as a duplicate). Find out why before starting a job.")
    return warnings


# ------------------------------------------------------------ waiting files

@dataclass
class Waiting:
    unsettled: list[tuple[str, float]] = field(default_factory=list)    # (name, age s)
    unprocessed: list[tuple[str, float]] = field(default_factory=list)  # (name, age s)
    partial: int = 0

    @property
    def oldest_age(self) -> float | None:
        ages = [a for _, a in self.unsettled + self.unprocessed]
        return max(ages) if ages else None


def waiting_files(landing: dict[str, float], ready: dict[str, float],
                  processed: set[str], now: float) -> Waiting:
    """Files not yet committed, from {name: mtime} of landing/ and ready/
    and the file names that have a per-file metrics row. Names starting with
    "." are not counted; .partial files (the generator's half-written files,
    which the job ignores) are counted separately."""
    w = Waiting()
    for name, mtime in sorted(landing.items()):
        if name.startswith("."):
            w.partial += name.endswith(".partial")
        elif name not in ready and name not in processed:
            w.unsettled.append((name, now - mtime))
    for name, mtime in sorted(ready.items()):
        if not name.startswith(".") and name not in processed:
            w.unprocessed.append((name, now - mtime))
    return w


def list_folder(folder: Path) -> dict[str, float]:
    """{name: mtime} of the regular files (with .csv or .partial names) in
    folder, not in its subfolders."""
    files = {}
    if folder.is_dir():
        with os.scandir(folder) as entries:
            for e in entries:
                if (e.name.endswith((".csv", ".partial"))
                        and e.is_file(follow_symlinks=False)):
                    files[e.name] = e.stat(follow_symlinks=False).st_mtime
    return files


# ------------------------------------------------------------------ verdict

STOPPED, HEALTHY, BEHIND, STUCK = "STOPPED", "HEALTHY", "BEHIND", "STUCK"


def verdict(job_running: bool, oldest_wait_s: float | None) -> tuple[str, str]:
    """(verdict, reason) from whether a job runs and how long the oldest
    not-yet-committed file has waited."""
    if not job_running:
        return STOPPED, "no stream job process is running"
    if oldest_wait_s is None or oldest_wait_s < FRESHNESS_BAR_S:
        return HEALTHY, (f"the job is running and no file has waited {FRESHNESS_BAR_S} s "
                         "or more without being committed")
    if oldest_wait_s <= STUCK_AFTER_S:
        return BEHIND, (f"the job is running and the oldest waiting file is "
                        f"{oldest_wait_s:.0f} s old ({FRESHNESS_BAR_S}-{STUCK_AFTER_S} s: "
                        "often normal right after a restart or a big first batch; "
                        "run status.py again in a minute)")
    return STUCK, (f"the job is running but the oldest waiting file is "
                   f"{oldest_wait_s:.0f} s old (over {STUCK_AFTER_S} s): see the "
                   "runbook, 'Check health'")


def exit_code(v: str) -> int:
    return EXIT_HEALTHY if v == HEALTHY else EXIT_NOT_HEALTHY


# -------------------------------------------------------------- the database

LAST_COMMITS = "SELECT stream_name, max(committed_at) FROM pipeline_metrics GROUP BY stream_name"

LAST_BATCH = """
SELECT batch_id, committed_at, files, rows_read, rows_inserted, rows_duplicate,
       rows_quarantined
FROM pipeline_metrics
WHERE stream_name = %(stream)s
ORDER BY committed_at DESC, metric_id DESC
LIMIT 1
"""

BATCH_COMMITS = """
SELECT committed_at FROM pipeline_metrics
WHERE stream_name = %(stream)s AND batch_id = %(batch)s
"""

PROCESSED_FILES = "SELECT DISTINCT regexp_replace(source_file, '^.*/', '') FROM pipeline_file_metrics"

FRESHNESS = f"""
SELECT count(*),
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY landed_to_queryable_s),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s),
       max(landed_to_queryable_s),
       count(*) FILTER (WHERE landed_to_queryable_s > %(bar)s)
FROM file_latency
WHERE committed_at >= now() - interval '{FRESHNESS_WINDOW}'
"""


class CannotRun(Exception):
    pass


def read_database(checkpoints: list[Checkpoint]) -> dict:
    """Everything status needs from PostgreSQL, in one read-only snapshot."""
    import psycopg

    try:
        conn = psycopg.connect(connect_timeout=CONNECT_TIMEOUT_S)   # PG* env vars
    except psycopg.OperationalError as exc:
        raise CannotRun(f"cannot connect to the database: {exc}".strip()) from None
    try:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("SELECT clock_timestamp()")
            (db_now,) = cur.fetchone()
            cur.execute(LAST_COMMITS)
            last_commits = dict(cur.fetchall())
            current = current_stream(last_commits)
            last_batch = None
            if current is not None:
                cur.execute(LAST_BATCH, {"stream": current})
                last_batch = cur.fetchone()
            in_flight = {}
            for cp in checkpoints:
                if cp.in_flight_files is not None:
                    cur.execute(BATCH_COMMITS, {"stream": cp.name, "batch": cp.in_flight})
                    in_flight[cp.name] = [r[0].timestamp() for r in cur.fetchall()]
            cur.execute(PROCESSED_FILES)
            processed = {r[0] for r in cur.fetchall()}
            cur.execute(FRESHNESS, {"bar": FRESHNESS_BAR_S})
            freshness = cur.fetchone()
    except psycopg.Error as exc:
        raise CannotRun(f"database error: {exc}".strip()) from None
    finally:
        conn.rollback()
        conn.close()
    return {"db_now": db_now, "last_commits": last_commits, "current": current,
            "last_batch": last_batch, "in_flight": in_flight, "processed": processed,
            "freshness": freshness}


# --------------------------------------------------------------- the report

def fmt_time(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).isoformat(timespec="milliseconds")


def row(label: str, value) -> str:
    return f"  {label + ':':<40}{value}"


def status(landing: Path, checkpoint_root: Path,
           log_file: Path | None = None) -> tuple[str, int]:
    """Gather everything and build the report; (report, exit code)."""
    if not landing.is_dir():
        raise CannotRun(f"landing folder {landing} does not exist")
    if not checkpoint_root.is_dir():
        raise CannotRun(f"checkpoint folder {checkpoint_root} does not exist")

    procs = list_processes()
    jobs = procs.jobs
    log_path = default_log_file(checkpoint_root) if log_file is None else log_file
    last_run = how_job_ended(read_log_tail(log_path), bool(jobs), log_path)
    checkpoints = list_checkpoints(checkpoint_root)
    # Files are listed BEFORE the database snapshot, so a file committed in
    # between is seen as processed, never as waiting.
    listed_at = time.time()
    landing_files = list_folder(landing)
    ready_files = list_folder(landing / "ready")
    db = read_database(checkpoints)
    waiting = waiting_files(landing_files, ready_files, db["processed"], listed_at)

    job_streams = [name for _, name in jobs]
    current = db["current"]
    names = [cp.name for cp in checkpoints]
    lines = ["Pipeline status", "",
             row("checked at (UTC)", fmt_time(db["db_now"])),
             row("landing folder", str(landing)),
             row("checkpoint folder", str(checkpoint_root)),
             "", "Job"]
    job_section, process_warnings = job_lines(procs, last_run, log_path)
    lines += job_section

    lines += ["", "Current stream"]
    if current is None:
        lines.append(row("current stream", "none: no batch has been committed yet"))
    else:
        lines.append(row("current stream", f"{current} (the most recent committed batch)"))
        lines.append(row("its checkpoint folder", "present" if current in names
                         else "MISSING"))
        lines.append(row("start the job with", f"--stream-name {current}" if current in names
                         else "do not start it yet: see the warning below"))
    warnings = stream_warnings(job_streams, current, names) + process_warnings
    lines += [f"  {w}" for w in warnings]

    lines += ["", "Last committed batch"]
    if db["last_batch"] is None:
        lines.append(row("last committed batch", "none"))
    else:
        batch_id, committed_at, files, read, ins, dup, quar = db["last_batch"]
        ago = (db["db_now"] - committed_at).total_seconds()
        lines += [row("stream, batch", f"{current}, batch {batch_id}"),
                  row("committed at (UTC)", f"{fmt_time(committed_at)} ({ago:.0f} s ago)"),
                  row("files", files),
                  row("rows", f"{read} read = {ins} inserted + {dup} duplicate "
                              f"+ {quar} quarantined")]

    lines += ["", "Checkpoints (latest offsets/N = batch planned, commits/N = batch done)"]
    if not checkpoints:
        lines.append("  none")
    for cp in checkpoints:
        state = "retired" if cp.retired else ("current" if cp.name == current else "not current")
        lines.append(f"  {cp.name}: {state}; offsets/{cp.latest_offset}, "
                     f"commits/{cp.latest_commit}")

    lines += ["", "In flight (planned but not done)"]
    flights = [cp for cp in checkpoints if cp.in_flight_files is not None]
    if not flights:
        lines.append("  nothing in flight")
    for cp in flights:
        files = ", ".join(cp.in_flight_files) if cp.in_flight_files else "(not in the source log)"
        committed = in_flight_committed(db["in_flight"].get(cp.name, []), cp.offset_written_at)
        lines.append(f"  {cp.name}: batch {cp.in_flight}, {len(cp.in_flight_files)} file(s): "
                     f"{files}")
        lines.append(f"    metrics row for ({cp.name}, {cp.in_flight}) committed after "
                     f"offsets/{cp.in_flight} was written: {'yes' if committed else 'no'}")
        if cp.name in job_streams:
            meaning = IN_FLIGHT_RUNNING
        else:
            meaning = IN_FLIGHT_COMMITTED if committed else IN_FLIGHT_NOT_COMMITTED
        lines.append(f"    {meaning}")

    lines += ["", "Waiting files (not committed yet)"]
    for label, group in (("in landing/, not settled yet", waiting.unsettled),
                         ("in ready/, not processed yet", waiting.unprocessed)):
        oldest = f", oldest {max(a for _, a in group):.0f} s" if group else ""
        lines.append(row(label, f"{len(group)}{oldest}"))
    lines.append(row(".partial files (ignored by the job)", waiting.partial))

    n, p50, p95, worst, over = db["freshness"]
    lines += ["", f"Freshness, last {FRESHNESS_WINDOW} (file_latency: landed to queryable)"]
    if n == 0:
        lines.append(row("files committed", "0"))
    else:
        lines += [row("files committed", n),
                  row("p50 / p95 / max", f"{float(p50):.1f} s / {float(p95):.1f} s / "
                                         f"{float(worst):.1f} s"),
                  row(f"over {FRESHNESS_BAR_S} s", over)]

    v, reason = verdict(bool(jobs), waiting.oldest_age)
    lines += ["", f"VERDICT: {v}: {reason}"]
    return "\n".join(lines), exit_code(v)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="One look at the pipeline: job, current stream, "
                                             "in-flight batch, waiting files, verdict "
                                             "(read-only).")
    ap.add_argument("--landing", type=Path,
                    default=Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")),
                    help="the landing folder (default $LANDING_DIR, else /opt/kloudkart/landing)")
    ap.add_argument("--checkpoints", type=Path,
                    default=Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")),
                    help="the checkpoint folder (default $CHECKPOINT_DIR, else "
                         "/opt/kloudkart/checkpoints)")
    ap.add_argument("--log-file", type=Path, default=None,
                    help="the job's log (default <checkpoints>/logs/stream_job.log)")
    ap.add_argument("-v", "--verbose", action="store_true", help="more logging")
    args = ap.parse_args(argv)

    handler = logging.StreamHandler(sys.stderr)
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime          # UTC timestamps
    handler.setFormatter(formatter)
    log.addHandler(handler)
    log.setLevel(logging.DEBUG if args.verbose else logging.INFO)

    start = time.monotonic()
    log.info("status started; landing %s, checkpoints %s", args.landing, args.checkpoints)
    try:
        report, code = status(args.landing, args.checkpoints, args.log_file)
    except CannotRun as exc:
        log.error("%s", exc)
        log.info("finished in %.1f s, exit code %d", time.monotonic() - start, EXIT_CANNOT_RUN)
        return EXIT_CANNOT_RUN
    except Exception:                          # unexpected: say where
        log.exception("unexpected error")
        return EXIT_CANNOT_RUN
    print(report)
    sys.stdout.flush()      # the report before the final log line in saved evidence
    log.info("finished in %.1f s, exit code %d", time.monotonic() - start, code)
    return code


if __name__ == "__main__":
    sys.exit(main())
