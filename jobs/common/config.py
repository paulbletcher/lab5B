"""Settings for the streaming job: folders from the environment the Spark
container already has (LANDING_DIR, CHECKPOINT_DIR), the rest from the
command line. No password or user name is stored here: psycopg reads the
PG* environment variables (PGHOST, PGUSER, PGPASSWORD, ...) itself.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import re
from dataclasses import dataclass
from pathlib import Path

DEFAULT_STREAM_NAME = "raw_events_v1"
DEFAULT_TRIGGER_SECONDS = 5          # decision 3.9
STREAM_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
# The job's log has one fixed place, so whoever is on call can always find
# the log of the job that last ran: CHECKPOINT_DIR/logs/stream_job.log.
# --log-file PATH still overrides it.
LOG_SUBDIR = "logs"
LOG_FILE_NAME = "stream_job.log"

# Decision 4.2 (ADR-003): an event whose file landed more than this long after
# its event_time is stored in raw_events but left off the scoreboard.
# Deliberately a constant, NOT a command-line option: the live scoreboard
# update, the Drill 2 rebuild and the reconcile check must all use the same
# value, or they would disagree. Changing it is a code change followed by a
# scoreboard rebuild.
LATE_THRESHOLD = dt.timedelta(minutes=30)


@dataclass(frozen=True)
class Settings:
    landing_dir: Path         # where the generator writes
    ready_dir: Path           # where the settler links settled files; Spark reads here
    checkpoint_dir: Path      # Spark's memory of which files it has processed
    stream_name: str          # pipeline_metrics.stream_name and Spark's query name
    trigger_seconds: int      # how often a micro-batch starts (decision 3.9)
    log_file: Path | None = None        # also write the job's log lines here (default: CHECKPOINT_DIR/logs/stream_job.log)
    db_connect_timeout_s: int = 10      # give up connecting after this long
    db_statement_timeout_s: int = 60    # no single SQL statement may run longer


def parse_settings(argv: list[str] | None = None,
                   environ: dict[str, str] | None = None) -> Settings:
    """Settings from the command line and the environment.

    --stream-name also names the checkpoint folder (CHECKPOINT_DIR/<name>), so
    a new stream name (Drill 2: a checkpoint-breaking change) automatically
    gets a fresh checkpoint and its own rows in pipeline_metrics.
    """
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description="Kloud Kart raw-events stream.")
    parser.add_argument("--stream-name", default=DEFAULT_STREAM_NAME,
                        help=f"stream and checkpoint name (default {DEFAULT_STREAM_NAME})")
    parser.add_argument("--trigger-seconds", type=int, default=DEFAULT_TRIGGER_SECONDS,
                        help=f"start a micro-batch every N seconds (default {DEFAULT_TRIGGER_SECONDS})")
    parser.add_argument("--log-file", type=Path, default=None,
                        help="also append the job's log lines to this file "
                             f"(default CHECKPOINT_DIR/{LOG_SUBDIR}/{LOG_FILE_NAME})")
    args = parser.parse_args(argv)

    if not STREAM_NAME_RE.match(args.stream_name):
        parser.error("--stream-name must be lowercase letters, digits and _, "
                     "starting with a letter")
    if not 1 <= args.trigger_seconds <= 60:
        parser.error("--trigger-seconds must be between 1 and 60")

    landing = Path(env.get("LANDING_DIR", "/opt/kloudkart/landing"))
    checkpoints = Path(env.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"))
    return Settings(landing_dir=landing, ready_dir=landing / "ready",
                    checkpoint_dir=checkpoints / args.stream_name,
                    stream_name=args.stream_name,
                    trigger_seconds=args.trigger_seconds,
                    log_file=args.log_file or default_log_file(checkpoints))


def default_log_file(checkpoints: Path) -> Path:
    """The job's fixed log: <CHECKPOINT_DIR>/logs/stream_job.log."""
    return checkpoints / LOG_SUBDIR / LOG_FILE_NAME
