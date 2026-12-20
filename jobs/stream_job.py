"""Kloud Kart streaming job: landing folder -> PostgreSQL raw_events and
quarantine, with per-batch and per-file metrics.

Run inside the Spark container (see README):

    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py

What it does, every --trigger-seconds (default 5, decision 3.9):
  1. The settler thread links each settled file from landing/ into
     landing/ready/ (decision 3.1).
  2. Spark finds the new files in landing/ready/ and reads each one WHOLE,
     with its path and modification time (decision 3.6).
  3. A UDF splits each file into numbered lines and runs clean_line on each
     (common.batch.parse_file; decisions 3.2-3.5). This runs in parallel on
     Spark's Python workers.
  4. foreachBatch collects the batch to the driver, keeps the first copy of
     each event (first_copies, decision 3.6) and writes it to PostgreSQL in
     one transaction (common.writer.write_batch, ADR-001, decisions 3.7-3.8).
  5. Spark records the batch in its checkpoint, so the files are never read
     again. A crash between step 4's COMMIT and this step makes Spark re-run
     the batch, which inserts nothing (Drill 1).

Any failure stops the job with an error, never quietly (decision 2.1): a
failed batch, a database error, or the settler thread failing.

Stopping: Ctrl-C or `docker stop` (SIGINT / SIGTERM) asks the job to stop; it
finishes cleanly with exit code 0 (decision 3.11).
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import signal
import sys
import threading
import tempfile
import time
import zipfile
from pathlib import Path

# Times are UTC everywhere. Spark hands timestamps back to Python in the
# process's local time zone, so the process is set to UTC first.
os.environ["TZ"] = "UTC"
time.tzset()

import psycopg  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.batch import assemble_batch, first_copies, parse_file  # noqa: E402
from common.config import Settings, parse_settings  # noqa: E402
from common.schema import FILE_LINES_TYPE  # noqa: E402
from common.settler import Settler  # noqa: E402
from common.writer import format_time_split, write_batch  # noqa: E402

JOBS_DIR = Path(__file__).resolve().parent
FRESHNESS_BAR_S = 30   # the brief's landed-to-queryable target

log = logging.getLogger("kloudkart.stream")


def setup_logging(log_file: Path | None = None) -> None:
    """Timestamped log lines in UTC, to stdout and also appended to a file
    (UTF-8): by default <CHECKPOINT_DIR>/logs/stream_job.log, or the file
    --log-file names. status.py and the runbook read the default file."""
    logging.Formatter.converter = time.gmtime
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=logging.INFO, handlers=handlers,
        format="%(asctime)sZ %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S")
    # Py4J (the Python-Java bridge) logs every call at INFO: noise.
    logging.getLogger("py4j").setLevel(logging.WARNING)


def parse_file_for_udf(text):
    """parse_file, wrapped without type hints: PySpark 4 tries to read a
    UDF's type hints to pick a UDF kind, and warns when it can't."""
    return parse_file(text)


def ship_common_package(spark: SparkSession) -> None:
    """Make jobs/common importable on Spark's Python workers, which run the
    UDF. The driver finds it next to this script; the workers get it as a
    zip, the standard way to give Spark extra Python code (addPyFile)."""
    zip_path = Path(tempfile.mkdtemp(prefix="kloudkart_")) / "common.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for py in sorted((JOBS_DIR / "common").glob("*.py")):
            zf.write(py, arcname=f"common/{py.name}")
    spark.sparkContext.addPyFile(str(zip_path))


def connect(settings: Settings) -> psycopg.Connection:
    """A new database connection, with timeouts so a stuck database fails
    the batch instead of hanging the job. Credentials come from the PG*
    environment variables; autocommit lets write_batch open and commit its
    own transaction."""
    return psycopg.connect(
        connect_timeout=settings.db_connect_timeout_s,
        options=f"-c statement_timeout={settings.db_statement_timeout_s * 1000}",
        autocommit=True)


def make_batch_handler(settings: Settings):
    """The foreachBatch function: one micro-batch, collected and written."""

    def handle_batch(batch_df, batch_id: int) -> None:
        started = dt.datetime.now(dt.timezone.utc)
        # Time split (Phase 7): the driver side is Spark reading the files
        # and running the UDF (inside collect()), then assemble_batch and
        # first_copies; write_batch times the database side itself.
        driver_started = time.perf_counter()
        collected = [row.asDict() for row in batch_df.collect()]
        batch = assemble_batch(collected)
        if not batch.files:
            log.info("batch %d: no new files", batch_id)
            return

        kept, in_batch_duplicates = first_copies(batch.rows)
        driver_ms = (time.perf_counter() - driver_started) * 1000.0
        # A new connection per batch (about a millisecond on this network):
        # simpler and sturdier than keeping one open all day, which a
        # database restart would silently break.
        with connect(settings) as conn:
            result = write_batch(conn, settings.stream_name, batch_id, started,
                                 batch.files, kept, in_batch_duplicates)

        c = result["batch"]
        oldest_wait = (result["committed_at"] - min(batch.files.values())).total_seconds()
        took = (dt.datetime.now(dt.timezone.utc) - started).total_seconds()
        log.info("batch %d: %d file(s), %d rows read = %d inserted + %d duplicate "
                 "+ %d quarantined; %d too late for the scoreboard; "
                 "%d scoreboard minute(s) recounted; %d header line(s); "
                 "%d unusable product ID(s); "
                 "oldest file waited %.1fs; batch took %.1fs; %s",
                 batch_id, len(batch.files), c.read, c.inserted, c.duplicate,
                 c.quarantined, c.too_late, result["scoreboard_minutes"],
                 sum(batch.headers.values()),
                 sum(batch.unusable_product_ids.values()), oldest_wait, took,
                 format_time_split(driver_ms, result["timings_ms"]))
        if oldest_wait > FRESHNESS_BAR_S:
            log.warning("batch %d: oldest file waited %.1fs, over the %ds bar",
                        batch_id, oldest_wait, FRESHNESS_BAR_S)

    return handle_batch


def shutdown_step(what: str, step) -> bool:
    """Run one step of shutting down. If Spark has already stopped itself,
    the step fails; that is logged briefly (no Java stack trace) and the
    shutdown carries on. Returns True if the step ran without error."""
    try:
        step()
        return True
    except Exception as exc:   # noqa: BLE001 - shutting down: never crash here
        first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
        log.info("could not %s: Spark had already shut itself down (the Ctrl-C "
                 "reached its Java process too; expected): %s", what, first_line[:200])
        return False


def main(argv: list[str] | None = None) -> int:
    settings = parse_settings(argv)
    setup_logging(settings.log_file)
    log.info("starting %s: landing %s, reading %s, checkpoint %s, trigger %ds",
             settings.stream_name, settings.landing_dir, settings.ready_dir,
             settings.checkpoint_dir, settings.trigger_seconds)

    spark = (SparkSession.builder
             .appName(f"kloudkart-{settings.stream_name}")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common_package(spark)

    # Decision 3.11: our own handler for Ctrl-C (SIGINT) and `docker stop`
    # (SIGTERM), installed AFTER Spark starts so it replaces PySpark's. It
    # only raises a flag. PySpark's handler calls into Java from inside the
    # signal, on the same connection the main thread is already using, which
    # fails ("reentrant call") and turned a clean stop into a crash.
    stop_requested = threading.Event()

    def request_stop(signum, _frame) -> None:
        stop_requested.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    query_holder: dict = {}

    def stop_job(exc: BaseException) -> None:
        """Called by the settler if it fails: stop the query, so the job
        exits with an error instead of running without new files."""
        query = query_holder.get("query")
        if query is not None:
            query.stop()

    settler = Settler(settings.landing_dir, settings.ready_dir, on_failure=stop_job)
    settler.start()

    parse_file_udf = F.udf(parse_file_for_udf, FILE_LINES_TYPE)
    lines = (spark.readStream
             .format("text")
             .option("wholetext", "true")           # one row per file (decision 3.6)
             .load(str(settings.ready_dir))
             .select(F.col("_metadata.file_path").alias("source_file"),
                     F.col("_metadata.file_modification_time").alias("file_landed_at"),
                     F.explode_outer(parse_file_udf("value")).alias("line"))
             .select("source_file", "file_landed_at", "line.*"))

    query = (lines.writeStream
             .queryName(settings.stream_name)
             .foreachBatch(make_batch_handler(settings))
             .option("checkpointLocation", str(settings.checkpoint_dir))
             .trigger(processingTime=f"{settings.trigger_seconds} seconds")
             .start())
    query_holder["query"] = query
    if settler.error is not None:   # the settler failed before the query existed
        query.stop()
    log.info("stream %s started", settings.stream_name)

    # Wait, checking once a second whether a stop was asked for or the query
    # ended on its own (a failed batch, or the settler stopped it). Calls into
    # Java happen only here in the main thread, never inside a signal handler.
    # The flag is checked FIRST, so after a stop request nothing asks Java
    # about the query any more (see below).
    exit_code = 0
    try:
        while not stop_requested.wait(1.0) and query.isActive:
            pass
        if stop_requested.is_set():
            # A batch in progress is cut off: if it hadn't committed, its
            # transaction rolls back; if it had, the next start re-runs it and
            # inserts nothing (decision 2.18). Safe either way.
            log.info("stop requested: stopping the stream")
            # Ctrl-C reaches every process in the terminal, including Spark's
            # Java process, whose own shutdown hook may already have stopped
            # Spark (decision 3.11). That is part of the requested stop, not
            # a failure.
            shutdown_step("stop the query", query.stop)
        else:
            error = query.exception()
            if error is not None:
                log.error("stream %s failed: %s", settings.stream_name, error)
                exit_code = 1
    finally:
        settler.stop()
        settler.join(timeout=5)

    if settler.error is not None:
        log.error("stopped because the settler failed: %r", settler.error)
        exit_code = 1
    shutdown_step("stop Spark", spark.stop)
    log.info("stream %s stopped (exit code %d)", settings.stream_name, exit_code)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
