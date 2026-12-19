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
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import sys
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
from common.writer import write_batch  # noqa: E402

JOBS_DIR = Path(__file__).resolve().parent
FRESHNESS_BAR_S = 30   # the brief's landed-to-queryable target

log = logging.getLogger("kloudkart.stream")


def setup_logging() -> None:
    """Timestamped log lines in UTC, to stdout (the container log)."""
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout,
        format="%(asctime)sZ %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S")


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
        collected = [row.asDict() for row in batch_df.collect()]
        batch = assemble_batch(collected)
        if not batch.files:
            log.info("batch %d: no new files", batch_id)
            return

        kept, in_batch_duplicates = first_copies(batch.rows)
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
                 "+ %d quarantined; %d header line(s); %d unusable product ID(s); "
                 "oldest file waited %.1fs; batch took %.1fs",
                 batch_id, len(batch.files), c.read, c.inserted, c.duplicate,
                 c.quarantined, sum(batch.headers.values()),
                 sum(batch.unusable_product_ids.values()), oldest_wait, took)
        if oldest_wait > FRESHNESS_BAR_S:
            log.warning("batch %d: oldest file waited %.1fs, over the %ds bar",
                        batch_id, oldest_wait, FRESHNESS_BAR_S)

    return handle_batch


def main(argv: list[str] | None = None) -> int:
    setup_logging()
    settings = parse_settings(argv)
    log.info("starting %s: landing %s, reading %s, checkpoint %s, trigger %ds",
             settings.stream_name, settings.landing_dir, settings.ready_dir,
             settings.checkpoint_dir, settings.trigger_seconds)

    spark = (SparkSession.builder
             .appName(f"kloudkart-{settings.stream_name}")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common_package(spark)

    query_holder: dict = {}

    def stop_job(exc: BaseException) -> None:
        """Called by the settler if it fails: stop the query, so the job
        exits with an error instead of running without new files."""
        query = query_holder.get("query")
        if query is not None:
            query.stop()

    settler = Settler(settings.landing_dir, settings.ready_dir, on_failure=stop_job)
    settler.start()

    parse_file_udf = F.udf(parse_file, FILE_LINES_TYPE)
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

    exit_code = 0
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        log.info("interrupted: stopping the stream")
        query.stop()
    except Exception:   # noqa: BLE001 - a failed batch: log it and exit non-zero
        log.exception("stream %s failed", settings.stream_name)
        exit_code = 1
    finally:
        settler.stop()
        settler.join(timeout=5)

    if settler.error is not None:
        log.error("stopped because the settler failed: %r", settler.error)
        exit_code = 1
    spark.stop()
    log.info("stream %s stopped (exit code %d)", settings.stream_name, exit_code)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
