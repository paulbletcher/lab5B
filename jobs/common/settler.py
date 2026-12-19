"""The settler: only show Spark a file once it has stopped changing.

Why (finding 9, decision 3.1): in about 2% of writes the generator creates a
file under its final name while it is still writing it. Spark records a
file's size when it plans a batch, reads up to that size, then never looks at
that file again, so catching a file half-written would lose the rest of its
rows with no error.

How: Spark reads only landing/ready/. This thread looks at landing/ every
half second, and once a file's modification time is at least 2 seconds old
(every write updates it, so a file still being written keeps looking fresh)
it creates a HARD LINK to it in landing/ready/: a second name for the same
file, with no data copied. The link appears all at once, so Spark never sees
a partial name, and it shares the file's modification time, so the landing
time Spark records is still the real one. The original stays in landing/, so
the generator's --replay and its sequence numbers work exactly as documented
(update to decision 3.1).

If the thread fails, it calls on_failure, which stops the whole job: a silent
settler would leave Spark running, healthy-looking, with no new files.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from pathlib import Path
from typing import Callable

from common.batch import file_order_key

SETTLE_SECONDS = 2.0   # a file must be unchanged this long before Spark sees it
POLL_SECONDS = 0.5     # how often landing/ is looked at

log = logging.getLogger("kloudkart.settler")


def settle_once(landing: Path, ready: Path, now: float,
                settle_seconds: float = SETTLE_SECONDS) -> list[str]:
    """Link every settled, not-yet-linked file from landing/ into ready/.

    Skipped: names starting with "." (the generator's .partial files),
    anything that isn't a regular file (including ready/ itself), names not
    ending in .csv, files already in ready/, and files modified less than
    settle_seconds before `now`. Files are linked in sequence order.
    Returns the names linked, in that order. Any other OS error is raised.
    """
    candidates = []
    for entry in os.scandir(landing):
        if entry.name.startswith(".") or not entry.name.endswith(".csv"):
            continue
        if not entry.is_file(follow_symlinks=False):
            continue
        if (ready / entry.name).exists():
            continue
        if now - entry.stat().st_mtime < settle_seconds:
            continue
        candidates.append(entry.name)

    linked = []
    for name in sorted(candidates, key=file_order_key):
        try:
            os.link(landing / name, ready / name)
        except FileExistsError:
            continue          # linked a moment ago (e.g. by a restarted job)
        linked.append(name)
    return linked


class Settler(threading.Thread):
    """Runs settle_once every POLL_SECONDS until stop() is called.

    on_failure(exc) is called if anything goes wrong, and the thread ends;
    the job uses it to stop the streaming query and exit with an error.
    """

    def __init__(self, landing: Path, ready: Path,
                 on_failure: Callable[[BaseException], None],
                 settle_seconds: float = SETTLE_SECONDS,
                 poll_seconds: float = POLL_SECONDS):
        super().__init__(name="settler", daemon=True)
        self.landing = Path(landing)
        self.ready = Path(ready)
        self.on_failure = on_failure
        self.settle_seconds = settle_seconds
        self.poll_seconds = poll_seconds
        self.error: BaseException | None = None
        self._stopping = threading.Event()
        # Spark's file source needs the folder to exist before it starts.
        self.ready.mkdir(parents=True, exist_ok=True)

    def run(self) -> None:
        log.info("settler started: %s -> %s (settle %.1fs, poll %.1fs)",
                 self.landing, self.ready, self.settle_seconds, self.poll_seconds)
        try:
            while not self._stopping.is_set():
                for name in settle_once(self.landing, self.ready, time.time(),
                                        self.settle_seconds):
                    log.info("settled: %s", name)
                self._stopping.wait(self.poll_seconds)
        except BaseException as exc:   # noqa: BLE001 - any failure must stop the job
            self.error = exc
            log.exception("settler failed; stopping the job")
            self.on_failure(exc)
        else:
            log.info("settler stopped")

    def stop(self) -> None:
        self._stopping.set()
