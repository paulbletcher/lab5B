#!/usr/bin/env python3
"""Phase 7: one table of every load-test step, read from
evidence/phase7/steps/<label>_results.txt (written by phase7_step_summary.py).
Prints Markdown; save it as evidence/phase7/steps/summary_table.txt.

    python scripts/phase7_table.py x1 x3 x3flash x10 x20 x50 x100 x200 mid > evidence/phase7/steps/summary_table.txt
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

STEPS = Path("evidence/phase7/steps")


def grab(text: str, pattern: str, group: int = 1) -> str:
    m = re.search(pattern, text, re.M)
    return m.group(group) if m else "?"


def row(label: str) -> list[str]:
    t = (STEPS / f"{label}_results.txt").read_text(encoding="ascii")
    spark = re.search(r"^spark .*?CPU median ([\d.]+) %, p95 ([\d.]+) %, max ([\d.]+) %; "
                      r"memory median [\d.]+ MiB, max ([\d.]+) MiB", t, re.M)
    db = re.search(r"^db .*?CPU median ([\d.]+) %, p95 [\d.]+ %, max ([\d.]+) %; "
                   r"memory median [\d.]+ MiB, max ([\d.]+) MiB", t, re.M)
    gen = grab(t, r"^gen .*?CPU median ([\d.]+) %")
    verdict = grab(t, r"^VERDICT \S+: (\w+(?: \w+)?)")
    return [
        label,
        grab(t, r"^asked rate:\s+(\S+)") + (" flash" if "--flash-sale" in t else ""),
        grab(t, r"^achieved \(reported\):\s+(\S+)"),
        grab(t, r"^achieved / asked:.*= ([\d.]+) %"),
        grab(t, r"^throughput:.*= ([\d.]+) rows/s"),
        grab(t, r"^files per batch:\s+median (\d+), max (\d+)") + " / " + grab(t, r"^files per batch:\s+median \d+, max (\d+)"),
        grab(t, r"^rows per batch:\s+median (\d+)") + " / " + grab(t, r"^rows per batch:\s+median \d+, max (\d+)"),
        grab(t, r"^steady per file:.*?p50 ([\d.]+) s"),
        grab(t, r"^steady per file:.*?p95 ([\d.]+) s"),
        grab(t, r"^steady per file:.*?max ([\d.]+) s"),
        grab(t, r"^last minute per file:.*?p95 ([\d.]+) s"),
        grab(t, r"^batch duration:.*?p95 ([\d.]+) s"),
        f"{spark.group(1)} / {spark.group(2)} / {spark.group(3)}" if spark else "?",
        spark.group(4) if spark else "?",
        f"{db.group(1)} / {db.group(2)}" if db else "?",
        db.group(3) if db else "?",
        gen,
        verdict,
    ]


def main(labels: list[str]) -> int:
    head = ["step", "asked /s", "achieved /s", "achieved %", "pipeline rows/s",
            "files/batch med / max", "rows/batch med / max", "p50 s", "p95 s", "max s",
            "last-min p95 s", "batch p95 s", "spark CPU % med / p95 / max",
            "spark mem max MiB", "db CPU % med / max", "db mem max MiB", "gen CPU % med",
            "verdict"]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for label in labels:
        print("| " + " | ".join(row(label)) + " |")

    print()
    print("Time split per batch, from the job log (median / max, ms; batch took in s)")
    print()
    parts = (("driver", r"^driver \(read"), ("write", r"^write \(stage"),
             ("recount", r"^recount \(count"), ("metrics+commit", r"^metrics \+ commit"),
             ("batch took s", r"^batch took \(s"))
    print("| step | batches | " + " | ".join(p for p, _ in parts) + " |")
    print("|" + "---|" * (len(parts) + 2))
    for label in labels:
        t = (STEPS / f"{label}_results.txt").read_text(encoding="ascii")
        cells = []
        for _, pat in parts:
            m = re.search(pat + r".*?median ([\d.]+) m?s, max ([\d.]+) m?s", t, re.M)
            cells.append(f"{m.group(1)} / {m.group(2)}" if m else "?")
        print(f"| {label} | {grab(t, r'^batch lines found:\s+(\d+)')} | " + " | ".join(cells) + " |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
