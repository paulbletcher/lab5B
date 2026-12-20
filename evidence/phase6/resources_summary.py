"""Summarise evidence/phase6/docker_stats.txt: CPU % and memory of the spark
and db containers, median and max, per window of the run. Stdlib only.

    python evidence/phase6/resources_summary.py > evidence/phase6/resources_summary.txt

Windows (UTC, from evidence/phase6/timeline.txt and job_log.txt):
  steady state   T0 19:56:12 (generator start) to 20:08:16 (stop requested)
  job down       20:08:16 to 20:10:02 (restart: 'starting raw_events_v1')
  catch-up       20:10:02 to 20:11:02 (restart + 60 s; the catch-up batch
                 committed at 20:10:13)
  after restart  20:11:02 to 20:16:15 (generator finished)
"""

import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
WINDOWS = [
    ("steady state", "19:56:12", "20:08:16"),
    ("job down", "20:08:16", "20:10:02"),
    ("catch-up", "20:10:02", "20:11:02"),
    ("after restart", "20:11:02", "20:16:15"),
]
CONTAINERS = {"lab5b-spark-1": "spark", "kloudkart_analytics": "db"}
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}


def mib(text):
    m = re.match(r"([\d.]+)(\w+)", text)
    return float(m.group(1)) * UNIT[m.group(2)]


def main():
    samples = []                     # (hh:mm:ss, name, cpu %, mem MiB)
    t = None
    for line in (HERE / "docker_stats.txt").read_text(encoding="ascii").splitlines():
        if line.startswith("# 20"):
            t = line[13:21]
        elif line and not line.startswith("#"):
            name, cpu, used, _slash, _limit = line.split()
            if name in CONTAINERS:
                samples.append((t, CONTAINERS[name], float(cpu.rstrip("%")), mib(used)))
    times = sorted({s[0] for s in samples})
    print(f"docker_stats.txt: {len(times)} sample times, {times[0]} to {times[-1]} UTC")
    gaps = [int(b[:2]) * 3600 + int(b[3:5]) * 60 + int(b[6:]) -
            (int(a[:2]) * 3600 + int(a[3:5]) * 60 + int(a[6:])) for a, b in zip(times, times[1:])]
    print(f"interval between samples: median {statistics.median(gaps)} s, "
          f"min {min(gaps)} s, max {max(gaps)} s")
    print("CPU %: 100 % = one CPU (the spark container is limited to 2 CPUs = 200 %).")
    print("The spark container also runs the generator.")
    print()
    print(f"{'window':<15}{'container':<11}{'n':>3}{'CPU med %':>11}{'CPU max %':>11}"
          f"{'mem med MiB':>13}{'mem max MiB':>13}")
    for label, start, end in WINDOWS:
        for c in ("spark", "db"):
            rows = [s for s in samples if s[1] == c and start <= s[0] < end]
            if not rows:
                print(f"{label:<15}{c:<11}{0:>3}")
                continue
            cpu = [r[2] for r in rows]
            mem = [r[3] for r in rows]
            print(f"{label:<15}{c:<11}{len(rows):>3}{statistics.median(cpu):>11.2f}"
                  f"{max(cpu):>11.2f}{statistics.median(mem):>13.1f}{max(mem):>13.1f}")
    print()
    print("Samples in the catch-up window:")
    for s in samples:
        if "20:10:02" <= s[0] < "20:11:02":
            print(f"  {s[0]} {s[1]:<6} CPU {s[2]:.2f} %  mem {s[3]:.1f} MiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
