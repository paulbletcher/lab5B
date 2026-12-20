# memo_to_nana.md: where every number comes from

Sources are located by named sections or quoted text rather than changing line numbers. "Rounded" means the memo says "about" a figure the source gives more precisely.

| Memo says | Source file | Locator | Source text |
|---|---|---|---|
| 30 files re-sent | `evidence/phase4/replay_run.txt` | Named section or quoted text | `re-uploading 30 file(s) that already landed once` |
| 2,291 events | `decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md` | Named section or quoted text | `replay of 30 of them (2,291 rows)`; also the sum of `evidence/phase4/stream_job_log.txt` lines 110, 124, 133: 748 + 989 + 554 = 2,291 |
| added 0 | `evidence/phase4/stream_job_log.txt` | Named section or quoted text | `0 inserted + 748 duplicate`, `0 inserted + 989 duplicate`, `0 inserted + 554 duplicate` |
| scoreboard identical | `evidence/phase4/fingerprint_compare.txt` | Named section or quoted text | `IDENTICAL` (133 cells, 4574 events, same fingerprint, lines 8 and 15) |
| about 5 seconds; 95 in 100 within about 7 seconds (rounded) | `latency_report.md` | Named section or quoted text | steady state: median 5.07 s, p95 7.33 s |
| 30-second bar; 30 seconds | `latency_report.md` | Named section or quoted text | `within 30 seconds of landing` |
| about 26 events a second (rounded) | `decisions/ADR-004-is-spark-justified.md` | Named section or quoted text | `26.38 events per second` |
| about 158 (tripling plus a flash sale) | `decisions/ADR-004-is-spark-justified.md` | Named section or quoted text | `x3 + flash sale \| 158` |
| 2,640 | `decisions/ADR-004-is-spark-justified.md` | Named section or quoted text | `x100 \| 2,640 \| 12.00 s \| OK` |
| near 1,000 a second | `decisions/ADR-004-is-spark-justified.md` | Named section or quoted text | `a sustained rate near 1,000 events per second` |
| one email within about 30 to 45 seconds | `latency_report.md` | Named section or quoted text | measured 31.6 s and 33.2 s; `The most it can be is threshold + check interval = 30 + 15 = 45 s` |
| one email when it clears | `latency_report.md` | Named section or quoted text | `Emails: exactly 2, 1 FIRING and 1 RESOLVED` |
| tripled-traffic flash sale test sent none | `decisions/ADR-004-is-spark-justified.md` | Named section or quoted text | `0 emails outside the planned stop` (x1, x3, x3 + flash sale) |
| on-call data engineer, health check first | `runbook.md` | Named section or quoted text | `The on-call data engineer. First run status` |
| 9.5 minutes after checkout broke | `improvement.md` | Named section or quoted text | `FIRE at 13:09:30, 9.5 minutes after checkout broke` |
| about GHS 5.9 million an hour, simulated traffic | `improvement.md` | Named section or quoted text | `What it is worth to Nana`: 882,944.09 / 9 x 60 = 5,886,293.93 GHS/hour; simulated sales at risk |
| over 30 minutes late | `decisions/ADR-003-late-data-handling.md` | Named section or quoted text | `Leave events more than 30 minutes late off the scoreboard` |
| 22 of 4,596 | `evidence/phase4/checks_after_replay.txt` | Named section or quoted text | `4596 \| 4574 \| 22` (raw_events rows, scoreboard sum, too late); line 37: 22 events, 0.48 % |
| 109 blank or unreadable prices | `data_findings.md` | Named section or quoted text | F-10: 109 distinct rows with missing prices |
| 89 junk prices | `data_findings.md` | Named section or quoted text | `GHS 240.00` (49) and `1,240.00` (40): 49 + 40 = 89; also `docs/decision_log.md`, decision 3.4, `about 89 real events` |
| about one day of feed at a time | `runbook.md` | Named section or quoted text | `reconcile fits about one day of today's feed next to a running job` |
| thresholds chosen, not tuned | `improvement.md` | Named section or quoted text | `were chosen, not tuned on a real broken checkout` |
| nothing warns if an alert stops; checked every shift | `runbook.md` | Named section or quoted text | `nothing alerts ... Check it is running at the start of every shift` |
| two live drills | `runbook.md` | Named section or quoted text | `## Drill 1: the job died`, `## Drill 2: a change the checkpoint can't absorb` |

Not measured figures (dates):

| Memo says | What it is |
|---|---|
| Date 2026-12-21 | Memo date, set in the Phase 9 instructions |
| By 2027-01-08 | Proposed deadline for the Finance comparison (before the fashion sale, which the brief puts five weeks after 2026-12-17) |
| By 2026-12-23 | Proposed deadline for naming the alert recipient |

The dates are labelled as administrative or proposed, rather than measured results.
