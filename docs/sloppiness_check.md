# Pre-submission sloppiness check

Static review of all tracked files against checklist items 1-21; no Docker or database tests run. Code and raw captured output are unchanged. Counts group related occurrences: 39 fixed, 12 reported.

- README.md:53: Added missing cart-alert suites and Mailpit test dependency. fixed.
- README.md:22: Made named volumes explicit; .env.example uses host folders. fixed.
- README.md:59: Made build/init/test/job/feed/check/stop order explicit. fixed.
- README.md:191: Made all map entries consistent links to existing files or folders. fixed.
- README.md:214: Explained empty directory markers and package initializer. fixed.
- memo_to_nana.md:9: Labelled simulated figures and money illustrative. fixed.
- memo_to_nana.md:36: Added the numeric source map; memo stays within 550 words. fixed.
- data_findings.md:36: Changed completed choices from open items to implemented decisions. fixed.
- data_findings.md:139: Removed unsupported claim that daily totals match Finance. fixed.
- data_findings.md:192: Corrected the claim that omitted seconds move events into another minute. fixed.
- data_findings.md:194: Anchored the day/month inference to the sample date, not today. fixed.
- data_findings.md:5: Labelled financial findings illustrative. fixed.
- data_findings.md:244: Moved the oversized sequence-number explanation out of its cell. fixed.
- decisions/ADR-001-write-each-batch-in-one-transaction.md:86: Replaced planned cost measurement with sourced Phase 7 results. fixed.
- decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md:85: Replaced unmeasured flash-sale status with measured latency and recount cost. fixed.
- decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md:100: Replaced the stale promise to add the stop-before-switch rule. fixed.
- decisions/ADR-003-late-data-handling.md:76: Corrected finality: on-time landing plus delayed processing can revise old minutes. fixed.
- decisions/ADR-004-is-spark-justified.md:43: Distinguished busy elapsed time, including database waits, from CPU use. fixed.
- decisions/ADR-004-is-spark-justified.md:52: Qualified the CPU inference and identified whole-container measurements. fixed.
- decisions/ADR-004-is-spark-justified.md:51: Made capacity arithmetic explicit with rounded inputs. fixed.
- decisions/ADR-004-is-spark-justified.md:67: Showed the unrounded divisor behind x100 cleaning cost. fixed.
- improvement.md:5: Removed the stale claim that nothing detects checkout failure. fixed.
- improvement.md:22: Used the unrounded total for hourly extrapolation. fixed.
- improvement.md:24: Changed asserted revenue loss to illustrative sales at risk. fixed.
- improvement.md:28: Replaced drifting code-line counts with stable test references. fixed.
- latency_report.md:15: Corrected Engine-versus-Desktop version and sourced runtime pins. fixed.
- load_test_report.md:15: Corrected Engine-versus-Desktop version and sourced runtime pins. fixed.
- load_test_report.md:101: Corrected driver-largest-at-every-step claim; recount dominates x10/x20. fixed.
- load_test_report.md:125: Completed the cut-off recovery sentence from x3 evidence. fixed.
- load_test_report.md:21: Moved two oversized cells into adjacent notes. fixed.
- runbook.md:108: Moved oversized STUCK instructions out of the table. fixed.
- evidence/phase5/runbook_cold_test/attempt_1_invalid/oncall_log.md:34: Moved six oversized cells into notes; observations retained. fixed.
- evidence/phase5/runbook_cold_test/attempt_2/oncall_log.md:23: Moved nine oversized cells into notes; observations retained. fixed.
- evidence/phase5/runbook_cold_test/attempt_2/README.md:56: Explained historical runbook gaps and distinct outage timing measures. fixed.
- evidence/phase7/README.md:38: Explained raw busy-time labels and rounding; captured output unchanged. fixed.
- evidence/phase9/memo_number_sources.md:3: Replaced fragile line locators, removed obsolete memo rows and updated money source. fixed.
- docs/decision_log.md:119: Resolved ambiguous stub status and completed phase/runbook wording. fixed.
- docs/decision_log.md:459: Aligned clean-rebuild status with the submitted limitation. fixed.
- postmortem.md:166: Added a complete closing sentence after the drill evidence checklist. fixed.
- jobs/tools/profile_feed.py:147: Function-local ctypes/select/struct imports support optional Linux watching; retained. reported.
- jobs/tools/profile_feed.py:1058: Function-local Decimal import has no documented dependency reason; style finding. reported.
- jobs/tools/freshness_alert.py:187: Database-only imports are deferred here and in cart_alert/reconcile/rebuild_scoreboard/status; supports dependency-free pure checks. reported.
- event_generator.py:345: Optional queue producer uses a lazy import; kafka-python is not installed by the Dockerfile; stretch remains unimplemented. reported.
- jobs/common/config.py:71: Landing/checkpoint absolute defaults are overridable by environment and CLI; fixed container paths remain in Compose. reported.
- jobs/tools/freshness_alert.py:101: Alert state/log defaults are fixed /opt paths with CLI overrides; cart_alert has the same pattern. reported.
- scripts/run_load_step.sh:22: Fixed container paths/commands also occur in wait_drained.sh and profile_feed.py:1107; not derived from path config. reported.
- scripts/phase7_step_summary.py:261: 30-second/300-second/90-percent rules are inline literals rather than shared constants. reported.
- scripts/phase7_step_summary.py:288: Re-running a label appends another results block; potential duplicate-summary evidence on rerun. reported.
- sql/checks/phase6_latency.sql:25: Forced-stop timestamp is fixed to the saved run; another run requires editing it as documented. reported.
- evidence/phase6/resources_summary.py:20: Windows/container names are fixed for the archived sample, not a general rerun summarizer. reported.
- docker-compose.yml:18: Comment describes host-folder mode; measured setup uses volumes and an in-container generator; config left unchanged. reported.

Checked without additional findings: Markdown ASCII; existing relative link targets; duplicate rows within each table; complete ADR/report endings; required deliverables and ADR-004 title; matching baseline/replay/late-limit figures; version provenance; BOM and password checks. Historical run timings and 1999 test fixtures are intentional. The unrun live drills, omitted clean rebuild and unimplemented queue stretch remain explicit limitations.
