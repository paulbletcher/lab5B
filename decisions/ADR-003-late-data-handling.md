# ADR-003: Leave events more than 30 minutes late off the scoreboard, measuring lateness from when the file landed

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Abraham

## Context

The scoreboard counts events in the minute the shopper acted (`event_time`), not the minute the file arrived (`sql/030_scoreboard.sql`). Some events arrive long after they happened. From the Phase 1 profile (`data_findings.md`, finding 7), lateness is the gap between a file's timestamp and its events' timestamps. The 31,158 valid events break down as:

| Delay | Events |
| --- | ---: |
| 0-30 seconds | 29,738 |
| 30 seconds - 2 minutes | 388 |
| 2-30 minutes | 904 |
| over 1 hour (up to 30 hours) | 128 |

The median is 13 seconds, p95 is 25 seconds and p99 is 20 minutes. No event fell between 30 and 60 minutes.

Two needs pull against each other:

- **The analyst wants stable numbers.** A minute that has been on screen should not keep changing, especially not yesterday's minutes.
- **Finance must match exactly.** A day's purchases must equal Finance's figure, so no valid event may be lost.

The brief asks for a lateness threshold, chosen from this distribution, and a decision on what happens to events older than it.

The scoreboard is recounted from `raw_events` (ADR-002), not kept in Spark's state. So a threshold here does not exist to limit memory, as a Spark watermark does. It is purely a business rule about when a minute is final.

`raw_events` stores both `event_time` and `file_landed_at` (the file's modification time). Phase 1 confirmed both are in the same clock (UTC): the median gap is 13 seconds.

## Decision

1. **How lateness is measured:** `file_landed_at - event_time`, from when the file landed, **not** from when the job processed it.
2. **The limit:** an event more than **30 minutes** late is too late for the scoreboard. Exactly 30 minutes is on time.
3. **What happens to a too-late event:**
   - It is inserted into `raw_events` as normal, so daily totals and Finance's figure include it.
   - It is left off the scoreboard. The recount query only counts on-time rows, and too-late rows touch no minute.
   - It is counted in `rows_too_late` in `pipeline_metrics` and `pipeline_file_metrics`, so it is never left out silently. It is part of `rows_inserted`, not a fourth bucket, and the database enforces `rows_too_late <= rows_inserted`.
4. **Where the 30 minutes lives:** one constant, `LATE_THRESHOLD` in `jobs/common/config.py`. It is not a command-line option, because the live update, the Drill 2 rebuild and the reconcile check must all use the same value. Changing it is a code change followed by a scoreboard rebuild.

Why 30 minutes:

- It keeps everything up to and beyond p99 (20 minutes).
- In Phase 1 it left out 128 of 31,158 events (0.41%), all of them more than an hour late.
- Since nothing fell between 30 and 60 minutes, any limit in that range gives the same result on this feed. 30 is the smallest, so minutes become final soonest.

## Alternatives considered

### Alternative A: no limit

- **How it would work:** every event is counted in its own minute however late it is.
- **Why it is attractive:**
  - The scoreboard would always equal `raw_events` exactly, with nothing to explain.
  - The recount design makes it cost nothing extra.
- **Why rejected:**
  - Any minute could change at any time. An event 30 hours late would change yesterday's numbers, so the analyst could never treat a minute as final.
  - Daily totals for Finance come from `raw_events` either way, so the scoreboard gains nothing for Finance by counting these events.

### Alternative B: count very late events in the minute they arrived

- **How it would work:** an event over the limit is counted in its file's landing minute instead of its own.
- **Why it is attractive:** every event still appears on the scoreboard, and old minutes never change.
- **Why rejected:**
  - It would show yesterday's purchase as happening now: a wrong number that looks right.
  - During a promotion it would also mix old activity into the live minutes Nana is watching.

### Alternative C: measure lateness from processing time

- **How it would work:** too late if the job processes the event more than 30 minutes after `event_time`.
- **Why it is attractive:** it needs only the event time and the clock.
- **Why rejected:** an outage of our own job would throw sales off the scoreboard. After an hour's downtime (Drill 1), every file that landed on time during the outage would look an hour late. Measuring from landing makes our own outages cost Nana nothing.

## Consequences

- **What this buys:**
  - **Lateness is fixed at landing.** Events landing over 30 minutes after their event time stay off the scoreboard. A file that landed on time but was processed late can still revise an old minute (including yesterday's).
  - **No event is lost.** Too-late events stay in `raw_events` for Finance and are counted per batch and per file.
  - **The rule survives a rebuild.** It is a condition on two stored columns, so the Drill 2 rebuild applies exactly the same rule as live running.
  - **Proven on a real run** (`evidence/phase4/`, 2026-12-20):
    - 22 of 4,596 loaded events (0.48%) were too late: 20 views 3-30 hours late and 2 cart adds 17-19 hours late. None fell between 30 and 60 minutes, matching Phase 1.
    - The too-late count was the same by the rule in `raw_events` and in both metrics tables (22 each).
    - 4,596 loaded events = 4,574 on the scoreboard + 22 too late.
- **What this costs:**
  - The scoreboard leaves out about 0.4-0.5% of events, all more than an hour late. The scoreboard and `raw_events` therefore differ by exactly the too-late count. `sql/checks/phase4_checks.sql` (section 3) checks this, and `jobs/tools/reconcile.py` (check 5b) states it in the reconciliation against the feed (`evidence/phase5/reconcile_phase4_data.txt`).
  - Minutes up to 30 minutes old can still change (about 4% of events arrive 30 seconds to 30 minutes late: 1,292 of 31,158 in Phase 1, 4.3% in the proof run). That is the price of counting events in the minute they happened.
- **What it costs the client if I am wrong:**
  - If a real feed had many events 30-60 minutes late, for example a mobile app that syncs every 45 minutes, they would vanish from the live scoreboard and its funnel would look worse than it is. `rows_too_late` and the lateness bands in `sql/checks/phase4_checks.sql` would show it.
  - Daily totals would still be right.
- **What would make me revisit this:**
  - A rising `rows_too_late` share, or events appearing in the 30-60 minute band.
  - Nana's team asking for late events on the scoreboard.
  - Clocks that can no longer be assumed to agree, if the files and the database ever ran on different hosts.

## What this survives

- **An outage of our own job (Drill 1):** lateness is measured from landing, so files that landed on time are counted however long the job was down. A database test processes an on-time file two hours later and shows it is counted.
- **A re-upload of old files:** their events look hours late, because the file is new and the events are old. But they are duplicates, so they never reach the scoreboard. Proof run: replay batches recounted 0 minutes.
- **A Drill 2 rebuild:** the same rule, from the same stored columns, gives the same scoreboard.
- **An event exactly 30 minutes late:** counted, the same in Python and SQL (unit and database tests).
- **An event timed after its file landed (negative lateness):** counted as on time. None occurred in the proof run.
- **Not covered:** an event with a wrong `event_time` that still parses, for example a device clock off by hours. It is placed in the wrong minute or treated as late. Nothing in the feed can detect it.
