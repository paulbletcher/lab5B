# Memo to Nana

**From:** Abraham
**Date:** 2026-12-21
**Subject:** Live shopper numbers: evidence and checks before the fashion sale

## What I found

Test figures below are simulated and illustrative.

**Re-sent files are safe: yes, for event records and scoreboard counts alike.** Event records: every event carries its own ID; a second copy is turned away, whatever the file is called. Scoreboard: each minute's counts are recounted from accepted events and replaced, never added to, so a re-sent file changes nothing. Proof: re-sending 30 files (2,291 events) added 0; the scoreboard stayed identical.

**Fresh enough:** files can be queried about 5 seconds after landing, 95 in 100 within about 7 seconds; your bar is 30.

**Right size:** today's feed is about 26 events a second; tripling plus a flash sale is about 158. It kept up with 2,640. It runs on one ordinary machine with no cloud cost: keep it; reconsider near 1,000 a second.

**Alerts:** stale numbers bring one email within about 30 to 45 seconds and one when cleared; a tripled-traffic flash sale test sent none. The on-call data engineer acts, starting with the runbook's health check.

**Extra:** a "carts filling, purchases not" alert. In a test it emailed 9.5 minutes after checkout broke, with up to about GHS 5.9 million an hour of sales at risk.

**Late and broken data:** events over 30 minutes late stay in the day's totals but off the live scoreboard (22 of 4,596 in the re-send test). Rows with unreadable prices are held aside for review, not counted (109 blank or unreadable, 89 junk, in my first look). Both affect "a day's purchases must match Finance exactly".

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live queries under 30 seconds | Done | `evidence/phase6/` |
| Trustworthy numbers, nothing counted twice | Done; Finance match unchecked | `data_findings.md`, `evidence/phase4/` |
| Survives out-of-order and re-sent files | Done | `decisions/`, `evidence/phase4/` |
| Proof from a real run | Done | `evidence/phase5/`, `evidence/phase6/` |
| Per-category scoreboard every minute | Done | `evidence/phase4/` |
| Hearing when numbers go stale | Done | `runbook.md`, `evidence/phase6/` |
| Improvement: cart alert | Built and tested | `improvement.md` |
| Surviving a crash and a scoreboard change | Rehearsed; examiner's drill not yet run | `postmortem.md`, `evidence/phase5/` |

Sources for the figures: `evidence/phase9/memo_number_sources.md`.

## What I recommend

1. **By 2027-01-08 (Finance and me):** compare one real day's purchases with Finance.
2. **By 2026-12-23 (you):** name who receives the alerts.
3. **First real promotion (me):** tune the cart alert.
4. **Now (me):** keep the folder feed; no message queue needed.

## What I could not stand behind

- The two live drills (a crash; a scoreboard change): both rehearsed with evidence, including a recovery by someone using only the written instructions; not yet run by the examiner.
- **Matching Finance exactly:** no real Finance figures to compare; test data is simulated, so money figures are illustrative.
- **The full row-by-row check** fits about one day of feed at a time on this machine.
- **The cart alert's thresholds** are chosen, not tuned on a real promotion.
- **If an alert process stops, nothing warns about it**; on-call checks it every shift.
