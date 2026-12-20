# Improvement beyond the brief: a "carts filling, purchases not" alert

## The problem it solves

During a promotion, if checkout or payment breaks, shoppers keep adding to carts but revenue stops. The freshness alert alone does not detect that business failure. The freshness alert stays quiet, because the pipeline is fine: files land and become queryable on time. The scoreboard still looks busy, because views and cart adds keep counting. Nana loses sales and nobody is told, until someone happens to look at the revenue column and notices it is flat.

## What I built

`jobs/tools/cart_alert.py`, a small alert that reads the scoreboard Nana already has (`scoreboard_by_minute`: revenue and cart value per minute, on-time events only) and emails the on-call data engineer when shoppers are still adding to carts but purchases have fallen far below their usual share of the cart value.

- **Every 60 s** it compares a 15-minute window W (the 15 complete minutes ending 1 minute before now) with a baseline B (the same UTC day's earlier minutes; at least 30 of them, otherwise `WARMING_UP`).
- **FIRE** (one email) when shoppers are still adding (cart value in W at least 0.8 x B's average per 15 minutes), the revenue / cart value ratio in W is under half of B's, and W has at least 30 add-to-cart events (noise floor).
- **RESOLVED** (one email) after 2 checks in a row with the ratio back to at least 0.75 x B's; between 0.5 and 0.75 it holds, so it doesn't flap. At most one reminder every 30 minutes while it lasts. No data in W (job down): `NO_DATA`, no email; that is the freshness alert's job.
- **The email** says what is happening, since when, W's cart value, revenue and ratio against B's, the **estimated revenue missing in W** in GHS (ratio(B) x cart value(W) - revenue(W)), who acts (the on-call data engineer, who calls whoever runs checkout and payments) and the first step (confirm checkout and payment work, then `status.py` to rule out the pipeline).
- It runs in its own container (`kloudkart_cart_alert`), keeps its state in a JSON file in the checkpoints volume (written atomically, so a restart does not re-fire), logs every status change, has database and SMTP timeouts, and has `--once` (one check, nothing sent) and `--now` (evaluate at a given time). It reuses the freshness alert's SMTP sender, logging and atomic-write code; `freshness_alert.py` changed only to expose those two helpers, and its 32 tests still pass.
- The decision is a pure function over numbers (`evaluate`, `decide`), separate from the SQL (`fetch`).
- **Tested:** 37 unit tests (`jobs/tests/test_cart_alert.py`: normal, flash sale, broken checkout, recovery after 2 checks only, flapping around 0.6, reminder timing, warming up, no data, noise floor, restart, division by zero, refused emails). Plus a test against the real database and the real Mailpit (`jobs/tests/test_cart_alert_db.py`) on 1999 scoreboard rows inside a transaction that is rolled back: a normal hour, 20 minutes of broken checkout (13:00 to 13:19), then recovery. One check per simulated minute gave exactly 2 emails: FIRE at 13:09:30, 9.5 minutes after checkout broke, and RESOLVED at 13:32:30, 12.5 minutes after it was fixed. The tables were unchanged afterwards (`evidence/phase8/improvement/`).
- Documented in `runbook.md`, "Cart alert: carts filling, purchases not".

## What it is worth to Nana

On the live feed left running for the drills (today's normal rate), the scoreboard's revenue over the first 9 complete minutes (22:15 to 22:23 UTC on 2026-12-20) was GHS 882,944.09: GHS 98,104.90 per minute on average (GHS 67,158 to 131,644 per minute), which extrapolates to about **GHS 5.89 million per hour** (882,944.09 / 9 x 60 = 5,886,293.93; `evidence/phase8/drill_ready/07_per_minute.txt`). That is 9 minutes of one simulated cohort, not a measured day.

At this simulated traffic, an unnoticed hour of broken checkout puts up to about GHS 5.9 million of illustrative sales at risk; this is not measured lost revenue. In the database test, the alert fired 9.5 minutes after checkout broke. Its email also gives the on-call engineer an estimate of the revenue missing so far, in GHS, so the call to the checkout owner starts with a number.

## What it cost

- **Code:** `jobs/tools/cart_alert.py`, two test suites, and two reusable helpers exposed by `freshness_alert.py`; see `evidence/phase8/tests/README.md` for the recorded test results.
- **Running:** one more small container (`kloudkart_cart_alert`, the Spark image running one Python process, idle between checks), and one read-only query per minute. `--once` (connect + query) took 0.164 to 0.187 s on the empty tables (`evidence/phase8/improvement/once_empty_tables.txt`) and 0.160 to 0.197 s on the live tables after 10 minutes of feed (`evidence/phase8/drill_ready/06_cart_alert_once_10min.txt`). The query only reads the current UTC day's minutes; it has not been timed late in a full day.
- **How far normal is from the line:** over those 9 live minutes, revenue / cart value per minute was min 0.1785, median 0.2536, max 0.4305. The FIRE line is 0.5 x the baseline's ratio, about 0.13, so even the lowest normal minute was well above it. The rule compares 15-minute sums, which vary less than single minutes.
- **Limits, honestly:**
  - The thresholds (0.8, 0.5, 0.75, 30 cart adds, 30 baseline minutes) were chosen, not tuned on a real broken checkout. The only broken checkout it has seen is the simulated one in the database test.
  - The saved test covers short simulated runs; it does not establish a full-day false-alarm rate.
  - Purchases that arrive after the window was read lower ratio(W) slightly. The skipped minute only reduces that.
  - After a long partial breakage (revenue down but not to 0), the broken minutes become part of the baseline and lower it, so it can resolve while revenue is still below normal. A complete stop can't resolve that way.
  - In the first 30 minutes of each UTC day it says `WARMING_UP` and can't fire.
  - It counts baseline minutes that have any data. The live run showed that minutes before the feed started get sparse data from events the generator back-dates (24 such minutes, 21:50 to 22:13). So after a fresh start it leaves `WARMING_UP` after about 22 minutes of real feed rather than 30, and those sparse minutes lower the baseline's average cart value. The ratio, which drives the FIRE line, hardly moves, because it is weighted by money. Counting only minutes with a minimum number of events would fix this; not built.
