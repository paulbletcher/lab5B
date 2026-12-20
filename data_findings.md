# Data findings - Kloud Kart shopper-event feed

## Summary

**Status:** Phase 1 complete. Items marked **DECISION** are judgement calls, all confirmed on 2026-12-18. Every figure below comes from the evidence files listed under "How this was produced". The feed is simulated; all monetary amounts and purchase impacts are illustrative. Finding F-NN is the "finding N" cited in the code and the decision log (`docs/decision_log.md`).

The most dangerous finding is how the errors combine. A careless load of purchases would give 705 purchases and GHS 2,288,485, which is **+20.7%** against the corrected **867 purchases, GHS 1,895,954.49**. Errors of +170%, +49% and -46% partly cancel each other out. The result is wrong but looks believable, so nobody would question it until Finance's figure disagreed.

### How this was produced

- **Feed:** `event_generator.py --cohort cohort_1`, a normal 20-minute run (400 files), followed by `--replay` (200 files re-uploaded, as in last month's outage). That gives 600 files in total.
- **Tools:** `jobs/tools/profile_feed.py`, run inside the Spark container.
  - `--columns` describes every column with no rules applied. That is how each problem was first spotted. Output: `evidence/phase1/first_look.md`.
  - The default mode measures each problem and puts every row into exactly one bucket. It also tests whether `checkout` is a purchase, and measures the revenue impact of each problem one at a time. Output: `evidence/phase1/profile.md`.
  - `--watch` reports how each file appears in the folder. Two runs:
    - **Polling every 50 ms**, during the main run. It caught nothing, because each write finishes faster than the polling interval. Output: `evidence/phase1/watch_polling.md`.
    - **Linux file-event notifications (inotify)**, during a separate 5-minute run into a scratch folder. Output: `evidence/phase1/watch.md`.
- **Time check:** the median gap between a file's timestamp and its events' timestamps is 13 seconds. That confirms both are in the same clock (UTC), so the lateness figures below can be trusted.

### What a careless load would do to purchase revenue

Source: `evidence/phase1/profile.md`, section "Revenue impact of each problem, one at a time". These figures cover purchases only. Each line changes one thing and compares the result with the corrected figure: duplicates removed, all purchase spellings counted, pesewas converted, bad rows excluded. Corrected: **867 purchases, GHS 1,895,954.49**.

| If this is not handled | Revenue effect | Purchases |
| --- | ---: | ---: |
| Prices in pesewas (GHp) read as cedis | **+GHS 3,229,029 (+170.3%)** | same count |
| Duplicates counted (re-upload and in-file copies) | **+GHS 928,491 (+49.0%)** | +445 |
| Only the exact word `purchase` counted | **-GHS 881,275 (-46.5%)** | -413 |
| Zero or negative quantities kept | -GHS 20,712 (-1.1%) | +6 |
| Junk prices (`GHS 240.00`, `1,240.00`) accepted | +GHS 240 | +1 |

**Combined naive load:** 705 purchases, GHS 2,288,485, which is **+20.7%**.

The profiler's "corrected" figure is GHS 240 higher than the one above because it accepted one purchase with a junk `GHS 240.00` price. That shows how easily junk prices slip in.

### Judgement calls and implemented decisions

1. **DECISION** items confirmed on 2026-12-18: `checkout` counts as a purchase, category comes from product ID, unknown products are kept and flagged, blank sessions are kept, Lagos is kept.
2. The scoreboard lateness threshold is 30 minutes (`decisions/ADR-003-late-data-handling.md`).
3. The settler waits until a file is unchanged for 2 seconds before exposing it to the reader (F-09; decision 3.1 in `docs/decision_log.md`).

## Reconciliation

Every data row of the 600 files, top to bottom (`evidence/phase1/profile.md`):

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Data rows read | 47,675 | | 600 files (100.00%) |
| Duplicate: exact copy of an earlier row | 16,209 | -16,209 | 34.00%. 15,979 come from an earlier file, almost all of them the re-upload. Another 230 are copies inside the same file (F-02). |
| Duplicate: event ID reused on a copied row | 102 | -102 | 0.21% (F-04) |
| Quarantine (cannot be used as is) | 487 | -487 | 1.02%. By first reason: quantity zero or negative 172, price missing or unreadable 109, invalid event time 88, row with too few fields 118 (F-10). Together these come to 487. |
| Clean (usable after normalising) | 30,877 | | 64.77% |

**The pipeline quarantines more rows than this profile, on purpose.** The profile accepted the junk prices `GHS 240.00` (49) and `1,240.00` (40) (F-05). The pipeline holds them aside as `invalid_price` (decision 3.4), so on the same feed its quarantine exceeds 487 by the distinct rows with a junk price. In the Phase 3 evidence run (90 files, 7,009 rows read = 4,596 inserted + 2,329 duplicate + 84 quarantined), 33 of the 84 quarantined rows are `invalid_price` (`evidence/phase3/checks.txt`, sections 1 and 5). That count covers missing and junk prices together; the evidence does not split them.

## Findings, ranked by risk

### F-01: Prices in pesewas, labelled `GHp` - Severity: High

- **What it is:** some prices are in pesewas (1/100 of a cedi), labelled `GHp`.
- **How I detected it:** the `currency` column has two values, `GHS` (47,036) and `GHp` (544). `unit_price` reaches 608,335, and its shapes include `99999` and `999999` with no decimals. **Proof it is pesewas:** dividing by 100 matches the product's usual GHS price in 356 of 356 cases where the product is known.
- **Scale:** 363 distinct rows.
- **Effect on the client's number:** +170% purchase revenue, the largest single error.
- **What I did about it:** when currency is `GHp`, divide the price by 100 and store it in cedis, keeping the original value for audit.
- **Residual risk:** a `GHp` price that is not whole pesewas is quarantined as `invalid_price` rather than rounded (decision 3.4).

### F-02: Duplicate rows: re-uploads and in-file copies - Severity: High

- **What it is:** whole files re-uploaded under new names, and rows copied inside a file.
- **How I detected it:**
  - 200 of 600 files are byte-for-byte identical to an earlier file, with new names and new arrival times.
  - `event_id` has 47,675 values but only 31,324 distinct.
  - 22% of files also contain copies of their own rows.
- **Scale:** 16,209 rows (34%). 15,979 are copies from earlier files and 230 are copies inside the same file.
- **Effect on the client's number:** +49% revenue and +445 purchases, and every scoreboard count inflated. This is exactly the double-counting Nana fears most.
- **What I did about it:** `event_id` is the primary key in `raw_events`, with `INSERT ... ON CONFLICT DO NOTHING`. The scoreboard is built only from rows actually inserted (Phase 4). File names cannot be used to spot re-uploads, because re-uploads arrive under new names.
- **Residual risk:** a re-sent event that arrives with a new event ID would count as new; nothing in the feed showed that.

### F-03: Purchase spelled four ways, including `checkout` - Severity: High

- **What it is:** `event_type` has 11 values for 3 actions:
  - views: `view`, `View`, `PAGE_VIEW`, `product_view`
  - cart adds: `add_to_cart`, `cart_add`, `AddToCart`
  - purchases: `purchase`, `Purchase`, `PURCHASE`, `checkout`
- **How I detected it:** the column profile of `event_type` (`evidence/phase1/first_look.md`). **DECISION: `checkout` is treated as a purchase.** The evidence, from `profile.md`, section "Is checkout a purchase?":
  - **Quantities follow the purchase pattern.** Of 128 `checkout` rows, 100 have quantity 1, 18 have 2, 6 have 3 and 2 have 5. Views are always 1 apart from the invalid values.
  - **Never alongside another purchase.** 0 of 11,999 sessions contain both a `checkout` and another purchase spelling.
  - **At most one purchase per session.** 879 sessions have exactly 1 purchase-type event of any spelling, and none has more than 1.
  - **It follows a cart add, like a purchase does.** 85.2% of `checkout` events have an add-to-cart earlier in the same session, against 78.8% for the other purchase spellings.
- **Scale:** 15,387 distinct rows use a non-standard spelling.
- **Effect on the client's number:** -46.5% revenue (413 purchases missed). Cart abandonment, Nana's flash-sale signal, would look far worse than it really is.
- **What I did about it:** lowercase the value, then map it to `view`, `add_to_cart` or `purchase`. Any other value is quarantined as an unknown event type.
- **Residual risk:** `checkout` as a purchase is inferred from the data, not confirmed by the web team (see "Could not verify").

### F-04: Old event IDs reused on copied rows - Severity: Medium

- **What it is:** copied rows with an old event ID swapped in.
- **How I detected it:** 102 rows carry an `event_id` already used by a different row. Every one of them is a copy of another row in the same file with an old ID swapped in.
- **Scale:** 102 rows.
- **Effect on the client's number:** if duplicates are only removed by exact matching, these slip through as new purchases or views.
- **What I did about it:** the event-ID key catches 101 of 102. To catch the last one, quarantined rows also keep their `event_id`, and new rows are checked against both tables (Phase 2 design).
- **Residual risk (subtle case):** in 1 row, the reused ID's first owner was itself quarantined. A pipeline that only remembers IDs of clean rows would let the copy in.

### F-05: Junk prices that look valid - Severity: Medium

- **What it is:** price values that are not plain numbers and are not real prices.
- **How I detected it:** the `unit_price` column contains values that are not plain numbers: `GHS 240.00` (49) and `1,240.00` (40). **Proof they are junk:** none of the 88 with a known product match that product's usual price. They are fixed values, not real prices written in another format.
- **Scale:** `GHS 240.00` (49) and `1,240.00` (40).
- **Effect on the client's number:** wrong revenue on any purchase that carries one (GHS 240 in this run). A reader that strips the "GHS" or the comma would accept them without complaint.
- **What I did about it:** quarantine them as an invalid price. Do not reformat them.
- **Residual risk:** the real events behind these rows are missing from the scoreboard counts and revenue; the raw line is kept, so they can be reprocessed (decision 3.4).

### F-06: Category text often names the wrong category - Severity: Medium

- **What it is:** `category` has 4 common values (7,000-9,500 rows each) and 5 rare variants (about 30 each), such as `phones & accessories`, `fashion` and `Groceries ` with a trailing space.
- **How I detected it:** checked against each product's usual category, about **two thirds of the variant rows name the wrong category**. For example, `Groceries ` appears on Appliances products. 23 of the 26 products show up under more than one category, and only because of these variants.
- **Scale:** 154 distinct rows.
- **Effect on the client's number:** total revenue is unaffected, but the scoreboard credits views, cart adds and purchases to the wrong category. Correcting the spelling alone would make this worse, not better.
- **What I did about it:** **DECISION:** take the category from `product_id`, using a product-to-category table built from the feed's consistent rows (26 products, 9001-9026). Only fall back to the category text when the product is unknown and the text is one of the 4 real values.
- **Residual risk:** an unknown product with a variant spelling gets category `unknown` (decision 2.7).

### F-07: Events that arrive late - Severity: Medium

- **What it is:** events that land well after they happened.
- **How I detected it:** lateness is the gap between a file's timestamp and its events' timestamps. Valid events break down as:

  | Delay | Events |
  | --- | ---: |
  | 0-30 seconds | 29,738 |
  | 30 seconds - 2 minutes | 388 |
  | 2-30 minutes | 904 |
  | over 1 hour (up to 30 hours) | 128 |

  The median is 13 seconds, p95 is 25 seconds and p99 is 20 minutes.
- **Scale:** 128 events over 1 hour late (up to 30 hours).
- **Effect on the client's number:**
  - A minute-by-minute scoreboard that closes windows too early never counts about 3% of events.
  - Events up to 30 hours late can belong to yesterday, so "today's purchases" could differ from Finance's day.
- **What I did about it (Phase 4, ADR 0003):** `raw_events` keeps every valid event however late, so late valid events remain available for a daily Finance comparison; an exact Finance match was not verified. The scoreboard uses a lateness threshold based on these figures. A 30-minute threshold covers more than 99.5% of events. Anything later is still stored in raw events and flagged.
- **Residual risk:** events more than 30 minutes late are in the day's totals but not on the live scoreboard.

### F-08: Files without a header row - Severity: Low

- **What it is:** files whose first line is data, not the header.
- **How I detected it:** 11 of 600 files have no header line. Their first line is data.
- **Scale:** 11 of 600 files.
- **Effect on the client's number:** a reader configured with "first line is a header" silently discards one real event per such file, and might treat its values as column names.
- **What I did about it:** do not rely on headers. Read every line as data with a fixed 12-column schema, and drop lines that exactly equal the header text.
- **Residual risk:** none known; the per-file reconciliation counts every line of every file.

### F-09: Files that may be read before they are fully written - Severity: Medium

- **What it is:** a file that is visible under its final name while it is still being written.
- **How I detected it:** the files themselves cannot show this, because by the time you read them they are complete. It has to be caught while files are being written:
  - **Polling missed it.** Checking the folder every 50 ms during the main run saw only 8 of 400 `.partial` temp files and no half-written files. Each write finishes in a few milliseconds, faster than the polling interval.
  - **File-event notifications caught it.** In a 5-minute run, 99 of 100 files appeared by being renamed from a `.partial` file, so they were complete when they became visible. **1 of 100** (`events_000196_...`) was created directly under its final name, so it was visible while still being written.
- **Scale:** about 1 file in 100 in this sample.
- **Effect on the client's number:** a streaming reader could list the folder at the wrong moment, load half the file's rows and never return for the rest. Those events would be missing from every total, with no error anywhere.
- **What I did about it (Phase 3):** do not read a file until it has stopped changing for a few seconds. Then confirm it with the reconciliation check: rows read per file compared with rows loaded plus duplicates plus quarantined.
- **Residual risk:** that is a small sample, so treat it as "occasional" rather than an exact rate.

### F-10: Rows rejected for impossible or missing values (quarantine) - Severity: Low

- **What it is:** rows with impossible or missing values that cannot be used as they are.
- **How I detected it:** the profile's row buckets (`evidence/phase1/profile.md`). The invalid dates `0000-00-00` and `2026-13-45` have the same shape as valid dates. Only parsing them catches them.
- **Scale:**

  | Problem | Distinct rows | Example values | Effect if kept |
  | --- | ---: | --- | --- |
  | Quantity zero or negative | 172 | `0`, `-1`, `-2` | -1.1% revenue; negative sales |
  | Price missing | 109 | blank, `null`, `N/A` | purchases with no value |
  | Invalid event time | 88 | `0000-00-00 00:00:00`, `2026-13-45 99:99:99`, `not_a_date`, blank | cannot be placed on the scoreboard or in a day |
  | Row cut short | 118 | 4 to 11 of 12 fields | columns shift and values land in the wrong fields |

- **Effect on the client's number:** as in the table's last column.
- **What I did about it:** keep these in a quarantine table with the raw line, the reason and the source file. Never drop them silently.
- **Residual risk:** quarantined events are not in any count until someone reviews them.

### F-11: Four timestamp formats - Severity: Low

- **What it is:** event times written in four formats.
- **How I detected it:** the column profile of the event time:

  | Format | Distinct rows |
  | --- | ---: |
  | `2026-12-18 11:30:02` | 24,902 |
  | `2026-12-18T11:30:02+00:00` | 4,041 |
  | `1797593402000` (epoch milliseconds) | 1,702 |
  | `18/12/2026 11:30` | 513 |

- **Scale:** about 20% of events are not in the most common format.
- **Effect on the client's number:** a reader that knows only one format turns about 20% of events into missing times. **Information lost:** `dd/mm/yyyy hh:mm` has no seconds, so these 513 events can be up to 59 seconds early. It remains in the same minute; the lost seconds can affect lateness classification near the 30-minute threshold.
- **What I did about it:** parse each format explicitly and store times as UTC timestamps.
- **Residual risk:** day and month are ambiguous whenever the day is 12 or lower. The sample's date (18 December 2026) proves the order is day/month, but the format should be fixed as day/month explicitly and never guessed.

### F-12: Unknown or blank product IDs - Severity: Low

- **What it is:** events whose product is blank or not in the catalogue.
- **How I detected it:** `product_id` is blank in 125 rows. In 94 other rows it is a 5-digit ID (50016-59891) that appears only once and is not in the catalogue of 26 products.
- **Scale:** 125 blank and 94 unknown.
- **Effect on the client's number:** these events cannot be traced to a product's category or usual price, which affects both the scoreboard and price checks.
- **What I did about it:** **DECISION:** keep the event and flag it. Use the category text only if it is one of the 4 real values, otherwise mark the category as unknown.
- **Residual risk:** their sales can sit under "unknown" on the scoreboard.

### F-13: Blank session IDs - Severity: Low

- **What it is:** valid events with a blank `session_id`.
- **How I detected it:** 126 distinct rows with a blank `session_id`.
- **Scale:** 126 distinct rows.
- **Effect on the client's number:** none on counts or revenue. Funnel analysis that follows a session from view to purchase cannot use these rows.
- **What I did about it:** **DECISION:** keep and flag. They are valid events.
- **Residual risk:** none on counts or revenue.

### F-14: Wrong region added to city names - Severity: Low

- **What it is:** city names with `, Greater Accra` appended, including to cities outside Greater Accra.
- **How I detected it:** `city` has 18 values. Nine of them are real cities with `, Greater Accra` appended, including to cities outside Greater Accra such as Kumasi, Takoradi and Lagos.
- **Scale:** 70 distinct rows.
- **Effect on the client's number:** each city's figures are split across two names.
- **What I did about it:** remove the `, Greater Accra` suffix.
- **Residual risk:** only that exact suffix is removed; nothing else in the city is changed.

### F-15: An extra experiment column in some files - Severity: Low

- **What it is:** a 13th column, `ab_variant`, in some files.
- **How I detected it:** 10 files have a 13th column, `ab_variant`, with values `A`, `B` or blank (806 rows).
- **Scale:** 10 files, 806 rows.
- **Effect on the client's number:** a reader with a fixed 12-column schema either rejects these rows or misreads them.
- **What I did about it:** read the first 12 columns by position and keep `ab_variant` as an optional column, blank when absent.
- **Residual risk:** none known; any variant value is kept.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 42% of `customer_id` values are blank | A missing customer looks like lost data. | Guest shoppers who are not logged in. Normal for a shop, and their events still count. |
| Lagos is 10% of shoppers | Lagos is in Nigeria. | It is a consistent city with a normal amount of activity, so it looks like real cross-border demand rather than damaged data. **DECISION:** keep. |
| `GHp` currency | An unexpected currency code. | A real unit (pesewas, 1/100 of a cedi). The rows need converting, not rejecting. |
| Four timestamp formats | Mixed formats look like corruption. | Every format except the invalid values above is readable and correct. |
| `device` values | A free-text field that could be messy. | Four clean values: android, ios, desktop, mobile_web. |
| `ab_variant` blank in a third of rows | Blanks look like missing values. | An experiment column. Blank means "not in the test". |
| File sequence numbers start at 000002 and each new generator run skips one number | Looks like a missing file. | See table detail 1 below. |

Table details (moved out of long cells; no observations omitted):

- **Table detail 1, File sequence numbers start at 000002 and each new generator run skips one number / Why it is actually fine:** It is how the simulator counts: `_next_seq` returns 1 for an empty folder and `write_batch` adds 1 before naming the file, so the first file is 000002 and a later run starts at the highest number + 2 (`event_generator.py`). A `--replay` continues at the highest number + 1. No rows are missing: every file's rows reconcile.


## Could not verify

- **The rate of half-written files.** 1 of 100 files in one 5-minute sample (F-09): "occasional", not an exact rate.
- **That `checkout` is a purchase.** Inferred from quantities, sessions and cart adds (F-03), not confirmed by the web team.
- **That Lagos is real demand.** A judgement from consistent, normal activity (see "Looked wrong, is not wrong").
- **The day/month order of `18/12/2026 11:30`.** Inferred from the sample's 18 December 2026 date (F-11).
- **A day's purchases against Finance.** No Finance figures were available to compare with; the feed is simulated.
