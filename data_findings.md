# Data Findings: Kloud Kart Shopper-Event Feed
 
**Status:** Phase 1 complete. Items marked **DECISION** are judgement calls, all confirmed on 2026-12-18. Every figure below comes from the evidence files listed under "How this was produced".
 
## How this was produced
 
- **Feed:** `event_generator.py --cohort cohort_1`, a normal 20-minute run (400 files), followed by `--replay` (200 files re-uploaded, as in last month's outage). That gives 600 files in total.
- **Tools:** `jobs/tools/profile_feed.py`, run inside the Spark container.
  - `--columns` describes every column with no rules applied. That is how each problem was first spotted. Output: `evidence/phase1/first_look.md`.
  - The default mode measures each problem and puts every row into exactly one bucket. It also tests whether `checkout` is a purchase, and measures the revenue impact of each problem one at a time. Output: `evidence/phase1/profile.md`.
  - `--watch` reports how each file appears in the folder. Two runs:
    - **Polling every 50 ms**, during the main run. It caught nothing, because each write finishes faster than the polling interval. Output: `evidence/phase1/watch_polling.md`.
    - **Linux file-event notifications (inotify)**, during a separate 5-minute run into a scratch folder. Output: `evidence/phase1/watch.md`.
- **Time check:** the median gap between a file's timestamp and its events' timestamps is 13 seconds. That confirms both are in the same clock (UTC), so the lateness figures below can be trusted.
 
## Reconciliation: every row accounted for
 
| Bucket | Rows | % |
| --- | ---: | ---: |
| Clean (usable after normalising) | 30,877 | 64.77 |
| Duplicate: exact copy of an earlier row | 16,209 | 34.00 |
| Duplicate: event ID reused on a copied row | 102 | 0.21 |
| Quarantine (cannot be used as is) | 487 | 1.02 |
| **Total data rows read** | **47,675** | **100.00** |
 
- **Exact copies:** 15,979 come from an earlier file, almost all of them the re-upload. Another 230 are copies inside the same file.
- **Quarantine, by first reason:**
  - quantity zero or negative: 172
  - price missing or unreadable: 109
  - invalid event time: 88
  - row with too few fields: 118
 
  Together these come to 487.
 
## What a careless load would do to purchase revenue
 
Source: `evidence/phase1/profile.md`, section "Revenue impact of each problem, one at a time". These figures cover purchases only. Each line changes one thing and compares the result with the corrected figure: duplicates removed, all purchase spellings counted, pesewas converted, bad rows excluded. Corrected: **867 purchases, GHS 1,895,954.49**.
 
| If this is not handled | Revenue effect | Purchases |
| --- | ---: | ---: |
| Prices in pesewas (GHp) read as cedis | **+GHS 3,229,029 (+170.3%)** | same count |
| Duplicates counted (re-upload and in-file copies) | **+GHS 928,491 (+49.0%)** | +445 |
| Only the exact word `purchase` counted | **−GHS 881,275 (−46.5%)** | −413 |
| Zero or negative quantities kept | −GHS 20,712 (−1.1%) | +6 |
| Junk prices (`GHS 240.00`, `1,240.00`) accepted | +GHS 240 | +1 |
 
**Combined naive load:** 705 purchases, GHS 2,288,485, which is **+20.7%**.
 
This is the most dangerous finding. Errors of +170%, +49% and −46% partly cancel each other out. The result is wrong but looks believable, so nobody would question it until Finance's figure disagreed.
 
The profiler's "corrected" figure is GHS 240 higher than the one above because it accepted one purchase with a junk `GHS 240.00` price. That shows how easily junk prices slip in.
 
---
 
## Problems, ranked by danger to revenue
 
### 1. Prices in pesewas, labelled `GHp`
- **Detected:** the `currency` column has two values, `GHS` (47,036) and `GHp` (544). `unit_price` reaches 608,335, and its shapes include `99999` and `999999` with no decimals.
- **Proof it is pesewas:** dividing by 100 matches the product's usual GHS price in 356 of 356 cases where the product is known.
- **Size:** 363 distinct rows.
- **Effect if uncaught:** +170% purchase revenue, the largest single error.
- **Handling:** when currency is `GHp`, divide the price by 100 and store it in cedis, keeping the original value for audit.
 
### 2. Duplicate rows: re-uploads and in-file copies
- **Detected:**
  - 200 of 600 files are byte-for-byte identical to an earlier file, with new names and new arrival times.
  - `event_id` has 47,675 values but only 31,324 distinct.
  - 22% of files also contain copies of their own rows.
- **Size:** 16,209 rows (34%). 15,979 are copies from earlier files and 230 are copies inside the same file.
- **Effect if uncaught:** +49% revenue and +445 purchases, and every scoreboard count inflated. This is exactly the double-counting Nana fears most.
- **Handling:** `event_id` is the primary key in `raw_events`, with `INSERT … ON CONFLICT DO NOTHING`. The scoreboard is built only from rows actually inserted (Phase 4). File names cannot be used to spot re-uploads, because re-uploads arrive under new names.
 
### 3. Purchase spelled four ways, including `checkout`
- **Detected:** `event_type` has 11 values for 3 actions:
  - views: `view`, `View`, `PAGE_VIEW`, `product_view`
  - cart adds: `add_to_cart`, `cart_add`, `AddToCart`
  - purchases: `purchase`, `Purchase`, `PURCHASE`, `checkout`
- **Size:** 15,387 distinct rows use a non-standard spelling.
- **Effect if uncaught:** −46.5% revenue (413 purchases missed). Cart abandonment, Nana's flash-sale signal, would look far worse than it really is.
- **DECISION: `checkout` is treated as a purchase.** The evidence, from `profile.md`, section "Is checkout a purchase?":
  - **Quantities follow the purchase pattern.** Of 128 `checkout` rows, 100 have quantity 1, 18 have 2, 6 have 3 and 2 have 5. Views are always 1 apart from the invalid values.
  - **Never alongside another purchase.** 0 of 11,999 sessions contain both a `checkout` and another purchase spelling.
  - **At most one purchase per session.** 879 sessions have exactly 1 purchase-type event of any spelling, and none has more than 1.
  - **It follows a cart add, like a purchase does.** 85.2% of `checkout` events have an add-to-cart earlier in the same session, against 78.8% for the other purchase spellings.
- **Handling:** lowercase the value, then map it to `view`, `add_to_cart` or `purchase`. Any other value is quarantined as an unknown event type.
 
### 4. Old event IDs reused on copied rows
- **Detected:** 102 rows carry an `event_id` already used by a different row. Every one of them is a copy of another row in the same file with an old ID swapped in.
- **Effect if uncaught:** if duplicates are only removed by exact matching, these slip through as new purchases or views.
- **Subtle case:** in 1 row, the reused ID's first owner was itself quarantined. A pipeline that only remembers IDs of clean rows would let the copy in.
- **Handling:** the event-ID key catches 101 of 102. To catch the last one, quarantined rows also keep their `event_id`, and new rows are checked against both tables (Phase 2 design).
 
### 5. Junk prices that look valid
- **Detected:** the `unit_price` column contains values that are not plain numbers: `GHS 240.00` (49) and `1,240.00` (40).
- **Proof they are junk:** none of the 88 with a known product match that product's usual price. They are fixed values, not real prices written in another format.
- **Effect if uncaught:** wrong revenue on any purchase that carries one (GHS 240 in this run). A reader that strips the "GHS" or the comma would accept them without complaint.
- **Handling:** quarantine them as an invalid price. Do not reformat them.
 
### 6. Category text often names the wrong category
- **Detected:** `category` has 4 common values (7,000–9,500 rows each) and 5 rare variants (about 30 each), such as `phones & accessories`, `fashion` and `Groceries ` with a trailing space.
- **Proof the text is wrong:** checked against each product's usual category, about **two thirds of the variant rows name the wrong category**. For example, `Groceries ` appears on Appliances products. 23 of the 26 products show up under more than one category, and only because of these variants.
- **Size:** 154 distinct rows.
- **Effect if uncaught:** total revenue is unaffected, but the scoreboard credits views, cart adds and purchases to the wrong category. Correcting the spelling alone would make this worse, not better.
- **DECISION:** take the category from `product_id`, using a product-to-category table built from the feed's consistent rows (26 products, 9001–9026). Only fall back to the category text when the product is unknown and the text is one of the 4 real values.
 
### 7. Events that arrive late
- **Detected:** lateness is the gap between a file's timestamp and its events' timestamps. Valid events break down as:
 
  | Delay | Events |
  | --- | ---: |
  | 0–30 seconds | 29,738 |
  | 30 seconds – 2 minutes | 388 |
  | 2–30 minutes | 904 |
  | over 1 hour (up to 30 hours) | 128 |
 
  The median is 13 seconds, p95 is 25 seconds and p99 is 20 minutes.
- **Effect if uncaught:**
  - A minute-by-minute scoreboard that closes windows too early never counts about 3% of events.
  - Events up to 30 hours late can belong to yesterday, so "today's purchases" could differ from Finance's day.
- **Handling (Phase 4, ADR 0003):** `raw_events` keeps every valid event however late, so daily totals match Finance. The scoreboard uses a lateness threshold based on these figures. A 30-minute threshold covers more than 99.5% of events. Anything later is still stored in raw events and flagged.
 
### 8. Files without a header row
- **Detected:** 11 of 600 files have no header line. Their first line is data.
- **Effect if uncaught:** a reader configured with "first line is a header" silently discards one real event per such file, and might treat its values as column names.
- **Handling:** do not rely on headers. Read every line as data with a fixed 12-column schema, and drop lines that exactly equal the header text.
 
### 9. Files that may be read before they are fully written
- **Detected:** the files themselves cannot show this, because by the time you read them they are complete. It has to be caught while files are being written:
  - **Polling missed it.** Checking the folder every 50 ms during the main run saw only 8 of 400 `.partial` temp files and no half-written files. Each write finishes in a few milliseconds, faster than the polling interval.
  - **File-event notifications caught it.** In a 5-minute run, 99 of 100 files appeared by being renamed from a `.partial` file, so they were complete when they became visible. **1 of 100** (`events_000196_…`) was created directly under its final name, so it was visible while still being written.
- **Size:** about 1 file in 100 in this sample. That is a small sample, so treat it as "occasional" rather than an exact rate.
- **Effect if uncaught:** a streaming reader could list the folder at the wrong moment, load half the file's rows and never return for the rest. Those events would be missing from every total, with no error anywhere.
- **Handling (Phase 3):** do not read a file until it has stopped changing for a few seconds. Then confirm it with the reconciliation check: rows read per file compared with rows loaded plus duplicates plus quarantined.
 
### 10. Rows rejected for impossible or missing values (quarantine)
 
| Problem | Distinct rows | Example values | Effect if kept |
| --- | ---: | --- | --- |
| Quantity zero or negative | 172 | `0`, `-1`, `-2` | −1.1% revenue; negative sales |
| Price missing | 109 | blank, `null`, `N/A` | purchases with no value |
| Invalid event time | 88 | `0000-00-00 00:00:00`, `2026-13-45 99:99:99`, `not_a_date`, blank | cannot be placed on the scoreboard or in a day |
| Row cut short | 118 | 4 to 11 of 12 fields | columns shift and values land in the wrong fields |
 
- **Handling:** keep these in a quarantine table with the raw line, the reason and the source file. Never drop them silently.
- **Note:** the invalid dates `0000-00-00` and `2026-13-45` have the same shape as valid dates. Only parsing them catches them.
 
### 11. Four timestamp formats
 
| Format | Distinct rows |
| --- | ---: |
| `2026-12-18 11:30:02` | 24,902 |
| `2026-12-18T11:30:02+00:00` | 4,041 |
| `1797593402000` (epoch milliseconds) | 1,702 |
| `18/12/2026 11:30` | 513 |
 
- **Effect if uncaught:** a reader that knows only one format turns about 20% of events into missing times.
- **Information lost:** `dd/mm/yyyy hh:mm` has no seconds, so these 513 events can be up to 59 seconds early. That can occasionally put an event into the previous minute's scoreboard window.
- **Risk to watch:** day and month are ambiguous whenever the day is 12 or lower. Today's date (the 18th) proves the order is day/month, but the format should be fixed as day/month explicitly and never guessed.
- **Handling:** parse each format explicitly and store times as UTC timestamps.
 
### 12. Unknown or blank product IDs
- **Detected:** `product_id` is blank in 125 rows. In 94 other rows it is a 5-digit ID (50016–59891) that appears only once and is not in the catalogue of 26 products.
- **Effect if uncaught:** these events cannot be traced to a product's category or usual price, which affects both the scoreboard and price checks.
- **DECISION:** keep the event and flag it. Use the category text only if it is one of the 4 real values, otherwise mark the category as unknown.
 
### 13. Blank session IDs
- **Detected:** 126 distinct rows with a blank `session_id`.
- **Effect if uncaught:** none on counts or revenue. Funnel analysis that follows a session from view to purchase cannot use these rows.
- **DECISION:** keep and flag. They are valid events.
 
### 14. Wrong region added to city names
- **Detected:** `city` has 18 values. Nine of them are real cities with `, Greater Accra` appended, including to cities outside Greater Accra such as Kumasi, Takoradi and Lagos.
- **Size:** 70 distinct rows.
- **Effect if uncaught:** each city's figures are split across two names.
- **Handling:** remove the `, Greater Accra` suffix.
 
### 15. An extra experiment column in some files
- **Detected:** 10 files have a 13th column, `ab_variant`, with values `A`, `B` or blank (806 rows).
- **Effect if uncaught:** a reader with a fixed 12-column schema either rejects these rows or misreads them.
- **Handling:** read the first 12 columns by position and keep `ab_variant` as an optional column, blank when absent.
 
---
 
## Things that look wrong but are not
 
| Observation | Why it is fine |
| --- | --- |
| 42% of `customer_id` values are blank | Guest shoppers who are not logged in. Normal for a shop, and their events still count. |
| Lagos is 10% of shoppers | Lagos is in Nigeria, but it is a consistent city with a normal amount of activity, so it looks like real cross-border demand rather than damaged data. **DECISION:** keep. |
| `GHp` currency | A real unit (pesewas, 1/100 of a cedi). The rows need converting, not rejecting. |
| Four timestamp formats | Every format except the invalid values above is readable and correct. |
| `device` values | Four clean values: android, ios, desktop, mobile_web. |
| `ab_variant` blank in a third of rows | An experiment column. Blank means "not in the test". |
 
## Open items before the pipeline is built
1. **DECISION** items confirmed on 2026-12-18: `checkout` counts as a purchase, category comes from product ID, unknown products are kept and flagged, blank sessions are kept, Lagos is kept.
2. Choose the scoreboard lateness threshold in ADR 0003. These figures suggest about 30 minutes.
3. Choose how the pipeline avoids reading half-written files (problem 9) in Phase 3.
 