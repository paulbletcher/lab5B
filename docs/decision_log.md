# Lab 5B: Decision Log

Every design decision in the project, with the reason, the options rejected and the results, across all phases. Code comments and ADRs cite these numbers (for example `decision 3.8`). Decisions from Phase 1 (data findings) are summarised at the top; the full evidence is in `data_findings.md`.

## Phase 1 (confirmed 2026-12-18)

| # | Decision | Why |
| --- | --- | --- |
| 1.1 | `checkout` counts as a purchase. | Quantities, session pattern and cart-before-purchase all match a purchase (`profile.md`). |
| 1.2 | Category comes from `product_id` via a product-to-category table. | About two thirds of the odd category spellings name the wrong category. |
| 1.3 | Events with unknown or blank products are kept and flagged. | They are real events; only their category is uncertain. |
| 1.4 | Events with a blank `session_id` are kept and flagged. | They are valid events; only funnel analysis can't use them. |
| 1.5 | Lagos is kept as a real city. | Consistent, normal activity: looks like real cross-border demand. |

## Phase 2: database design

### 2.1 The database rejects the whole batch on an invalid value ("Option B")
- **Decision:** tables have strict `CHECK`s / foreign keys. If Spark sends a value that breaks one (for example `event_type = 'checkout'` because a mapping was forgotten), the batch's transaction fails, the job stops with a clear error, nothing from that batch is saved, and after the fix Spark re-runs the batch from its checkpoint.
- **Why:** the lab is about numbers that can be trusted. A stopped job is visible and fixable; wrong numbers that look fine are not (a forgotten `checkout` mapping would silently lose about 46% of revenue).
- **Cost:** while stopped, data goes stale. The Phase 6 freshness alert is what tells someone. Strict checks and the alert work as a pair.

### 2.2 `raw_events` design
- `event_id` is the primary key, so a re-upload adds nothing whatever the file is called.
- **Blank text is stored as NULL, never `''`**, enforced with `CHECK (col <> '')` on `session_id`, `customer_id` and `event_id`. That makes `session_id IS NULL` a reliable "missing session" flag (decision 1.4), with no extra flag column.
- `product_id` is a plain `integer`, **not** a foreign key to the catalogue, because unknown 5-digit IDs must still be loaded (decision 1.3).
- Price is stored in cedis as `numeric(12,2)` (exact money, never `float`), `>= 0` (a free item could be legitimate). `currency` records whether the feed used GHS or GHp, so the /100 conversion can be audited.
- One `raw_line` column keeps the original line for audit, instead of an `_raw` copy of every column.
- `category_source` (`product` / `text` / `none`) records where the category came from. `category_source <> 'product'` is the "unknown or blank product" flag. A table-level check ties `category = 'unknown'` to `category_source = 'none'`.
- Provenance: `source_file`, `file_landed_at` (file modification time), `loaded_at` (= start of the loading transaction), `loaded_batch_id`. The exact moment rows became queryable goes in `pipeline_metrics`.
- Only two indexes, because each one slows inserts: `event_time` (scoreboard, daily totals) and `source_file` (reconciliation).

### 2.3 Every row read ends up in exactly one place
`raw_events` (valid, new ID), `quarantine` (broken, new ID) or **skipped as a duplicate** (ID already seen). Duplicates are not stored but are counted in `pipeline_metrics`, so every batch proves: rows read = inserted + quarantined + duplicates.

### 2.4 An event ID is used up the first time it is seen, in either table
- **Decision:** before inserting into `raw_events`, check the ID is in neither `raw_events` nor `quarantine`. Before inserting into `quarantine`, check it is not in `raw_events`. Any later row with an already-seen ID is a duplicate: it is skipped and counted, **never quarantined**.
- **Why:** the generator copies a row and puts an *old* event ID on it. That fake row is a duplicate, not a broken row. The primary key on `raw_events` catches it when the ID's first owner was loaded (101 of 102 cases), but not when the first owner was quarantined (1 case), because the primary key only looks in `raw_events`. Analogy: door staff with a "let in" list and a "turned away" list must check both.
- The checks themselves are written in Phase 3; the tables support them.

### 2.5 `quarantine` design
- Its own identity key (`quarantine_id`), because a broken row may have no usable `event_id`.
- Partial unique index on `event_id` (where not NULL): the same ID can't be quarantined twice. It also lets `raw_events` check against quarantine quickly (decision 2.4).
- Unique index on `md5(raw_line)`: a re-uploaded broken row with no ID can't be quarantined twice. The fingerprint is used because it is short and fixed-length, so cheap to index.
- `reason` is a fixed list: `short_row`, `missing_event_id`, `invalid_event_time`, `unknown_event_type`, `non_positive_quantity`, `invalid_price`, `unknown_currency`. The last two plus `missing_event_id` haven't appeared yet but need somewhere to go. An unplanned reason fails the batch (decision 2.1).
- One reason per row: the first check the row fails, as Phase 1 counted them.

### 2.6 Categories live in a reference table, not in `CHECK`s
- **Decision:** a `categories` table (`sql/005_categories.sql`) holds the 4 real categories plus `unknown`. `raw_events` and `product_catalog` (and later `scoreboard`) point to it with a foreign key.
- **Why:** if the shop adds a category, hard-coded `CHECK`s would need a schema change in several tables. With the table, adding a category is one `INSERT`. The protection is unchanged: an unlisted category still fails the batch. As a bonus, a category that is in use can't be deleted.
- **Rule of thumb:** business data that can grow without a code change (categories, products) -> a table. Fixed vocabulary the code depends on (`event_type`, quarantine `reason`, `category_source`, `currency`) -> a `CHECK`, because changing it needs a code change anyway.
- `product_catalog` also has `CHECK (category <> 'unknown')`: a catalogue product must have a real category. `raw_events` may use `unknown`.

### 2.7 How an event's category is decided (no tidying)
1. Product is in the catalogue -> use the catalogue. The text is ignored completely (`"appliances "`, `"Groceries "`, anything).
2. Product unknown or blank, and the text is **exactly** one of the real categories -> use the text (`category_source = 'text'`).
3. Otherwise -> `unknown` (`category_source = 'none'`). The event is still loaded and counted.

- **Messy feed data never stops the pipeline.** An unfamiliar category name (for example "Beauty" before it is added) goes to `unknown`; the event is still loaded and counted. The foreign key only rejects a pipeline bug, where Spark itself writes a category value that isn't in `categories` (decision 2.1).
- **For Phase 3:** Spark must check the text against the `categories` table (read from the database), not a hard-coded list of 4 in the code. Then adding a category really is just data: once "Beauty" is in `categories`, Beauty text counts as Beauty (`text`); once its products are in `product_catalog`, as `product`.
- **Why no tidying:** tidying fixes the spelling, not the meaning. In the feed, correctly spelled text was always right, but odd spellings named the wrong category about 2 times in 3 (the generator swaps in a random variant of *any* category). Tidying would turn a wrong row into a wrong row that looks clean. "unknown" is honest; "Groceries" for a blender is wrong. The affected rows are a tiny overlap (about 0.5% odd spellings x about 0.5% unknown products).

### 2.8 File layout
- No separate PostgreSQL schema: everything is in `public` (`001_schemas.sql` deleted). With 6-7 tables there's nothing to organise, and a prefix would complicate every query.
- `sql/*.sql` are applied in name order by `init_db.ps1`, so the number is the dependency order: `005_categories`, `010_raw_events`, `020_quarantine`, `030_scoreboard`, `040_pipeline_metrics`, `050_product_catalog`.

### 2.9 `product_catalog` is derived from the feed, not typed in (2026-12-18)
- **Decision (option 3):** a new `profile_feed.py --catalog-sql` mode reads the Phase 1 feed and writes `sql/055_product_catalog_data.sql` (re-runnable `INSERT ... ON CONFLICT`). For each product it counts only first-seen rows (duplicates removed) whose category text is **exactly** one of the 4 categories, takes the winning category, and records `rows_seen` and `agreement_pct`. Products seen fewer than 5 times are left out, the same threshold Phase 1 used (that drops the one-off unknown IDs).
- **Why:** in real life you'd have the feed, not the web team's code, so the mapping should come from the data. It's reproducible, it's evidence from a real run of the feed, and it reuses the logic Phase 1 already used to find wrong categories.
- **Rejected:** typing the rows in from `event_generator.py` (that reads the answer from the simulator instead of finding it; it's kept as an independent **cross-check** only). Building from `raw_events` (chicken and egg: Spark needs the catalogue to load `raw_events`).
- **Why only exact text:** that's the text we trust (decision 2.7). Odd spellings wouldn't change the winner, but they'd drag `agreement_pct` below 100% for no real reason.
- **Result (2026-12-19 run, 600 files):** 26 products, IDs 9001-9026, every one at 100.00% agreement (1,073-1,270 rows each). Phones and Accessories: 8 products. Appliances, Fashion and Groceries: 6 each. That matches `event_generator.py`'s catalogue exactly (9001-9008 / 9009-9014 / 9015-9020 / 9021-9026), so the cross-check passes.
  - The 94 left-out IDs (50016-59891, 1 row each) are the same 94 unknown products found in Phase 1.
  - Reconciles with Phase 1: 31,246 first-seen rows = 30,877 clean + 487 quarantine - 118 short rows (which `first_seen` drops). 31,246 - 30,968 rows used = 278 rows with a blank product or an odd category spelling.
  - The file is `sql/055_product_catalog_data.sql`.

### 2.10 Scoreboard stored "long", shown "wide" (2026-12-19)
- **Decision (option B):** `scoreboard` has one row per (minute, category, event type) with a single `event_count`. The primary key is (`window_start`, `category`, `event_type`), so a cell can never exist twice. A view, `scoreboard_by_minute`, shows it as one row per minute and category with `views`, `cart_adds` and `purchases` columns for the analyst.
- **Why:** adding to a count is always the same operation (`event_count = event_count + new`), which is the part that must never double count. A new event type would be new rows, not a schema change. The plan asks for counts "per event type". The analyst still gets the readable shape through the view.
- **Rejected:** option A (wide, three count columns): each batch would have to add to the right one of three columns, and a new event type would need a new column.
- The minute comes from `event_time` (when the shopper acted), not file arrival. The category is the cleaned one from `raw_events`. Only rows actually inserted into `raw_events` are counted; how that is guaranteed is ADR 0002 (Phase 4), and late data is ADR 0003.

### 2.11 Event types stay a `CHECK`, not a table (2026-12-19)
- **Decision:** `event_type` in `raw_events` and `scoreboard` stays `CHECK (event_type IN ('view','add_to_cart','purchase'))`.
- **What happens with a new event type (for example "wishlist"):** Spark's mapping doesn't know it, so the row goes to quarantine as `unknown_event_type` with its raw line. Nothing crashes, existing counts stay correct, nothing is lost. A rise in `unknown_event_type` in quarantine is the signal.
- **Why not a table like categories:** supporting a new event type needs code changes anyway: Spark's spelling mapping, a new column in the `scoreboard_by_minute` view, and deciding what it means for the funnel. Adding it to the `CHECK` is one more line in that same change. A new category needs no code change, so it is data (decision 2.6). The `CHECK` keeps Option B's protection against a broken mapping.
- **Runbook, "add an event type":** (1) add its spellings to Spark's mapping, (2) add it to the `CHECK` in `raw_events` and `scoreboard`, (3) add a column to the view, (4) optionally reprocess the quarantined `unknown_event_type` rows.

### 2.12 `pipeline_metrics`: one row per batch attempt, counts must add up (2026-12-19)
- **Decision:** one row per micro-batch **attempt**, keyed by a database-generated `metric_id`, not by Spark's `batch_id`. `stream_name` (for example `raw_events_v1`) separates runs with different checkpoints. A `CHECK` enforces `rows_read = rows_inserted + rows_duplicate + rows_quarantined`, so the database refuses any batch whose counts don't add up (Option B applied to the evidence).
- **Why not `batch_id` as key:** after a crash between the PostgreSQL commit and Spark's checkpoint write, Spark re-runs the same `batch_id` (Drill 1). That attempt inserts 0 and counts everything as duplicates, which is proof of duplicate safety worth keeping, not an error. After a checkpoint change (Drill 2), `batch_id` restarts at 0.
- `committed_at` is the "queryable" end of landed-to-queryable. `committed_at - oldest_file_landed_at` is the batch's worst-case wait (for the alert). Indexes: `committed_at` (the last N minutes) and `(stream_name, batch_id)` (every attempt of a batch).

### 2.13 Per-file metrics and the `file_latency` view (2026-12-19)
- **Decision:** `pipeline_file_metrics` has one row per file per batch attempt (primary key `metric_id, source_file`; foreign key to `pipeline_metrics` with `ON DELETE CASCADE`), with the same "counts must add up" `CHECK`. The `file_latency` view gives seconds from each file landing to its batch's commit.
- **Why:**
  1. The 30-second bar is per file, and Phase 6 needs per-file p50/p95/max. A batch row only knows its oldest and newest file.
  2. Detecting half-read files (finding 9). Spark never re-reads a file name it has already processed, so a file read mid-write loses rows silently. Recording rows read per file lets `reconcile.py` (Phase 5) compare against the file's actual line count. Prevention (waiting until a file stops changing) is Phase 3; this is the detection.
- **Caveat for `latency_report.md`:** `file_landed_at` (file timestamp) and `committed_at` (PostgreSQL) come from different clocks. They share one Docker host here, but might not in production.

### 2.14 `scripts/init_db.ps1` (2026-12-19; first run succeeded)
- Runs `psql` **inside the db container** (`docker compose exec -T db`), so nothing needs installing on Windows. It connects over the container's local socket, as `$POSTGRES_USER` / `$POSTGRES_DB` expanded by the container's shell from `.env`. **No password or user name appears in the script** (brief's non-negotiable).
- Applies only the top level of `sql\*.sql`, in name order. Each file runs in its own transaction (`--single-transaction`) with `ON_ERROR_STOP`, so a failing file creates nothing and later files aren't run. After a fix, re-running carries on, because earlier files use `IF NOT EXISTS`.
- `-Reset` drops all pipeline tables and views and recreates them (asks for `RESET`). It's needed because `IF NOT EXISTS` never applies a **changed** table definition. **Runbook:** after a reset, clear the Spark checkpoint too, or Spark will skip files it already processed.
- The final check fails if `product_catalog` is empty, not if it isn't exactly 26 rows, so adding products later doesn't break it. Then it prints each table's row count.
- Windows details: `$OutputEncoding` set to UTF-8; `Get-Content -Raw` strips `Out-File`'s byte-order mark; no double quotes inside the `sh -c` string (Windows PowerShell 5.1 mangles them). Execution policy blocks `.ps1` files on the development machine, so run it with `powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1`, which applies to that one run only.

### 2.15 A category "from the product" needs a product (found while reviewing the tests, 2026-12-19)
- **Decision:** `raw_events` gets `CHECK (category_source <> 'product' OR product_id IS NOT NULL)`.
- **Why:** test 9 showed the table accepted `product_id NULL` with `category_source 'product'`. That's impossible (the category can't come from looking up a product that isn't there), so only a Spark bug could produce it, and Option B says the batch should stop. Test 8 now checks it is rejected (11 cases), and test 9's "product_id NULL" case uses source `text`.
- **How it was applied:** `init_db.ps1 -Reset`, because `IF NOT EXISTS` doesn't apply a changed table. An alternative on a database with data: `ALTER TABLE raw_events ADD CHECK (...)`, which fails if existing rows break the rule.

### 2.16 Database tests (`sql/tests/test_constraints.sql`, `scripts/test_db.ps1`)
- 12 tests, run in one transaction that ends in `ROLLBACK`, so they're safe on a database with real data. Test rows use IDs, batch numbers (-1), dates (1999) and raw lines (`TEST-ONLY`) that can't clash with real ones.
- They cover: re-uploads and reused IDs (1-3); the "ID used up once" rule and quarantine duplicates (4-7); 11 values that must be refused (8); what we chose to keep (9); metrics that must add up (10); scoreboard upsert (11); a new category as data, and an in-use category that can't be deleted (12).
- A test that doesn't report counts as a failure; psql exits with an error if anything fails. `test_db.ps1` runs every file in `sql/tests/` and sends errors into the saved evidence too.
- **Result (2026-12-19): 12 of 12 pass**, saved in `evidence/phase2/constraint_tests.txt`. On the first run, test 12 failed. A manual reproduction showed the Beauty row was valid, so the bug was in the test: it inserted the row and checked for it in one `IF` condition, which PL/pgSQL runs as one statement, so the check read the table as it was before the insert. It was fixed by splitting it into `IF ... ELSIF`; no other test had the pattern. **Lesson for Phase 3/5 code:** never check the result of a write in the same SQL statement that does the write.

### 2.17 ADRs follow the instructor's house templates (2026-12-19)
- ADRs live in `decisions/` and are named `ADR-00N-short-slug.md`, with the template's headings: Context; Decision; Alternatives considered (each with how it would work / why attractive / why rejected); Consequences (buys / costs / cost to client if wrong / what would make me revisit); What this survives. The Phase 0 ADR templates were moved there. Graders mark against these headings.
- **Other house templates to apply:** the data findings format (F-01 style, with a reconciliation table and "Could not verify"; `data_findings.md` should be checked against it before submission); the memo (keep the brief's name `memo_to_nana.md`; no tool names; one page); `improvement.md`; and the measurement-report format for `latency_report.md` and the load test.

### 2.18 How we write to PostgreSQL (ADR-001, 2026-12-19)
- **Decision:** in Spark's `foreachBatch`, the micro-batch's cleaned rows are collected to the driver and written with psycopg (already in the image) in **one PostgreSQL transaction per batch**:
  1. COPY into a temporary staging table;
  2. insert into `raw_events` with `ON CONFLICT (event_id) DO NOTHING`, skipping IDs in quarantine;
  3. insert into `quarantine` with `ON CONFLICT DO NOTHING`, skipping IDs in `raw_events`;
  4. update `scoreboard` from only the rows actually inserted (method in ADR-002);
  5. write `pipeline_metrics` and `pipeline_file_metrics`;
  6. COMMIT.

  Connection details come from the `PG*` environment variables, with no password in code.
- **Why:** Spark can re-run a batch after a crash. With one transaction and ON CONFLICT, a re-run inserts 0 and adds 0 to the scoreboard. Nothing is ever half-written. Metrics commit together with the data, so they can't disagree.
- **Rejected:**
  - Spark's JDBC writer straight into the tables: no ON CONFLICT, so a replayed event fails the batch, and each partition commits separately.
  - The JDBC writer into a permanent staging table, then a merge: two commits and leftovers after a crash, for no gain at this volume.
  - Per-partition writes from executors: many transactions, not all-or-nothing.
- **Cost:** the whole batch passes through the driver (2 GB) and one connection. To be measured in Phase 7. Rows duplicated **within** one batch are deduplicated first, keeping the first by file and line order (Phase 3).

## Phase 3: streaming pipeline (raw events)

### 3.1 Half-written files: settle, then publish, with per-file detection as a backstop (2026-12-19, option C)
- **The problem (finding 9):** `event_generator.py` usually writes `.events_....csv.partial` and renames it to the final name. Spark's file source skips names starting with `.`, and a rename is all-or-nothing, so Spark sees a complete file. But in 2% of writes the generator uses `shutil.copyfile(tmp, final)` instead, so the file is visible under its final name while still being written (1 of 100 in the Phase 1 inotify run). Spark takes a file's size when it plans the batch, reads up to that size, then marks the file as done and never returns. Rows written after that point are lost with no error.
- **Why Spark alone can't fix it:** the file source has no "minimum file age" option (`maxFileAge` does the opposite). Waiting inside `foreachBatch` is too late, because Spark has already decided which bytes it read.
- **Decision:**
  1. **Prevention:** a "settler" moves each file from `landing/` into `landing/ready/` once its size and modification time haven't changed for about 2 seconds. Spark reads only `ready/`. The move is a rename on the same volume, so it is all-or-nothing and **keeps the modification time**, so `file_landed_at` is still the real landing time.
  2. The settler runs as a **thread inside the Spark job**, so one command starts both, and a drill kill stops both (files wait in `landing/` until the restart). If the thread dies, it must stop the job loudly, never fail quietly.
  3. **Detection (backstop):** the per-file metrics (decision 2.13) and `reconcile.py` (Phase 5) compare rows read per file with the file's real line count. This proves the prevention works.
- **Rejected:**
  - A (read straight away, detect only): the loss still happens, about 1 file in 100; it would only be reported.
  - B without the per-file check: no proof that settling works.
- **Cost:** about 2-3 seconds of the 30-second budget (to be measured in Phase 6), and one more moving part, which the runbook must cover.
- **Update (2026-12-19, piece 4): hard link, not move (option A).** Moving files out of `landing/` would break two things the generator relies on: `--replay ./landing` only re-uploads files at the top level of `landing/` (it would find nothing), and a new generator run continues its sequence numbers from the files in `landing/` (it would restart at 000001). So the settler creates a **hard link** in `landing/ready/`: a second name for the same file, no data copied. The original stays where the generator put it, so replay and sequence numbers work as documented. A link appears all-or-nothing, shares the original's modification time (`file_landed_at` stays the real landing time), uses no extra disk, and works because `ready/` is in the same Docker volume. **Rejected:** move (replays must point at `ready/`, sequences restart, the runbook must explain both); copy then rename (doubles disk use and must preserve the modification time, for no gain).
- **The settle rule:** every 0.5 s the settler looks at `landing/`, skips names starting with `.` (the generator's `.partial` files), directories (including `ready/` itself), non-`.csv` files and files already in `ready/`, and links a file once its **modification time is at least 2 s old** (every write updates it, so a file still being copied keeps looking fresh). Files are linked in sequence order. Worst-case cost about 2.5 s. **Fails only if** a writer pauses more than 2 s mid-file, which the generator never does; the per-file check would catch it.

### 3.2 Cleaning rules live in one plain Python function, applied by Spark as a UDF (2026-12-19, option B)
- **History:** option A (Spark column expressions) was chosen first, for speed. On review it was switched to B the same evening, because the speed argument mostly disappears in our design (see "Why" point 1). Both options are recorded so the choice can be defended.
- **Decision:** `jobs/common/cleaning.py` holds a plain Python function, `clean_line(line) -> result`, with no Spark inside it. It splits the line with Python's `csv` module, applies the rules in the same order as `profile_feed.py` (short row -> event_id -> event time -> event type -> quantity -> price -> currency), and returns either a clean row or the first quarantine reason. The streaming job wraps it as a Spark UDF and applies it to every line. Category lookup is **not** in it (it needs the live tables; piece 3).
- **Why (the review answer):**
  1. **The speed cost is small in this design.** A UDF's cost is that each row is copied from Spark's Java engine to a Python worker and back. But ADR-001 already collects every batch into Python on the driver to write it with psycopg, so rows enter Python either way; A would save one crossing, not all of Python. At today's volume (about 26 rows/s: 31,324 distinct events in 20 minutes) cleaning takes milliseconds per file either way. The driver collect and the single PostgreSQL connection are the likelier limits under load. Phase 7 measures it instead of assuming.
  2. **It is the logic that produced the evidence.** `profile_feed.py` already implements and checked these rules in Python and produced the Phase 1 numbers. `clean_line` is built from the same logic, so the pipeline's quarantine counts should match `data_findings.md`, and any difference is easy to trace. Rewriting the rules in Spark expressions would create a second implementation that could quietly disagree.
  3. **Bad data can't crash it by accident.** Spark 4 runs in ANSI mode, where `to_timestamp`, `cast` or reading past the end of an array *throws* on bad input; with A, every conversion needs its `try_` form, and one forgotten guard stops the job on the first bad row. In Python, bad values are caught on purpose in one place (`except ValueError`). An unexpected exception is a code bug and fails the batch (decision 2.1).
  4. **Exact CSV splitting.** `csv.reader` undoes exactly what the generator's `csv.writer` did, including quoted commas (`"Kumasi, Greater Accra"`). A would need a quote-aware regex that has to be proven.
  5. **Testable without Spark.** Tests use Python's built-in `unittest` (no install; the image has no pytest and the Dockerfile stays as provided), run on real feed lines in under a second, and a failure names the rule.
- **Rejected:** A, Spark column expressions. Faster per row and fully visible to Spark's optimiser, but the gain is one Python crossing out of two in this design, at the price of a second implementation of the rules, ANSI guards on every conversion, a regex to prove, and tests that need a Spark session.
- **What Spark still does (for the "Is Spark justified?" ADR):** finds new files, remembers which ones were processed (checkpoint), groups them into micro-batches, runs the cleaning in parallel on the available cores, and re-runs a failed batch. Python does the cleaning and the write. This must be stated honestly in ADR-004.
- **What would make us revisit:** Phase 7 showing the cleaning step (not the driver collect or PostgreSQL) breaking the 30 seconds at a volume Kloud Kart could reach. First step then: Spark's Arrow-batched UDF (`useArrow=True`, same function, rows passed in blocks). Second: move only the slow rule into Spark expressions, with the existing tests proving the answers didn't change.
- **Time zone:** times are returned as UTC-aware datetimes and the Spark session time zone is set to UTC (`spark.sql.session.timeZone`).

### 3.3 Two more quarantine reasons: `too_many_fields` and `invalid_quantity` (2026-12-19)
- **Decision:** the `reason` `CHECK` in `sql/020_quarantine.sql` now has 9 reasons. New: `too_many_fields` (more than 13 fields) and `invalid_quantity` (quantity that isn't a whole number, such as `abc` or `1.5`). `missing_event_id` also covers an ID that doesn't match the profiler's `EVENT_ID_RE` format, not only a blank one.
- **Why:** an unlisted reason fails the whole batch (decision 2.1), so every reason the cleaning code can give must be on the list.
  - More than 13 fields means a new column or an unquoted comma; keeping the first 13 would silently load a row whose columns may be shifted, the same risk as a short row the other way round. (`profile_feed.py` silently used the first 12; Phase 1 never saw such a row.)
  - `profile_feed.py` already counted "quantity not an integer" as its own reason; calling it `non_positive_quantity` would be a wrong label.
- **Order of checks (the first failure is the reason), matching `profile_feed.py`:** header (dropped) -> `short_row` / `too_many_fields` -> `missing_event_id` -> `invalid_event_time` -> `unknown_event_type` -> `invalid_quantity` / `non_positive_quantity` -> `invalid_price` -> `unknown_currency`.
- **Test:** new test 13 in `sql/tests/test_constraints.sql` quarantines one row per reason and checks all 9 are accepted (test 8 already proves an unlisted reason is refused). The run now expects 13 tests.
- **Applied with:** `init_db.ps1 -Reset` (tables were still empty), then `test_db.ps1`. **Result (2026-12-19): 13 of 13 pass.**

### 3.4 Quantity, price and currency rules (2026-12-19)
- **Quantity:** ASCII digits with an optional minus sign only (stricter than Python's `int()`, which accepts `1_000`, `+1` and non-ASCII digits). `<= 0` -> `non_positive_quantity`; not a whole number -> `invalid_quantity`; above 2,147,483,647 (PostgreSQL `integer`) -> `invalid_quantity`, so a garbage value can't fail the batch with "out of range".
- **Price, three steps in `profile_feed.py`'s order:** (1) the text must be a plain number (`^[0-9]+(\.[0-9]+)?$`), else `invalid_price`; (2) currency exactly `GHS` or `GHp`, else `unknown_currency`; (3) GHp / 100, and the cedi amount must be exact to the pesewa and below 10,000,000,000 (`numeric(12,2)`), else `invalid_price`. `Decimal` throughout, never `float`.
- **Junk prices are quarantined, not reformatted (deliberate difference from `profile_feed.py`, which accepted them).** `GHS 240.00` (49 rows) and `1,240.00` (40 rows) are only two fixed values across every kind of product, and none of the 88 with a known product matched that product's usual price (finding 5). The real price was replaced, not written differently, so reformatting would load wrong prices that look valid (a freezer recorded at 1,240; a phone case at 240). Same reasoning as decision 2.7: check whether data is only badly written (pesewas: 356 of 356 match after /100, so convert) or actually wrong (junk prices: quarantine).
  - **Rejected:** load the event with a NULL price so it still counts. Kept the one rule "no trustworthy price -> quarantine", consistent with blank/N/A/null (109 rows), and kept the guarantee that every `raw_events` row has a usable price (`unit_price_ghs NOT NULL`, no NULL handling in revenue queries).
  - **Cost:** about 89 real events (about 0.3%) are missing from the scoreboard counts as well as revenue; 1 was a purchase in the Phase 1 run. The raw line is kept, so they can be reprocessed.
  - **Revisit if:** a new price format appears whose number *does* match the product's usual price.
  - **Reconciliation note:** the pipeline quarantines junk prices in addition to the Phase 1 rules; `data_findings.md`, "Reconciliation", explains the different counts.
- **Negative prices are quarantined** (`invalid_price`). The profiler's pattern accepted `-5.00`, but `raw_events` has `CHECK (unit_price_ghs >= 0)`, so a negative price would fail the whole batch (decision 2.1) over bad feed data. `0.00` is still accepted (decision 2.2).
- **No silent rounding:** PostgreSQL would round `85.005` to `85.01`. So GHS may have at most 2 decimals and GHp must be whole pesewas (`8500.5` GHp = 85.005 GHS -> `invalid_price`). Checked by value, so `85.000` GHS is fine.
- **Tests:** `QuantityTests` and `PriceTests` in `jobs/tests/test_cleaning.py` (39 tests in total).

### 3.5 Fields that are kept, not checked (2026-12-19)
- These fields never send a row to quarantine; they are only tidied:
  - `session_id`, `customer_id`, `device`: trimmed; blank -> NULL (decision 2.2).
  - `city`: trimmed; the exact suffix `, Greater Accra` removed (finding 14); blank -> NULL. Nothing else is changed.
  - `category` text: passed on **exactly as written, not trimmed**. It is only trusted when it exactly matches a real category (decision 2.7); a trailing space (`"Groceries "`) is one of the odd spellings that named the wrong category 2 times in 3 (finding 6), so trimming would turn a suspect value into a trusted one. The lookup happens in the database write (piece 3).
- **Product ID that isn't a usable number** (`abc`, `-5`, too large for `integer`): the event is kept with `product_id` NULL, like a blank product (decision 1.3), and its category falls back to the text, then `unknown`. Same as `profile_feed.py` ("non-numeric product_id" was a soft issue). `clean_line` sets `product_id_unusable`, and each batch logs how many, so the change is counted, never silent; the original value stays in `raw_line`. **Rejected:** quarantine (a new reason, and a real view or purchase lost over a field that only affects its category).
- **`ab_variant`: any value is kept.** The `CHECK (ab_variant IN ('A','B'))` in `sql/010_raw_events.sql` became `CHECK (ab_variant <> '')` (blank must be NULL, like `session_id`). Experiment variants are business data that can grow (a new C), so by the rule of decision 2.6 they are not a fixed list; the job copies the value unchanged, so the check guarded no pipeline bug, and with it a new variant would have failed the whole batch. **Rejected:** keep the check and turn unknown variants into NULL (a real tag lost every time).
- **Every `clean_line` result has the same keys** (`RESULT_KEYS`), whatever its kind, because Spark turns it into a struct with fixed columns.
- **Tests:** `CleanResultTests` and `KeptFieldTests` (48 Python tests in total). Database: test 8 now refuses `ab_variant ''` (12 cases); test 9 accepts `ab_variant` `C` and NULL. Applied with `init_db.ps1 -Reset` (tables still empty). **Result (2026-12-19): 48/48 Python, 13/13 database.**

### 3.6 Duplicates inside one batch: first by file, then by line; files read whole and lines numbered by the job (2026-12-19, option A)
- **The rule:** when one `event_id` appears more than once in a micro-batch, the first copy wins, **first by file** (the generator's sequence number, as a number), **then by line**. It applies to clean and broken rows **together** (decision 2.4: an ID is used up the first time it is seen, in either table). Every later copy is counted as a duplicate: never loaded, never quarantined. Duplicates across batches are then handled by the database (`ON CONFLICT` + the quarantine checks).
- **Why file order is what matters:** the generator's fake rows (finding 4) take an ID from an event at least 200 events earlier (`emitted_ids[:-200]`), so the real event is almost always in an earlier file. Re-uploads get new sequence numbers continuing after the last one, so sequence order is arrival order. Same rule as `profile_feed.py`'s "first seen".
- **What line order buys (stated honestly):** determinism, not extra correctness. The real event and a fake can only share a file if the file has more than 200 rows (flash sale only), and the generator shuffles rows within a file, so no rule can tell which is real in that case. Line order makes the choice the same on every run and identical to the profiler's, so the pipeline reconciles exactly against a recount.
- **How:** Spark reads each file **whole** (`wholetext`): one row per file with its text, path and modification time. `jobs/common/batch.py` splits the text into lines (`split_file_lines`) and the job numbers them 1, 2, 3...; each line then goes through `clean_line` as before. `file_order_key` sorts generator files by sequence number as a number (so 1000000 follows 999999); files with other names (e.g. dropped in by hand in a drill) come after them, by name, so the order is still total and repeatable.
  - `split_file_lines` splits on `\n` only (and strips a trailing `\r`), not `str.splitlines()`, which also splits on form feeds, `\u2028` and others and could cut one data row in two. A missing final newline keeps the last line; an empty line in the middle is kept as `""` and quarantined by `clean_line` as `short_row`, so it is counted, never skipped.
- **Rejected:**
  - B, `monotonically_increasing_id()` on a line-by-line read: same result in practice, but Spark only promises the number grows in the order *it produces rows*, not in the file's line order.
  - C, earliest file only: catches every fake seen in Phase 1 and changes nothing in piece 1, but in the rare same-file case the pick could differ between runs and from the profiler, so a recount could be off by a row.
- **Cost:** piece 1 changes from line-by-line to whole-file reading, plus one small tested function. Each file (40-290 lines, a few KB) is one value in memory.
- **Tests:** `jobs/tests/test_batch.py` (13 tests, then 22 with `first_copies` and `row_key`). **Result: 20/20 before the 3.8 change.**

### 3.7 `committed_at` = PostgreSQL's clock in the last statement before COMMIT (2026-12-19, option A)
- **Problem:** `pipeline_metrics.committed_at` is the "queryable" end of landed-to-queryable (the 30-second bar and the alert), but it is written inside the transaction, so the true commit moment can't be known yet.
- **Decision:** the metrics row is inserted, the per-file rows are inserted, and then the very last statement sets `committed_at = clock_timestamp()` (PostgreSQL's real clock, not the transaction start time `now()`). Only the COMMIT itself (a few milliseconds) is missing; `latency_report.md` must state that it understates latency by that much.
- `batch_started_at` is Python's clock (UTC) at the start of `foreachBatch`. Both clocks are the same Docker host's (same caveat as decision 2.13).
- **Rejected:** B, `track_commit_timestamp` (exact, but changes the provided `docker-compose.yml` and needs a database restart, so the clean rebuild would depend on it, for a few milliseconds). C, writing metrics in a second transaction after commit (breaks ADR-001: a crash between the two commits leaves data without metrics).

### 3.8 The write transaction (`jobs/common/writer.py`, 2026-12-19)
- **Steps, one transaction:** (1) COPY the batch's rows into a temporary staging table (`ON COMMIT DROP`, so nothing is left behind after a crash); (2) insert clean rows into `raw_events`, deciding the category in SQL, skipping IDs in `raw_events` (`ON CONFLICT`) or in `quarantine` (`NOT EXISTS`), `RETURNING event_id`; (3) insert broken rows into `quarantine`, skipping IDs in `raw_events`, `ON CONFLICT DO NOTHING` (covers both the `event_id` and the `md5(raw_line)` indexes), `RETURNING event_id, raw_line`; (4) count per file in Python (`count_outcomes`); Phase 4's scoreboard slots in here, from step 2's RETURNING rows only; (5) metrics and per-file metrics; (6) stamp `committed_at` (decision 3.7), COMMIT.
- **The `'unknown'` trap:** `unknown` is a row of `categories` (for the foreign key), so a feed row whose category text is literally `unknown` would match it as an "exact text" category, get source `text`, break `raw_events`' rule "`unknown` <=> source `none`", and fail the whole batch. The text join therefore excludes `unknown`.
- **Counting from RETURNING, not by re-checking:** a staged row that was neither inserted nor quarantined was skipped by the database because its ID (or raw line) was already used in an earlier batch, so it is a duplicate across batches. Counts come from what each INSERT reported back, in separate statements (decision 2.16's lesson). The `CHECK`s on the metrics tables refuse any batch whose counts don't add up, and the code raises before that.
- **`first_copies` now also keeps only the first of identical no-ID lines** (`row_key`: event ID, or raw line when there is no valid ID). RETURNING can only give the target table's columns, so outcomes are matched back by event ID, or by raw line for no-ID rows; two identical no-ID lines in one batch would otherwise be ambiguous and their per-file counts could land on the wrong file. It is the same rule as the database's `md5(raw_line)` index, applied first.
- **Every file in the batch gets a per-file metrics row**, even one with only a header (0 rows read).
- **Failure:** any error rolls the whole batch back and is re-raised, so the job stops (decision 2.1). The connection runs in autocommit mode and `conn.transaction()` opens and commits the transaction.
- **Tests (writer):** `jobs/tests/test_writer.py` (8 unit tests of the counting, incl. the worked example and a Drill 1 re-run) and `jobs/tests/test_writer_db.py` (7 tests of the real SQL against PostgreSQL, whole chain except Spark, rolled back: worked example incl. the `'unknown'` trap, 6 category cases, quarantine blocking across batches, fake in a later file of the same batch, a re-run, metrics rows, exact values). **Result (2026-12-19): 8/8 and 7/7 pass; nothing left behind.**

### 3.9 Trigger interval: every 5 seconds, as a command-line setting (2026-12-19, option B)
- **Budget:** a file is queryable after settling (2.0-2.5 s) + waiting for the next trigger (0 to T) + Spark planning the batch (listing `ready/`, reading files; about a second, growing with the folder) + splitting, cleaning, collecting and the transaction (a second or two at normal volume). Worst case is about 2.5 + T + batch time. At T = 5: about 10 s, a third of the 30-second bar, leaving room for slower batches under load (Phase 7). The generator writes a file about every 3 s, so a batch usually holds 1-2 files.
- **Setting, not a constant:** `--trigger-seconds` (default 5, 1-60), so Phase 6 measures at 5 and Phase 7 can try other values without code changes; the runbook says how to change it.
- **Rejected:** A, no fixed interval (next batch as soon as the last ends): lowest latency, but Spark lists `ready/` non-stop on the same 2 CPUs and makes a tiny batch (one transaction, one metrics row) per file, to gain 2-3 s we don't need. C, 10 s: about 15 s worst case, spends half the headroom before load testing. D, 20 s or more: too little room.
- **Evaluated in Phase 7; recommendations, not enabled:** `maxFilesPerTrigger` (a cap on files per batch; after a restart or a 200-file replay everything waiting arrives as one batch through the driver) and `cleanSource=delete` on `ready/` (removes processed links so listing stays fast; the originals stay in `landing/` thanks to hard links).

### 3.10 How the job is wired (`jobs/stream_job.py`, 2026-12-19)
- **Read:** `format("text")` with `wholetext` on `landing/ready/`; `_metadata.file_path` -> `source_file`, `_metadata.file_modification_time` -> `file_landed_at`.
- **UDF:** `parse_file` (in `common/batch.py`: split into numbered lines + `clean_line`) returns an array of structs (`common/schema.py`), exploded with `explode_outer` so an empty file still produces a row and gets its metrics row. The struct's field names are checked against `RESULT_KEYS` at start-up, so a mismatch stops the job instead of silently becoming NULL. `common/` is shipped to Spark's Python workers as a zip with `addPyFile`.
- **foreachBatch:** `collect()` -> `assemble_batch` (counts header lines and unusable product IDs per file, marks times as UTC) -> `first_copies` -> `write_batch` on a **new connection per batch** (connect timeout 10 s, statement timeout 60 s; sturdier than one connection all day, which a database restart would silently break). One log line per batch: files, rows read = inserted + duplicate + quarantined, header lines, unusable product IDs, oldest file's wait, batch duration; a WARNING when the oldest file waited more than 30 s (the real alert is Phase 6).
- **UTC everywhere:** the process time zone is set to UTC (Spark hands timestamps back in local time) and `spark.sql.session.timeZone=UTC`; `as_utc` marks them explicitly.
- **Failure:** a failed batch ends `awaitTermination` with an error -> logged, exit code 1. The settler's `on_failure` stops the query (also if it fails before the query exists) -> exit code 1. Ctrl-C stops cleanly.
- **Names:** `--stream-name` (default `raw_events_v1`) is the metrics `stream_name`, Spark's query name, and the checkpoint folder (`CHECKPOINT_DIR/<name>`), so Drill 2's checkpoint-breaking change just runs under a new name.
- **Tests:** `test_batch.py` now 29 (adds `parse_file`, `assemble_batch`, `as_utc`), `test_config.py` 4. README has the run order and "start again from nothing" (files, checkpoint and tables cleared together).

### 3.11 Stopping cleanly: our own signal handler only raises a flag (2026-12-19, found in the smoke run)
- **What happened:** in the first real run, Ctrl-C produced a wall of `py4j` errors (`RuntimeError: reentrant call`) and exit code 1. PySpark installs its own SIGINT handler, which calls into Java (`cancelAllJobs`) from inside the signal, on the same Py4J connection the main thread was blocked on in `awaitTermination`. No data was harmed, but a runbook can't say "stop the job" and then show a crash.
- **Decision:** after Spark starts, the job installs its own handler for SIGINT (Ctrl-C) and SIGTERM (`docker stop`) that only sets a flag. The main thread polls once a second (`query.isActive`, then the flag), calls `query.stop()` itself, and reads `query.exception()` to tell a clean stop (exit 0) from a failed batch (exit 1). Calls into Java happen only in the main thread, never inside a signal handler.
- **Stopping mid-batch is safe:** if the batch hadn't committed, its transaction rolls back; if it had, the next start re-runs it and inserts nothing (decision 2.18).
- Also from the smoke run: the UDF is wrapped in a function without type hints (PySpark 4 warned it couldn't infer a UDF kind from them), and the `py4j` logger is set to WARNING (it logged every call at INFO).
- **Update after the evidence run (2026-12-20):** Ctrl-C in a `docker compose exec` terminal reaches **every process in that terminal**, including Spark's Java process (`spark-submit`), whose own shutdown hook stops the SparkContext. In the evidence run Java won the race: our `query.stop()` then failed with `Cannot call methods on a stopped SparkContext` and the job ended with a traceback (non-zero exit). No data was at risk (the job was idle, and a cut-off batch is safe either way). **Fix:** the wait loop checks the stop flag *before* asking Java whether the query is active, so after a stop request nothing asks Java about the query any more; `query.stop()` and `spark.stop()` run through `shutdown_step`, which logs "Spark had already shut itself down (expected)" instead of crashing. A requested stop exits 0; a query that ended without a stop request and with an error still exits 1.
- **But Ctrl-C still exits 130 (stop test, 2026-12-20 00:08Z):** `docker compose exec` reports the exit code of the process it started, `spark-submit` (Java), not our Python job. Java gets the same SIGINT and exits the standard way, 128 + 2 = 130, ending the Python side before it logs its last line. Our code can't change that while the signal reaches Java.
- **Graceful stop (decision, tested 2026-12-20 00:11Z, `evidence/phase3/stop_test.txt`):** send SIGINT only to the Python driver: `docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'`. The pattern matches only the process whose command line starts with `python3` (verified with `pgrep`: one match, not the Java `SparkSubmit` process). Our handler then stops the query and Spark properly: exit code **0**, log ends "stream raw_events_v1 stopped (exit code 0)", no errors, nothing loaded, no process left. Spark prints a harmless `DAGScheduler: Failed to cancel job group ... Cannot find active jobs` WARN when an idle query is stopped.
- **Runbook:** stop with the `pkill` command (exit 0). Ctrl-C is equally safe for the data but exits 130. The same `pkill` is how Phase 6 can pause the job on purpose for the alert test.

## Phase 4: scoreboard and late data

### 4.1 The scoreboard is recounted from `raw_events`, not added to (2026-12-20, option B; becomes ADR-002)
- **Decision:** in step 4 of the write transaction (decision 3.8), step 2's `RETURNING` rows are used only to find which minutes changed. Those minutes are then recounted from `raw_events` (`count(*) ... GROUP BY minute, category, event_type`), and the scoreboard cells are **overwritten** (`ON CONFLICT ... DO UPDATE SET event_count = EXCLUDED.event_count`), never added to. If nothing was inserted, no minutes were touched and step 4 does nothing. The recount is a separate statement after the insert, in the same transaction, so it sees the new rows (lesson from 2.16).
- **Worked example:** (12:03, Phones, view) = 40. A batch inserts 2 new Phones views at 12:03: the recount gives 42, and the cell is set to 42. A re-upload or Drill 1 re-run inserts nothing, so the cell stays at 42. If the recount ever ran twice, it would still give 42, whereas adding would give 44.
- **Why:**
  1. Duplicate safety comes from the method itself: running the update twice cannot double count, because it sets the value rather than adding to it.
  2. It repairs itself: the next batch that touches a wrong minute corrects it.
  3. One query serves the per-batch update and the Drill 2 rebuild (the same recount over the whole day). *(Corrected in 5.5: the Phase 5 reconcile check uses its own read-only recount with the same rule and constant, not this query.)*
  4. The late-data rule (ADR-003) becomes a `WHERE` clause on `raw_events` columns (`event_time`, `file_landed_at`), so a rebuild applies exactly the same rule as live running.
- **Rejected:**
  - A, add the new rows' counts (`event_count = event_count + new`): simplest and least work, and what decision 2.10 assumed, but a cell that is ever wrong stays wrong, and Drill 2 would need a second (recount) query that must always agree with the adding one.
  - C, Spark windowed aggregation with a watermark: Spark only knows what it read, not what PostgreSQL accepted. Cross-batch duplicates and the "ID used up in quarantine" rule (finding 4) are decided in the database. Spark's counts live in the checkpoint, so Drill 2 starts them from zero, and it would be a second write outside the batch's transaction.
- **Cost:** each batch re-reads the events of the minutes it touched (usually 1-3 minutes, about 1,560 events a minute at today's 26 events a second) through the `event_time` index. That is milliseconds today. Measure it in Phase 7. If it ever becomes too slow, fall back to A, which uses the same table and key.

### 4.2 Late data: a 30-minute limit, measured from when the file landed (2026-12-20, option B; becomes ADR-003)
- **Decision:** lateness = `file_landed_at - event_time`. An event more than 30 minutes late is still inserted into `raw_events` (so daily totals match Finance) but is **not counted on the scoreboard**. Each batch counts how many it had, so they are never left out silently. A scoreboard minute is therefore final once it is 30 minutes old.
- **Why 30 minutes (finding 7, the Phase 1 run):** 29,738 events arrived within 30 s, 388 within 2 min, 904 within 2-30 min, and 128 after more than an hour (up to 30 hours). The median is 13 s, p95 25 s and p99 20 min. A 30-minute limit keeps everything up to and beyond p99 and leaves out 128 of about 31,158 valid events (0.4%), all of them more than an hour late. Nothing in the feed fell between 30 and 60 minutes, so any limit in that range gives the same result on this data; 30 is the smallest.
- **Why measure from landing time, not processing time:** our own outages must not cost Nana numbers. Example: the job is down for an hour (Drill 1) while files keep landing on time. When it restarts, those events are an hour old, but each file landed within seconds of its events, so they are on time and all counted. Measuring from processing time would wrongly throw an hour of sales off the scoreboard.
- **Fits decision 4.1:** both times are stored in `raw_events`, so the rule is one extra condition in the recount query, and a Drill 2 rebuild applies exactly the same rule as live running.
- **Replayed files:** their events look hours late (the file is new, the events are old), but they are all duplicates, so they never reach the scoreboard anyway.
- **Rejected:**
  - A, no limit: the scoreboard would always equal `raw_events`, but any old minute (even yesterday's) could change at any time, so the analyst could never treat a minute as final.
  - C, count very late events in the minute they arrived: that would show yesterday's purchase as happening now, a wrong number that looks right.
- **Cost:** the scoreboard leaves out about 0.4% of events (those more than 30 minutes late). Daily totals for Finance come from `raw_events`, which includes them. The reconciliation must state this: scoreboard = on-time `raw_events` rows, and the too-late count makes up the difference.

## Phase 5: prove it, and draft the runbook

### 5.1 Line endings: LF for every text file on checkout, CRLF only for PowerShell scripts (2026-12-20, option B)
- **Finding:** the plan asked for a new `.gitattributes`, but one has existed since the Phase 0 commit (80ad8bf): `* text=auto`, `*.sh`/`*.py`/`*.sql` `text eol=lf`, `*.ps1 text eol=crlf`. On GitHub every file is stored with LF. So the files the containers read (`jobs/` is all `.py`, the `sql/` files, `event_generator.py`) have always been LF on the development machine's disk. Everything that matched only `* text=auto` (`.md`, `.yml`, `.txt`, `Dockerfile`, `.env.example`) was checked out as CRLF, because `core.autocrlf=true` on that machine.
- **Why it matters (example):** a Linux tool inside a container reading a CRLF file sees a stray `\r` at the end of each line; a shell script whose first line is `#!/bin/sh\r` fails with "bad interpreter".
- **Decision:** make LF the default for every text file: `* text=auto eol=lf`. Keep the explicit `.sh`/`.py`/`.sql` lines, and keep `*.ps1 text eol=crlf` (later lines win). Mark images (`png`, `jpg`, `jpeg`, `gif`) as `binary` for the screenshots folder.
- **Why:** Phase 5 adds new files (drill scripts, maybe a CSV fixture for a late-file test or a config file), and any new file type read inside a container is then LF without anyone remembering to add a line. Working copies also match GitHub byte for byte.
- **Why `.ps1` stays CRLF:** it is the Windows convention, and the scripts have run that way since Phase 2; there's no reason to change working scripts.
- **Rejected:** A, leave the file as it is. Defensible (nothing in use today was at risk), but each new file type would rely on someone remembering a line.
- **Cost:** a one-time refresh of the working copy (only safe with no uncommitted changes). Git may print "CRLF will be replaced by LF" when PowerShell writes evidence files; that is harmless (it is the normalisation working).
- **Correction (the first attempt stopped after step 2, correctly):** the finding above was wrong about the working copy on disk. `.gitattributes` acts only when Git **writes** a file (checkout); a file created on the machine keeps whatever endings its writer used, and Git only normalises the stored copy. So 13 files were CRLF on disk, including `jobs/tools/profile_feed.py` (visible inside the Spark container) and `sql/050_product_catalog.sql` / `sql/055_product_catalog_data.sql` (055 was written by `Out-File`), while the three `.ps1` scripts were LF on disk (written LF and never checked out again). No harm done: Python accepts CRLF, and neither SQL file has a string spanning a line, so psql saw the `\r` only as whitespace at line ends. **The refresh therefore covers every file whose disk copy doesn't match its rule** (CRLF non-`.ps1` files, and LF `.ps1` files), including `jobs/` and `sql/`, by checkout only; the stored content doesn't change. Also: Git Bash's `grep` hides carriage returns unless given `-U`.
- **Parked (not part of 5.1):** 5 tracked files start with a UTF-8 byte-order mark: `sql/055_product_catalog_data.sql`, `evidence/phase1/first_look.md`, `evidence/phase1/profile.md`, `evidence/phase2/constraint_tests.txt`, `evidence/phase2/init_db_rerun.txt` (all from `Out-File -Encoding utf8`). Graders have flagged BOMs before. Cleaned in Phase 9: only the 3 BOM bytes removed from each file, nothing else changed (`evidence/phase9/bom_before.txt`, `bom_after.txt`).

### 5.2 `reconcile.py` runs inside the Spark container, as `jobs/tools/reconcile.py` (2026-12-20, option B)
- **The problem:** the feed files are in the `spark_landing` Docker volume, which Windows can't read; only the Spark container sees them. The database port is exposed to Windows, but the feed is not.
- **Decision:** the script lives at `jobs/tools/reconcile.py`, next to `profile_feed.py`, and runs with `docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py`. The Phase 0 `scripts/reconcile.py` stub was removed; the implemented checker is in `jobs/tools/reconcile.py`.
- **Why:** the container already has Python, psycopg, the `PG*` connection variables (from `.env`, so no password is written anywhere) and the feed, and it can reuse the tested code in `jobs/common/`. One command, nothing to install or copy, the same way `profile_feed.py` runs, which matters for a teammate following the runbook cold during a drill.
- **Rejected:**
  - A, on Windows (what the Phase 0 stub described): Python and psycopg installed on Windows, the whole feed copied out of the volume with `docker cp` before every run (two extra steps that can fail mid-drill), and the database password needed on Windows.
  - C, keep the file in `scripts/` and pipe it into the container (`python3 - < scripts/reconcile.py`): works, but an awkward command under pressure, and the script would have to change Python's search path to reuse `jobs/common/`.

### 5.3 `reconcile.py` checks the feed by event ID, without judging the lines (2026-12-20, option B)
- **The brief:** Drill 1 must be proven "with a reconciliation against the feed", so the check opens the feed files itself instead of trusting the pipeline's own counts.
- **Decision:** for each data line, the script reads only the first field (the event ID) with the `csv` module. It does not decide whether a line is good or broken. It checks a chain, each link by something other than the pipeline:
  1. **Nothing lost:** every distinct ID in the feed is in `raw_events` or `quarantine`; a line with no usable ID is in `quarantine` by its exact text.
  2. **Nothing twice:** no ID is in both tables, or twice in either.
  3. **Nothing invented:** no table row has an ID or source file that isn't in the feed.
  4. **Every line read:** for each file, every committed batch attempt that read it read exactly the file's line count (a Drill 1 re-run reads the file again, all duplicates).
  5. **The scoreboard follows:** scoreboard = a fresh recount of on-time `raw_events` (UTC, the same 30-minute constant), and scoreboard total + too late = `raw_events` rows.
- **Worked example:** a file with a header, two good lines, one bad-price line, a repeat of the first ID and a line `abc,` gives 5 data lines = 2 inserted + 2 quarantined + 1 duplicate; three distinct IDs, each found in exactly one table, and `abc,` found in quarantine by its text.
- **Why:** it answers the drill's question (nothing lost, nothing counted twice) from the feed itself, with simple code a reviewer can believe. Whether a line *should* have been quarantined is proven by the unit tests (128 Python + 13 SQL), not here.
- **Rejected:**
  - A, trust `pipeline_metrics`: never opens the feed, so a line the job silently lost would never be noticed.
  - C, re-run `clean_line`, `first_copies`, the category lookup and the late rule over the feed and compare line by line: mostly the same code checking itself (a cleaning bug would appear on both sides and pass), plus a second, Python copy of the SQL category and late logic that could drift.

### 5.4 `reconcile.py` runs while the job is running: one snapshot, finished files checked, the rest listed as pending (2026-12-20, option B)
- **The problem:** in a drill the job and generator keep running. A file that landed 2 seconds before the check hasn't been processed yet, so its IDs aren't in any table; a naive check would call it lost (a false alarm mid-drill).
- **Decision:** the script reads every table inside one read-only snapshot transaction (so it never sees a batch half-committed), checks the feed files the job had finished in that snapshot against all five links of 5.3, and lists the other feed files as **pending** with how long ago each landed, without calling them lost.
- **Exit codes:** 0 PASS with nothing pending; 1 FAIL; 2 could not run (for example the database is down); 3 PASS so far with files pending (run again shortly). Final evidence is taken with nothing pending.
- **Why:** it works the same in a calm rehearsal and a live drill, and never needs the pipeline stopped to prove it is healthy.
- **Rejected:** A, only run with the job stopped and caught up: simpler, but you'd have to stop a live pipeline mid-drill just to check it.
- **Not its job:** a file pending for minutes means the job is stuck; that is the Phase 6 freshness alert's job, but the pending ages make it visible here too.

### 5.5 Correction to 4.1: the reconcile check does NOT share the live update's query (2026-12-20, found while building `reconcile.py`)
- **What was wrong:** decision 4.1 (point 3), ADR-002 and a comment in `writer.py` said `RECOUNT_MINUTES` is "one query for three jobs": the live update, the Drill 2 rebuild and the reconcile check. It can't be the reconcile check: it writes to the scoreboard, and `reconcile.py` is read-only.
- **What is true:** `reconcile.py` (check 5a) runs its own read-only recount with the same rule (`file_landed_at - event_time <= limit`, minutes in UTC) and the same `LATE_THRESHOLD` constant. That is better, not worse: by the reasoning of 5.3, a checker that reused the live query would pass a bug in that query. What is shared is the rule and the number, not the code. The Drill 2 rebuild still can use `RECOUNT_MINUTES` over every minute of the day (it writes), but that is only proven once piece 4 is rehearsed, so docs say "can", not "is", until then.
- **Fixed in:** `writer.py` comment, ADR-002 (two places).

### 5.6 Drill 1 rehearsal: hold the job inside each "in flight" window from outside, then kill; plus one plain kill (2026-12-20, option B)
- **The windows:** each batch (1) writes to PostgreSQL in one transaction, then (2) Spark records it as done in the checkpoint's commit log. Killed between batches: nothing in flight. **Window 1**, before the COMMIT: PostgreSQL rolls the transaction back; Spark redoes the batch on restart and inserts it normally (one committed attempt). **Window 2**, after the COMMIT but before Spark's commit log: Spark redoes the batch, which inserts 0 and counts every row as a duplicate (two committed attempts; `reconcile.py` lists the files as re-run). Window 2 is where a weaker design would double count.
- **Decision:** no code changes. **Window 1:** a second database session holds `LOCK TABLE scoreboard IN EXCLUSIVE MODE` for about 40 s, so the job's next batch inserts into `raw_events`, then waits at the scoreboard recount inside its open transaction; the job is killed there (SIGKILL), well within its 60 s statement timeout. **Window 2:** the checkpoint's `commits/` folder is made read-only, so the batch commits in PostgreSQL and the job then fails writing Spark's commit log; the folder is made writable again and the job restarted. **Then one plain SIGKILL** at an arbitrary moment, the everyday case. After each, restart and run `reconcile.py`; the final run (feed finished, nothing pending) must PASS with exit 0.
- **Why:** it proves both windows deterministically with the job exactly as it will run in the real drill. A random kill (A) almost always lands between batches (a batch's write takes well under a second of each 5 s), so it would prove little about mid-batch on its own.
- **Rejected:** A on its own (above). C, a test-only "pause here" switch in the job's code: most precise, but it puts test code into the production job.
- **Honest limit:** window 2 is reached by a failure (Spark can't write its commit log), not a kill signal. The state it leaves (batch committed in PostgreSQL, not in Spark's commit log) is exactly what a kill at that moment would leave, and that state is what the restart has to handle.
- **Fresh start required:** the cohort seeds the generator, so a new run on top of the Phase 4 data would emit the same event IDs (all duplicates, nothing ever reaching the scoreboard, so the window 1 lock would never catch a batch). The rehearsal starts from nothing (files, checkpoint, tables), as the README describes; the Phase 4 evidence and its reconcile result are already committed.
- **Result (2026-12-20, commit e9949ce, `evidence/phase5/drill1/`):** window 1 batch 14 invisible while in flight, redone once on restart; window 2 batch 20 redone with 0 inserted, 50 duplicates, scoreboard untouched; plain kill between batches; final reconcile PASS, 18,767 lines = 18,553 distinct + 214 duplicates + 0 lost, equal to the generator's 18,767 rows.
- **Kill method in the rehearsal:** SIGKILL to the job's processes (Java `SparkSubmit` and the Python driver) while the generator keeps running in the same container, so files keep landing during the outage. The instructor may kill differently (for example the whole container, which would stop the generator too); the runbook (piece 5) must cover bringing the container back.

### 5.7 Drill 2 rehearsal: the full switch-over to a new checkpoint, with a made-up scoreboard change (2026-12-20, option B)
- **Finding first:** Spark refuses to reuse a checkpoint after changes to *stateful* operations (aggregations, de-duplication, joins it keeps in its state) or to the input sources (Spark docs, "Recovery Semantics after Changes in a Streaming Query"). This job's Spark query has no stateful operations: it reads files and hands each batch to Python; all counting is in PostgreSQL, and the checkpoint only records which files were read. So most scoreboard changes (window size, a new aggregate, a new grouping) can ship on the SAME checkpoint: stop, change the SQL/code, rebuild the scoreboard from `raw_events`, restart. Worth stating in the ADRs and the memo.
- **Decision:** rehearse the harder path anyway, because the drill may declare the checkpoint unusable, or the change may genuinely touch Spark (for example a new source): stop the old stream; keep its checkpoint (renamed, not deleted) until the new one is proven; start under a new stream name (fresh checkpoint); rebuild the day's scoreboard from `raw_events`; reconcile. The fresh checkpoint makes Spark re-read every file already in `ready/`; all of it must come back as duplicates (a second proof of duplicate safety).
- **The runbook** opens Drill 2 with one question, "does the change touch Spark's query (source, stateful operations), or only the SQL?", and describes both paths; the light path is the full one without the checkpoint switch.
- **Rejected:** A, the light path only (leaves the scenario the drill describes unrehearsed); C, both as separate rehearsals (most of the work done twice).

### 5.8 The Drill 2 rehearsal's change: a money column on the scoreboard, `value_ghs` (2026-12-20, option B; kept afterwards)
- **Decision:** each scoreboard cell also holds `value_ghs` = sum of `quantity * unit_price_ghs` over the same on-time events it counts. For `purchase` cells that is revenue per minute per category; for `add_to_cart` cells it is the value going into carts, the signal Nana missed in last month's phone-accessories sale (carts filling, no checkouts). Stored for every event type, so every cell has the same shape; the analyst view shows revenue and cart value.
- **What changes:** a new SQL file adds the column (so a clean rebuild gets it too); the recount query also sums the value; the `scoreboard_by_minute` view gets revenue and cart-value columns; `reconcile.py`'s scoreboard check compares the value as well as the count; tests for each. Too-late events are left out of the value exactly as they are left out of the count.
- **Why:** a genuine change to how the scoreboard is aggregated, worth keeping, and it fits Nana's own example.
- **Rejected:** A, 5-minute windows (the brief asks for roughly every minute, so it would make the scoreboard worse and need a second switch-over to undo); C, counting by city as well (new primary key, many more cells, harder to read, not something Nana asked for).
- **Not the Phase 8 improvement**, but it gives one something to build on (for example an alert when cart value climbs while purchases don't).

### 5.9 Drill 2 switch-over order: rebuild the scoreboard in the gap, with nothing writing; the rebuild locks the scoreboard as a safety belt (2026-12-20, option B)
- **The risk:** two recounts of the same minute at once can leave a stale cell. Example: the live batch has inserted 3 new Phones views at 14:03 (uncommitted) and recounts the cell as 43; the rebuild, which can't see those rows, recounts it as 40; the batch commits 43, then the rebuild commits 40 on top. Wrong until a later batch touches 14:03 again.
- **Decision:** the order is (1) stop the old stream, (2) apply the schema change, (3) rebuild the whole scoreboard from `raw_events` with no job running, (4) start the new stream. The rebuild tool also takes `LOCK TABLE scoreboard IN EXCLUSIVE MODE` before recounting, in the same transaction: if a job were running anyway, its batch would either finish first (the lock waits for it, and the rebuild's later statements see its committed rows) or wait for the rebuild and recount after it, so the newer number always wins.
- **Rejected:** A, start the new stream first and rebuild while it runs: shortest outage, but the race above, and older cells show a value of 0 until the rebuild finishes.
- **The re-read of every file by the fresh checkpoint:** allowed and measured, not capped. The new stream's first batch re-reads all files (about 18,800 rows in the rehearsal), all duplicates. `maxFilesPerTrigger` stays parked for Phase 7; the rehearsal's first-batch time shows whether the real drill needs it.

### 5.10 SQL files are the desired state, re-run every time: the scoreboard view moves to 035; `value_ghs` is unbounded `numeric` (2026-12-20, found while building 5.8)
- **What was wrong in the spec:** it assumed an existing database "gets 035 only". In fact `init_db.ps1` re-applies every top-level `sql/*.sql` file on every run. 030's `CREATE OR REPLACE VIEW` (7 columns) would then run after 035's 9-column view existed, and PostgreSQL refuses to drop columns from a view, so every re-run after the first would fail at 030, breaking the README's "safe to re-run".
- **Decision:** `sql/030_scoreboard.sql` holds only the table; `scoreboard_by_minute` is defined once, in `sql/035_scoreboard_value.sql` (the original 7 columns in order, then `revenue_ghs`, `cart_value_ghs`). Rule from now on: every SQL file describes the state the database should be in and must be safe to re-run after every other file; it is not a one-off migration.
- **Rejected:** a `DROP VIEW IF EXISTS` in 030 (two definitions of the same view that can drift); a separate money view, leaving 030 untouched (the analyst would look in two places).
- **Also:** `value_ghs` is plain `numeric` (no precision limit), still `NOT NULL DEFAULT 0 CHECK (value_ghs >= 0)`. With `numeric(14,2)`, one absurd but valid event (cleaning accepts prices up to 10 billion cedis and quantities up to 2.1 billion) could overflow a cell and stop the batch: feed data stopping the job, which decision 2.1 reserves for pipeline bugs. The sums are of 2-decimal prices times whole quantities, so they stay exact to the pesewa.
- **Proof required in the rehearsal:** `init_db.ps1` is run twice after the merge, and the second run must succeed.
- Built on branch `scoreboard-value`, commit eebf050, since merged into `main`.

### 5.11 The runbook is proven by a cold test: a fresh session that has never seen the code follows only `runbook.md` after the whole Spark container is killed (2026-12-20, option B; a real teammate later if available)
- **Brief:** "written for a teammate on call who has never seen your code ... Test it: someone else should be able to follow it cold."
- **Decision:** (1) `runbook.md` is drafted from the rehearsal evidence and the README, plus a read-only `jobs/tools/status.py` (one command: job running or not, last committed batch per stream, any batch in flight and its files, files waiting, retired checkpoints), so the reader never has to interpret Spark's checkpoint folders by hand. (2) A separate "drill master" session starts the job and feed and kills the whole Spark container (`docker compose kill spark`) mid-run, the container-kill gap at that stage (closed by attempt 2 below) (it also stops the generator and may leave a half-written file). (3) A fresh session with no knowledge of the code, told to use only `runbook.md`, recovers and proves it with `reconcile.py`, logging every step and every place it hesitated, guessed or needed more than the runbook. (4) Those notes become runbook fixes.
- **Why:** it actually tests "followable cold", with a reader who knows Docker but not this code, and it closes the container-kill gap.
- **Rejected:** A, draft and review only (nobody follows it cold; the container kill stays unrehearsed). C, a real teammate now: the strongest proof, but depends on someone being free; kept as a follow-up (Phase 8).
- **Result (commit c803f5d):** attempt 1 was invalid (the on-call session ran before anything was killed) but found the log-location gaps; attempt 2: a fresh session, using only `runbook.md`, recovered from `docker compose kill spark` (killed 19:24:57Z, first new batch 19:26:37Z) and reconcile passed. It also caught one wrong instruction (the job's own PySpark workers shown as leftovers to kill), fixed in `status.py` and the runbook.
- **Runbook content rules:** only steps the rehearsals proved; the freshness alert was added and measured in Phase 6; no DB tests during a real switch; the fresh checkpoint's first batch grows with the day's feed, and its long-wait warning is expected.

## Phase 6: latency report and freshness alert (2026-12-20)

### 6.1 Alert signal = age of the oldest file that has landed but isn't committed yet
- Waiting file = `.csv` in `landing/` or `ready/` with no `pipeline_file_metrics` row (matched by name, any stream). Check every 15 s; FIRE once over 30 s; reminder at most every 30 min; RESOLVE after 2 healthy checks in a row.
- **Why:** catches a dead job (files pile up) without false alarms when the feed is idle; "time since last batch" would alarm on an idle feed and miss a job that commits but falls behind.
- **Rejected:** last `committed_at` age (false alarms when idle); per-batch WARNING in the job log (dies with the job).

### 6.2 The alert runs in its own container from the spark image (`docker compose run -d --rm --name kloudkart_alert spark ...`)
- **Why:** needs the landing volume (Windows can't read it) and the `PG*` variables; a separate container survives a kill of the job or the `spark` container; no compose change. **Cost:** if the alert container dies, nothing alerts (no dead-man's switch): heartbeat log line every 5 min + runbook check.

### 6.3 Database unreachable counts as a breach after 2 failed checks; an email counts as sent only if SMTP accepted it
- **Why:** if the database is down nothing is queryable, so the scoreboard is stale; marking an unsent email as sent would silently swallow the alert. State in a JSON file written atomically, so a restart doesn't re-fire.

### 6.4 One 20-minute measurement run, also the Phase 7 baseline; breach forced by a ~90 s graceful stop at about minute 12
- **Why:** one run gives the steady-state latency, the outage-affected numbers, the alert's FIRE/RESOLVE evidence and the normal events-per-second rate, saving about 40 minutes over separate runs. Steady state = files landed before the stop; outage and after-restart reported separately.

### 6.5 Steady state = files committed before the stop (accepted)
- One file landed 2 s before the graceful stop and waited 119 s; it belongs to the outage, not normal running. The SQL shows the split, so nothing is hidden.

### 6.6 Correction: a fresh checkpoint does not fire the alert by itself
- The re-read files already have `pipeline_file_metrics` rows from the old stream, so they are not "waiting". A Drill 2 switch-over fires the alert only if the job is down for more than 30 s while the feed runs. The Phase 5 note "(c) ... will trip the Phase 6 alert" was wrong. Not rehearsed with the alert running.
- Also accepted: no RESOLVED if the FIRE never got through; `--once` sends nothing and leaves the state alone; `status.py` skips `checkpoints/alerts/`.

## Phase 7: load test and "Is Spark justified?" (2026-12-20)

### 7.1 A new cohort per step (`load_x3`, `load_x10`, ...), no reset
- `event_generator.py` seeds `random.Random` from the cohort name only, so a new cohort = new event IDs = real inserts and recounts. The Phase 6 data stays; no manual `-Reset`. **Cost:** load-test data isn't `cohort_1` (stated in the report); product IDs and categories are the same, prices differ.

### 7.2 x3 + flash sale = `--rate 158 --flash-sale`
- `--rate` paces on rows written; `--flash-sale` only makes each file about 2.1x bigger. So `--rate 79 --flash-sale` is still 79 events/s. A flash sale "roughly doubles traffic", so x3 + flash = 2 x 79 = 158/s, with flash-sized files.

### 7.3 The generator runs in its own container (`docker compose run --name kloudkart_gen spark ...`)
- In production the storefront isn't on the Spark machine; separate containers keep the generator's CPU out of the job's numbers. **Cost:** both still share the host's CPUs (stated).

### 7.4 The ladder and the break rule
- Steps 26, 79, 158F, 264, 528, 1320, 2640, 5280, 13200 events/s, 4 minutes each (x1: 3). Steady window = files landed from 30 s into the step. BROKEN = steady p95 >= 30 s, last-minute p95 >= 30 s, backlog not cleared in 5 minutes, or the job dies. GENERATOR LIMIT = achieved < 90% of asked. Stop at the first; one midpoint step to narrow a break. The generator's ceiling is measured first, so "pipeline broke" and "generator couldn't go faster" can be told apart.

### 7.5 Measure the system as it is; no tuning mid-test
- `maxFilesPerTrigger`, the trigger interval and indexes stay as they are. The largest measured batch (rows, seconds, memory) decides `maxFilesPerTrigger` afterwards, as a recommendation.

### 7.6 One catch-up test at x3
- 2-minute graceful stop while the generator runs, then restart; time the first batch and the return to normal latency; expect exactly one FIRE and one RESOLVE email.

### 7.7 The simpler design gets a measured number (`jobs/tools/bench_clean.py`)
- Times the same `split_file_lines` + `clean_line` + `first_copies` in one process on one core (no Spark, no DB); the DB cost per row comes from the load test's time split. ADR-004 then argues "a single process would need X CPU-seconds per second" from arithmetic on measurements, not from reputation.

### 7.8 Per-batch time split in the job log (the only job change)
- Four durations per batch: driver side (read, collect, assemble, first_copies), inserts, recount, metrics + commit. No behaviour or schema change. **Why:** ADR-004 must say which part breaks first; if it is the driver or PostgreSQL, more Spark workers wouldn't help without changing ADR-001.

## Phase 8: drill-ready system, improvement, post-mortem template (2026-12-20)

### 8.1 Build and test on the empty system first, start the live feed last
- DB tests must not run while the job runs (runbook rule), so the Phase 8 setup clears files and checkpoints, builds, runs every test with the tables at 0, then starts Mailpit -> job (`raw_events_v1`, fresh checkpoint) -> both alerts -> generator, and leaves it all running for the drills. Old job/alert logs are renamed, not deleted (`logs/` kept).

### 8.2 Drill feed: cohort_1 in its own container, 240 minutes
- Own container (as 7.3) so a drill kill of `spark` doesn't stop the feed: more realistic, files pile up in `landing/` as they would in production. 240 min = about 380k lines, well inside reconcile's memory limit. Restarting the same cohort later = all duplicates, so a later drill day needs the same reset + clear again (runbook "Making the system drill-ready").

### 8.3 Improvement: "carts filling, purchases not" alert on `value_ghs`
- Value ratio = revenue / cart value. Window = last 15 complete minutes (ending 1 min ago); baseline = earlier minutes of the same UTC day (>= 30 min, else WARMING_UP). FIRE when cart value >= 0.8x baseline per 15 min AND ratio < 0.5x baseline ratio AND >= 30 cart adds; RESOLVE after 2 checks >= 0.75x (hysteresis); reminder at most every 30 min; NO_DATA when the window is empty (freshness alert's job). Email states the estimated missing revenue in GHS.
- **Why:** a broken checkout during a promotion is invisible to the freshness alert and the scoreboard still looks busy; a ratio (not raw counts) stays quiet through a flash sale. Reuses the freshness alert's email/state pattern. **Rejected:** catalogue-miss alert (rarer, smaller money); conversion-rate column (informs, doesn't alert).
- **Limits:** thresholds chosen, not tuned on a real outage; the short simulated tests do not establish a full-day false-alarm rate.

### 8.4 Prove the improvement on rolled-back 1999 fixtures, not the live feed
- Injecting fake broken-checkout events would pollute the drill feed. A DB test writes 1999 scoreboard cells in one transaction, runs the real query and check cycles with a `--now` time, sends real emails to Mailpit (exactly FIRE + RESOLVE), then rolls back.

### 8.5 Post-mortem template + drill-day evidence checklist
- `postmortem.md` with the brief's headings and pre-listed timeline rows; checklist of the exact commands (status, reconcile with `2>&1`, job log copy, Mailpit API, `sql/checks/drill_window.sql`) so drill-day evidence takes minutes. Recovery steps stay in the runbook only.

### 8.6 ADR-004 midpoint sentence and reconcile memory limit
- ADR-004: the midpoint break is CPU-driven (153% x 3,734/2,640 = 216% > 200%; measured 190.76%), numbers checked against evidence first. Runbook: ~1.2 KiB per line (4,096 MiB / 3,416,596) -> about one day of today's feed with the job running; an estimate from one run.

## Phase 9: memo and repo clean-up (2026-12-20)

### 9.1 The memo leads with the re-upload YES (raw events and scoreboard, one reason each)
- **Why:** double-counting scares Nana more than slowness (brief), and graders asked for the most important finding first in plain language. Every number must be sourced from a repo file; the submitted memo records both drills as rehearsed, with the examiner's drills not yet run (see 9.7).

### 9.2 The memo says plainly what stops "matches Finance exactly" being proven
- Held-aside rows with unreadable prices, events more than 30 minutes late (in totals, off the live scoreboard), and simulated test data. **Why:** it's her hard requirement and we can't verify it here; hiding it would be a claim without proof.

### 9.3 Committed decision log: the working log is cleaned into `docs/decision_log.md`
- Keeps every decision number (code comments and ADRs cite them; a check proves every cited number exists); removes people's names, private file names and working notes. **Why:** graders must be able to look up every decision number the code and ADRs cite.

### 9.4 Password search covers full git history; any hit stops the run
- **Why:** the repo is public; rotating the password or rewriting history is the owner's call, not an automatic fix.

### 9.5 Non-ASCII punctuation normalised in written deliverables only, never in evidence or code
- **Why:** graders flagged an em dash rendered as `?`; evidence must stay exactly as the tools produced it.

### 9.6 The clean rebuild (`docker compose down -v`) was not done before submission
- **Why:** the system is live for surprise drills; Phase 9 touches no container, no database and nothing under `jobs/`.

### 9.7 The drills are the instructor's; submitted with rehearsals

The brief says the instructor runs both drills without warning; they had not happened by the submission deadline.
Both were rehearsed in Phase 5 with reconcile proof.
The post-mortem covers the whole-container kill rehearsal, recovered using only the runbook.

## Open ideas
- Alert when many rows arrive with `category_source <> 'product'` (probably a new product missing from the catalogue, so its sales pile up under "unknown"). Considered for the improvement and not built (decision 8.3: rarer, smaller money than the cart alert).
