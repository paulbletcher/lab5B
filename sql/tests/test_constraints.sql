-- test_constraints.sql: proves the tables block duplicates and bad values.
--
-- Everything runs inside one transaction that ends in ROLLBACK, so the test
-- leaves no trace and is safe on a database that already holds real data.
-- Test rows use IDs that cannot clash with real ones: event IDs 'e-test-...',
-- loaded_batch_id -1, raw lines starting 'TEST-ONLY', scoreboard windows in
-- 1999, and stream name 'test-constraints'.
--
-- Run it with scripts/test_db.ps1. It needs the tables from sql/*.sql.
-- Each test writes one PASS/FAIL line to a temp table. The results are shown
-- at the end, and the script raises an error if any test failed, so psql
-- exits with an error code.

BEGIN;

-- ---------------------------------------------------------------------------
-- Results table and helpers
-- ---------------------------------------------------------------------------

CREATE TEMP TABLE test_results (
    test_no integer PRIMARY KEY,
    test    text    NOT NULL,
    result  text    NOT NULL CHECK (result IN ('PASS', 'FAIL'))
);

-- report: write one result line. failed lists the parts of the test that did
-- not behave as expected; empty or NULL means PASS.
CREATE FUNCTION pg_temp.report(p_test_no integer, p_test text, p_failed text[])
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF coalesce(cardinality(p_failed), 0) = 0 THEN
        INSERT INTO test_results VALUES (p_test_no, p_test, 'PASS');
    ELSE
        INSERT INTO test_results
        VALUES (p_test_no,
                p_test || ' -- failed: ' || array_to_string(p_failed, '; '),
                'FAIL');
    END IF;
END $$;

-- load_event: insert one valid row into raw_events the way the pipeline
-- will: skip it if its event_id is already in quarantine, and do nothing if
-- the event_id is already in raw_events. Any argument after the first can be
-- overridden to make the row invalid or unusual. Returns 1 if a row was
-- inserted, 0 if not. A constraint violation is raised as an error.
CREATE FUNCTION pg_temp.load_event(
    p_event_id        text,
    p_source_file     text    DEFAULT 'TEST-ONLY_file_a.csv',
    p_event_type      text    DEFAULT 'view',
    p_quantity        integer DEFAULT 1,
    p_category        text    DEFAULT 'Fashion',
    p_category_source text    DEFAULT 'product',
    p_session_id      text    DEFAULT 's-test-0001',
    p_customer_id     text    DEFAULT 'c-test-0001',
    p_product_id      integer DEFAULT 9015,
    p_currency        text    DEFAULT 'GHS',
    p_ab_variant      text    DEFAULT 'A'
) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    n integer;
BEGIN
    INSERT INTO raw_events (
        event_id, event_time, session_id, customer_id, product_id,
        category, category_source, event_type, quantity,
        unit_price_ghs, currency, device, city, ab_variant,
        raw_line, source_file, file_landed_at, loaded_batch_id)
    SELECT p_event_id, timestamptz '1999-01-01 00:00:10+00',
           p_session_id, p_customer_id, p_product_id,
           p_category, p_category_source, p_event_type, p_quantity,
           10.00, p_currency, 'mobile', 'Accra', p_ab_variant,
           'TEST-ONLY raw line for ' || p_event_id, p_source_file,
           timestamptz '1999-01-01 00:00:15+00', -1
    WHERE NOT EXISTS (SELECT 1 FROM quarantine q WHERE q.event_id = p_event_id)
    ON CONFLICT (event_id) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- quarantine_row: insert one rejected row into quarantine the way the
-- pipeline will: skip it if its event_id is already in raw_events, and do
-- nothing if it clashes with any unique index (same event_id, or same
-- md5(raw_line)). p_event_id may be NULL. Returns 1 if inserted, 0 if not.
CREATE FUNCTION pg_temp.quarantine_row(p_event_id text, p_reason text, p_raw_line text)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    n integer;
BEGIN
    INSERT INTO quarantine (event_id, reason, raw_line, source_file,
                            file_landed_at, loaded_batch_id)
    SELECT p_event_id, p_reason, p_raw_line, 'TEST-ONLY_file_a.csv',
           timestamptz '1999-01-01 00:00:15+00', -1
    WHERE NOT EXISTS (SELECT 1 FROM raw_events r WHERE r.event_id = p_event_id)
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- is_rejected: run one statement. Returns true if the database refused it
-- with a check, not-null, unique or foreign-key violation (its changes are
-- undone), false if it succeeded (its changes stay, until the final
-- ROLLBACK). Any other error is not caught, so it stops the test run.
CREATE FUNCTION pg_temp.is_rejected(p_sql text)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE p_sql;
    RETURN false;
EXCEPTION
    WHEN check_violation OR not_null_violation
      OR unique_violation OR foreign_key_violation THEN
        RETURN true;
END $$;

-- ---------------------------------------------------------------------------
-- Duplicates in raw_events (finding 2: re-uploads and in-file copies)
-- ---------------------------------------------------------------------------

-- Test 1: a first load of 3 new events inserts all 3.
DO $$
DECLARE
    n integer;
BEGIN
    n := pg_temp.load_event('e-test-0001')
       + pg_temp.load_event('e-test-0002')
       + pg_temp.load_event('e-test-0003');
    PERFORM pg_temp.report(1, 'first load of 3 new events inserts 3',
        CASE WHEN n <> 3 THEN ARRAY['inserted ' || n] END);
END $$;

-- Test 2: finding 2. The same 3 events re-uploaded under a new file name,
-- plus 1 new event, insert only the new one. File names cannot be used to
-- spot re-uploads; the event_id key catches them.
DO $$
DECLARE
    n      integer;
    total  integer;
    failed text[];
BEGIN
    n := pg_temp.load_event('e-test-0001', p_source_file => 'TEST-ONLY_file_b.csv')
       + pg_temp.load_event('e-test-0002', p_source_file => 'TEST-ONLY_file_b.csv')
       + pg_temp.load_event('e-test-0003', p_source_file => 'TEST-ONLY_file_b.csv')
       + pg_temp.load_event('e-test-0004', p_source_file => 'TEST-ONLY_file_b.csv');
    IF n <> 1 THEN
        failed := failed || ('inserted ' || n);
    END IF;
    SELECT count(*) INTO total FROM raw_events
    WHERE event_id IN ('e-test-0001', 'e-test-0002', 'e-test-0003', 'e-test-0004');
    IF total <> 4 THEN
        failed := failed || ('raw_events holds ' || total || ' test rows, not 4');
    END IF;
    PERFORM pg_temp.report(2, 're-upload of 3 under a new file name plus 1 new inserts only 1', failed);
END $$;

-- Test 3: finding 4 (reused event IDs). A row with an event_id already in
-- raw_events but different content is not inserted, and the stored row is
-- unchanged.
DO $$
DECLARE
    n      integer;
    failed text[];
BEGIN
    n := pg_temp.load_event('e-test-0001', p_event_type => 'purchase', p_quantity => 3);
    IF n <> 0 THEN
        failed := failed || ('inserted ' || n);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM raw_events
                   WHERE event_id = 'e-test-0001'
                     AND event_type = 'view' AND quantity = 1) THEN
        failed := failed || 'stored row was changed'::text;
    END IF;
    PERFORM pg_temp.report(3, 'reused event_id on different content is not inserted again', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Quarantine and the "ID used up once" rule
-- ---------------------------------------------------------------------------

-- Test 4: finding 4, subtle case. An event_id that is in quarantine blocks a
-- later valid-looking row with the same ID from raw_events.
DO $$
DECLARE
    q      integer;
    n      integer;
    failed text[];
BEGIN
    q := pg_temp.quarantine_row('e-test-0101', 'unknown_event_type',
                                'TEST-ONLY e-test-0101,bad event type');
    IF q <> 1 THEN
        failed := failed || ('setup: quarantined ' || q);
    END IF;
    n := pg_temp.load_event('e-test-0101');
    IF n <> 0 THEN
        failed := failed || ('raw_events inserted ' || n);
    END IF;
    PERFORM pg_temp.report(4, 'event_id in quarantine blocks a later row with the same ID', failed);
END $$;

-- Test 5: finding 2 applied to quarantine. The same bad row re-uploaded (same
-- event_id) is quarantined only once.
DO $$
DECLARE
    a      integer;
    b      integer;
    total  integer;
    failed text[];
BEGIN
    a := pg_temp.quarantine_row('e-test-0102', 'invalid_price',
                                'TEST-ONLY e-test-0102,GHS 240.00');
    b := pg_temp.quarantine_row('e-test-0102', 'invalid_price',
                                'TEST-ONLY e-test-0102,GHS 240.00');
    IF a <> 1 OR b <> 0 THEN
        failed := failed || ('inserted ' || a || ' then ' || b || ', expected 1 then 0');
    END IF;
    SELECT count(*) INTO total FROM quarantine WHERE event_id = 'e-test-0102';
    IF total <> 1 THEN
        failed := failed || ('quarantine holds ' || total || ' rows');
    END IF;
    PERFORM pg_temp.report(5, 'same bad row re-uploaded is not quarantined twice (same event_id)', failed);
END $$;

-- Test 6: finding 10. A bad row with no event_id, re-uploaded, is
-- quarantined once: the unique index on md5(raw_line) catches it.
DO $$
DECLARE
    a      integer;
    b      integer;
    total  integer;
    failed text[];
BEGIN
    a := pg_temp.quarantine_row(NULL, 'missing_event_id', 'TEST-ONLY ,no event id');
    b := pg_temp.quarantine_row(NULL, 'missing_event_id', 'TEST-ONLY ,no event id');
    IF a <> 1 OR b <> 0 THEN
        failed := failed || ('inserted ' || a || ' then ' || b || ', expected 1 then 0');
    END IF;
    SELECT count(*) INTO total FROM quarantine WHERE raw_line = 'TEST-ONLY ,no event id';
    IF total <> 1 THEN
        failed := failed || ('quarantine holds ' || total || ' rows');
    END IF;
    PERFORM pg_temp.report(6, 'bad row with no event_id, re-uploaded, is quarantined once (md5 of raw_line)', failed);
END $$;

-- Test 7: finding 4. A bad row whose event_id is already in raw_events (a
-- copy with an old ID swapped in) is not quarantined: the ID is used up.
DO $$
DECLARE
    q      integer;
    failed text[];
BEGIN
    q := pg_temp.quarantine_row('e-test-0001', 'non_positive_quantity',
                                'TEST-ONLY e-test-0001,quantity 0');
    IF q <> 0 THEN
        failed := failed || ('quarantined ' || q);
    END IF;
    IF EXISTS (SELECT 1 FROM quarantine WHERE event_id = 'e-test-0001') THEN
        failed := failed || 'e-test-0001 is in quarantine'::text;
    END IF;
    PERFORM pg_temp.report(7, 'bad row whose event_id is already in raw_events is not quarantined', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Values the tables must refuse
-- ---------------------------------------------------------------------------

-- Test 8: every statement below must be rejected. Each one breaks exactly
-- one rule and uses a fresh ID, so it cannot be rejected for another reason.
--   checkout:       finding 3 (checkout is mapped to purchase before loading)
--   quantity 0:     finding 10
--   session_id '':  finding 13 (blank becomes NULL, never '')
--   ab_variant '':  decision 3.5 (blank becomes NULL, never '')
--   appliances, category/source pairs: finding 6 (category from product ID)
--   USD:            finding 1 (only GHS and GHp)
--   product_id NULL with source product: finding 6 (a category looked up
--                   by product needs a product_id)
--   reason 'oops':  finding 10 (quarantine reasons are a fixed list)
--   product_catalog 'unknown': finding 12 (the catalogue holds real
--                   categories only); product_id -1 cannot be a real product
--   scoreboard:     categories as data (foreign key to categories)
--   scoreboard value_ghs -0.01: a cell's value is a sum of quantity * price,
--                   which can't be negative (sql/035_scoreboard_value.sql)
DO $$
DECLARE
    c      record;
    failed text[];
BEGIN
    FOR c IN SELECT * FROM (VALUES
        ('raw_events event_type checkout',
         $q$SELECT pg_temp.load_event('e-test-0201', p_event_type => 'checkout')$q$),
        ('raw_events quantity 0',
         $q$SELECT pg_temp.load_event('e-test-0202', p_quantity => 0)$q$),
        ('raw_events session_id empty',
         $q$SELECT pg_temp.load_event('e-test-0203', p_session_id => '')$q$),
        ('raw_events ab_variant empty',
         $q$SELECT pg_temp.load_event('e-test-0210', p_ab_variant => '')$q$),
        ('raw_events category appliances (not in categories)',
         $q$SELECT pg_temp.load_event('e-test-0204', p_category => 'appliances')$q$),
        ('raw_events Fashion with source none',
         $q$SELECT pg_temp.load_event('e-test-0205', p_category_source => 'none')$q$),
        ('raw_events unknown with source product',
         $q$SELECT pg_temp.load_event('e-test-0206', p_category => 'unknown', p_category_source => 'product')$q$),
        ('raw_events currency USD',
         $q$SELECT pg_temp.load_event('e-test-0207', p_currency => 'USD')$q$),
        ('raw_events product_id NULL with source product',
         $q$SELECT pg_temp.load_event('e-test-0209', p_product_id => NULL)$q$),
        ('quarantine reason oops',
         $q$SELECT pg_temp.quarantine_row('e-test-0208', 'oops', 'TEST-ONLY e-test-0208,oops')$q$),
        ('product_catalog category unknown',
         $q$INSERT INTO product_catalog (product_id, category, rows_seen, agreement_pct)
            VALUES (-1, 'unknown', 5, 100.00)$q$),
        ('scoreboard category not in categories',
         $q$INSERT INTO scoreboard (window_start, category, event_type, event_count)
            VALUES ('1999-01-01 00:00:00+00', 'appliances', 'view', 1)$q$),
        ('scoreboard value_ghs -0.01',
         $q$INSERT INTO scoreboard (window_start, category, event_type, event_count, value_ghs)
            VALUES ('1999-01-01 00:01:00+00', 'Fashion', 'view', 1, -0.01)$q$)
    ) AS t(label, sql)
    LOOP
        IF NOT pg_temp.is_rejected(c.sql) THEN
            failed := failed || ('accepted: ' || c.label);
        END IF;
    END LOOP;
    PERFORM pg_temp.report(8, 'bad values are rejected (13 cases)', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Values the tables must accept
-- ---------------------------------------------------------------------------

-- Test 9: findings 12 and 13 (DECISION: keep and flag). An unknown category
-- with source 'none', and NULL session, customer and product IDs, are valid.
-- Decision 3.5: any experiment variant (here a new 'C') and NULL are valid.
DO $$
DECLARE
    c      record;
    failed text[];
BEGIN
    FOR c IN SELECT * FROM (VALUES
        ('e-test-0301', 'category unknown with source none',
         $q$SELECT pg_temp.load_event('e-test-0301', p_category => 'unknown', p_category_source => 'none')$q$),
        ('e-test-0302', 'session_id NULL',
         $q$SELECT pg_temp.load_event('e-test-0302', p_session_id => NULL)$q$),
        ('e-test-0303', 'customer_id NULL',
         $q$SELECT pg_temp.load_event('e-test-0303', p_customer_id => NULL)$q$),
        ('e-test-0304', 'product_id NULL with source text',
         $q$SELECT pg_temp.load_event('e-test-0304', p_product_id => NULL, p_category_source => 'text')$q$),
        ('e-test-0305', 'ab_variant C (a new variant)',
         $q$SELECT pg_temp.load_event('e-test-0305', p_ab_variant => 'C')$q$),
        ('e-test-0306', 'ab_variant NULL',
         $q$SELECT pg_temp.load_event('e-test-0306', p_ab_variant => NULL)$q$)
    ) AS t(event_id, label, sql)
    LOOP
        IF pg_temp.is_rejected(c.sql) THEN
            failed := failed || ('rejected: ' || c.label);
        ELSIF NOT EXISTS (SELECT 1 FROM raw_events WHERE event_id = c.event_id) THEN
            failed := failed || ('not stored: ' || c.label);
        END IF;
    END LOOP;
    PERFORM pg_temp.report(9, 'unknown/none category, NULL session, customer, product, and any ab_variant are accepted', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Metrics must add up (finding 9: rows read = inserted + duplicate +
-- quarantined, per batch and per file)
-- ---------------------------------------------------------------------------

-- Test 10: pipeline_metrics rejects counts that don't add up and accepts
-- ones that do; pipeline_file_metrics rejects counts that don't add up and a
-- metric_id that doesn't exist (identity values are never negative). Both
-- tables reject rows_too_late > rows_inserted and accept rows_too_late =
-- rows_inserted: too-late rows are part of the inserted ones (decision 4.2).
DO $$
DECLARE
    mid    bigint;
    failed text[];
BEGIN
    IF NOT pg_temp.is_rejected($q$
        INSERT INTO pipeline_metrics (stream_name, batch_id, batch_started_at, committed_at,
            files, rows_read, rows_inserted, rows_duplicate, rows_quarantined)
        VALUES ('test-constraints', -1, '1999-01-01 00:00:00+00', '1999-01-01 00:00:05+00',
            1, 100, 90, 5, 4)$q$) THEN
        failed := failed || 'pipeline_metrics accepted 100 = 90 + 5 + 4'::text;
    END IF;

    IF pg_temp.is_rejected($q$
        INSERT INTO pipeline_metrics (stream_name, batch_id, batch_started_at, committed_at,
            files, rows_read, rows_inserted, rows_duplicate, rows_quarantined)
        VALUES ('test-constraints', -2, '1999-01-01 00:00:00+00', '1999-01-01 00:00:05+00',
            1, 100, 90, 6, 4)$q$) THEN
        failed := failed || 'pipeline_metrics rejected 100 = 90 + 6 + 4'::text;
    END IF;

    IF NOT pg_temp.is_rejected($q$
        INSERT INTO pipeline_metrics (stream_name, batch_id, batch_started_at, committed_at,
            files, rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late)
        VALUES ('test-constraints', -3, '1999-01-01 00:00:00+00', '1999-01-01 00:00:05+00',
            1, 100, 90, 6, 4, 91)$q$) THEN
        failed := failed || 'pipeline_metrics accepted rows_too_late 91 > rows_inserted 90'::text;
    END IF;

    IF pg_temp.is_rejected($q$
        INSERT INTO pipeline_metrics (stream_name, batch_id, batch_started_at, committed_at,
            files, rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late)
        VALUES ('test-constraints', -4, '1999-01-01 00:00:00+00', '1999-01-01 00:00:05+00',
            1, 100, 90, 6, 4, 90)$q$) THEN
        failed := failed || 'pipeline_metrics rejected rows_too_late 90 = rows_inserted 90'::text;
    END IF;

    SELECT metric_id INTO mid FROM pipeline_metrics
    WHERE stream_name = 'test-constraints' AND batch_id = -2;

    IF mid IS NULL THEN
        failed := failed || 'no valid pipeline_metrics row to attach file rows to'::text;
    ELSE
        IF NOT pg_temp.is_rejected(format($q$
            INSERT INTO pipeline_file_metrics (metric_id, source_file, file_landed_at,
                rows_read, rows_inserted, rows_duplicate, rows_quarantined)
            VALUES (%s, 'TEST-ONLY_file_a.csv', '1999-01-01 00:00:00+00', 10, 5, 3, 1)$q$, mid)) THEN
            failed := failed || 'pipeline_file_metrics accepted 10 = 5 + 3 + 1'::text;
        END IF;

        IF pg_temp.is_rejected(format($q$
            INSERT INTO pipeline_file_metrics (metric_id, source_file, file_landed_at,
                rows_read, rows_inserted, rows_duplicate, rows_quarantined)
            VALUES (%s, 'TEST-ONLY_file_a.csv', '1999-01-01 00:00:00+00', 10, 6, 3, 1)$q$, mid)) THEN
            failed := failed || 'pipeline_file_metrics rejected 10 = 6 + 3 + 1'::text;
        END IF;

        IF NOT pg_temp.is_rejected(format($q$
            INSERT INTO pipeline_file_metrics (metric_id, source_file, file_landed_at,
                rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late)
            VALUES (%s, 'TEST-ONLY_file_c.csv', '1999-01-01 00:00:00+00', 10, 6, 3, 1, 7)$q$, mid)) THEN
            failed := failed || 'pipeline_file_metrics accepted rows_too_late 7 > rows_inserted 6'::text;
        END IF;

        IF pg_temp.is_rejected(format($q$
            INSERT INTO pipeline_file_metrics (metric_id, source_file, file_landed_at,
                rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late)
            VALUES (%s, 'TEST-ONLY_file_d.csv', '1999-01-01 00:00:00+00', 10, 6, 3, 1, 6)$q$, mid)) THEN
            failed := failed || 'pipeline_file_metrics rejected rows_too_late 6 = rows_inserted 6'::text;
        END IF;
    END IF;

    IF NOT pg_temp.is_rejected($q$
        INSERT INTO pipeline_file_metrics (metric_id, source_file, file_landed_at,
            rows_read, rows_inserted, rows_duplicate, rows_quarantined)
        VALUES (-1, 'TEST-ONLY_file_b.csv', '1999-01-01 00:00:00+00', 10, 6, 3, 1)$q$) THEN
        failed := failed || 'pipeline_file_metrics accepted metric_id -1'::text;
    END IF;

    PERFORM pg_temp.report(10, 'metrics must add up; too_late <= inserted; file metrics need an existing batch', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Scoreboard (finding 2: counts must not be inflated)
-- ---------------------------------------------------------------------------

-- Test 11: the recount pattern (ADR-002, decision 4.1). Writing a cell as 2
-- (value 2.00) and then upserting the same minute, category and event type
-- with DO UPDATE SET event_count = EXCLUDED.event_count and value_ghs =
-- EXCLUDED.value_ghs, with count 5 and value 5.00, leaves one row holding 5
-- and 5.00: the count and the value are overwritten, not added to (not 7 and
-- 7.00). A plain second INSERT of the same cell is still rejected by the
-- primary key.
DO $$
DECLARE
    rows_found integer;
    total      bigint;
    cell_value numeric;
    failed     text[];
BEGIN
    INSERT INTO scoreboard (window_start, category, event_type, event_count, value_ghs)
    VALUES ('1999-01-01 00:00:00+00', 'Fashion', 'view', 2, 2.00);

    INSERT INTO scoreboard (window_start, category, event_type, event_count, value_ghs)
    VALUES ('1999-01-01 00:00:00+00', 'Fashion', 'view', 5, 5.00)
    ON CONFLICT (window_start, category, event_type) DO UPDATE
        SET event_count = EXCLUDED.event_count,
            value_ghs   = EXCLUDED.value_ghs,
            updated_at  = EXCLUDED.updated_at;

    SELECT count(*), sum(event_count), sum(value_ghs) INTO rows_found, total, cell_value
    FROM scoreboard
    WHERE window_start = '1999-01-01 00:00:00+00'
      AND category = 'Fashion' AND event_type = 'view';
    IF rows_found <> 1 OR total IS DISTINCT FROM 5 THEN
        failed := failed || (rows_found || ' rows holding ' || coalesce(total::text, 'nothing')
                             || ', expected 1 row holding 5 (overwritten, not 2 + 5)');
    END IF;
    IF cell_value IS DISTINCT FROM 5.00 THEN
        failed := failed || ('value ' || coalesce(cell_value::text, 'nothing')
                             || ', expected 5.00 (overwritten, not 2.00 + 5.00)');
    END IF;

    IF NOT pg_temp.is_rejected($q$
        INSERT INTO scoreboard (window_start, category, event_type, event_count)
        VALUES ('1999-01-01 00:00:00+00', 'Fashion', 'view', 1)$q$) THEN
        failed := failed || 'plain second INSERT of the same cell was accepted'::text;
    END IF;

    PERFORM pg_temp.report(11, 'recount upsert overwrites count 2 with 5 and value 2.00 with 5.00 (not 7, 7.00); plain duplicate INSERT rejected', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Growth: categories as data (sql/005_categories.sql)
-- ---------------------------------------------------------------------------

-- Test 12: a new category is one INSERT into categories, after which the
-- catalogue and raw_events accept it with no schema change. A category that
-- is in use cannot be deleted.
DO $$
DECLARE
    failed text[];
BEGIN
    IF pg_temp.is_rejected($q$INSERT INTO categories (category) VALUES ('Beauty')$q$) THEN
        failed := failed || 'categories rejected Beauty'::text;
    END IF;

    IF pg_temp.is_rejected($q$
        INSERT INTO product_catalog (product_id, category, rows_seen, agreement_pct)
        VALUES (9027, 'Beauty', 5, 100.00)$q$) THEN
        failed := failed || 'product_catalog rejected 9027 Beauty'::text;
    END IF;

    -- Two separate statements: a check in the same statement as the insert
    -- would read the table as it was before the insert, and never see the row.
    IF pg_temp.is_rejected($q$
        SELECT pg_temp.load_event('e-test-0401', p_category => 'Beauty', p_product_id => 9027)$q$) THEN
        failed := failed || 'raw_events rejected a Beauty row'::text;
    ELSIF NOT EXISTS (SELECT 1 FROM raw_events WHERE event_id = 'e-test-0401') THEN
        failed := failed || 'raw_events did not store the Beauty row'::text;
    END IF;

    -- e-test-0001 (test 1) uses Fashion, so Fashion is in use even on an
    -- empty database.
    IF NOT pg_temp.is_rejected($q$DELETE FROM categories WHERE category = 'Fashion'$q$) THEN
        failed := failed || 'Fashion was deleted while in use'::text;
    END IF;

    PERFORM pg_temp.report(12, 'new category Beauty works everywhere; in-use category cannot be deleted', failed);
END $$;

-- Test 13: every reason the cleaning code can give is accepted by quarantine
-- (decision 3.3). Test 8 proves an unlisted reason is refused; this proves
-- no listed reason is refused, so a real bad row never fails its batch.
DO $$
DECLARE
    r      text;
    failed text[];
BEGIN
    FOREACH r IN ARRAY ARRAY['short_row', 'too_many_fields', 'missing_event_id',
                             'invalid_event_time', 'unknown_event_type',
                             'invalid_quantity', 'non_positive_quantity',
                             'invalid_price', 'unknown_currency']
    LOOP
        IF pg_temp.is_rejected(format(
               $q$SELECT pg_temp.quarantine_row(NULL, %L, %L)$q$,
               r, 'TEST-ONLY reason ' || r)) THEN
            failed := failed || ('rejected: ' || r);
        ELSIF NOT EXISTS (SELECT 1 FROM quarantine
                          WHERE raw_line = 'TEST-ONLY reason ' || r) THEN
            failed := failed || ('not stored: ' || r);
        END IF;
    END LOOP;
    PERFORM pg_temp.report(13, 'every cleaning reason is accepted (9 reasons)', failed);
END $$;

-- ---------------------------------------------------------------------------
-- Results
-- ---------------------------------------------------------------------------

SELECT test_no, result, test
FROM test_results
ORDER BY test_no;

SELECT count(*) FILTER (WHERE result = 'PASS') AS passed,
       count(*) FILTER (WHERE result = 'FAIL') AS failed
FROM test_results;

-- Make psql exit with an error if any test failed or did not report.
DO $$
DECLARE
    n_failed   integer;
    n_reported integer;
BEGIN
    SELECT count(*) FILTER (WHERE result = 'FAIL'), count(*)
    INTO n_failed, n_reported
    FROM test_results;
    IF n_failed > 0 OR n_reported <> 13 THEN
        RAISE EXCEPTION 'constraint tests failed: % failed, % of 13 reported',
            n_failed, n_reported;
    END IF;
END $$;

ROLLBACK;
