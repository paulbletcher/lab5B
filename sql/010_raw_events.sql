-- raw_events: every valid event, stored once, however late it arrives.
--
-- event_id is the primary key and rows are written with ON CONFLICT DO
-- NOTHING, so a re-uploaded file adds nothing. File names cannot be used to
-- spot re-uploads, because re-uploads arrive under new names.
-- Blank values are stored as NULL, never ''.
-- category comes from product_catalog where possible; category_source says
-- where it came from ('product', 'text', or 'none' for 'unknown').
-- The checks are strict on purpose: a bad value fails the whole batch, so it
-- is never saved silently.
CREATE TABLE IF NOT EXISTS raw_events (
    event_id        text          PRIMARY KEY CHECK (event_id <> ''),
    event_time      timestamptz   NOT NULL,

    session_id      text          CHECK (session_id  <> ''),
    customer_id     text          CHECK (customer_id <> ''),
    product_id      integer,

    category        text          NOT NULL
        REFERENCES categories (category),
    category_source text          NOT NULL
        CHECK (category_source IN ('product', 'text', 'none')),

    event_type      text          NOT NULL
        CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity        integer       NOT NULL CHECK (quantity > 0),

    unit_price_ghs  numeric(12,2) NOT NULL CHECK (unit_price_ghs >= 0),
    currency        text          NOT NULL CHECK (currency IN ('GHS', 'GHp')),

    device          text,
    city            text,
    -- any experiment variant is kept (A, B, or a new C): it is business data
    -- that can grow, so it is not a fixed list (decision 3.5)
    ab_variant      text          CHECK (ab_variant <> ''),

    raw_line        text          NOT NULL,
    source_file     text          NOT NULL,
    file_landed_at  timestamptz   NOT NULL,
    loaded_at       timestamptz   NOT NULL DEFAULT now(),
    loaded_batch_id bigint        NOT NULL,

    CHECK ((category = 'unknown') = (category_source = 'none')),
    -- a category looked up by product needs a product_id
    CHECK (category_source <> 'product' OR product_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS raw_events_event_time_idx  ON raw_events (event_time);
CREATE INDEX IF NOT EXISTS raw_events_source_file_idx ON raw_events (source_file);
