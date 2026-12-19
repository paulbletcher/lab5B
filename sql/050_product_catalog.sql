-- product_catalog: the category of each known product_id.
--
-- The pipeline takes an event's category from here, not from the feed's
-- category text: about two thirds of the text's odd spellings name the wrong
-- category (data_findings.md, finding 6).
-- Filled by 055_product_catalog_data.sql, which is generated from the feed
-- by jobs/tools/profile_feed.py --catalog-sql.
-- 'unknown' is not allowed here: a product in the catalogue always has a
-- real category.
CREATE TABLE IF NOT EXISTS product_catalog (
    product_id    integer      PRIMARY KEY,
    category      text         NOT NULL
        REFERENCES categories (category)
        CHECK (category <> 'unknown'),
    rows_seen     integer      NOT NULL CHECK (rows_seen > 0),
    agreement_pct numeric(5,2) NOT NULL CHECK (agreement_pct BETWEEN 0 AND 100)
);