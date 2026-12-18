CREATE TABLE IF NOT EXISTS product_catalog (
    product_id    integer      PRIMARY KEY,
    category      text         NOT NULL
        REFERENCES categories (category)
        CHECK (category <> 'unknown'),
    rows_seen     integer      NOT NULL CHECK (rows_seen > 0),
    agreement_pct numeric(5,2) NOT NULL CHECK (agreement_pct BETWEEN 0 AND 100)
);