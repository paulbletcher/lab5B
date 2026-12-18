-- Allowed product categories.
--
-- Categories are business data that can grow, so they live in this reference
-- table instead of being hard-coded in CHECK constraints. Other tables point
-- here with a foreign key, so adding a category later is a single INSERT, not
-- a schema change in every table that stores a category.
--
-- 'unknown' is the label for events whose category cannot be determined
-- (neither the product ID nor the category text gives a real category).
--
-- To add a category:
--   INSERT INTO categories (category) VALUES ('New Category');

CREATE TABLE IF NOT EXISTS categories (
    category  text         PRIMARY KEY CHECK (category <> ''),
    added_at  timestamptz  NOT NULL DEFAULT now()
);

INSERT INTO categories (category) VALUES
    ('Phones and Accessories'),
    ('Appliances'),
    ('Fashion'),
    ('Groceries'),
    ('unknown')
ON CONFLICT (category) DO NOTHING;
