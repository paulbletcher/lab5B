"""Unit tests for jobs/common/cleaning.py, on lines shaped like the real feed.

Plain unittest (built into Python), so nothing has to be installed in the
Spark image. Run inside the container:

    docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark python3 /opt/kloudkart/jobs/tests/test_cleaning.py -v

Each test names the finding in data_findings.md (or decision) it covers.
"""

import csv
import datetime as dt
import io
import sys
import unittest
from decimal import Decimal
from pathlib import Path

# Make jobs/ importable, so "common.cleaning" resolves when the file is run
# directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.cleaning import (  # noqa: E402
    HEADER, KIND_CLEAN, KIND_HEADER, KIND_QUARANTINE, RESULT_KEYS,
    clean_city, clean_line, is_header, map_event_type, parse_event_time,
    parse_price, parse_product_id, parse_quantity, shape_reason, split_line,
    valid_event_id,
)

UTC = dt.timezone.utc

# A valid row, in the feed's column order. Tests change one field at a time.
GOOD = {
    "event_id": "e-0a1b2c3d4e5f6", "event_time": "2026-12-19 16:40:02",
    "session_id": "s-41f2", "customer_id": "", "product_id": "9003",
    "category": "Phones and Accessories", "event_type": "checkout",
    "quantity": "1", "unit_price": "85.00", "currency": "GHS",
    "device": "android", "city": "Accra",
}


def line(fields):
    """Write fields as one CSV line, the way the generator's csv.writer does."""
    buf = io.StringIO()
    csv.writer(buf).writerow(fields)
    return buf.getvalue().rstrip("\r\n")


def row(**changes):
    """A valid line with some fields changed."""
    values = dict(GOOD, **changes)
    return line([values[name] for name in HEADER])


class SplitTests(unittest.TestCase):
    def test_quoted_city_stays_one_field(self):
        # finding 14: the generator quotes "Kumasi, Greater Accra"
        fields = split_line(row(city="Kumasi, Greater Accra"))
        self.assertEqual(len(fields), 12)
        self.assertEqual(fields[11], "Kumasi, Greater Accra")

    def test_trailing_blank_ab_variant_is_a_13th_field(self):
        # finding 15: a blank ab_variant still makes the row 13 fields long
        self.assertEqual(len(split_line(row() + ",")), 13)

    def test_windows_line_ending_is_ignored(self):
        self.assertEqual(split_line(row() + "\r\n")[11], "Accra")

    def test_empty_line_has_no_fields(self):
        self.assertEqual(split_line(""), [])


class HeaderTests(unittest.TestCase):
    def test_header_is_recognised(self):
        # finding 8: header lines are dropped, not loaded
        self.assertTrue(is_header(HEADER))
        self.assertEqual(clean_line(line(HEADER))["kind"], KIND_HEADER)

    def test_header_with_ab_variant_is_recognised(self):
        self.assertEqual(clean_line(line(HEADER + ["ab_variant"]))["kind"], KIND_HEADER)

    def test_data_line_is_not_a_header(self):
        # finding 8: in a headerless file the first line is a real event
        self.assertFalse(is_header(split_line(row())))


class ShapeTests(unittest.TestCase):
    def test_12_and_13_fields_are_fine(self):
        self.assertIsNone(shape_reason(split_line(row())))
        self.assertIsNone(shape_reason(split_line(row() + ",B")))

    def test_short_row_is_quarantined_and_keeps_its_id(self):
        # finding 10: rows cut to 4-11 fields; decision 2.4: keep the ID
        result = clean_line("e-0a1b2c3d4e5f8,2026-12-19 16:41:10,s-77aa,,9015")
        self.assertEqual(result["kind"], KIND_QUARANTINE)
        self.assertEqual(result["reason"], "short_row")
        self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f8")

    def test_every_short_length_is_short_row(self):
        fields = split_line(row())
        for n in range(1, 12):
            with self.subTest(fields=n):
                self.assertEqual(clean_line(line(fields[:n]))["reason"], "short_row")

    def test_short_row_with_bad_id_has_no_id(self):
        result = clean_line(",2026-12-19 16:41:10,s-77aa")
        self.assertEqual(result["reason"], "short_row")
        self.assertIsNone(result["event_id"])

    def test_empty_line_is_short_row(self):
        self.assertEqual(clean_line("")["reason"], "short_row")

    def test_14_fields_is_too_many(self):
        # decision 3.3
        result = clean_line(row() + ",B,extra")
        self.assertEqual(result["reason"], "too_many_fields")
        self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")


class EventIdTests(unittest.TestCase):
    def test_valid_id(self):
        self.assertEqual(valid_event_id("e-0a1b2c3d4e5f6"), "e-0a1b2c3d4e5f6")

    def test_spaces_around_id_are_ignored(self):
        # same as profile_feed.py
        self.assertEqual(valid_event_id(" e-0a1b2c3d4e5f6 "), "e-0a1b2c3d4e5f6")

    def test_blank_and_malformed_ids_are_missing_event_id(self):
        for bad in ["", "   ", "e-xyz", "E-0A1B2C3D4E5F6", "e-0a1b2c3d4e5f", "0a1b2c3d4e5f6"]:
            with self.subTest(event_id=bad):
                result = clean_line(row(event_id=bad))
                self.assertEqual(result["reason"], "missing_event_id")
                self.assertIsNone(result["event_id"])


class EventTimeTests(unittest.TestCase):
    def test_four_formats_give_the_same_utc_moment(self):
        # finding 11: four formats; all stored as UTC
        expected = dt.datetime(2026, 12, 19, 16, 40, 2, tzinfo=UTC)
        for raw in ["2026-12-19 16:40:02", "2026-12-19T16:40:02+00:00",
                    "1797698402000"]:
            with self.subTest(raw=raw):
                self.assertEqual(parse_event_time(raw), expected)

    def test_dd_mm_format_has_no_seconds(self):
        # finding 11: up to 59 seconds of precision are lost in this format
        self.assertEqual(parse_event_time("19/12/2026 16:40"),
                         dt.datetime(2026, 12, 19, 16, 40, 0, tzinfo=UTC))

    def test_dd_mm_format_is_always_day_first(self):
        # finding 11: 05/12 is 5 December, never 12 May
        self.assertEqual(parse_event_time("05/12/2026 11:30").date(),
                         dt.date(2026, 12, 5))

    def test_result_is_timezone_aware_utc(self):
        for raw in ["2026-12-19 16:40:02", "1797698402000", "19/12/2026 16:40"]:
            with self.subTest(raw=raw):
                self.assertEqual(parse_event_time(raw).utcoffset(), dt.timedelta(0))

    def test_spaces_around_time_are_ignored(self):
        self.assertIsNotNone(parse_event_time(" 2026-12-19 16:40:02 "))

    def test_invalid_times_are_quarantined_with_their_id(self):
        # finding 10: the four bad values seen, plus near misses
        for bad in ["", "0000-00-00 00:00:00", "not_a_date", "2026-13-45 99:99:99",
                    "2026-12-19", "2026-12-19T16:40:02+01:00", "179769840200",
                    "19/12/2026"]:
            with self.subTest(event_time=bad):
                result = clean_line(row(event_time=bad))
                self.assertEqual(result["reason"], "invalid_event_time")
                self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")


class EventTypeTests(unittest.TestCase):
    def test_every_spelling_in_the_feed_is_mapped(self):
        # finding 3: 11 spellings for 3 actions; decision 1.1: checkout is a purchase
        expected = {
            "view": "view", "View": "view", "PAGE_VIEW": "view", "product_view": "view",
            "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "AddToCart": "add_to_cart",
            "purchase": "purchase", "Purchase": "purchase", "PURCHASE": "purchase",
            "checkout": "purchase",
        }
        for raw, canonical in expected.items():
            with self.subTest(event_type=raw):
                self.assertEqual(map_event_type(raw), canonical)

    def test_unknown_type_is_quarantined_with_its_id(self):
        # decision 2.11: a new event type is quarantined, never guessed
        for bad in ["wishlist", "", "purchased", "add to cart"]:
            with self.subTest(event_type=bad):
                result = clean_line(row(event_type=bad))
                self.assertEqual(result["reason"], "unknown_event_type")
                self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")

    def test_bad_time_is_reported_before_bad_type(self):
        # decision 3.3: the first failing check is the reason
        result = clean_line(row(event_time="not_a_date", event_type="wishlist"))
        self.assertEqual(result["reason"], "invalid_event_time")


class QuantityTests(unittest.TestCase):
    def test_valid_quantities(self):
        # the feed's purchase quantities are 1, 2, 3 and 5
        for raw, expected in [("1", 1), ("5", 5), (" 2 ", 2)]:
            with self.subTest(quantity=raw):
                self.assertEqual(parse_quantity(raw), (expected, None))

    def test_zero_and_negative_are_non_positive(self):
        # finding 10: 0, -1 and -2 in the feed (172 rows)
        for bad in ["0", "-1", "-2", "-0"]:
            with self.subTest(quantity=bad):
                result = clean_line(row(quantity=bad))
                self.assertEqual(result["reason"], "non_positive_quantity")
                self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")

    def test_not_a_whole_number_is_invalid(self):
        # decision 3.3; also forms Python's int() would wrongly accept
        for bad in ["", "abc", "1.5", "1_000", "+1", "1 2", "\u0663"]:
            with self.subTest(quantity=bad):
                self.assertEqual(clean_line(row(quantity=bad))["reason"], "invalid_quantity")

    def test_too_large_for_the_integer_column_is_invalid(self):
        self.assertEqual(parse_quantity("2147483647"), (2147483647, None))
        self.assertEqual(parse_quantity("2147483648"), (None, "invalid_quantity"))

    def test_bad_quantity_is_reported_before_bad_price(self):
        # decision 3.3: the first failing check is the reason
        result = clean_line(row(quantity="0", unit_price="N/A"))
        self.assertEqual(result["reason"], "non_positive_quantity")


class PriceTests(unittest.TestCase):
    def test_plain_ghs_prices(self):
        for raw, expected in [("85.00", "85.00"), ("85", "85.00"), ("85.5", "85.50"),
                              ("0.00", "0.00"), (" 120.00 ", "120.00")]:
            with self.subTest(price=raw):
                self.assertEqual(parse_price(raw, "GHS"),
                                 (Decimal(expected), "GHS", None))

    def test_free_item_is_allowed(self):
        # decision 2.2: a price of 0 could be legitimate
        self.assertEqual(parse_price("0", "GHS")[0], Decimal("0.00"))

    def test_pesewas_are_divided_by_100(self):
        # finding 1: GHp means pesewas; 608335 was the largest value seen
        for raw, expected in [("8500", "85.00"), ("608335", "6083.35"), ("99999", "999.99")]:
            with self.subTest(price=raw):
                self.assertEqual(parse_price(raw, "GHp"),
                                 (Decimal(expected), "GHp", None))

    def test_result_is_decimal_not_float(self):
        # decision 2.2: money is exact
        self.assertIsInstance(parse_price("85.01", "GHS")[0], Decimal)

    def test_junk_missing_and_negative_prices_are_invalid(self):
        # finding 10 (blank, N/A, null), finding 5 (GHS 240.00, 1,240.00),
        # decision 3.4 (negative), plus near misses
        for bad in ["", "N/A", "null", "GHS 240.00", "1,240.00", "-5.00", "+85",
                    "85.", ".5", "8 500", "85,00", "1e3"]:
            with self.subTest(price=bad):
                result = clean_line(row(unit_price=bad))
                self.assertEqual(result["reason"], "invalid_price")
                self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")

    def test_amount_must_be_exact_to_the_pesewa(self):
        # decision 3.4: never let PostgreSQL round silently
        for raw, currency in [("85.005", "GHS"), ("8500.5", "GHp"), ("0.5", "GHp")]:
            with self.subTest(price=raw, currency=currency):
                self.assertEqual(parse_price(raw, currency), (None, None, "invalid_price"))
        self.assertEqual(parse_price("1", "GHp")[0], Decimal("0.01"))   # one pesewa
        self.assertEqual(parse_price("85.000", "GHS")[0], Decimal("85.00"))
        self.assertEqual(parse_price("8500.00", "GHp")[0], Decimal("85.00"))

    def test_amount_must_fit_numeric_12_2(self):
        self.assertEqual(parse_price("9999999999.99", "GHS")[0], Decimal("9999999999.99"))
        self.assertEqual(parse_price("10000000000", "GHS"), (None, None, "invalid_price"))
        self.assertEqual(parse_price("9" * 40, "GHS"), (None, None, "invalid_price"))

    def test_unknown_currency(self):
        # only GHS and GHp, matched exactly, as in profile_feed.py
        for bad in ["USD", "ghs", "GHP", "", "NGN"]:
            with self.subTest(currency=bad):
                result = clean_line(row(currency=bad))
                self.assertEqual(result["reason"], "unknown_currency")
                self.assertEqual(result["event_id"], "e-0a1b2c3d4e5f6")

    def test_bad_price_is_reported_before_unknown_currency(self):
        # profile_feed.py's order: price before currency
        result = clean_line(row(unit_price="N/A", currency="USD"))
        self.assertEqual(result["reason"], "invalid_price")


class CleanResultTests(unittest.TestCase):
    def test_messy_but_valid_row_is_fully_cleaned(self):
        # one row carrying several findings at once: epoch time (11),
        # checkout (3), pesewas (1), wrong region suffix (14), guest (blank
        # customer), ab_variant (15)
        result = clean_line(line([
            "e-0a1b2c3d4e5f7", "1797698402000", "s-41f2", "", "9003",
            "Phones and Accessories", "checkout", "2", "8500", "GHp",
            "android", "Kumasi, Greater Accra", "B"]))
        self.assertEqual(result, {
            "kind": KIND_CLEAN, "reason": None,
            "event_id": "e-0a1b2c3d4e5f7",
            "event_time": dt.datetime(2026, 12, 19, 16, 40, 2, tzinfo=UTC),
            "session_id": "s-41f2", "customer_id": None,
            "product_id": 9003, "product_id_unusable": False,
            "category_text": "Phones and Accessories",
            "event_type": "purchase", "quantity": 2,
            "unit_price_ghs": Decimal("85.00"), "currency": "GHp",
            "device": "android", "city": "Kumasi", "ab_variant": "B",
        })

    def test_every_kind_of_result_has_the_same_keys(self):
        # Spark turns the result into a struct with fixed columns
        for text in [line(HEADER), "e-0a1b2c3d4e5f8,2026-12-19", row()]:
            with self.subTest(line=text):
                self.assertEqual(tuple(clean_line(text)), RESULT_KEYS)

    def test_header_and_quarantine_results_carry_no_cleaned_values(self):
        result = clean_line(row(quantity="0"))
        self.assertEqual(result["kind"], KIND_QUARANTINE)
        self.assertIsNone(result["event_time"])
        self.assertIsNone(result["unit_price_ghs"])


class KeptFieldTests(unittest.TestCase):
    def test_blank_session_customer_device_city_become_none(self):
        # decision 2.2: blank is NULL, never ''; decision 1.4: blank session kept
        result = clean_line(row(session_id="", customer_id=" ", device="", city=""))
        self.assertEqual(result["kind"], KIND_CLEAN)
        for key in ["session_id", "customer_id", "device", "city"]:
            with self.subTest(field=key):
                self.assertIsNone(result[key])

    def test_city_suffix_is_removed_and_nothing_else(self):
        # finding 14; decision 1.5: Lagos is a real city
        for raw, expected in [("Kumasi, Greater Accra", "Kumasi"),
                              ("Accra, Greater Accra", "Accra"),
                              ("Lagos, Greater Accra", "Lagos"),
                              ("Lagos", "Lagos"), ("Greater Accra", "Greater Accra"),
                              ("Kumasi, Ashanti", "Kumasi, Ashanti"),
                              (" Tema ", "Tema")]:
            with self.subTest(city=raw):
                self.assertEqual(clean_city(raw), expected)

    def test_product_ids(self):
        # decision 1.3: unknown 5-digit IDs are kept; decision 3.5: unusable -> None, flagged
        for raw, expected in [("9003", (9003, False)), (" 9026 ", (9026, False)),
                              ("50016", (50016, False)), ("", (None, False)),
                              ("abc", (None, True)), ("-5", (None, True)),
                              ("90.03", (None, True)), ("99999999999", (None, True))]:
            with self.subTest(product_id=raw):
                self.assertEqual(parse_product_id(raw), expected)

    def test_unusable_product_id_keeps_the_event(self):
        result = clean_line(row(product_id="abc"))
        self.assertEqual(result["kind"], KIND_CLEAN)
        self.assertIsNone(result["product_id"])
        self.assertTrue(result["product_id_unusable"])

    def test_category_text_is_kept_exactly(self):
        # decision 2.7 / finding 6: "Groceries " (trailing space) must not be
        # trimmed into a trusted value
        for raw in ["Groceries ", "fashion", "phones & accessories", "Appliances"]:
            with self.subTest(category=raw):
                self.assertEqual(clean_line(row(category=raw))["category_text"], raw)
        self.assertIsNone(clean_line(row(category=""))["category_text"])

    def test_ab_variant(self):
        # finding 15; decision 3.5: any variant is kept, blank is None
        self.assertIsNone(clean_line(row())["ab_variant"])            # 12 fields
        for suffix, expected in [(",", None), (",A", "A"), (",B", "B"),
                                 (",C", "C"), (", B ", "B")]:
            with self.subTest(ab_variant=suffix):
                self.assertEqual(clean_line(row() + suffix)["ab_variant"], expected)


if __name__ == "__main__":
    unittest.main()
