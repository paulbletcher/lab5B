"""The Spark type of what the job's UDF returns for one file: an array with
one entry per line, holding the line number, the raw line and clean_line's
result (decision 3.2).

Imports pyspark, so it is only used inside the Spark job. The field names
are checked against clean_line's RESULT_KEYS when this module is imported,
so a key added to one and not the other stops the job at start-up instead of
silently becoming NULL.
"""

from pyspark.sql.types import (ArrayType, BooleanType, DecimalType, IntegerType,
                               StringType, StructField, StructType, TimestampType)

from common.cleaning import RESULT_KEYS

LINE_FIELDS = [
    StructField("line_no", IntegerType(), False),
    StructField("raw_line", StringType(), False),
    StructField("kind", StringType(), False),
    StructField("reason", StringType()),
    StructField("event_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("session_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", IntegerType()),
    StructField("product_id_unusable", BooleanType()),
    StructField("category_text", StringType()),
    StructField("event_type", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price_ghs", DecimalType(12, 2)),
    StructField("currency", StringType()),
    StructField("device", StringType()),
    StructField("city", StringType()),
    StructField("ab_variant", StringType()),
]

FILE_LINES_TYPE = ArrayType(StructType(LINE_FIELDS), containsNull=False)

_names = tuple(f.name for f in LINE_FIELDS)
if _names != ("line_no", "raw_line") + RESULT_KEYS:
    raise RuntimeError(f"schema.LINE_FIELDS {_names} does not match "
                       f"cleaning.RESULT_KEYS {RESULT_KEYS}")
