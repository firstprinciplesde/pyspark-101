import os, sys
import pytest
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from src.cleaning import clean_status, parse_date, null_spellings_to_null, latest_per_key


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[2]").appName("tests").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_clean_status(spark):
    src = spark.createDataFrame([(1, " Shipped "), (2, "ship ped"), (3, "PENDING")], "id INT, status STRING")
    want = spark.createDataFrame([(1, "shipped"), (2, "shipped"), (3, "pending")], "id INT, status STRING")
    assertDataFrameEqual(clean_status(src), want)


def test_parse_date_three_formats_and_garbage(spark):
    src = spark.createDataFrame([("2025-08-04",), ("15/02/2025",), ("Feb 14, 2025",), ("N/A",)], "order_date STRING")
    got = parse_date(src).select(parse_date(src).order_date.cast("string")).collect()
    assert [r[0] for r in got] == ["2025-08-04", "2025-02-15", "2025-02-14", None]


def test_null_spellings(spark):
    src = spark.createDataFrame([("x",), ("NULL",), ("",), ("N/A",)], "note STRING")
    want = spark.createDataFrame([("x",), (None,), (None,), (None,)], "note STRING")
    assertDataFrameEqual(null_spellings_to_null(src, "note"), want)


def test_latest_per_key_keeps_the_newest_not_an_arbitrary_row(spark):
    src = spark.createDataFrame([(1, "2025-01-01", "old"), (1, "2025-03-01", "new"), (2, "2025-02-01", "only")], "id INT, d STRING, v STRING")
    want = spark.createDataFrame([(1, "2025-03-01", "new"), (2, "2025-02-01", "only")], "id INT, d STRING, v STRING")
    assertDataFrameEqual(latest_per_key(src, "id", "d"), want)
