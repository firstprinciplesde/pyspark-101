"""Cleaning functions used by the notebooks. Pure DataFrame in, DataFrame out: that is what makes them testable."""
from pyspark.sql import DataFrame, Window, functions as F

DATE_FORMATS = ("yyyy-MM-dd", "dd/MM/yyyy", "MMM dd, yyyy")
NULL_SPELLINGS = ("", "NULL", "N/A", "null")


def clean_status(df: DataFrame) -> DataFrame:
    return df.withColumn("status", F.lower(F.regexp_replace(F.trim("status"), r"\s+", "")))


def parse_date(df: DataFrame, col: str = "order_date") -> DataFrame:
    parsed = F.coalesce(*[F.expr(f"try_to_date({col}, '{f}')") for f in DATE_FORMATS])
    return df.withColumn(col, parsed)


def null_spellings_to_null(df: DataFrame, col: str) -> DataFrame:
    return df.withColumn(col, F.when(F.col(col).isin(*NULL_SPELLINGS), None).otherwise(F.col(col)))


def latest_per_key(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep the newest row per key. dropDuplicates keeps an arbitrary row, so we rank instead."""
    w = Window.partitionBy(key).orderBy(F.desc(order_col))
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
