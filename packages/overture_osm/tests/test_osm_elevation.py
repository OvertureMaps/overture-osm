"""Regression test for osm_elevation_tag_transform_sql().

Ensures the generated SQL regex actually matches representative elevation
tag values when evaluated by Spark SQL (not just Python's regex engine).
This guards against backslash-escaping bugs that silently produce all-NULL
elevation columns — see issue #4133.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import MapType, StringType, StructField, StructType

from overture_osm.osm_common import osm_elevation_tag_transform_sql


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test_osm_elevation")
        .getOrCreate()
    )
    yield session
    session.stop()


ELEVATION_CASES = [
    # (ele tag value, expected integer result)
    ("3090", 3090),
    ("1234", 1234),
    ("1234 m", 1234),
    ("1234 meter", 1234),
    ("1234 metres", 1234),
    ("  4070  ", 4070),
    (" 123.7 m ", 124),
    ("0.5", 1),
    ("8849", 8849),
    # Should be NULL (above Everest)
    ("9000", None),
    # Should be NULL (non-numeric)
    ("high", None),
    ("~500", None),
    # Should be NULL (no ele tag)
    (None, None),
]


@pytest.mark.parametrize("ele_value,expected", ELEVATION_CASES)
def test_elevation_transform(spark, ele_value, expected):
    """Verify that elevation SQL produces correct integer from representative ele tags."""
    schema = StructType([StructField("tags", MapType(StringType(), StringType()))])

    tags = {"ele": ele_value} if ele_value is not None else {}
    df = spark.createDataFrame([(tags,)], schema=schema)
    df.createOrReplaceTempView("osm_features")

    sql = f"SELECT {osm_elevation_tag_transform_sql()} AS elevation FROM osm_features"
    result = spark.sql(sql).collect()[0]["elevation"]

    assert result == expected, f"ele='{ele_value}': got {result}, expected {expected}"
