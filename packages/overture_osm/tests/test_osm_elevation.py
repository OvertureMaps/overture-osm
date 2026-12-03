"""Regression test for osm_elevation_tag_transform_sql().

Ensures the generated SQL regex actually matches representative elevation
tag values when evaluated by Spark SQL (not just Python's regex engine).
This guards against backslash-escaping bugs that silently produce all-NULL
elevation columns — see issue #4133.
"""

import pytest
from pyspark.sql.types import (
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from overture_osm.osm_common import osm_elevation_tag_transform_sql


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


@pytest.fixture(scope="module")
def elevations(spark):
    """Evaluate every case in one Spark job; a job per case dominates the runtime."""
    schema = StructType(
        [
            StructField("idx", IntegerType()),
            StructField("tags", MapType(StringType(), StringType())),
        ]
    )
    rows = [
        (i, {"ele": ele} if ele is not None else {})
        for i, (ele, _) in enumerate(ELEVATION_CASES)
    ]
    spark.createDataFrame(rows, schema=schema).createOrReplaceTempView("osm_features")

    result = spark.sql(
        f"SELECT idx, {osm_elevation_tag_transform_sql()} AS elevation FROM osm_features"
    ).collect()
    return {row.idx: row.elevation for row in result}


@pytest.mark.parametrize(
    "idx,ele_value,expected",
    [(i, ele, expected) for i, (ele, expected) in enumerate(ELEVATION_CASES)],
)
def test_elevation_transform(elevations, idx, ele_value, expected):
    """Verify that elevation SQL produces correct integer from representative ele tags."""
    result = elevations[idx]

    assert result == expected, f"ele='{ele_value}': got {result}, expected {expected}"
