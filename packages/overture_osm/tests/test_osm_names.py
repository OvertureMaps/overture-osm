"""Regression tests for clean_name_value_sql() / osm_tags_to_names_sql().

The schema's StrippedString check rejects Unicode whitespace *and* control
characters (C0, DEL, C1) at string boundaries. Spark's trim() only removes
chars <= U+0020, so names like "\\x7fBicentennial Drive" or a trailing U+0091
(mojibake) used to pass ingest and fail theme promote validation (#5281).
Evaluated through Spark SQL so the Java regex escaping is exercised for real.
"""

import pytest
from typing import cast
from pyspark.sql.types import (
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from overture_osm.osm_common import clean_name_value_sql, osm_tags_to_names_sql

# Same Java regex the overture-schema-pyspark `stripped` check uses.
STRIPPED_PATTERN = r"(?sU)^[^\\s\\p{Cc}](.*[^\\s\\p{Cc}])?\\z"


NAME_CASES = [
    # (raw OSM value, expected cleaned value)
    ("Main Street", "Main Street"),
    ("  Foo  Bar ", "Foo Bar"),
    ("Tab\tSep\nNew", "Tab Sep New"),
    # Unicode spaces: NBSP, ideographic, em space, narrow NBSP, line/para sep
    ("\u00a0Baz\u3000", "Baz"),
    ("\u2003Em\u202f", "Em"),
    ("\u2028Sep\u2029", "Sep"),
    # Zero-width space is not Unicode White_Space but is treated as a space
    ("\u200bZW\u200b", "ZW"),
    ("Foo\u200bBar", "Foo Bar"),
    # Control characters at the boundaries: DEL, C0, C1 (real prod failures)
    ("\x7fBicentennial Drive", "Bicentennial Drive"),
    ("Manzana \xc3\x91", "Manzana \xc3"),
    ("\x1fQux\x00", "Qux"),
    ("Main St \x1f", "Main St"),
    ("\x85NEL\x9f", "NEL"),
    # Interior control characters are left alone (validator only checks ends)
    ("Li\x00ne", "Li\x00ne"),
    # Whitespace/control-only values collapse to NULL
    ("   ", None),
    ("\x7f", None),
    ("\u00a0\u3000", None),
    ("", None),
    (None, None),
    # BOM (U+FEFF) is neither White_Space nor a control character, so it is
    # kept at the ends and inside the value.
    ("\ufeffFoo\ufeff", "\ufeffFoo\ufeff"),
    ("Foo\ufeffBar", "Foo\ufeffBar"),
    # The collapse runs before the strip: mixed spaces, ZWSP and ideographic
    # space around a value all disappear.
    ("\u00a0 \u200bX\u200b \u3000", "X"),
    ("A\u00a0\u00a0\u200bB", "A B"),
    # ZWSP-only values collapse to a space, then strip to NULL.
    ("\u200b", None),
    ("\u200b\u200b \x7f", None),
    # Long inputs: many words, and long whitespace runs at both ends.
    pytest.param(
        " \u00a0" + " ".join(["ab"] * 5000) + "\x1f ",
        " ".join(["ab"] * 5000),
        id="5000-words",
    ),
    pytest.param(
        " \u00a0" * 500 + "X" + "\u200b " * 500,
        "X",
        id="long-whitespace-runs",
    ),
]


# NAME_CASES mixes plain tuples and pytest.param(..., id=...) entries.
CASES: list[tuple[str | None, str | None]] = [
    cast(
        tuple[str | None, str | None],
        getattr(c, "values", c),
    )
    for c in NAME_CASES
]
CASE_IDS = [
    getattr(c, "id", None) or repr(raw)[:40] for c, (raw, _) in zip(NAME_CASES, CASES)
]


@pytest.fixture(scope="module")
def cleaned_names(spark):
    """Evaluate every case in one Spark job; a job per case dominates the runtime."""
    schema = StructType(
        [StructField("idx", IntegerType()), StructField("v", StringType())]
    )
    rows = [(i, raw) for i, (raw, _) in enumerate(CASES)]
    spark.createDataFrame(rows, schema=schema).createOrReplaceTempView("names_in")

    cleaned = clean_name_value_sql("v")
    result = spark.sql(
        f"SELECT idx, {cleaned} AS cleaned, "
        f"({cleaned}) IS NULL OR ({cleaned}) RLIKE '{STRIPPED_PATTERN}' AS stripped "
        "FROM names_in"
    ).collect()
    return {row.idx: row for row in result}


@pytest.mark.parametrize(
    "idx,raw,expected",
    [(i, raw, expected) for i, (raw, expected) in enumerate(CASES)],
    ids=CASE_IDS,
)
def test_clean_name_value(cleaned_names, idx, raw, expected):
    row = cleaned_names[idx]

    assert row.cleaned == expected, f"{raw!r}: got {row.cleaned!r}"
    assert row.stripped, f"{raw!r}: {row.cleaned!r} fails the stripped check"


def test_osm_tags_to_names_strips_all_variants(spark):
    tags = {
        "name": "\x7fBicentennial Drive\x91",
        "name:en": " Bicentennial Drive\u00a0",
        "name:fr": "\x1f",
        "alt_name": "\u3000Bicentennial Dr\x9f",
        "short_name": "\x7f \x00",
    }
    schema = StructType([StructField("tags", MapType(StringType(), StringType()))])
    spark.createDataFrame([(tags,)], schema=schema).createOrReplaceTempView(
        "osm_features"
    )

    names = spark.sql(
        f"SELECT {osm_tags_to_names_sql()} AS names FROM osm_features"
    ).collect()[0]["names"]

    assert names["primary"] == "Bicentennial Drive"
    # name:fr collapses to NULL and is dropped from common
    assert names["common"] == {"en": "Bicentennial Drive"}
    # short_name collapses to NULL and is dropped from rules
    assert [(r["variant"], r["value"]) for r in names["rules"]] == [
        ("alternate", "Bicentennial Dr")
    ]
