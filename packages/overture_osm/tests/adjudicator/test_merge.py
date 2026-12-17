"""Regression test for the OSMAdjudicatorMerge sources-schema mismatch (#4473).

The adjudicator merges the sprint-reset osm_in_overture bundle with today's
bundle. When corpus schema evolves and only one side has the new nested fields
inside `sources[]`, a plain UNION ALL fails with INCOMPATIBLE_COLUMN_TYPE. The
job now relies on `DataFrame.unionByName(allowMissingColumns=True)` which
resolves nested struct fields by name (Spark >= 3.3). This test guards against
Spark/Sedona dependency changes or an alternate Spark implementation dropping
that behavior and silently reintroducing the failure.
"""

import pytest
from overture_osm.adjudicator import OSMAdjudicatorMerge
from overture_spark.bbox import BBOX_FIELDS


def test_union_by_name_reconciles_nested_sources_struct(spark):
    """Reproduce the original nested-sources[] mismatch and confirm the fix.

    Both dataframes have the same top-level columns, but one has extra fields
    (provider/resource/version) inside the `sources` array-of-struct. Plain
    UNION would raise; `unionByName(allowMissingColumns=True)` must succeed
    and null-fill the missing nested fields.
    """
    df_reset = spark.sql("""
        SELECT 'w1' AS id,
               array(named_struct(
                 'record_id', 'w1@1',
                 'confidence', CAST(0.9 AS DOUBLE)
               )) AS sources
    """)
    df_today = spark.sql("""
        SELECT 'w2' AS id,
               array(named_struct(
                 'record_id', 'w2@2',
                 'confidence', CAST(0.8 AS DOUBLE),
                 'provider', 'osm',
                 'resource', 'planet',
                 'version', '2026-07-17'
               )) AS sources
    """)

    merged = df_reset.unionByName(df_today, allowMissingColumns=True)

    # Schema check: the merged sources[] element must be the superset struct.
    sources_field = next(f for f in merged.schema.fields if f.name == "sources")
    element_field_names = [f.name for f in sources_field.dataType.elementType.fields]
    assert element_field_names == [
        "record_id",
        "confidence",
        "provider",
        "resource",
        "version",
    ]

    rows = {row["id"]: row["sources"][0].asDict() for row in merged.collect()}

    # Old-side row null-fills the newly added nested fields.
    assert rows["w1"]["record_id"] == "w1@1"
    assert rows["w1"]["provider"] is None
    assert rows["w1"]["resource"] is None
    assert rows["w1"]["version"] is None

    # New-side row keeps its populated nested values.
    assert rows["w2"]["provider"] == "osm"
    assert rows["w2"]["resource"] == "planet"
    assert rows["w2"]["version"] == "2026-07-17"


def _feature_sql(record_id, lon, lat):
    return (
        f"SELECT array(named_struct('record_id', '{record_id}')) AS sources, "
        f"ST_AsBinary(ST_Point({lon}, {lat})) AS geometry"
    )


def test_merge_bbox_scopes_output(spark, tmp_path):
    """A bbox param restricts the merged output to features inside the bbox.

    Reset side: w1 in bbox (kept), w3 out of bbox (dropped).
    Today side (in adjudicator ops): w2 in bbox (kept), w5 out (dropped).
    """
    reset_path = str(tmp_path / "reset")
    today_path = str(tmp_path / "today")
    ops_path = str(tmp_path / "ops")
    geo_out = str(tmp_path / "geo_out")
    pq_out = str(tmp_path / "pq_out")

    spark.sql(
        f"{_feature_sql('w1@1', 1, 1)} UNION ALL {_feature_sql('w3@1', 50, 50)}"
    ).write.parquet(reset_path)
    spark.sql(
        f"{_feature_sql('w2@2', 2, 2)} UNION ALL {_feature_sql('w5@2', 70, 70)}"
    ).write.parquet(today_path)
    spark.sql("SELECT 'w2' AS id UNION ALL SELECT 'w5' AS id").write.parquet(ops_path)

    job = OSMAdjudicatorMerge()
    job.spark = spark
    result = job.run(
        params={
            "adjudicator_output_path": ops_path,
            "osm_in_overture_reset_path": reset_path,
            "osm_in_overture_today_path": today_path,
            "geoparquet_output_path": geo_out,
            "parquet_output_path": pq_out,
            "test_area": "0,0,10,10",
        }
    )
    if result.exception:
        print("\n".join(result.exception_traceback or []))
    assert result.isSuccess

    record_ids = sorted(
        r["sources"][0]["record_id"] for r in spark.read.parquet(pq_out).collect()
    )
    assert record_ids == ["w1@1", "w2@2"]


def test_merge_reconciles_bbox_field_order(spark, tmp_path):
    """A reset bundle in the old bbox order merges with today's by field name.

    A positional union would swap xmax and ymin without failing. The output
    is in GeoParquet 1.1 order whichever side a row came from.
    """
    reset_path = str(tmp_path / "reset")
    today_path = str(tmp_path / "today")
    ops_path = str(tmp_path / "ops")
    pq_out = str(tmp_path / "pq_out")

    spark.sql(
        f"SELECT *, named_struct('xmin', 1F, 'xmax', 2F, 'ymin', 3F, 'ymax', 4F) "
        f"AS bbox FROM ({_feature_sql('w1@1', 1, 3)})"
    ).write.parquet(reset_path)
    spark.sql(
        f"SELECT *, named_struct('xmin', 5F, 'ymin', 7F, 'xmax', 6F, 'ymax', 8F) "
        f"AS bbox FROM ({_feature_sql('w2@2', 5, 7)})"
    ).write.parquet(today_path)
    spark.sql("SELECT 'w2' AS id").write.parquet(ops_path)

    job = OSMAdjudicatorMerge()
    job.spark = spark
    result = job.run(
        params={
            "adjudicator_output_path": ops_path,
            "osm_in_overture_reset_path": reset_path,
            "osm_in_overture_today_path": today_path,
            "geoparquet_output_path": str(tmp_path / "geo_out"),
            "parquet_output_path": pq_out,
        }
    )
    if result.exception:
        print("\n".join(result.exception_traceback or []))
    assert result.isSuccess

    merged = spark.read.parquet(pq_out)
    assert tuple(merged.schema["bbox"].dataType.fieldNames()) == BBOX_FIELDS
    bboxes = {
        r["sources"][0]["record_id"]: r["bbox"].asDict() for r in merged.collect()
    }
    assert bboxes == {
        "w1@1": {"xmin": 1.0, "ymin": 3.0, "xmax": 2.0, "ymax": 4.0},
        "w2@2": {"xmin": 5.0, "ymin": 7.0, "xmax": 6.0, "ymax": 8.0},
    }


@pytest.mark.parametrize("reset_dir_exists", [False, True])
def test_merge_falls_back_to_today_when_reset_has_no_files(
    spark, tmp_path, reset_dir_exists
):
    """A theme/type absent from the sprint-reset bundle merges today's data as-is."""
    reset_path = tmp_path / "missing_reset"
    if reset_dir_exists:
        reset_path.mkdir()
    today_path = str(tmp_path / "today")
    ops_path = str(tmp_path / "ops")
    pq_out = str(tmp_path / "pq_out")

    spark.sql(
        f"{_feature_sql('w1@2', 1, 1)} UNION ALL {_feature_sql('w2@2', 2, 2)}"
    ).write.parquet(today_path)
    spark.sql("SELECT 'w2' AS id").write.parquet(ops_path)

    job = OSMAdjudicatorMerge()
    job.spark = spark
    result = job.run(
        params={
            "adjudicator_output_path": ops_path,
            "osm_in_overture_reset_path": str(reset_path),
            "osm_in_overture_today_path": today_path,
            "geoparquet_output_path": str(tmp_path / "geo_out"),
            "parquet_output_path": pq_out,
        }
    )
    if result.exception:
        print("\n".join(result.exception_traceback or []))
    assert result.isSuccess

    record_ids = sorted(
        r["sources"][0]["record_id"] for r in spark.read.parquet(pq_out).collect()
    )
    assert record_ids == ["w1@2", "w2@2"]
