"""Job-level tests for the state-seeds and fix-content jobs: their params, the
per-name check-run paths, the parquet handoff from the base and state-seeds
jobs, and test_area scoping.

Scenario (reset ts T1, edit ts T2), state-flagged at the reset unless noted:
- w1: in the area, absent from today's run -> seed
- w2: outside the area, absent from today's run -> seed only without test_area
- w3: still flagged today -> not a seed; its base-ops row is dropped too
- w4: edited to share node n5 with w1 -> one-hop fix content for w1
- w7: base-ops row, not flagged today -> kept
- w8: moved out of the area since the reset and still flagged today -> not a
  seed: the unscoped existence lookup keeps it from looking deleted
- w9: shares node n5 with w1 at the reset, moved out of the area and flagged
  today -> no fix content, for the same reason
- w10: in the area with a store row at its reset version, but absent from the
  reset day's run (the violation cleared before the reset) -> not a seed
"""

import pytest
from unittest.mock import MagicMock, patch

from overture_osm.adjudicator import (
    OSMAdjudicator,
    OSMAdjudicatorFixContent,
    OSMAdjudicatorStateSeeds,
)
from overture_spark.iceberg.tables import create_iceberg_table

T1 = "2026-08-01 00:00:00"
T2 = "2026-08-20 12:00:00"
T1_ISO = "2026-08-01T00:00:00.000Z"
STATE_VIOLATION = "broken_coastline_crossing"
TEST_AREA = "0,0,10,10"


def _geometry_sql(rows):
    return " UNION ALL ".join(
        f"SELECT '{type_}' AS type, {id_}L AS id, timestamp'{ts}' AS latest_ts, "
        f"ST_AsBinary(ST_Point({lon}, {lat})) AS geometry, "
        f"CAST({refs} AS ARRAY<BIGINT>) AS refs, "
        "CAST(NULL AS ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>) "
        "AS members"
        for type_, id_, ts, lon, lat, refs in rows
    )


RESET = [
    ("way", 1, T1, 1, 1, "array(5L)"),
    ("way", 2, T1, 50, 50, "NULL"),
    ("way", 3, T1, 2, 2, "NULL"),
    ("way", 4, T1, 1, 2, "array(6L)"),
    ("node", 5, T1, 1, 1, "NULL"),
    ("node", 6, T1, 1, 2, "NULL"),
    ("way", 8, T1, 3, 3, "NULL"),
    ("way", 9, T1, 1, 3, "array(5L)"),
    ("way", 10, T1, 4, 4, "NULL"),
]
EDITED = {
    ("way", 4): ("way", 4, T2, 1, 2, "array(5L, 6L)"),
    ("way", 8): ("way", 8, T2, 50, 50, "NULL"),
    ("way", 9): ("way", 9, T2, 50, 50, "array(5L)"),
}
TODAY = [EDITED.get(row[:2], row) for row in RESET]


def _write_check_run(spark, run_path, ids):
    values = ", ".join(f"('{id_}')" for id_ in ids)
    spark.sql(
        f"SELECT id, '{STATE_VIOLATION}' AS violation_name "
        f"FROM VALUES {values} AS t(id)"
    ).write.parquet(f"{run_path}/violation_name={STATE_VIOLATION}")


@pytest.fixture(scope="module")
def inputs(spark, iceberg_catalog, tmp_path_factory):
    root = tmp_path_factory.mktemp("adjudicator_jobs")
    paths = {
        "reset": str(root / "reset"),
        "today": str(root / "today"),
        "reset_run": str(root / "reset_run"),
        "run": str(root / "run"),
        "base_ops": str(root / "base_ops"),
    }
    spark.sql(_geometry_sql(RESET)).write.parquet(paths["reset"])
    spark.sql(_geometry_sql(TODAY)).write.parquet(paths["today"])

    _write_check_run(spark, paths["reset_run"], ["w1", "w2", "w3", "w8"])
    _write_check_run(spark, paths["run"], ["w3", "w8", "w9"])

    spark.sql(f"""
        SELECT id, '{T1_ISO}' AS version_at_reset,
            array(named_struct(
                'violation_name', 'building_huge',
                'context', CAST(NULL AS STRING),
                'severity', 1
            )) AS violations_at_reset,
            CAST(NULL AS BINARY) AS violation_geometry
        FROM VALUES ('w3'), ('w7') AS t(id)
    """).write.parquet(paths["base_ops"])

    namespace = f"{iceberg_catalog}.adjudicator_jobs"
    table = f"{namespace}.entity_violations"
    paths["fast_forward"] = f"{namespace}.entity_fast_forward"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for name in (table, paths["fast_forward"]):
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    create_iceberg_table(spark, table, "entity_violations")
    create_iceberg_table(spark, paths["fast_forward"], "entity_fast_forward")
    spark.sql(f"""
        INSERT INTO {table}
        SELECT 'OpenStreetMap', '{STATE_VIOLATION}', id, '{T1}', 2,
            ST_AsBinary(ST_Point(0, 0)), '{{}}',
            CAST(NULL AS STRUCT<dataset: STRING, id: STRING, version: STRING>)
        FROM VALUES ('w1'), ('w2'), ('w3'), ('w8'), ('w10') AS t(id)
    """)
    return root, paths, table


def _run(job_cls, spark, params):
    job = job_cls()
    job.spark = spark
    result = job.run(params=params)
    if result.exception:
        print("\n".join(result.exception_traceback or []))
    assert result.isSuccess
    return {
        row["id"]: row.asDict()
        for row in spark.read.parquet(params["output_path"]).collect()
    }


def _snapshot_params(paths, table, test_area):
    params = {
        "entity_violations_table": table,
        "osm_geometry_path": paths["reset"],
        "osm_geometry_today_path": paths["today"],
        "todays_violations_path": paths["run"],
        "state_violations": STATE_VIOLATION,
        "critical_violations": "building_huge",
    }
    if test_area:
        params["test_area"] = test_area
    return params


def _state_seeds_params(paths, table, test_area, output_path):
    return {
        **_snapshot_params(paths, table, test_area),
        "entity_fast_forward_table": paths["fast_forward"],
        "reset_violations_path": paths["reset_run"],
        "sprint_reset_ds": "2026-08-02",
        "today_ds": "2026-08-21",
        "output_path": output_path,
    }


@pytest.mark.parametrize(
    "test_area, expected", [(None, {"w1", "w2"}), (TEST_AREA, {"w1"})]
)
def test_state_seeds_job(spark, inputs, test_area, expected):
    root, paths, table = inputs
    params = _state_seeds_params(
        paths, table, test_area, str(root / f"seeds_{bool(test_area)}")
    )
    assert set(_run(OSMAdjudicatorStateSeeds, spark, params)) == expected


def test_fix_content_job_writes_the_combined_ops(spark, inputs):
    root, paths, table = inputs
    seeds_path = str(root / "seeds_area")
    _run(
        OSMAdjudicatorStateSeeds,
        spark,
        _state_seeds_params(paths, table, TEST_AREA, seeds_path),
    )

    ops = _run(
        OSMAdjudicatorFixContent,
        spark,
        {
            **_snapshot_params(paths, table, TEST_AREA),
            "base_ops_path": paths["base_ops"],
            "state_seeds_path": seeds_path,
            "output_path": str(root / "ops"),
        },
    )

    assert set(ops) == {"w1", "w4", "w7"}
    assert ops["w1"]["violations_at_reset"][0]["violation_name"] == STATE_VIOLATION
    assert (
        ops["w4"]["violations_at_reset"][0]["violation_name"]
        == "adjudicator_fix_content"
    )
    assert ops["w7"]["violations_at_reset"][0]["violation_name"] == "building_huge"


@patch("overture_osm.adjudicator.jobs._write_ops")
@patch("overture_osm.adjudicator.jobs.run_base_ops")
@patch("overture_osm.adjudicator.jobs.create_reset_geometry_view")
@patch("overture_osm.adjudicator.jobs.create_iceberg_table")
@patch("overture_osm.adjudicator.jobs.read_reset_snapshot")
def test_base_adjudicator_job_execute_job(
    mock_read_reset,
    mock_create_table,
    mock_create_view,
    mock_run_base_ops,
    mock_write_ops,
):
    params = {
        "entity_violations_table": "iceberg_test.adjudicator.entity_violations",
        "entity_fast_forward_table": "iceberg_test.adjudicator.entity_fast_forward",
        "osm_in_overture_path": "s3a://bucket/today",
        "critical_violations": "building_huge",
        "sprint_reset_ds": "2026-08-02",
        "today_ds": "2026-08-21",
        "output_path": "s3a://bucket/base_ops",
    }
    job = OSMAdjudicator()
    spark = MagicMock()
    job.spark = spark
    job.result = MagicMock()
    job.result.params = params
    job.apply_test_area_filter = MagicMock(side_effect=lambda df: df)

    reset_df = MagicMock()
    today_df = MagicMock()
    result_df = MagicMock()
    result_df.count.return_value = 2
    mock_read_reset.return_value = reset_df
    spark.read.parquet.return_value = today_df
    mock_run_base_ops.return_value = result_df

    job.execute_job()

    assert mock_create_table.call_count == 2
    reset_df.createOrReplaceTempView.assert_called_once_with("osm_geometry")
    today_df.createOrReplaceTempView.assert_called_once_with("osm_in_overture_format")
    mock_create_view.assert_called_once_with(job.spark)
    mock_run_base_ops.assert_called_once_with(
        job.spark,
        params["entity_violations_table"],
        params["entity_fast_forward_table"],
        ["building_huge"],
        "2026-08-02",
        "2026-08-21",
    )
    mock_write_ops.assert_called_once_with(result_df, params["output_path"])
