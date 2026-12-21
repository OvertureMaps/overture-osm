"""OSMHistoryFixWayGeometry against a real local Iceberg history table."""

import datetime

import pytest
from pyspark.sql import functions as F
from typing_extensions import override

from overture_osm.history.fix_way_geometry import OSMHistoryFixWayGeometry
from overture_osm.history.core import (
    HISTORY_TABLE_COLUMNS,
    history_as_of,
    tag_history_snapshot,
)
from overture_spark.iceberg.tables import create_iceberg_table

TS = datetime.datetime(2025, 6, 15, 12, 0, 0)
BOWTIE = "POLYGON ((0 0, 1 1, 1 0, 0 1, 0 0))"
SQUARE = "POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))"
# Zero-area closed way: repaired to an empty geometry.
COLLAPSED = "POLYGON ((0 0, 1 1, 2 2, 0 0))"
MULTIPOLYGON_TAGS = {"type": "multipolygon", "building": "yes"}

SCHEMA = (
    "id BIGINT, type STRING, version INT, visible BOOLEAN, `timestamp` TIMESTAMP, "
    "changeset BIGINT, uid BIGINT, `user` STRING, tags MAP<STRING, STRING>, "
    "lat DOUBLE, lon DOUBLE, refs ARRAY<BIGINT>, "
    "members ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>, "
    "is_latest BOOLEAN, is_last_visible BOOLEAN, latest_ts TIMESTAMP, wkt STRING"
)


def _row(
    id,
    type,
    version,
    is_last_visible,
    wkt=None,
    tags=None,
    way_members=None,
    is_latest=None,
):
    members = [("way", ref, "outer") for ref in way_members] if way_members else None
    return (
        id,
        type,
        version,
        True,
        TS,
        1,
        7,
        "mapper",
        tags or {"building": "yes"},
        None,
        None,
        None,
        members,
        is_last_visible if is_latest is None else is_latest,
        is_last_visible,
        TS,
        wkt,
    )


def _relation(id, wkt, way_members, is_latest=True):
    return _row(
        id,
        "relation",
        1,
        True,
        wkt,
        tags=MULTIPOLYGON_TAGS,
        way_members=way_members,
        is_latest=is_latest,
    )


@pytest.fixture
def history_table(spark, iceberg_catalog):
    table = f"{iceberg_catalog}.osm.fix_way_geometry_history"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {iceberg_catalog}.osm")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    create_iceberg_table(spark, table, "osm_history")
    rows = [
        _row(1, "way", 1, False),
        _row(1, "way", 2, True, BOWTIE),
        _row(2, "way", 1, True, SQUARE),
        _row(3, "way", 1, True),
        _row(4, "relation", 1, True, BOWTIE),
        # Built from the unrepaired bowtie; the repaired MultiPolygon member
        # can't be assembled into rings.
        _relation(5, SQUARE, [1, 2]),
        # No repaired member: not rebuilt.
        _relation(6, BOWTIE, [2]),
        # The collapsed member is skipped, leaving the square.
        _relation(7, None, [8, 2]),
        _row(8, "way", 1, True, COLLAPSED),
        # Deleted relation: keeps its last visible geometry.
        _relation(9, SQUARE, [1], is_latest=False),
    ]
    (
        spark.createDataFrame(rows, SCHEMA)
        .withColumn("geometry", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))"))
        .select(*HISTORY_TABLE_COLUMNS)
        .writeTo(table)
        .append()
    )
    tag_history_snapshot(spark, table, "2025-06-15")
    yield table
    spark.sql(f"DROP TABLE IF EXISTS {table}")


def _geometries(spark, source):
    return {
        (r["type"], r["id"], r["version"]): r["wkt"]
        for r in spark.sql(f"""
            SELECT type, id, version, ST_AsText(ST_GeomFromWKB(geometry)) AS wkt
            FROM {source}
            """).collect()
    }


def _snapshot_count(spark, table):
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table}.snapshots").collect()[0]["n"]


def _branches(spark, table):
    return [
        r["name"]
        for r in spark.sql(
            f"SELECT name FROM {table}.refs WHERE type = 'BRANCH'"
        ).collect()
    ]


def _run(spark, job_cls=OSMHistoryFixWayGeometry, **params):
    job = job_cls()
    job.spark = spark
    result = job.run(params)
    assert result.isSuccess, "\n".join(result.exception_traceback or [])
    return result


CHANGED = {("way", 1, 2), ("way", 8, 1), ("relation", 5, 1), ("relation", 7, 1)}


def test_repairs_invalid_ways_and_rebuilds_their_relations(spark, history_table):
    before = _geometries(spark, history_table)

    _run(spark, history_table=history_table, dry_run=False)

    after = _geometries(spark, history_table)
    repaired = spark.sql(f"""
        SELECT ST_GeometryType(ST_GeomFromWKB(geometry)) AS gtype,
            ST_IsValid(ST_GeomFromWKB(geometry)) AS valid
        FROM {history_table} WHERE type = 'way' AND id = 1 AND version = 2
        """).collect()[0]
    assert repaired["gtype"] == "ST_MultiPolygon"
    assert repaired["valid"] is True
    assert after[("way", 8, 1)] == "POLYGON EMPTY"
    assert after[("relation", 5, 1)] is None
    rebuilt = spark.sql(f"""
        SELECT ST_Equals(ST_GeomFromWKB(geometry), ST_GeomFromWKT('{SQUARE}')) AS eq
        FROM {history_table} WHERE type = 'relation' AND id = 7
        """).collect()[0]
    assert rebuilt["eq"] is True
    # Everything else is untouched: valid ways, ways without geometry,
    # relations without a repaired member and deleted relations.
    unchanged = {k: v for k, v in before.items() if k not in CHANGED}
    assert {k: after[k] for k in unchanged} == unchanged
    assert after[("relation", 4, 1)] == BOWTIE
    assert _branches(spark, history_table) == ["main"]


def test_existing_tag_keeps_pre_repair_snapshot(spark, history_table):
    _run(spark, history_table=history_table, dry_run="false")

    tagged = _geometries(spark, history_as_of(history_table, "2025-06-15"))
    assert tagged[("way", 1, 2)] == BOWTIE


def test_dry_run_writes_nothing(spark, history_table):
    class Logged(OSMHistoryFixWayGeometry):
        messages = []

        @override
        def log(self, message):
            super().log(message)
            self.messages.append(message)

    snapshots = _snapshot_count(spark, history_table)
    before = _geometries(spark, history_table)

    _run(spark, Logged, history_table=history_table, dry_run="True")

    assert _snapshot_count(spark, history_table) == snapshots
    assert _geometries(spark, history_table) == before
    assert "Invalid way geometries found: 2" in Logged.messages
    assert (
        "Relation geometries changed by the repair: 2 (1 become NULL)"
        in Logged.messages
    )


def test_no_commit_when_nothing_is_invalid(spark, history_table):
    _run(spark, history_table=history_table, dry_run=False)
    snapshots = _snapshot_count(spark, history_table)

    _run(spark, history_table=history_table, dry_run=False)

    assert _snapshot_count(spark, history_table) == snapshots


def test_commit_during_repair_fails_without_publishing(spark, history_table):
    class ConcurrentEdit(OSMHistoryFixWayGeometry):
        # Simulates a daily merge rewriting way 1 between the scan and the MERGE.
        @override
        def log(self, message):
            super().log(message)
            if message.startswith("Invalid way geometries found"):
                self.spark.sql(f"""
                    UPDATE {history_table}
                    SET geometry = ST_AsBinary(ST_GeomFromWKT('{SQUARE}'))
                    WHERE type = 'way' AND id = 1 AND version = 2
                    """)

    before = _geometries(spark, history_table)
    job = ConcurrentEdit()
    job.spark = spark

    result = job.run({"history_table": history_table, "dry_run": False})

    assert not result.isSuccess
    assert "Cannot fast-forward" in "\n".join(result.exception_traceback or [])
    after = _geometries(spark, history_table)
    assert after[("way", 1, 2)] == SQUARE
    # Relation 5 is not rebuilt from the superseded bowtie repair.
    assert after[("relation", 5, 1)] == SQUARE
    assert {k: v for k, v in after.items() if k != ("way", 1, 2)} == {
        k: v for k, v in before.items() if k != ("way", 1, 2)
    }
    assert _branches(spark, history_table) == ["main"]
