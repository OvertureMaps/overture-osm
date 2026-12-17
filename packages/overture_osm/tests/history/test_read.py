"""Tests for the read side of overture_osm.history.

The tag/parameter contract is checked with fakes; the snapshot projection
runs against a history-shaped DataFrame, and tagged reads run against a real
Iceberg table in the local catalog from conftest.py.
"""

import datetime
import unittest

import pytest

import pyspark.sql.functions as F
from overture_spark.job import SparkSedonaJob
from typing_extensions import override

from overture_osm.history.core import (
    HISTORY_TAG_PREFIX,
    OSM_SNAPSHOT_COLUMNS,
    OSM_SNAPSHOT_FILTER,
    OSM_SNAPSHOT_SELECT_EXPRS,
    history_as_of,
    history_tag_name,
    osm_snapshot_from_history,
    read_job_osm_snapshot,
    read_osm_snapshot,
    tag_history_snapshot,
)
from overture_spark.iceberg.tables import create_iceberg_table

TABLE = "s3tables_catalog.osm.planet_history"


class _FakeTableDF:
    """Records the tagged table read and the projection applied to it."""

    def __init__(self, table, options):
        self.table = table
        self.options = options
        self.filters = []
        self.exprs = None

    def where(self, predicate):
        self.filters.append(predicate)
        return self

    def selectExpr(self, *exprs):
        self.exprs = list(exprs)
        return self


class _FakeReader:
    def __init__(self):
        self.paths = []
        self.tables = []
        self.options = {}

    def option(self, key, value):
        self.options = {**self.options, key: value}
        return self

    def table(self, name):
        df = _FakeTableDF(name, self.options)
        self.options = {}
        self.tables.append(df)
        return df

    def parquet(self, path):
        self.paths.append(path)
        return f"parquet:{path}"


class _FakeSpark:
    def __init__(self):
        self.read = _FakeReader()
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        return "sql-df"


def _tag_of(df):
    return df.options["tag"]


class TestTagContract(unittest.TestCase):
    def test_history_tag_name(self):
        self.assertEqual(HISTORY_TAG_PREFIX, "ds-")
        self.assertEqual(history_tag_name("2025-06-15"), "ds-2025-06-15")

    def test_history_tag_name_rejects_bad_ds(self):
        for bad in ("20250615", "2025-6-15", "2025-06-15T00", "not-a-date"):
            with self.assertRaises(ValueError):
                history_tag_name(bad)

    def test_history_as_of_pins_table_to_day_tag(self):
        self.assertEqual(
            history_as_of(TABLE, "2025-06-15"),
            f"{TABLE} VERSION AS OF 'ds-2025-06-15'",
        )
        with self.assertRaises(ValueError):
            history_as_of(TABLE, "20250615")


class TestOsmSnapshotProjection(unittest.TestCase):
    def test_keeps_latest_visible_rows(self):
        self.assertEqual(OSM_SNAPSHOT_FILTER, "is_latest AND visible")

    def test_node_geometry_from_lat_lon(self):
        geometry = next(
            e for e in OSM_SNAPSHOT_SELECT_EXPRS if e.endswith("AS geometry")
        )
        self.assertIn("WHEN type = 'node'", geometry)
        self.assertIn("ST_ReducePrecision(ST_Point(lon, lat), 7)", geometry)
        self.assertIn("ELSE geometry", geometry)

    def test_projects_geometry_daily_columns(self):
        projected = [
            e.rsplit(" AS ", 1)[-1].strip("`") for e in OSM_SNAPSHOT_SELECT_EXPRS
        ]
        self.assertEqual(projected, OSM_SNAPSHOT_COLUMNS)
        self.assertEqual(OSM_SNAPSHOT_COLUMNS[-1], "type")

    def test_widens_version_to_bigint(self):
        # The history table stores version as INT; geometry_daily wrote BIGINT.
        self.assertIn("CAST(version AS BIGINT) AS version", OSM_SNAPSHOT_SELECT_EXPRS)

    def test_applies_filter_then_projection(self):
        df = osm_snapshot_from_history(_FakeTableDF(TABLE, {}))
        self.assertEqual(df.filters, [OSM_SNAPSHOT_FILTER])
        self.assertEqual(df.exprs, OSM_SNAPSHOT_SELECT_EXPRS)


class TestReadOsmSnapshot(unittest.TestCase):
    def test_history_table_reads_tag_through_dataframe_api(self):
        spark = _FakeSpark()
        df = read_osm_snapshot(spark, history_table=TABLE, ds="2025-06-15")
        self.assertEqual(df.table, TABLE)
        self.assertEqual(df.options, {"tag": "ds-2025-06-15"})
        self.assertEqual(df.filters, [OSM_SNAPSHOT_FILTER])
        self.assertEqual(df.exprs, OSM_SNAPSHOT_SELECT_EXPRS)
        self.assertEqual(spark.queries, [])
        self.assertEqual(spark.read.paths, [])

    def test_input_path_reads_parquet_without_trailing_slash(self):
        spark = _FakeSpark()
        df = read_osm_snapshot(spark, input_path="s3a://bucket/geometry_daily/")
        self.assertEqual(df, "parquet:s3a://bucket/geometry_daily")
        self.assertEqual(spark.queries, [])

    def test_history_table_requires_ds(self):
        with self.assertRaises(ValueError):
            read_osm_snapshot(_FakeSpark(), history_table=TABLE)

    def test_rejects_both_sources(self):
        with self.assertRaises(ValueError):
            read_osm_snapshot(
                _FakeSpark(),
                input_path="s3a://bucket/geometry_daily",
                history_table=TABLE,
                ds="2025-06-15",
            )

    def test_rejects_no_source(self):
        with self.assertRaises(ValueError):
            read_osm_snapshot(_FakeSpark())

    def test_empty_optional_paths_are_unset(self):
        spark = _FakeSpark()
        df = read_osm_snapshot(
            spark,
            history_table="",
            input_path="s3a://bucket/geometry_daily/",
            ds="",
        )
        self.assertEqual(df, "parquet:s3a://bucket/geometry_daily")

    def test_empty_history_table_and_empty_input_path_are_unset(self):
        with self.assertRaises(ValueError):
            read_osm_snapshot(
                _FakeSpark(),
                history_table="",
                input_path="",
                ds="",
            )


class _FakeJob:
    def __init__(self, params):
        self.spark = _FakeSpark()
        self.params = params

    def get_param(self, name, default_value=None, is_required=True):
        value = self.params.get(name, default_value)
        if is_required and not value:
            raise KeyError(name)
        return default_value if not value else value


class TestReadJobOsmSnapshot(unittest.TestCase):
    def test_history_params_read_tagged_snapshot(self):
        job = _FakeJob({"history_table": TABLE, "snapshot_ds": "2025-06-15"})
        df = read_job_osm_snapshot(job)
        self.assertEqual((df.table, _tag_of(df)), (TABLE, "ds-2025-06-15"))
        self.assertEqual(job.spark.queries, [])

    def test_path_param_name_is_configurable(self):
        job = _FakeJob({"osm_path": "s3a://bucket/geometry_daily/"})
        df = read_job_osm_snapshot(job, path_param="osm_path")
        self.assertEqual(df, "parquet:s3a://bucket/geometry_daily")
        self.assertEqual(job.spark.queries, [])

    def test_default_path_param_is_input_path(self):
        job = _FakeJob({"input_path": "s3a://bucket/geometry_daily"})
        self.assertEqual(
            read_job_osm_snapshot(job), "parquet:s3a://bucket/geometry_daily"
        )

    def test_history_table_without_snapshot_ds_fails(self):
        with self.assertRaises(ValueError):
            read_job_osm_snapshot(_FakeJob({"history_table": TABLE}))

    def test_no_source_fails(self):
        with self.assertRaises(ValueError):
            read_job_osm_snapshot(_FakeJob({}))

    def test_ds_param_name_is_configurable(self):
        job = _FakeJob(
            {
                "history_table": TABLE,
                "reset_snapshot_ds": "2025-06-08",
                "today_snapshot_ds": "2025-06-15",
            }
        )
        reset = read_job_osm_snapshot(
            job, path_param="reset_path", ds_param="reset_snapshot_ds"
        )
        today = read_job_osm_snapshot(
            job, path_param="today_path", ds_param="today_snapshot_ds"
        )
        self.assertEqual(
            [(d.table, _tag_of(d)) for d in (reset, today)],
            [(TABLE, "ds-2025-06-08"), (TABLE, "ds-2025-06-15")],
        )
        self.assertEqual(job.spark.queries, [])

    def test_ds_param_falls_back_to_path_per_snapshot(self):
        job = _FakeJob(
            {
                "reset_path": "s3a://bucket/geometry_daily/version=2025-06-09",
                "today_path": "s3a://bucket/geometry_daily/version=2025-06-16",
            }
        )
        self.assertEqual(
            read_job_osm_snapshot(
                job, path_param="reset_path", ds_param="reset_snapshot_ds"
            ),
            "parquet:s3a://bucket/geometry_daily/version=2025-06-09",
        )
        self.assertEqual(
            read_job_osm_snapshot(
                job, path_param="today_path", ds_param="today_snapshot_ds"
            ),
            "parquet:s3a://bucket/geometry_daily/version=2025-06-16",
        )
        self.assertEqual(job.spark.queries, [])


HISTORY_VIEW_SCHEMA = (
    "id BIGINT, type STRING, version INT, visible BOOLEAN, `timestamp` TIMESTAMP, "
    "changeset BIGINT, uid BIGINT, `user` STRING, tags MAP<STRING, STRING>, "
    "lat DOUBLE, lon DOUBLE, refs ARRAY<BIGINT>, "
    "members ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>, "
    "is_latest BOOLEAN, is_last_visible BOOLEAN, latest_ts TIMESTAMP, "
    "geometry BINARY"
)
TS = datetime.datetime(2025, 6, 15, 12, 0, 0)


def _row(id, type, version, visible, is_latest, is_last_visible, **kw):
    return {
        "id": id,
        "type": type,
        "version": version,
        "visible": visible,
        "timestamp": TS,
        "changeset": 1,
        "uid": 7,
        "user": "mapper",
        "tags": kw.get("tags", {}),
        "lat": kw.get("lat"),
        "lon": kw.get("lon"),
        "refs": kw.get("refs"),
        "members": None,
        "is_latest": is_latest,
        "is_last_visible": is_last_visible,
        "latest_ts": TS,
        "geometry": kw.get("geometry"),
    }


class TestOsmSnapshotProjectionOnSpark:
    """Run the snapshot projection against a history-shaped DataFrame."""

    def _run(self, spark, ansi: bool, test_area: str = ""):
        ansi_confs = (
            "spark.sql.ansi.enabled",
            "spark.sql.ansi.enforceReservedKeywords",
        )

        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                # The SparkSession is shared across tests; restore confs on exit.
                saved = {k: self.spark.conf.get(k, None) for k in ansi_confs}
                try:
                    for k in ansi_confs:
                        self.spark.conf.set(k, str(ansi).lower())
                    self._run_snapshot()
                finally:
                    for k, v in saved.items():
                        if v is None:
                            self.spark.conf.unset(k)
                        else:
                            self.spark.conf.set(k, v)

            def _run_snapshot(self):
                rows = [
                    _row(1, "node", 2, True, True, True, lat=65.0, lon=-20.0),
                    _row(1, "node", 1, True, False, False, lat=64.0, lon=-21.0),
                    _row(2, "node", 2, False, True, False, lat=65.0, lon=-20.0),
                    _row(2, "node", 1, True, False, True, lat=65.0, lon=-20.0),
                    _row(3, "node", 1, True, True, True, lat=10.0, lon=30.0),
                    _row(10, "way", 1, True, True, True, refs=[1, 3]),
                    _row(11, "way", 2, False, True, False, refs=[1, 3]),
                    _row(11, "way", 1, True, False, True, refs=[1, 3]),
                ]
                history = self.spark.createDataFrame(rows, HISTORY_VIEW_SCHEMA)
                # Way geometry lives on last-visible rows only (as the writer
                # materializes it); nodes carry lat/lon.
                history = history.withColumn(
                    "geometry",
                    F.expr(
                        "CASE WHEN type = 'way' AND is_last_visible "
                        "THEN ST_AsBinary(ST_GeomFromText('LINESTRING (-20 65, 30 10)')) END"
                    ),
                )
                snapshot = osm_snapshot_from_history(history)
                self.log_data("columns", snapshot.columns)
                self.log_data("dtypes", dict(snapshot.dtypes))
                if test_area:
                    snapshot = self.apply_test_area_filter(snapshot)
                out = snapshot.selectExpr(
                    "type",
                    "id",
                    "version",
                    "`user`",
                    "ST_AsText(ST_GeomFromWKB(geometry)) AS wkt",
                ).collect()
                self.log_data(
                    "rows",
                    sorted((r.type, r.id, r.version, r.user, r.wkt) for r in out),
                )

        job = JobTest()
        job.spark = spark
        return job.run(params={"test_area": test_area})

    def test_snapshot_with_node_geometry_from_lat_lon(self, spark):
        result = self._run(spark, ansi=False)
        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert result.data["columns"] == OSM_SNAPSHOT_COLUMNS
        assert result.data["rows"] == [
            ("node", 1, 2, "mapper", "POINT (-20 65)"),
            ("node", 3, 1, "mapper", "POINT (30 10)"),
            ("way", 10, 1, "mapper", "LINESTRING (-20 65, 30 10)"),
        ]

    def test_version_is_bigint_like_geometry_daily(self, spark):
        # HISTORY_VIEW_SCHEMA declares version INT, as the history table does.
        result = self._run(spark, ansi=False)
        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert result.data["dtypes"]["version"] == "bigint"

    def test_user_column_survives_ansi_mode(self, spark):
        # With reserved keywords enforced, an unquoted `user` parses as current_user().
        result = self._run(spark, ansi=True)
        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert {r[3] for r in result.data["rows"]} == {"mapper"}

    def test_test_area_filter_applies_to_materialized_node_geometry(self, spark):
        result = self._run(spark, ansi=False, test_area="-25,63,-13,67")
        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert [(r[0], r[1]) for r in result.data["rows"]] == [("node", 1), ("way", 10)]


@pytest.fixture(scope="module")
def history_table(spark, iceberg_catalog):
    """Iceberg history table with two daily tags."""
    table = f"{iceberg_catalog}.osm.planet_history"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {iceberg_catalog}.osm")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    create_iceberg_table(spark, table, "osm_history")

    def write(rows):
        spark.createDataFrame(rows, HISTORY_VIEW_SCHEMA).writeTo(table).append()

    # Day 1: nodes 1 and 2 at v1.
    write(
        [
            _row(1, "node", 1, True, True, True, lat=64.0, lon=-21.0),
            _row(2, "node", 1, True, True, True, lat=65.0, lon=-20.0),
        ]
    )
    tag_history_snapshot(spark, table, "2025-06-14")
    # Day 2: node 1 edited to v2, node 3 created.
    spark.sql(f"UPDATE {table} SET is_latest = false WHERE id = 1 AND version = 1")
    write(
        [
            _row(1, "node", 2, True, True, True, lat=64.5, lon=-21.5),
            _row(3, "node", 1, True, True, True, lat=10.0, lon=30.0),
        ]
    )
    tag_history_snapshot(spark, table, "2025-06-15")
    yield table
    spark.sql(f"DROP TABLE IF EXISTS {table}")


class TestReadOsmSnapshotFromIceberg:
    """Tagged reads against a real Iceberg table with two daily tags."""

    @staticmethod
    def _versions(df):
        return sorted((r.id, r.version) for r in df.select("id", "version").collect())

    def test_each_tag_reads_its_own_day(self, spark, history_table):
        reset = read_osm_snapshot(spark, history_table=history_table, ds="2025-06-14")
        today = read_osm_snapshot(spark, history_table=history_table, ds="2025-06-15")
        assert reset.columns == OSM_SNAPSHOT_COLUMNS
        assert self._versions(reset) == [(1, 1), (2, 1)]
        assert self._versions(today) == [(1, 2), (2, 1), (3, 1)]

    def test_version_type_matches_geometry_daily_read(
        self, spark, history_table, tmp_path
    ):
        # A geometry_daily bundle carries version as BIGINT; the history read
        # must yield the same type so consumers see one schema either way.
        geometry_daily = str(tmp_path / "geometry_daily")
        spark.createDataFrame(
            [(1, 1, "node")], "id BIGINT, version BIGINT, type STRING"
        ).write.parquet(geometry_daily)

        from_parquet = read_osm_snapshot(spark, input_path=geometry_daily + "/")
        from_history = read_osm_snapshot(
            spark, history_table=history_table, ds="2025-06-15"
        )
        assert dict(from_history.dtypes)["version"] == "bigint"
        assert (
            dict(from_history.dtypes)["version"] == dict(from_parquet.dtypes)["version"]
        )

    def test_missing_tag_fails(self, spark, history_table):
        with pytest.raises(Exception, match="ds-2025-06-13"):
            read_osm_snapshot(
                spark, history_table=history_table, ds="2025-06-13"
            ).collect()

    def test_persisted_day_is_not_substituted_for_the_other_day(
        self, spark, history_table
    ):
        # Mirrors the adjudicator: both days as temp views, a derived lookup
        # over one day persisted, then the same-shaped lookup over the other.
        read_osm_snapshot(
            spark, history_table=history_table, ds="2025-06-15"
        ).createOrReplaceTempView("osm_today")
        read_osm_snapshot(
            spark, history_table=history_table, ds="2025-06-14"
        ).createOrReplaceTempView("osm_reset")
        lookup = "SELECT id, version FROM {} WHERE type = 'node' AND id < 100"
        lookup_today = spark.sql(lookup.format("osm_today")).persist()
        try:
            assert lookup_today.count() == 3
            lookup_reset = spark.sql(lookup.format("osm_reset"))
            assert self._versions(lookup_reset) == [(1, 1), (2, 1)]
            lookup_reset.createOrReplaceTempView("lookup_reset")
            lookup_today.createOrReplaceTempView("lookup_today")
            changed = spark.sql(
                "SELECT t.id FROM lookup_today t JOIN lookup_reset r ON t.id = r.id "
                "WHERE t.version > r.version"
            )
            assert [r.id for r in changed.collect()] == [1]
        finally:
            lookup_today.unpersist()
