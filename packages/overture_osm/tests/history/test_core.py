"""Tests for overture_osm.history helper functions.

View-building helpers run against real Spark (session fixture from
conftest.py); Iceberg MERGE helpers are verified through SQL-fragment
assertions on a mocked Spark session, since the test session has no
Iceberg catalog.
"""

import datetime

import pytest

from unittest.mock import MagicMock

import pyspark.sql.types as T
from overture_osm.history.core import (
    create_history_rows_view,
    create_osc_history_rows_view,
    dedup_osc_versions,
    drop_all_history_tags,
    get_last_osc_date,
    history_tag_exists,
    merge_append_versions,
    merge_demote_flags,
    merge_update_geometry,
    select_osc_bundles_to_apply,
    set_last_osc_date,
    tag_history_snapshot,
    tag_history_snapshot_if_missing,
    unset_last_osc_date,
)


def _ts(day: int) -> datetime.datetime:
    return datetime.datetime(2024, 1, day)


_MEMBER_TYPE = T.ArrayType(
    T.StructType(
        [
            T.StructField("type", T.StringType()),
            T.StructField("ref", T.LongType()),
            T.StructField("role", T.StringType()),
        ]
    )
)

_HISTORY_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("type", T.StringType()),
        T.StructField("version", T.IntegerType()),
        T.StructField("visible", T.BooleanType()),
        T.StructField("timestamp", T.TimestampType()),
        T.StructField("changeset", T.LongType()),
        T.StructField("uid", T.IntegerType()),
        T.StructField("user", T.StringType()),
        T.StructField("tags", T.MapType(T.StringType(), T.StringType())),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField(
            "nds",
            T.ArrayType(T.StructType([T.StructField("ref", T.LongType())])),
        ),
        T.StructField("members", _MEMBER_TYPE),
    ]
)


def _history_row(
    id,
    type,
    version,
    visible,
    day,
    lat=None,
    lon=None,
    nds=None,
    tags=None,
):
    return (
        id,
        type,
        version,
        visible,
        _ts(day),
        100 + version,
        7,
        "mapper",
        tags,
        lat,
        lon,
        nds,
        None,
    )


class TestCreateHistoryRowsView:
    """Flag computation over raw full-history parquet rows."""

    def _build(self, spark, rows, osm_type):
        spark.createDataFrame(rows, schema=_HISTORY_SCHEMA).createOrReplaceTempView(
            "v_history_test"
        )
        create_history_rows_view(
            spark,
            source_view="v_history_test",
            osm_type=osm_type,
            result_view="history_rows_test",
        )
        return {
            (r["id"], r["version"]): r.asDict()
            for r in spark.sql("SELECT * FROM history_rows_test").collect()
        }

    def test_alive_entity_latest_is_last_visible(self, spark):
        rows = [
            _history_row(1, "node", 1, True, 1, lat=1.0, lon=2.0),
            _history_row(1, "node", 2, True, 2, lat=1.5, lon=2.5),
        ]
        result = self._build(spark, rows, "node")

        assert result[(1, 2)]["is_latest"] is True
        assert result[(1, 2)]["is_last_visible"] is True
        assert result[(1, 1)]["is_latest"] is False
        assert result[(1, 1)]["is_last_visible"] is False

    def test_deleted_entity_splits_flags(self, spark):
        rows = [
            _history_row(2, "node", 1, True, 1, lat=1.0, lon=2.0),
            _history_row(2, "node", 2, False, 2),
        ]
        result = self._build(spark, rows, "node")

        # The delete is the latest version but not last-visible.
        assert result[(2, 2)]["is_latest"] is True
        assert result[(2, 2)]["is_last_visible"] is False
        assert result[(2, 2)]["visible"] is False
        # The prior visible version keeps last-visible.
        assert result[(2, 1)]["is_latest"] is False
        assert result[(2, 1)]["is_last_visible"] is True

    def test_null_visible_defaults_to_true(self, spark):
        rows = [_history_row(3, "node", 1, None, 1, lat=1.0, lon=2.0)]
        result = self._build(spark, rows, "node")

        assert result[(3, 1)]["visible"] is True
        assert result[(3, 1)]["is_latest"] is True
        assert result[(3, 1)]["is_last_visible"] is True

    def test_never_visible_entity_has_no_last_visible(self, spark):
        rows = [_history_row(4, "node", 1, False, 1)]
        result = self._build(spark, rows, "node")

        assert result[(4, 1)]["is_latest"] is True
        assert result[(4, 1)]["is_last_visible"] is False

    def test_filters_type_and_extracts_refs(self, spark):
        rows = [
            _history_row(1, "node", 1, True, 1, lat=1.0, lon=2.0),
            _history_row(
                10,
                "way",
                1,
                True,
                1,
                nds=[(1,), (2,), (3,)],
                tags={"building": "yes"},
            ),
        ]
        result = self._build(spark, rows, "way")

        assert set(result.keys()) == {(10, 1)}
        assert result[(10, 1)]["refs"] == [1, 2, 3]
        assert result[(10, 1)]["latest_ts"] == _ts(1)


_OSC_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("type", T.StringType()),
        T.StructField("op", T.StringType()),
        T.StructField("version", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
        T.StructField("uid", T.LongType()),
        T.StructField("user", T.StringType()),
        T.StructField("changeset", T.LongType()),
        T.StructField("tags", T.MapType(T.StringType(), T.StringType())),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("refs", T.ArrayType(T.LongType())),
        T.StructField("members", _MEMBER_TYPE),
        T.StructField("latest_ts", T.TimestampType()),
    ]
)


def _osc_row(id, type, op, version, day, lat=None, lon=None):
    return (
        id,
        type,
        op,
        version,
        _ts(day),
        7,
        "mapper",
        100 + version,
        None,
        lat,
        lon,
        None,
        None,
        _ts(day),
    )


class TestDedupOscVersions:
    """Per-(type, id, version) dedup that preserves every distinct version."""

    def _build(self, spark, rows):
        spark.createDataFrame(rows, schema=_OSC_SCHEMA).createOrReplaceTempView(
            "osc_test"
        )
        dedup_osc_versions(spark, osc_view="osc_test", result_view="osc_rows_test")
        return [
            r.asDict()
            for r in spark.sql(
                "SELECT * FROM osc_rows_test ORDER BY id, version"
            ).collect()
        ]

    def test_keeps_every_distinct_version(self, spark):
        rows = [
            _osc_row(1, "node", "create", 1, 1, lat=1.0, lon=2.0),
            _osc_row(1, "node", "modify", 2, 2, lat=1.5, lon=2.5),
            _osc_row(1, "node", "delete", 3, 3),
        ]
        result = self._build(spark, rows)

        assert [(r["version"], r["visible"]) for r in result] == [
            (1, True),
            (2, True),
            (3, False),
        ]

    def test_collapses_duplicate_versions_preferring_latest(self, spark):
        rows = [
            _osc_row(1, "node", "modify", 2, 2, lat=1.0, lon=2.0),
            _osc_row(1, "node", "modify", 2, 3, lat=9.0, lon=9.0),
        ]
        result = self._build(spark, rows)

        assert len(result) == 1
        assert result[0]["lat"] == 9.0

    def test_same_id_different_types_kept_separate(self, spark):
        rows = [
            _osc_row(5, "node", "create", 1, 1, lat=1.0, lon=2.0),
            _osc_row(5, "way", "create", 1, 1),
        ]
        result = self._build(spark, rows)

        assert {r["type"] for r in result} == {"node", "way"}


class TestMergeHelpersSQL:
    """SQL-fragment assertions for the Iceberg MERGE helpers."""

    def _sql(self, fn, *args, **kwargs):
        spark = MagicMock()
        fn(spark, *args, **kwargs)
        return spark.sql.call_args[0][0]

    def test_merge_demote_flags(self):
        sql = self._sql(
            merge_demote_flags,
            history_table="cat.osm.planet_history",
            osc_rows_view="osc_rows",
            osm_type="node",
        )
        assert "MERGE INTO cat.osm.planet_history t" in sql
        # Source must be pre-aggregated to one row per id.
        assert "GROUP BY id" in sql
        assert "MAX(version) AS max_version" in sql
        assert "MAX(IF(visible, version, NULL)) AS max_visible_version" in sql
        # Only flagged rows are candidates for demotion.
        assert "(t.is_latest OR t.is_last_visible)" in sql
        assert "t.type = 'node'" in sql
        # Geometry cleared only when a newer visible version supersedes.
        assert (
            "WHEN t.is_last_visible AND s.max_visible_version > t.version THEN NULL"
            in sql
        )

    def test_merge_append_versions(self):
        sql = self._sql(
            merge_append_versions,
            history_table="cat.osm.planet_history",
            rows_view="way_osc_rows",
            osm_type="way",
        )
        assert "MERGE INTO cat.osm.planet_history t" in sql
        assert "ON t.id = s.id AND t.type = 'way' AND t.version = s.version" in sql
        assert "WHEN MATCHED THEN UPDATE SET" in sql
        assert "WHEN NOT MATCHED THEN INSERT" in sql
        # Geometry inserted as NULL and never updated here.
        assert "t.geometry = s.geometry" not in sql
        assert "NULL" in sql.split("VALUES")[1]

    def test_merge_update_geometry(self):
        sql = self._sql(
            merge_update_geometry,
            history_table="cat.osm.planet_history",
            geometry_view="dirty_ways_geometry",
            osm_type="way",
        )
        assert "MERGE INTO cat.osm.planet_history t" in sql
        assert "ST_AsBinary(geom) AS geometry" in sql
        # Only last-visible rows receive fresh geometry.
        assert "ON t.id = s.id AND t.type = 'way' AND t.is_last_visible" in sql
        assert "GREATEST(t.latest_ts, s.latest_ts)" in sql

    def test_create_osc_history_rows_view_guards(self):
        spark = MagicMock()
        create_osc_history_rows_view(
            spark,
            osc_rows_view="osc_rows",
            history_table="cat.osm.planet_history",
            osm_type="node",
            result_view="node_osc_rows",
        )
        sql = spark.sql.call_args[0][0]
        # Flags guard against the version currently flagged in the table so
        # re-runs and out-of-order replays converge.
        assert "o.version >= COALESCE(el.version, -1)" in sql
        assert "o.version >= COALESCE(ev.version, -1)" in sql
        assert "WHERE type = 'node' AND is_latest" in sql
        assert "WHERE type = 'node' AND is_last_visible" in sql
        spark.sql.return_value.createOrReplaceTempView.assert_called_once_with(
            "node_osc_rows"
        )


class TestTagHelpers:
    """SQL-fragment assertions for the per-day snapshot tag helpers."""

    def test_tag_history_snapshot(self):
        spark = MagicMock()
        tag_history_snapshot(spark, "cat.osm.planet_history", "2025-06-15")
        sql = spark.sql.call_args[0][0]
        assert "ALTER TABLE cat.osm.planet_history" in sql
        # CREATE OR REPLACE keeps tagging idempotent across re-runs.
        assert "CREATE OR REPLACE TAG `ds-2025-06-15`" in sql
        assert "RETAIN 30 DAYS" in sql

    def test_tag_history_snapshot_custom_retention(self):
        spark = MagicMock()
        tag_history_snapshot(
            spark, "cat.osm.planet_history", "2025-06-15", retain_days=7
        )
        assert "RETAIN 7 DAYS" in spark.sql.call_args[0][0]

    def test_tag_history_snapshot_rejects_malformed_ds(self):
        spark = MagicMock()
        with pytest.raises(ValueError):
            tag_history_snapshot(spark, "cat.osm.planet_history", "junk'; DROP")
        spark.sql.assert_not_called()

    def test_drop_all_history_tags(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [
            {"name": "ds-2025-06-14"},
            {"name": "ds-2025-06-15"},
        ]
        drop_all_history_tags(spark, "cat.osm.planet_history")

        sql_calls = [c[0][0] for c in spark.sql.call_args_list]
        assert (
            "SELECT name FROM cat.osm.planet_history.refs WHERE type = 'TAG'"
            in sql_calls[0]
        )
        assert (
            "ALTER TABLE cat.osm.planet_history DROP TAG `ds-2025-06-14`" in sql_calls
        )
        assert (
            "ALTER TABLE cat.osm.planet_history DROP TAG `ds-2025-06-15`" in sql_calls
        )

    def test_drop_all_history_tags_no_tags(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []
        drop_all_history_tags(spark, "cat.osm.planet_history")
        assert spark.sql.call_count == 1

    def test_get_last_osc_date(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [
            {"key": "other", "value": "ignored"},
            {"key": "overture.osm.last_osc_date", "value": "2025-06-15"},
        ]

        assert get_last_osc_date(spark, "cat.osm.planet_history") == "2025-06-15"

    def test_get_last_osc_date_when_unset(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []

        assert get_last_osc_date(spark, "cat.osm.planet_history") is None

    def test_set_last_osc_date(self):
        spark = MagicMock()
        set_last_osc_date(spark, "cat.osm.planet_history", "2025-06-15")

        sql = spark.sql.call_args.args[0]
        assert "SET TBLPROPERTIES" in sql
        assert "overture.osm.last_osc_date" in sql
        assert "2025-06-15" in sql

    def test_set_last_osc_date_rejects_malformed_date(self):
        spark = MagicMock()
        with pytest.raises(ValueError):
            set_last_osc_date(spark, "cat.osm.planet_history", "2025-02-30")
        spark.sql.assert_not_called()

    def test_unset_last_osc_date(self):
        spark = MagicMock()
        unset_last_osc_date(spark, "cat.osm.planet_history")

        sql = spark.sql.call_args.args[0]
        assert "UNSET TBLPROPERTIES IF EXISTS" in sql
        assert "overture.osm.last_osc_date" in sql

    def test_history_tag_exists(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [{"name": "ds-2025-06-15"}]

        assert history_tag_exists(spark, "cat.osm.planet_history", "2025-06-15")
        assert not history_tag_exists(spark, "cat.osm.planet_history", "2025-06-16")

    def test_tag_history_snapshot_if_missing(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [{"name": "ds-2025-06-15"}]

        tag_history_snapshot_if_missing(spark, "cat.osm.planet_history", "2025-06-15")

        spark.sql.assert_called_once()

    def test_tag_history_snapshot_if_missing_creates_missing_tag(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []

        from unittest.mock import patch

        with patch("overture_osm.history.core.tag_history_snapshot") as mock_tag:
            tag_history_snapshot_if_missing(
                spark, "cat.osm.planet_history", "2025-06-16"
            )

        mock_tag.assert_called_once_with(
            spark,
            "cat.osm.planet_history",
            "2025-06-16",
            30,
        )


class TestSelectOscBundlesToApply:
    """Pure watermark/continuity logic — no Spark involved."""

    def _b(self, *dates):
        return [{"date": d, "uri": f"s3a://b/osc/{d}/data"} for d in dates]

    def test_applies_all_days_after_watermark_in_order(self):
        bundles = self._b("2025-06-03", "2025-06-01", "2025-06-02")
        result = select_osc_bundles_to_apply(bundles, "2025-06-01")
        assert [b["date"] for b in result] == ["2025-06-02", "2025-06-03"]

    def test_returns_empty_when_up_to_date(self):
        assert select_osc_bundles_to_apply(self._b("2025-06-02"), "2025-06-02") == []
        assert select_osc_bundles_to_apply(self._b("2025-06-02"), "2025-06-05") == []

    def test_raises_when_watermark_missing(self):
        with pytest.raises(ValueError, match="no last-OSC-date watermark"):
            select_osc_bundles_to_apply(self._b("2025-06-02"), None)

    def test_raises_when_gap_older_than_window(self):
        # Table at 06-01 but the oldest offered bundle is 06-03.
        with pytest.raises(ValueError, match="2025-06-02 is missing"):
            select_osc_bundles_to_apply(
                self._b("2025-06-03", "2025-06-04"), "2025-06-01"
            )

    def test_raises_when_selected_days_not_contiguous(self):
        with pytest.raises(ValueError, match="2025-06-03 is missing"):
            select_osc_bundles_to_apply(
                self._b("2025-06-02", "2025-06-04"), "2025-06-01"
            )

    def test_empty_bundle_list_is_noop(self):
        assert select_osc_bundles_to_apply([], "2025-06-01") == []
