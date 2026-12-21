"""Tests for the OSM history Spark job classes.

Tests OSMHistoryBootstrap and OSMHistoryOSC by mocking Spark and the
utility modules, verifying that each job wires the correct views and
merges in the correct order.
"""

import datetime
import json
from typing import cast
from unittest.mock import MagicMock, call, patch

import pytest


class TestOSMHistoryBootstrap:
    """Tests for OSMHistoryBootstrap.execute_job."""

    def _make_job(self, params):
        from overture_osm.history.bootstrap import OSMHistoryBootstrap

        job = OSMHistoryBootstrap()
        job.spark = MagicMock()
        job.result = MagicMock()
        job.result.params = params
        return job

    @patch("overture_osm.history.bootstrap.tag_history_snapshot")
    @patch("overture_osm.history.bootstrap.drop_all_history_tags")
    @patch("overture_osm.history.bootstrap.set_last_osc_date")
    @patch("overture_osm.history.bootstrap.create_iceberg_table")
    @patch("overture_osm.history.core.create_history_rows_view")
    @patch("overture_osm.history.geometry.build_relations_geometry")
    @patch("overture_osm.history.geometry.build_valid_ways_geometry")
    @patch("overture_osm.history.geometry.build_node_geometry")
    def test_execute_wires_views_and_overwrites_table(
        self,
        mock_build_node,
        mock_build_ways,
        mock_build_relations,
        mock_history_rows,
        mock_create_table,
        mock_set_watermark,
        mock_drop_tags,
        mock_tag,
    ):
        params = {
            "history_parquet_path": "s3a://bucket/history/data",
            "history_table": "cat.osm.planet_history",
            "planet_date": "2025-06-02",
        }
        job = self._make_job(params)

        with patch("overture_osm.history.bootstrap.unset_last_osc_date") as mock_unset:
            job.execute_job()

        mock_create_table.assert_called_once_with(
            job.spark,
            "cat.osm.planet_history",
            "osm_history",
        )
        mock_unset.assert_called_once_with(
            job.spark,
            "cat.osm.planet_history",
        )
        job.spark.read.parquet.assert_called_once_with("s3a://bucket/history/data")

        # One normalized history view per type.
        assert mock_history_rows.call_args_list == [
            call(
                job.spark,
                source_view="v_history",
                osm_type=osm_type,
                result_view=f"{osm_type}_history",
            )
            for osm_type in ["node", "way", "relation"]
        ]

        # Geometry built from the last-visible slice of each type.
        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        for osm_type in ["node", "way", "relation"]:
            assert any(
                f"FROM {osm_type}_history" in sql and "WHERE is_last_visible" in sql
                for sql in sql_calls
            )

        mock_build_node.assert_called_once_with(
            job.spark, nodes_data="nodes_data", result_view="nodes_geometry"
        )
        # Way geometry is made valid before it is written, like geometry_daily.
        mock_build_ways.assert_called_once_with(
            job.spark,
            ways_data="ways_data",
            nodes_geometry="nodes_geometry",
            result_view="ways_geometry",
        )
        # Relations are built from the repaired way geometry.
        mock_build_relations.assert_called_once_with(
            job.spark,
            relations_data="relations_data",
            member_ways_geometry="ways_geometry",
            result_view="relations_geometry",
        )

        # Full-table atomic replace in static overwrite mode.
        assert any("partitionOverwriteMode = static" in sql for sql in sql_calls)
        overwrite_sql = next(
            sql for sql in sql_calls if "INSERT OVERWRITE cat.osm.planet_history" in sql
        )
        assert "FROM node_history h" in overwrite_sql
        assert "LEFT JOIN ways_geometry g" in overwrite_sql
        assert "LEFT JOIN relations_geometry g" in overwrite_sql
        assert "ON h.id = g.id AND h.is_last_visible" in overwrite_sql
        assert "UNION ALL" in overwrite_sql

        # Watermark stamped as planet_date - 1 (planet data runs through
        # the day before publication).
        mock_set_watermark.assert_called_once_with(
            job.spark, "cat.osm.planet_history", "2025-06-01"
        )

        # Tags re-baselined: pre-reset tags dropped, baseline day tagged.
        mock_drop_tags.assert_called_once_with(job.spark, "cat.osm.planet_history")
        mock_tag.assert_called_once_with(
            job.spark, "cat.osm.planet_history", "2025-06-01"
        )

    def test_tags_and_drops_tags_before_stamping_watermark(self):
        params = {
            "history_parquet_path": "s3a://bucket/history/data",
            "history_table": "cat.osm.planet_history",
            "planet_date": "2025-06-02",
        }
        job = self._make_job(params)
        events = []

        with (
            patch("overture_osm.history.bootstrap.unset_last_osc_date"),
            patch("overture_osm.history.bootstrap.create_iceberg_table"),
            patch("overture_osm.history.core.create_history_rows_view"),
            patch(
                "overture_osm.history.bootstrap.drop_all_history_tags",
                side_effect=lambda *args: events.append("drop_tags"),
            ),
            patch(
                "overture_osm.history.bootstrap.tag_history_snapshot",
                side_effect=lambda *args: events.append("tag"),
            ),
            patch(
                "overture_osm.history.bootstrap.set_last_osc_date",
                side_effect=lambda *args: events.append("set_watermark"),
            ),
            patch("overture_osm.history.geometry.build_node_geometry"),
            patch("overture_osm.history.geometry.build_valid_ways_geometry"),
            patch("overture_osm.history.geometry.build_relations_geometry"),
        ):
            job.execute_job()

        assert events == ["drop_tags", "tag", "set_watermark"]

    def _run_bootstrap(self, params):
        job = self._make_job(params)
        history_rows_patch = patch("overture_osm.history.core.create_history_rows_view")
        patches = [
            patch("overture_osm.history.bootstrap.unset_last_osc_date"),
            patch("overture_osm.history.bootstrap.tag_history_snapshot"),
            patch("overture_osm.history.bootstrap.drop_all_history_tags"),
            patch("overture_osm.history.bootstrap.set_last_osc_date"),
            patch("overture_osm.history.bootstrap.create_iceberg_table"),
            patch("overture_osm.history.geometry.build_relations_geometry"),
            patch("overture_osm.history.geometry.build_valid_ways_geometry"),
            patch("overture_osm.history.geometry.build_node_geometry"),
        ]
        mock_history_rows = history_rows_patch.start()
        for p in patches:
            p.start()
        try:
            job.execute_job()
        finally:
            history_rows_patch.stop()
            for p in patches:
                p.stop()
        return job, mock_history_rows

    def test_no_bbox_normalizes_from_unfiltered_view(self):
        job, mock_history_rows = self._run_bootstrap(
            {
                "history_parquet_path": "s3a://bucket/history/data",
                "history_table": "cat.osm.planet_history",
                "planet_date": "2025-06-02",
            }
        )

        assert all(
            c.kwargs["source_view"] == "v_history"
            for c in mock_history_rows.call_args_list
        )
        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        assert not any("area_seed_node_ids" in sql for sql in sql_calls)
        assert not any(sql.startswith("CACHE TABLE") for sql in sql_calls)

    def test_bbox_filters_source_view(self):
        job, mock_history_rows = self._run_bootstrap(
            {
                "history_parquet_path": "s3a://bucket/history/data",
                "history_table": "cat.osm.planet_history",
                "planet_date": "2025-06-02",
                "test_area": "-25,63,-13,67",
            }
        )

        # Normalization reads from the bbox-filtered view.
        assert all(
            c.kwargs["source_view"] == "v_history_area"
            for c in mock_history_rows.call_args_list
        )

        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        # Seed nodes selected inside the bbox.
        assert any(
            "lon BETWEEN -25.0 AND -13.0" in sql and "lat BETWEEN 63.0 AND 67.0" in sql
            for sql in sql_calls
        )
        # Closure widened so kept-way and kept-relation geometry is complete.
        assert any("FROM area_seed_way_ids" in sql for sql in sql_calls)
        assert any("FROM area_seed_node_ids" in sql for sql in sql_calls)
        # Final filtered view joins each type against its kept-id set.
        assert any(
            "v_history_area" in str(c)
            for c in job.spark.sql.return_value.createOrReplaceTempView.call_args_list
        )
        # Closure views are materialized eagerly so downstream statements
        # don't re-execute the filter lineage.
        for view in (
            "area_seed_node_ids",
            "area_seed_way_ids",
            "area_relation_ids",
            "area_way_ids",
            "area_node_ids",
            "v_history_area",
        ):
            assert f"CACHE TABLE {view}" in sql_calls

    def test_invalid_bbox_raises(self):
        with pytest.raises(ValueError):
            self._run_bootstrap(
                {
                    "history_parquet_path": "s3a://bucket/history/data",
                    "history_table": "cat.osm.planet_history",
                    "planet_date": "2025-06-02",
                    "test_area": "not-a-bbox",
                }
            )


class TestOSMHistoryOSC:
    """Tests for OSMHistoryOSC.execute_job."""

    def _make_job(self, params):
        from overture_osm.history.osc import OSMHistoryOSC

        job = OSMHistoryOSC()
        job.spark = MagicMock()
        job.result = MagicMock()
        job.result.params = params
        return job

    def _run(self, bundles=None, last_osc_date="2025-06-01", bbox="", setup=None):
        """Run execute_job with every merge helper mocked.

        setup, when given, is called with (job, mocks) after the patches are
        active and before execute_job, e.g. to attach side effects.
        """
        bundles = bundles or [{"date": "2025-06-02", "uri": "s3a://bucket/osc/v1/data"}]
        params = {
            "osc_bundles": json.dumps(bundles),
            "history_table": "cat.osm.planet_history",
            "test_area": bbox,
        }
        job = self._make_job(params)

        patches = {
            "create_table": patch("overture_osm.history.osc.create_iceberg_table"),
            "get_watermark": patch(
                "overture_osm.history.osc.get_last_osc_date",
                return_value=last_osc_date,
            ),
            "set_watermark": patch("overture_osm.history.osc.set_last_osc_date"),
            "tag": patch("overture_osm.history.osc.tag_history_snapshot"),
            "dedup_versions": patch("overture_osm.history.core.dedup_osc_versions"),
            "rows_view": patch(
                "overture_osm.history.core.create_osc_history_rows_view"
            ),
            "demote": patch("overture_osm.history.core.merge_demote_flags"),
            "append": patch("overture_osm.history.core.merge_append_versions"),
            "geometry": patch("overture_osm.history.core.merge_update_geometry"),
            "osc_dedup": patch("overture_osm.history.geometry.osc_dedup"),
            "dirty_ways": patch("overture_osm.history.geometry.all_dirty_ways"),
            "ways_geometry": patch(
                "overture_osm.history.geometry.build_valid_ways_geometry"
            ),
            "dirty_relations": patch(
                "overture_osm.history.geometry.all_dirty_relations"
            ),
            "relations_geometry": patch(
                "overture_osm.history.geometry.build_relations_geometry"
            ),
        }
        mocks = {}
        started = []
        try:
            for name, p in patches.items():
                mocks[name] = p.start()
                started.append(p)
            if setup is not None:
                setup(job, mocks)
            job.execute_job()
        finally:
            for p in started:
                p.stop()
        return job, mocks

    def test_no_bbox_merges_unfiltered_batch(self):
        job, mocks = self._run()

        assert mocks["dedup_versions"].call_args.kwargs["osc_view"] == "osc_raw"
        views = [
            c[0][0]
            for c in job.spark.sql.return_value.createOrReplaceTempView.call_args_list
        ]
        assert not any(v.startswith("area_") for v in views)

    def test_deleted_relation_merge_source_has_one_row_per_id(
        self, spark, iceberg_catalog, tmp_path
    ):
        import datetime

        import pyspark.sql.functions as F

        from overture_osm.history.core import HISTORY_TABLE_COLUMNS
        from overture_osm.history.osc import OSMHistoryOSC
        from overture_spark.iceberg.tables import create_iceberg_table

        ts = datetime.datetime(2024, 1, 1)
        table = f"{iceberg_catalog}.osm.deleted_relation_merge"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {iceberg_catalog}.osm")
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        create_iceberg_table(spark, table, "osm_history")

        history_schema = (
            "id bigint, type string, version int, visible boolean, "
            "`timestamp` timestamp, changeset bigint, uid bigint, "
            "`user` string, tags map<string,string>, lat double, lon double, "
            "refs array<bigint>, "
            "members array<struct<type:string,ref:bigint,role:string>>, "
            "is_latest boolean, is_last_visible boolean, "
            "latest_ts timestamp, wkt string"
        )
        relation_members = [("way", 20, "outer")]
        history_rows = [
            (
                10,
                "relation",
                1,
                True,
                ts,
                100,
                7,
                "mapper",
                {"type": "multipolygon"},
                None,
                None,
                None,
                relation_members,
                True,
                True,
                ts,
                None,
            ),
            (
                20,
                "way",
                1,
                True,
                ts,
                101,
                7,
                "mapper",
                {"building": "yes"},
                None,
                None,
                [100, 101],
                None,
                True,
                True,
                ts,
                "LINESTRING(0 0, 1 1)",
            ),
        ]
        (
            spark.createDataFrame(history_rows, history_schema)
            .withColumn(
                "geometry",
                F.expr(
                    "CASE WHEN wkt IS NULL THEN CAST(NULL AS BINARY) "
                    "ELSE ST_AsBinary(ST_GeomFromWKT(wkt)) END"
                ),
            )
            .drop("wkt")
            .select(*HISTORY_TABLE_COLUMNS)
            .writeTo(table)
            .append()
        )

        osc_path = str(tmp_path / "deleted_relation_osc")
        osc_schema = (
            "id bigint, type string, op string, version bigint, "
            "`timestamp` timestamp, uid bigint, `user` string, "
            "changeset bigint, tags map<string,string>, lat double, lon double, "
            "refs array<bigint>, "
            "members array<struct<type:string,ref:bigint,role:string>>, "
            "latest_ts timestamp"
        )
        osc_rows = [
            (
                10,
                "relation",
                "delete",
                2,
                datetime.datetime(2024, 1, 2),
                7,
                "mapper",
                102,
                {"type": "multipolygon"},
                None,
                None,
                None,
                relation_members,
                datetime.datetime(2024, 1, 2),
            ),
            (
                20,
                "way",
                "modify",
                2,
                datetime.datetime(2024, 1, 2),
                7,
                "mapper",
                103,
                {"building": "yes"},
                None,
                None,
                [100, 101],
                None,
                datetime.datetime(2024, 1, 2),
            ),
        ]
        spark.createDataFrame(osc_rows, osc_schema).write.parquet(osc_path)

        job = OSMHistoryOSC()
        job.spark = spark
        job._merge_osc_day(
            table,
            {"date": "2024-01-02", "uri": osc_path},
            "",
        )

        relation_count = spark.sql(
            f"SELECT COUNT(*) AS n FROM {table} WHERE type = 'relation' AND id = 10"
        ).collect()[0]["n"]
        delete_row = spark.sql(
            f"SELECT visible, is_latest, is_last_visible "
            f"FROM {table} "
            "WHERE type = 'relation' AND id = 10 AND version = 2"
        ).collect()[0]
        geometry_source_count = spark.sql(
            "SELECT COUNT(*) AS n FROM relation_geometries WHERE id = 10"
        ).collect()[0]["n"]

        assert relation_count == 2
        assert delete_row["visible"] is False
        assert delete_row["is_latest"] is True
        assert delete_row["is_last_visible"] is False
        assert geometry_source_count == 1
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    def test_deleted_relations_use_last_visible_member_ways(self):
        job, mocks = self._run()

        sql_calls = [c.args[0] for c in job.spark.sql.call_args_list]
        assert any("WHERE type = 'way' AND is_last_visible" in sql for sql in sql_calls)
        assert any(
            "max_by(op, version) AS latest_op" in sql
            and "WHERE latest_op = 'delete'" in sql
            for sql in sql_calls
        )
        assert any(
            "LEFT ANTI JOIN latest_deleted_relation_ids" in sql for sql in sql_calls
        )
        assert any(
            "FROM updated_relations_with_geometry" in sql
            and "FROM deleted_relations_with_geometry" in sql
            for sql in sql_calls
        )

        relation_geometry_calls = mocks["relations_geometry"].call_args_list
        assert any(
            call.kwargs["relations_data"] == "deleted_relations"
            and call.kwargs["member_ways_geometry"] == "last_visible_ways_geometry"
            for call in relation_geometry_calls
        )

    def test_bbox_filters_osc_batch(self):
        job, mocks = self._run(bbox="-25,63,-13,67")

        # Downstream consumes the filtered view.
        assert mocks["dedup_versions"].call_args.kwargs["osc_view"] == "osc_area"

        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        node_scope = [s for s in sql_calls if "lon BETWEEN -25.0 AND -13.0" in s]
        assert len(node_scope) == 1
        assert "lat BETWEEN 63.0 AND 67.0" in node_scope[0]
        # Tracked entities stay in scope so moves/deletes still apply.
        assert (
            "SELECT id FROM cat.osm.planet_history WHERE type = 'node'" in node_scope[0]
        )
        # Node scope is widened with every ref of a scoped way (bootstrap-
        # style closure) so admitted way geometry is not truncated.
        widen_nodes = next(
            s
            for s in sql_calls
            if "SELECT id FROM area_seed_node_ids" in s
            and "JOIN area_scope_way_ids" in s
        )
        assert "explode(refs)" in widen_nodes
        # Closure views are materialized via localCheckpoint (lineage
        # severed): a plain temp view keeps the history-table scans in its
        # plan, and every MERGE both replans that lineage and invalidates
        # any cache of it by writing the table the closure reads.
        checkpointed_views = [
            c[0][0]
            for c in (
                job.spark.sql.return_value.localCheckpoint.return_value.createOrReplaceTempView.call_args_list
            )
        ]
        for view in (
            "area_seed_node_ids",
            "area_seed_way_ids",
            "area_scope_relation_ids",
            "area_scope_way_ids",
            "area_scope_node_ids",
            "osc_area",
        ):
            assert view in checkpointed_views

    def test_invalid_bbox_raises(self):
        with pytest.raises(ValueError):
            self._run(bbox="not-a-bbox")

    def test_reads_each_day_into_its_own_batch(self):
        """A multi-day gap is merged one day per pass, not as one unioned
        batch: each bundle is read on its own and becomes the osc_raw view
        for that pass."""
        bundles = [
            {"date": "2025-06-02", "uri": "s3a://bucket/v1/data"},
            {"date": "2025-06-03", "uri": "s3a://bucket/v2/data"},
        ]
        df1, df2 = MagicMock(), MagicMock()

        def setup(job, mocks):
            job.spark.read.parquet.side_effect = [df1, df2]

        job, mocks = self._run(bundles=bundles, last_osc_date="2025-06-01", setup=setup)

        read_paths = [c[0][0] for c in job.spark.read.parquet.call_args_list]
        assert read_paths == ["s3a://bucket/v1/data", "s3a://bucket/v2/data"]
        for df in (df1, df2):
            df.createOrReplaceTempView.assert_called_once_with("osc_raw")
            df.unionByName.assert_not_called()
        # Every merge helper runs once per day.
        assert mocks["dedup_versions"].call_count == 2
        demote_types = [c.kwargs["osm_type"] for c in mocks["demote"].call_args_list]
        assert demote_types == ["node", "way", "relation"] * 2

    def test_noop_when_table_up_to_date(self):
        bundles = [{"date": "2025-06-02", "uri": "s3a://bucket/v1/data"}]
        params = {
            "osc_bundles": json.dumps(bundles),
            "history_table": "cat.osm.planet_history",
        }
        job = self._make_job(params)

        with (
            patch("overture_osm.history.osc.create_iceberg_table"),
            patch(
                "overture_osm.history.osc.get_last_osc_date",
                return_value="2025-06-02",
            ),
            patch("overture_osm.history.osc.set_last_osc_date") as mock_set,
            patch(
                "overture_osm.history.osc.tag_history_snapshot_if_missing"
            ) as mock_tag,
        ):
            job.execute_job()

        job.spark.read.parquet.assert_not_called()
        mock_set.assert_not_called()
        # A no-op run creates a missing baseline tag but leaves an existing
        # repair or rollback tag unchanged.
        mock_tag.assert_called_once_with(
            job.spark, "cat.osm.planet_history", "2025-06-02"
        )

    def test_tags_every_applied_day_in_order(self):
        """Each healed day gets its own tag so consumers can read the table
        VERSION AS OF D-2/D-3 right after a multi-day catch-up or reset."""
        bundles = [
            {"date": "2025-06-02", "uri": "s3a://bucket/v1/data"},
            {"date": "2025-06-03", "uri": "s3a://bucket/v2/data"},
            {"date": "2025-06-04", "uri": "s3a://bucket/v3/data"},
        ]
        job, mocks = self._run(bundles=bundles, last_osc_date="2025-06-01")

        assert mocks["tag"].call_args_list == [
            call(job.spark, "cat.osm.planet_history", "2025-06-02"),
            call(job.spark, "cat.osm.planet_history", "2025-06-03"),
            call(job.spark, "cat.osm.planet_history", "2025-06-04"),
        ]

    def test_skips_already_applied_days_and_stamps_watermark_per_day(self):
        bundles = [
            {"date": "2025-06-01", "uri": "s3a://bucket/v0/data"},
            {"date": "2025-06-02", "uri": "s3a://bucket/v1/data"},
            {"date": "2025-06-03", "uri": "s3a://bucket/v2/data"},
        ]
        job, mocks = self._run(bundles=bundles, last_osc_date="2025-06-01")

        # Only the days after the watermark are read.
        read_paths = [c[0][0] for c in job.spark.read.parquet.call_args_list]
        assert read_paths == ["s3a://bucket/v1/data", "s3a://bucket/v2/data"]
        # The watermark advances after every day, ending at the newest one.
        assert mocks["set_watermark"].call_args_list == [
            call(job.spark, "cat.osm.planet_history", "2025-06-02"),
            call(job.spark, "cat.osm.planet_history", "2025-06-03"),
        ]

    def test_each_day_is_tagged_and_stamped_before_the_next_is_merged(self):
        """The tag must freeze the table state through exactly one day, so
        day D's tag and then its watermark land before day D+1's parquet is
        even read; an interrupted catch-up then resumes from the last
        completed day. The tag goes first: a watermark already past an
        untagged day would make the retry skip that day for good."""
        bundles = [
            {"date": "2025-06-02", "uri": "s3a://bucket/v1/data"},
            {"date": "2025-06-03", "uri": "s3a://bucket/v2/data"},
        ]
        events = []

        def setup(job, mocks):
            job.spark.read.parquet.side_effect = lambda uri: (
                events.append(("read", uri)),
                MagicMock(),
            )[1]
            mocks["append"].side_effect = lambda *a, **k: events.append(
                ("append", k["osm_type"])
            )
            mocks["set_watermark"].side_effect = lambda _s, _t, ds: events.append(
                ("watermark", ds)
            )
            mocks["tag"].side_effect = lambda _s, _t, ds: events.append(("tag", ds))

        self._run(bundles=bundles, last_osc_date="2025-06-01", setup=setup)

        assert events == [
            ("read", "s3a://bucket/v1/data"),
            ("append", "node"),
            ("append", "way"),
            ("append", "relation"),
            ("tag", "2025-06-02"),
            ("watermark", "2025-06-02"),
            ("read", "s3a://bucket/v2/data"),
            ("append", "node"),
            ("append", "way"),
            ("append", "relation"),
            ("tag", "2025-06-03"),
            ("watermark", "2025-06-03"),
        ]

    def test_tag_failure_holds_watermark_so_retry_redoes_the_day(self):
        """If tagging an intermediate catch-up day fails, its watermark must
        not advance: the retry then re-merges and re-tags that day instead of
        skipping it and leaving a hole the check pre-flights would trip on."""
        bundles = [
            {"date": "2025-06-02", "uri": "s3a://bucket/v1/data"},
            {"date": "2025-06-03", "uri": "s3a://bucket/v2/data"},
        ]
        first_run = {}

        def fail_first_tag(job, mocks):
            mocks["tag"].side_effect = RuntimeError("tag commit failed")
            first_run["job"], first_run["mocks"] = job, mocks

        with pytest.raises(RuntimeError, match="tag commit failed"):
            self._run(bundles=bundles, last_osc_date="2025-06-01", setup=fail_first_tag)

        job, mocks = first_run["job"], first_run["mocks"]
        mocks["tag"].assert_called_once_with(
            job.spark, "cat.osm.planet_history", "2025-06-02"
        )
        mocks["set_watermark"].assert_not_called()
        # The second day is never started.
        read_paths = [c[0][0] for c in job.spark.read.parquet.call_args_list]
        assert read_paths == ["s3a://bucket/v1/data"]

        # Retry: the watermark still says 2025-06-01, so the failed day is
        # merged again and both days end up tagged and stamped, in order.
        job, mocks = self._run(bundles=bundles, last_osc_date="2025-06-01")

        read_paths = [c[0][0] for c in job.spark.read.parquet.call_args_list]
        assert read_paths == ["s3a://bucket/v1/data", "s3a://bucket/v2/data"]
        assert mocks["tag"].call_args_list == [
            call(job.spark, "cat.osm.planet_history", "2025-06-02"),
            call(job.spark, "cat.osm.planet_history", "2025-06-03"),
        ]
        assert mocks["set_watermark"].call_args_list == [
            call(job.spark, "cat.osm.planet_history", "2025-06-02"),
            call(job.spark, "cat.osm.planet_history", "2025-06-03"),
        ]

    def test_dirty_sets_use_newest_visible_version(self):
        """Modify-then-delete within one day's batch must still rebuild
        the entity's frozen last-visible geometry: dedup runs over visible
        ops only, not over all ops with a filter afterwards."""
        job, mocks = self._run()

        mocks["osc_dedup"].assert_called_once_with(
            job.spark, osc_view="osc_visible_ops", result_view="osc_latest_items"
        )
        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        # Visible-op filter happens on the raw batch, before deduping.
        assert any(
            "FROM osc_raw" in sql and "op IN ('create', 'modify')" in sql
            for sql in sql_calls
        )
        # Per-type diff views select from the deduped view without re-filtering
        # on op (the delete has already been excluded pre-dedup).
        diff_sqls = [sql for sql in sql_calls if "FROM osc_latest_items" in sql]
        assert len(diff_sqls) == 3
        assert all("op IN" not in sql for sql in diff_sqls)

    def test_merges_each_type_with_demote_then_append(self):
        job, mocks = self._run()

        for mock_name in ("demote", "append"):
            types = [c.kwargs["osm_type"] for c in mocks[mock_name].call_args_list]
            assert types == ["node", "way", "relation"]
            for c in mocks[mock_name].call_args_list:
                assert c.kwargs["history_table"] == "cat.osm.planet_history"

        rows_views = [
            (c.kwargs["osm_type"], c.kwargs["result_view"])
            for c in mocks["rows_view"].call_args_list
        ]
        assert rows_views == [
            ("node", "node_osc_rows"),
            ("way", "way_osc_rows"),
            ("relation", "relation_osc_rows"),
        ]

    def test_geometry_merged_for_ways_and_relations_only(self):
        job, mocks = self._run()

        geometry_calls = [
            (c.kwargs["osm_type"], c.kwargs["geometry_view"])
            for c in mocks["geometry"].call_args_list
        ]
        assert geometry_calls == [
            ("way", "dirty_ways_geometry"),
            ("relation", "relation_geometries"),
        ]

    def test_base_views_read_from_history_table(self):
        job, mocks = self._run()

        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        # Node coordinates come back from the just-merged table.
        assert any(
            "FROM cat.osm.planet_history" in sql
            and "type = 'node' AND is_last_visible" in sql
            for sql in sql_calls
        )
        # Base ways/relations are the alive world.
        for osm_type in ("way", "relation"):
            assert any(
                "FROM cat.osm.planet_history" in sql
                and f"type = '{osm_type}' AND is_latest AND visible" in sql
                for sql in sql_calls
            )
        # Member-way geometry for relations requires stored geometry.
        assert any(
            "ST_GeomFromWKB(geometry)" in sql and "geometry IS NOT NULL" in sql
            for sql in sql_calls
        )

    def test_dirty_way_and_relation_wiring(self):
        job, mocks = self._run()

        mocks["dirty_ways"].assert_called_once_with(
            job.spark,
            base_ways="base_ways",
            new_or_property_updated_ways="diff_way_create_or_modify",
            dirty_nodes="diff_node_create_or_modify",
            result_view="dirty_ways",
        )
        # The view merged into the table is the made-valid one.
        mocks["ways_geometry"].assert_called_once_with(
            job.spark,
            ways_data="dirty_ways",
            nodes_geometry="nodes_geometry",
            result_view="dirty_ways_geometry",
        )
        mocks["dirty_relations"].assert_called_once_with(
            job.spark,
            base_relations="base_relations",
            new_or_property_updated_relations="diff_relation_create_or_modify",
            dirty_ways="dirty_ways",
            result_view="dirty_relations",
        )
        assert mocks["relations_geometry"].call_count == 2
        mocks["relations_geometry"].assert_has_calls(
            [
                call(
                    job.spark,
                    relations_data="live_dirty_relations",
                    member_ways_geometry="alive_ways_geometry",
                    result_view="updated_relations_with_geometry",
                ),
                call(
                    job.spark,
                    relations_data="deleted_relations",
                    member_ways_geometry="last_visible_ways_geometry",
                    result_view="deleted_relations_with_geometry",
                ),
            ]
        )


class TestOSMHistoryExport:
    """Tests for OSMHistoryExport.execute_job."""

    def _run(self):
        from overture_osm.history.export import OSMHistoryExport

        job = OSMHistoryExport()
        job.spark = MagicMock()
        job.check_output_writable = MagicMock()
        job.result = MagicMock()
        job.result.params = {
            "history_table": "cat.osm.planet_history",
            "ds": "2025-06-15",
            "output_path": "s3a://bucket/export/data",
        }

        with patch("overture_osm.history.geometry.save_geo_parquet_osm") as mock_save:
            job.execute_job()
        return job, mock_save

    def test_reads_alive_world_at_tag(self):
        job, _ = self._run()

        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        assert all(
            "VERSION AS OF 'ds-2025-06-15'" in sql and "is_latest AND visible" in sql
            for sql in sql_calls
        )
        # Node geometry is rebuilt from lat/lon (the table stores none);
        # way/relation geometry comes from the stored WKB.
        node_sql = next(sql for sql in sql_calls if "type = 'node'" in sql)
        assert "ST_Point(lon, lat)" in node_sql
        for osm_type in ("way", "relation"):
            sql = next(s for s in sql_calls if f"type = '{osm_type}'" in s)
            assert "ST_GeomFromWKB(geometry)" in sql

    def test_widens_version_to_bigint_for_parquet_consumers(self):
        # The history table stores version as INT; geometry_daily had BIGINT
        # and the Scala divisions jobs read the parquet with a long schema.
        job, _ = self._run()

        sql_calls = [c[0][0] for c in job.spark.sql.call_args_list]
        assert len(sql_calls) == 3
        assert all("CAST(version AS BIGINT) AS version" in sql for sql in sql_calls)

    def test_saves_geo_parquet_per_type(self):
        job, mock_save = self._run()

        saves = [
            (c.kwargs["data_view"], c.kwargs["osm_type"], c.kwargs["table_path"])
            for c in mock_save.call_args_list
        ]
        assert saves == [
            ("nodes_geometry", "node", "s3a://bucket/export/data"),
            ("ways_geometry", "way", "s3a://bucket/export/data"),
            ("relations_geometry", "relation", "s3a://bucket/export/data"),
        ]


# --- test_area: the export end to end against one small Iceberg history table.
#
# The area is the bbox 0,0,10,10. The table is tagged at 2024-01-10; the rows
# written after the tag must not reach an export of that day.
# - relation 41 lies outside the area; relation 43 (a route) has no geometry
# - ways 60 and 61, a self-intersecting and a zero-area way, are stored
#   repaired: a MultiPolygon and an empty geometry
# - relation 49 and way 67 are stored with invalid geometry: a hole that
#   crosses its shell, and a self-intersecting ring. Way 67 lies outside the
#   polygon area the tests use, with an envelope that reaches into it

POLYGON_AREA = "POLYGON((0 0, 9 0, 0 9, 0 0))"
AREA_BASE_TS = datetime.datetime(2024, 1, 9, 12)
AREA_LATER_TS = datetime.datetime(2024, 1, 11, 6)
AREA_BASELINE_DS = "2024-01-10"

AREA_ROW_SCHEMA = (
    "id BIGINT, type STRING, version INT, visible BOOLEAN, `timestamp` TIMESTAMP, "
    "lon DOUBLE, lat DOUBLE, refs ARRAY<BIGINT>, "
    "members ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>, "
    "tags MAP<STRING, STRING>, wkt STRING"
)


def _node(id, lon=None, lat=None, version=1, ts=AREA_BASE_TS, visible=True):
    if visible:
        assert lon is not None and lat is not None
        lon, lat = float(lon), float(lat)
    else:
        lon, lat = None, None
    return (id, "node", version, visible, ts, lon, lat, None, None, {}, None)


def _way(
    id, refs=None, wkt=None, version=1, ts=AREA_BASE_TS, visible=True, building=False
):
    tags = {"building": "yes"} if building else {"highway": "road"}
    return (id, "way", version, visible, ts, None, None, refs, None, tags, wkt)


BOWTIE = [70, 71, 72, 73, 70]
ZERO_AREA = [74, 75, 76, 74]
# ST_Intersects raises a TopologyException on this one against POLYGON_AREA.
HOLE_CROSSES_SHELL = (
    "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (5 5, 15 5, 15 8, 5 8, 5 5))"
)


def _relation(id, way_ids, wkt=None, kind="multipolygon", version=1, ts=AREA_BASE_TS):
    members = [("way", way_id, "outer") for way_id in way_ids]
    tags = {"type": kind}
    return (id, "relation", version, True, ts, None, None, None, members, tags, wkt)


AREA_BASELINE_ROWS = [
    _node(1, 1, 1),
    _node(2, 2, 1),
    _node(3, 9, 5),
    _node(4, 12, 5),
    _node(5, 20, 20),
    _node(6, 21, 20),
    _node(7, 5, 5),
    _node(8, 30, 30),
    _node(10, 8, 8),
    _node(11, 14, 8),
    _node(12, 14, 14),
    _node(13, 8, 14),
    _node(15, 7, 7),
    _node(16, 4, 4),
    _node(17, 4, 12),
    _node(18, 12, 12),
    _node(19, 8, 13),
    _node(70, 1, 5),
    _node(71, 3, 7),
    _node(72, 3, 5),
    _node(73, 1, 7),
    _node(74, 4, 2),
    _node(75, 5, 2),
    _node(76, 6, 2),
    _node(80, 7, 3),
    _node(81, 8, 3),
    _node(82, 8, 4),
    _node(83, 16, 3),
    _node(84, 17, 3),
    _node(85, 17, 4),
    _node(86, 16, 6),
    _node(87, 17, 6),
    _node(88, 17, 7),
    _node(90, 3, 9.5),
    _node(91, 9.5, 3.5),
    _node(92, 9.5, 9.5),
    _node(93, 6, 6),
    _way(20, [3, 4], "LINESTRING (9 5, 12 5)"),
    _way(21, [1, 2, 5], "LINESTRING (1 1, 2 1, 20 20)"),
    _way(22, [5, 6], "LINESTRING (20 20, 21 20)"),
    _way(23, [1, 2], "LINESTRING (1 1, 2 1)"),
    _way(24, [2, 3], "LINESTRING (2.5 2.5, 3.5 3.5)"),
    _way(30, [10, 11], "LINESTRING (8 8, 14 8)"),
    _way(31, [11, 12], "LINESTRING (14 8, 14 14)"),
    _way(32, [12, 13, 10], "LINESTRING (14 14, 8 14, 8 8)"),
    _way(50, [16, 17], "LINESTRING (4 4, 4 12)"),
    _way(51, [17, 18], "LINESTRING (4 12, 12 12)"),
    _way(52, [18, 16], "LINESTRING (12 12, 4 4)"),
    _way(53, [17, 19, 18], "LINESTRING (4 12, 8 13, 12 12)"),
    _way(
        60,
        BOWTIE,
        "MULTIPOLYGON (((1 5, 2 6, 1 7, 1 5)), ((3 7, 2 6, 3 5, 3 7)))",
        building=True,
    ),
    _way(61, ZERO_AREA, "POLYGON EMPTY", building=True),
    _way(64, [80, 81, 82, 80], "LINESTRING (7 3, 8 3, 8 4, 7 3)"),
    _way(65, [83, 84, 85, 83], "LINESTRING (16 3, 17 3, 17 4, 16 3)"),
    _way(66, [86, 87, 88, 86], "LINESTRING (16 6, 17 6, 17 7, 16 6)"),
    _way(
        67,
        [90, 91, 92, 93, 90],
        "POLYGON ((3 9.5, 9.5 3.5, 9.5 9.5, 6 6, 3 9.5))",
        building=True,
    ),
    _relation(40, [30, 31, 32], "POLYGON ((8 8, 14 8, 14 14, 8 14, 8 8))"),
    _relation(41, [22], "POLYGON ((50 50, 51 50, 51 51, 50 50))"),
    _relation(42, [24], "POLYGON ((1 1, 2 1, 2 2, 1 1))"),
    _relation(43, [24], kind="route"),
    _relation(44, [50, 51, 52], "POLYGON ((4 4, 4 12, 12 12, 4 4))"),
    _relation(49, [24], HOLE_CROSSES_SHELL),
]

# Written after the tag: a moved node, a created node, a deleted way, a
# created way and a modified relation.
AREA_LATER_ROWS = [
    _node(1, 1, 2, version=2, ts=AREA_LATER_TS),
    _node(9, 6, 6, ts=AREA_LATER_TS),
    _way(23, version=2, ts=AREA_LATER_TS, visible=False),
    _way(25, [2, 8], ts=AREA_LATER_TS),
    _relation(44, [50, 53, 52], version=2, ts=AREA_LATER_TS),
]


@pytest.fixture(scope="module")
def area_history_table(spark, iceberg_catalog):
    """History table tagged at the baseline day, with later rows on top."""
    from overture_osm.history.core import (
        HISTORY_TABLE_COLUMNS,
        tag_history_snapshot,
    )
    from overture_spark.iceberg.tables import create_iceberg_table

    table = f"{iceberg_catalog}.osm.test_area_history"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {iceberg_catalog}.osm")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    create_iceberg_table(spark, table, "osm_history")

    def write(rows):
        spark.createDataFrame(rows, AREA_ROW_SCHEMA).selectExpr(
            "*",
            "1L AS changeset",
            "1L AS uid",
            "'u' AS `user`",
            "true AS is_latest",
            "visible AS is_last_visible",
            "`timestamp` AS latest_ts",
            "ST_AsBinary(ST_GeomFromText(wkt)) AS geometry",
        ).select(*HISTORY_TABLE_COLUMNS).writeTo(table).append()

    write(AREA_BASELINE_ROWS)
    tag_history_snapshot(spark, table, AREA_BASELINE_DS)
    write(AREA_LATER_ROWS)
    yield table
    spark.sql(f"DROP TABLE IF EXISTS {table}")


def _run_to_output(spark, job, output_path, params):
    """Run a job and return its output as {type: {id: (version, wkt)}}."""
    job.spark = spark
    result = job.run(params={**params, "output_path": output_path})
    assert result.isSuccess, "\n".join(result.exception_traceback)
    return {
        osm_type: {
            row.id: (row.version, row.wkt)
            for row in spark.read.parquet(f"{output_path}/type={osm_type}/")
            .selectExpr("id", "version", "ST_AsText(ST_GeomFromWKB(geometry)) AS wkt")
            .collect()
        }
        for osm_type in ("node", "way", "relation")
    }


class TestOSMHistoryExportTestArea:
    """OSMHistoryExport output with and without a test_area."""

    @pytest.mark.parametrize(
        "test_area, nodes, ways, relations",
        [
            (
                None,
                {*range(1, 9), 10, 11, 12, 13, *range(15, 20), *range(70, 77)}
                | {*range(80, 89), *range(90, 94)},
                {20, 21, 22, 23, 24, 30, 31, 32, 50, 51, 52, 53, 60, 61}
                | {64, 65, 66, 67},
                {40, 41, 42, 43, 44, 49},
            ),
            # A bbox as a DAG with native template rendering delivers it.
            # Way 61's geometry is empty, so it is nowhere in the area.
            (
                [0, 0, 10, 10],
                {1, 2, 3, 7, 10, 15, 16, *range(70, 77), 80, 81, 82, *range(90, 94)},
                {20, 21, 23, 24, 30, 32, 50, 52, 60, 64, 67},
                {40, 42, 44, 49},
            ),
            # Nodes 3, 7, 10, 15 and 71 are inside this triangle's envelope
            # only. Relation 49 and way 67 have invalid geometry: kept because
            # their envelopes intersect the triangle, though way 67 does not.
            (
                POLYGON_AREA,
                {1, 2, 16, 70, 72, 73, 74, 75, 76},
                {21, 23, 24, 50, 52, 60, 67},
                {42, 44, 49},
            ),
        ],
        ids=["no_area", "bbox", "polygon"],
    )
    def test_exports_features_intersecting_the_area(
        self, spark, area_history_table, tmp_path, test_area, nodes, ways, relations
    ):
        from overture_osm.history.export import OSMHistoryExport

        params = {"history_table": area_history_table, "ds": AREA_BASELINE_DS}
        if test_area:
            params["test_area"] = test_area
        output = _run_to_output(spark, OSMHistoryExport(), str(tmp_path), params)

        assert set(output["node"]) == nodes
        assert set(output["way"]) == ways
        assert set(output["relation"]) == relations
        # Kept features keep their whole geometry, also outside the area.
        assert output["way"][21] == (1, "LINESTRING (1 1, 2 1, 20 20)")

    def test_malformed_area_fails_before_reading(self):
        from overture_osm.history.export import OSMHistoryExport

        job = OSMHistoryExport()
        job.spark = MagicMock()
        job.result = MagicMock()
        job.result.params = {
            "history_table": "cat.osm.planet_history",
            "ds": AREA_BASELINE_DS,
            "output_path": "s3a://bucket/export/data",
            "test_area": "not-a-bbox",
        }
        with pytest.raises(ValueError):
            job.execute_job()
        spark = cast(MagicMock, job.spark)
        spark.sql.assert_not_called()
