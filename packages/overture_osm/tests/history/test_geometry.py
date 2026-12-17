"""Tests for overture_osm.history.geometry utility functions.

Uses the session-scoped Sedona Spark fixture from conftest.py to run
actual Spark SQL against small in-memory datasets.
"""

import datetime
import os
import shutil
import tempfile
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest
from overture_osm.history.geometry import (
    OSCData,
    _get_all_cycles,
    _merge_lines,
    all_dirty_relations,
    all_dirty_ways,
    build_node_geometry,
    build_relations_geometry,
    build_valid_ways_geometry,
    build_ways_geometry_from_linestring,
    download_daily_osc_data,
    get_osc_day_sequence_number,
    make_valid_ways_geometry,
    merge_ways_into_multipolygon,
    osc_dedup,
    relations_need_geometry,
    save_geo_parquet_osm,
)
from pyspark.sql import functions as F


@pytest.fixture
def tmp_dir():
    d = tempfile.mkdtemp()
    yield d
    shutil.rmtree(d, ignore_errors=True)


class TestGetOscDaySequenceNumber:
    """Tests for the date-to-sequence-number calculation."""

    def test_reference_date(self):
        assert get_osc_day_sequence_number("2024-03-23") == 4210

    def test_one_day_after_reference(self):
        assert get_osc_day_sequence_number("2024-03-24") == 4211

    def test_one_day_before_reference(self):
        assert get_osc_day_sequence_number("2024-03-22") == 4209

    def test_large_offset(self):
        # 2026-03-27 is 734 days after 2024-03-23
        assert get_osc_day_sequence_number("2026-03-27") == 4210 + 734


class TestOscDedup:
    """Tests for OSC deduplication (keep latest version per id+type)."""

    def test_keeps_latest_version(self, spark):
        data = [
            (
                1,
                "node",
                "create",
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                1.0,
                2.0,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
            (
                1,
                "node",
                "modify",
                2,
                "2024-01-02T00:00:00Z",
                10,
                "u",
                101,
                None,
                1.1,
                2.1,
                None,
                None,
                "2024-01-02T00:00:00Z",
            ),
        ]
        schema = "id bigint, type string, op string, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_osc")

        osc_dedup(spark, osc_view="test_osc", result_view="test_dedup")

        result = spark.sql("SELECT * FROM test_dedup").collect()
        assert len(result) == 1
        assert result[0]["version"] == 2
        assert result[0]["op"] == "modify"

    def test_separate_ids_preserved(self, spark):
        data = [
            (
                1,
                "node",
                "create",
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                1.0,
                2.0,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
            (
                2,
                "node",
                "create",
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                3.0,
                4.0,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
        ]
        schema = "id bigint, type string, op string, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_osc2")

        osc_dedup(spark, osc_view="test_osc2", result_view="test_dedup2")

        result = spark.sql("SELECT * FROM test_dedup2").collect()
        assert len(result) == 2

    def test_different_types_kept_separate(self, spark):
        data = [
            (
                1,
                "node",
                "create",
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                1.0,
                2.0,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
            (
                1,
                "way",
                "create",
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                None,
                None,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
        ]
        schema = "id bigint, type string, op string, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_osc3")

        osc_dedup(spark, osc_view="test_osc3", result_view="test_dedup3")

        result = spark.sql("SELECT * FROM test_dedup3").collect()
        assert len(result) == 2


class TestBuildNodeGeometry:
    """Tests for node geometry creation (ST_Point from lat/lon)."""

    def test_creates_point_geometry(self, spark):
        data = [
            (
                1,
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                51.5,
                -0.1,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
        ]
        schema = "id bigint, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_nodes")

        build_node_geometry(
            spark, nodes_data="test_nodes", result_view="test_nodes_geom"
        )

        result = spark.sql(
            "SELECT id, ST_AsText(geom) as wkt FROM test_nodes_geom"
        ).collect()
        assert len(result) == 1
        assert "POINT" in result[0]["wkt"]

    def test_multiple_nodes(self, spark):
        data = [
            (
                1,
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                51.5,
                -0.1,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
            (
                2,
                1,
                "2024-01-01T00:00:00Z",
                10,
                "u",
                100,
                None,
                48.8,
                2.3,
                None,
                None,
                "2024-01-01T00:00:00Z",
            ),
        ]
        schema = "id bigint, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_nodes_multi")

        build_node_geometry(
            spark, nodes_data="test_nodes_multi", result_view="test_nodes_geom_multi"
        )

        result = spark.sql("SELECT * FROM test_nodes_geom_multi").collect()
        assert len(result) == 2


class TestRelationsNeedGeometry:
    """Tests for filtering relations by type tag."""

    def test_filters_boundary_and_multipolygon(self, spark):
        data = [
            (1, {"type": "boundary"}, None, "2024-01-01"),
            (2, {"type": "multipolygon"}, None, "2024-01-01"),
            (3, {"type": "route"}, None, "2024-01-01"),
            (4, {}, None, "2024-01-01"),
        ]
        schema = "id bigint, tags map<string,string>, members array<struct<type:string,ref:string,role:string>>, latest_ts string"
        spark.createDataFrame(data, schema).createOrReplaceTempView("test_rels")

        relations_need_geometry(
            spark, relations_data="test_rels", result_view="test_rels_filtered"
        )

        result = spark.sql("SELECT id FROM test_rels_filtered ORDER BY id").collect()
        assert [r["id"] for r in result] == [1, 2]


class TestBuildWaysGeometryFromLinestring:
    """Tests for polygon conversion from closed linestrings with qualifying tags."""

    def _create_way_with_linestring(self, spark, view_name, way_id, tags, closed=True):
        """Helper to create a way view with a linestring geometry."""
        if closed:
            wkt = "LINESTRING(0 0, 1 0, 1 1, 0 1, 0 0)"
        else:
            wkt = "LINESTRING(0 0, 1 0, 1 1)"
        data = [
            (
                way_id,
                1,
                "2024-01-01",
                10,
                "u",
                100,
                tags,
                None,
                None,
                None,
                None,
                "2024-01-01",
                wkt,
            ),
        ]
        schema = "id bigint, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string, wkt string"
        spark.createDataFrame(data, schema).withColumn(
            "geom", F.expr("ST_GeomFromWKT(wkt)")
        ).drop("wkt").createOrReplaceTempView(view_name)

    def test_closed_way_with_building_tag_becomes_polygon(self, spark):
        self._create_way_with_linestring(
            spark, "ways_poly_test", 1, {"building": "yes"}, closed=True
        )
        build_ways_geometry_from_linestring(
            spark, ways_linestrings="ways_poly_test", result_view="ways_poly_result"
        )
        result = spark.sql(
            "SELECT ST_GeometryType(geom) as gtype FROM ways_poly_result"
        ).collect()
        assert result[0]["gtype"] == "ST_Polygon"

    def test_open_way_stays_linestring(self, spark):
        self._create_way_with_linestring(
            spark, "ways_line_test", 1, {"building": "yes"}, closed=False
        )
        build_ways_geometry_from_linestring(
            spark, ways_linestrings="ways_line_test", result_view="ways_line_result"
        )
        result = spark.sql(
            "SELECT ST_GeometryType(geom) as gtype FROM ways_line_result"
        ).collect()
        assert result[0]["gtype"] == "ST_LineString"

    def test_closed_way_without_qualifying_tag_stays_linestring(self, spark):
        self._create_way_with_linestring(
            spark, "ways_notag_test", 1, {"highway": "residential"}, closed=True
        )
        build_ways_geometry_from_linestring(
            spark, ways_linestrings="ways_notag_test", result_view="ways_notag_result"
        )
        result = spark.sql(
            "SELECT ST_GeometryType(geom) as gtype FROM ways_notag_result"
        ).collect()
        assert result[0]["gtype"] == "ST_LineString"

    def test_area_no_prevents_polygon(self, spark):
        self._create_way_with_linestring(
            spark, "ways_areano_test", 1, {"building": "yes", "area": "no"}, closed=True
        )
        build_ways_geometry_from_linestring(
            spark,
            ways_linestrings="ways_areano_test",
            result_view="ways_areano_result",
        )
        result = spark.sql(
            "SELECT ST_GeometryType(geom) as gtype FROM ways_areano_result"
        ).collect()
        assert result[0]["gtype"] == "ST_LineString"


class TestMakeValidWaysGeometry:
    """make_valid_ways_geometry repairs invalid way geom."""

    SCHEMA = (
        "id bigint, version bigint, timestamp string, uid bigint, user string, "
        "changeset bigint, tags map<string,string>, lat double, lon double, "
        "refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, "
        "latest_ts string, wkt string"
    )

    def _ways_view(self, spark, view_name, rows):
        """rows: (id, tags, wkt or None) tuples."""
        data = [
            (
                way_id,
                1,
                "2024-01-01",
                10,
                "u",
                100,
                tags,
                None,
                None,
                None,
                None,
                "2024-01-01",
                wkt,
            )
            for way_id, tags, wkt in rows
        ]
        spark.createDataFrame(data, self.SCHEMA).withColumn(
            "geom", F.expr("ST_GeomFromWKT(wkt)")
        ).drop("wkt").createOrReplaceTempView(view_name)

    def _by_id(self, spark, view_name):
        return {
            r["id"]: r
            for r in spark.sql(f"""
                SELECT id, ST_GeometryType(geom) AS gtype, ST_IsValid(geom) AS valid,
                    ST_AsText(geom) AS wkt
                FROM {view_name}
                """).collect()
        }

    def test_self_intersecting_building_becomes_valid_multipolygon(self, spark):
        # A bowtie closed way: the polygon build makes an invalid polygon.
        self._ways_view(
            spark,
            "mv_bowtie_lines",
            [(1, {"building": "yes"}, "LINESTRING(0 0, 1 1, 1 0, 0 1, 0 0)")],
        )
        build_ways_geometry_from_linestring(
            spark, ways_linestrings="mv_bowtie_lines", result_view="mv_bowtie_raw"
        )
        raw = self._by_id(spark, "mv_bowtie_raw")[1]
        assert raw["gtype"] == "ST_Polygon"
        assert raw["valid"] is False

        make_valid_ways_geometry(
            spark, ways_geometry="mv_bowtie_raw", result_view="mv_bowtie_fixed"
        )

        fixed = self._by_id(spark, "mv_bowtie_fixed")[1]
        assert fixed["gtype"] == "ST_MultiPolygon"
        assert fixed["valid"] is True

    def test_valid_and_null_geometry_unchanged(self, spark):
        rows = [
            (1, {"building": "yes"}, "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"),
            (2, {"highway": "residential"}, "LINESTRING(0 0, 1 1, 1 0, 0 1)"),
            (3, {"building": "yes"}, None),
        ]
        self._ways_view(spark, "mv_keep_raw", rows)

        make_valid_ways_geometry(
            spark, ways_geometry="mv_keep_raw", result_view="mv_keep_fixed"
        )

        before = self._by_id(spark, "mv_keep_raw")
        after = self._by_id(spark, "mv_keep_fixed")
        assert after[1]["wkt"] == before[1]["wkt"]
        assert after[2]["wkt"] == before[2]["wkt"]
        assert after[2]["gtype"] == "ST_LineString"
        assert after[3]["wkt"] is None

    def test_other_columns_and_order_preserved(self, spark):
        self._ways_view(
            spark,
            "mv_cols_raw",
            [(7, {"building": "yes"}, "POLYGON((0 0, 1 1, 1 0, 0 1, 0 0))")],
        )

        make_valid_ways_geometry(
            spark, ways_geometry="mv_cols_raw", result_view="mv_cols_fixed"
        )

        assert (
            spark.table("mv_cols_fixed").columns == spark.table("mv_cols_raw").columns
        )
        before = spark.table("mv_cols_raw").drop("geom").collect()
        after = spark.table("mv_cols_fixed").drop("geom").collect()
        assert after == before


class TestSaveGeoParquetOsm:
    """Tests for saving geometry data as GeoParquet."""

    def test_writes_parquet_with_type_partition(self, spark, tmp_dir):
        data = [
            (
                1,
                1,
                "2024-01-01",
                10,
                "u",
                100,
                None,
                51.5,
                -0.1,
                None,
                None,
                "2024-01-01",
                "POINT(-0.1 51.5)",
            ),
        ]
        schema = "id bigint, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, latest_ts string, wkt string"
        spark.createDataFrame(data, schema).withColumn(
            "geom", F.expr("ST_GeomFromWKT(wkt)")
        ).drop("wkt").createOrReplaceTempView("save_test")

        output_path = os.path.join(tmp_dir, "output")
        save_geo_parquet_osm(
            spark,
            data_view="save_test",
            table_path=output_path,
            osm_type="node",
            partition_number=1,
        )

        written = spark.read.parquet(f"{output_path}/type=node/")
        assert written.count() == 1
        assert "geometry" in written.columns
        assert "bbox" in written.columns
        assert "geom" not in written.columns


class TestMergeWaysIntoMultipolygon:
    """Ring-construction stage for relation polygons."""

    def test_excludes_subarea_members(self, spark):
        """Subarea-role ways must not participate in ring construction.

        Regression guard for issue #4474 / PR #4477. Two outer ways form
        a closed unit square; a subarea way is a dangling segment far
        away that cannot connect to anything. If the subarea filter is
        intact, the outers close cleanly and one polygon comes back. If
        subarea leaks into ring construction, the open-line loop in
        _merge_lines hits its `return []` branch and the polygon list
        comes back empty.
        """
        relations_data = [
            (
                1,
                [
                    {"type": "way", "ref": "100", "role": "outer"},
                    {"type": "way", "ref": "101", "role": "outer"},
                    {"type": "way", "ref": "200", "role": "subarea"},
                ],
            ),
        ]
        rel_schema = (
            "id bigint, members array<struct<type:string,ref:string,role:string>>"
        )
        spark.createDataFrame(relations_data, rel_schema).createOrReplaceTempView(
            "subarea_test_rels"
        )

        ways_data = [
            (100, "LINESTRING(0 0, 1 0, 1 1)", "2024-01-01"),
            (101, "LINESTRING(1 1, 0 1, 0 0)", "2024-01-01"),
            (200, "LINESTRING(50 50, 51 50, 51 51)", "2024-01-01"),
        ]
        ways_schema = "id bigint, wkt string, latest_ts string"
        spark.createDataFrame(ways_data, ways_schema).withColumn(
            "geom", F.expr("ST_GeomFromWKT(wkt)")
        ).drop("wkt").createOrReplaceTempView("subarea_test_ways")

        merge_ways_into_multipolygon(
            spark,
            relations_data="subarea_test_rels",
            ways_geometry="subarea_test_ways",
            result_view="subarea_test_result",
        )

        rows = spark.sql("SELECT id, polygons FROM subarea_test_result").collect()
        assert len(rows) == 1

        polygons = rows[0]["polygons"]
        assert len(polygons) == 1, (
            "Expected one polygon after excluding subarea; got empty list, "
            "which means the subarea way was pulled into ring construction "
            "and broke ring closure."
        )

        checks = spark.sql(f"""
            SELECT
              ST_Intersects(ST_GeomFromWKT('{polygons[0]}'), ST_Point(0.5, 0.5))
                AS covers_outer,
              ST_Intersects(ST_GeomFromWKT('{polygons[0]}'), ST_Point(50.5, 50.5))
                AS covers_subarea
        """).collect()[0]
        assert checks["covers_outer"], "polygon should cover the outer square"
        assert not checks["covers_subarea"], "polygon should not cover subarea"

    def test_keeps_members_with_null_role(self, spark):
        """A NULL role must not be treated as 'subarea'.

        The filter targets role='subarea' specifically. Without NULL-safe
        comparison, `NULL != 'subarea'` evaluates to NULL in Spark SQL and
        the row is silently dropped — which would erase ring segments for
        any member whose role tag is absent (common in some OSM extracts).
        """
        relations_data = [
            (
                1,
                [
                    {"type": "way", "ref": "100", "role": "outer"},
                    {"type": "way", "ref": "101", "role": None},
                ],
            ),
        ]
        rel_schema = (
            "id bigint, members array<struct<type:string,ref:string,role:string>>"
        )
        spark.createDataFrame(relations_data, rel_schema).createOrReplaceTempView(
            "null_role_test_rels"
        )

        ways_data = [
            (100, "LINESTRING(0 0, 1 0, 1 1)", "2024-01-01"),
            (101, "LINESTRING(1 1, 0 1, 0 0)", "2024-01-01"),
        ]
        ways_schema = "id bigint, wkt string, latest_ts string"
        spark.createDataFrame(ways_data, ways_schema).withColumn(
            "geom", F.expr("ST_GeomFromWKT(wkt)")
        ).drop("wkt").createOrReplaceTempView("null_role_test_ways")

        merge_ways_into_multipolygon(
            spark,
            relations_data="null_role_test_rels",
            ways_geometry="null_role_test_ways",
            result_view="null_role_test_result",
        )

        rows = spark.sql("SELECT polygons FROM null_role_test_result").collect()
        assert len(rows) == 1
        assert len(rows[0]["polygons"]) == 1, (
            "Expected one polygon; got empty list, which means the NULL-role "
            "member was incorrectly filtered out and broke ring closure."
        )


class TestBuildRelationsGeometry:
    def test_skips_null_and_empty_member_ways(self, spark):
        ts = datetime.datetime(2024, 1, 1)
        members = [
            {"type": "way", "ref": str(ref), "role": "outer"}
            for ref in (100, 101, 102, 103)
        ]
        spark.createDataFrame(
            [
                (
                    1,
                    1,
                    ts,
                    10,
                    "u",
                    100,
                    {"type": "multipolygon"},
                    None,
                    None,
                    None,
                    members,
                    ts,
                )
            ],
            "id bigint, version bigint, timestamp timestamp, uid bigint, user string, "
            "changeset bigint, tags map<string,string>, lat double, lon double, "
            "refs array<bigint>, members array<struct<type:string,ref:string,role:string>>, "
            "latest_ts timestamp",
        ).createOrReplaceTempView("brg_rels")
        spark.createDataFrame(
            [
                (100, "LINESTRING(0 0, 1 0, 1 1)", ts),
                (101, "LINESTRING(1 1, 0 1, 0 0)", ts),
                (102, "POLYGON EMPTY", ts),
                (103, None, ts),
            ],
            "id bigint, wkt string, latest_ts timestamp",
        ).withColumn("geom", F.expr("ST_GeomFromWKT(wkt)")).drop(
            "wkt"
        ).createOrReplaceTempView("brg_ways")

        build_relations_geometry(
            spark,
            relations_data="brg_rels",
            member_ways_geometry="brg_ways",
            result_view="brg_result",
        )

        rows = spark.sql("""
            SELECT ST_Equals(geom, ST_GeomFromWKT('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')) AS eq
            FROM brg_result
            """).collect()
        assert len(rows) == 1
        assert rows[0]["eq"]


class TestAllDirtyRelations:
    """Subarea filtering in dirty-relation detection.

    Scope: a non-subarea way change must still mark its parent relation
    dirty, and a subarea-only change must not. Broader coverage of
    all_dirty_relations belongs in a separate PR.
    """

    RELATIONS_SCHEMA = (
        "id bigint, version bigint, timestamp string, uid bigint, "
        "user string, changeset bigint, tags map<string,string>, "
        "lat double, lon double, refs array<bigint>, "
        "members array<struct<type:string,ref:string,role:string>>, "
        "latest_ts string"
    )
    DIRTY_WAYS_SCHEMA = "id bigint, latest_ts string"

    def _base_relations(self, spark, view_name, rel_id, members):
        data = [
            (
                rel_id,
                1,
                "2024-01-01",
                10,
                "u",
                100,
                {"type": "boundary"},
                None,
                None,
                None,
                members,
                "2024-01-01",
            ),
        ]
        spark.createDataFrame(data, self.RELATIONS_SCHEMA).createOrReplaceTempView(
            view_name
        )

    def _empty_updated_relations(self, spark, view_name):
        spark.createDataFrame([], self.RELATIONS_SCHEMA).createOrReplaceTempView(
            view_name
        )

    def _dirty_ways(self, spark, view_name, way_ids):
        data = [(wid, "2024-01-02") for wid in way_ids]
        spark.createDataFrame(data, self.DIRTY_WAYS_SCHEMA).createOrReplaceTempView(
            view_name
        )

    def test_marks_dirty_when_non_subarea_way_changes(self, spark):
        """A dirty outer-role way should mark its parent relation dirty."""
        self._base_relations(
            spark,
            "dirty_rel_outer",
            rel_id=1,
            members=[{"type": "way", "ref": "100", "role": "outer"}],
        )
        self._empty_updated_relations(spark, "dirty_upd_outer")
        self._dirty_ways(spark, "dirty_ways_outer", [100])

        all_dirty_relations(
            spark,
            base_relations="dirty_rel_outer",
            new_or_property_updated_relations="dirty_upd_outer",
            dirty_ways="dirty_ways_outer",
            result_view="dirty_result_outer",
        )

        ids = [
            r["id"] for r in spark.sql("SELECT id FROM dirty_result_outer").collect()
        ]
        assert ids == [1], (
            f"Expected relation 1 in the dirty set; got {ids!r}. The subarea "
            "filter must not drop non-subarea way members."
        )

    def test_does_not_mark_dirty_when_only_subarea_ways_change(self, spark):
        """A change confined to subarea-role ways must not trigger rebuild."""
        self._base_relations(
            spark,
            "dirty_rel_sub",
            rel_id=1,
            members=[{"type": "way", "ref": "200", "role": "subarea"}],
        )
        self._empty_updated_relations(spark, "dirty_upd_sub")
        self._dirty_ways(spark, "dirty_ways_sub", [200])

        all_dirty_relations(
            spark,
            base_relations="dirty_rel_sub",
            new_or_property_updated_relations="dirty_upd_sub",
            dirty_ways="dirty_ways_sub",
            result_view="dirty_result_sub",
        )

        ids = [r["id"] for r in spark.sql("SELECT id FROM dirty_result_sub").collect()]
        assert ids == [], (
            f"Expected empty dirty set; got {ids!r}. Changes to subarea-only "
            "members must not trigger relation rebuilds."
        )


class TestGeometryCoverageHelpers:
    def test_all_dirty_ways_builds_view(self):
        spark = MagicMock()
        all_dirty_ways(
            spark,
            base_ways="base_ways",
            new_or_property_updated_ways="updated_ways",
            dirty_nodes="dirty_nodes",
            result_view="dirty_ways",
        )
        sql = spark.sql.call_args.args[0]
        assert "FROM updated_ways" in sql
        assert "FROM base_ways" in sql
        assert "JOIN dirty_nodes" in sql
        spark.sql.return_value.createOrReplaceTempView.assert_called_once_with(
            "dirty_ways"
        )

    def test_build_valid_ways_geometry_wires_helpers(self):
        with (
            patch(
                "overture_osm.history.geometry.build_linestring_for_ways"
            ) as build_lines,
            patch(
                "overture_osm.history.geometry.build_ways_geometry_from_linestring"
            ) as build_polygons,
            patch(
                "overture_osm.history.geometry.make_valid_ways_geometry"
            ) as make_valid,
        ):
            spark = MagicMock()
            build_valid_ways_geometry(
                spark,
                ways_data="ways",
                nodes_geometry="nodes",
                result_view="valid_ways",
            )

        build_lines.assert_called_once_with(
            spark,
            ways_data="ways",
            nodes_geometry="nodes",
            result_view="valid_ways_linestrings",
        )
        build_polygons.assert_called_once_with(
            spark,
            ways_linestrings="valid_ways_linestrings",
            result_view="valid_ways_raw",
        )
        make_valid.assert_called_once_with(
            spark,
            ways_geometry="valid_ways_raw",
            result_view="valid_ways",
        )

    def test_get_all_cycles_finds_closed_cycle(self):
        assert _get_all_cycles(["A", "B", "C", "A"]) == [["A", "B", "C", "A"]]

    def test_merge_lines_rejects_non_multiline_and_open_lines(self):
        assert _merge_lines("NOT A MULTILINESTRING") == []
        assert _merge_lines("MULTILINESTRING ((0 0, 1 0, 1 1, 2 2))") == []

    def test_merge_lines_builds_closed_polygons(self):
        assert _merge_lines(
            "MULTILINESTRING ((0 0, 1 0, 1 1, 0 0), (10 10, 11 10, 11 11, 10 10))"
        ) == [
            "POLYGON((0 0,1 0,1 1,0 0))",
            "POLYGON((10 10,11 10,11 11,10 10))",
        ]

    def test_osc_data_url_and_state_branches(self):
        with (
            patch.object(
                OSCData,
                "_read_state",
                return_value=(4210, "2024-03-23", 12, "2024-03-23"),
            ),
            patch.object(OSCData, "_read_osc_data"),
        ):
            osc = OSCData(frequency="day", sequence_number=4210)

        assert osc.sequence_number == 4210
        assert OSCData._build_state_url(
            "https://planet.openstreetmap.org/replication",
            "day",
            4210,
        ).endswith("/000/004/210.state.txt")
        assert OSCData._build_osc_url(
            "https://planet.openstreetmap.org/replication",
            "day",
            4210,
        ).endswith("/000/004/210.osc.gz")

    @patch("overture_osm.history.geometry.requests.get")
    def test_read_state(self, mock_get):
        mock_get.return_value.status_code = 200
        mock_get.return_value.text = (
            "sequenceNumber=4210\ntimestamp=2024-03-23T12:30:00Z\n"
        )

        sequence, publish_date, publish_hour, data_date = OSCData._read_state(
            "https://example.test/state.txt"
        )

        assert (sequence, publish_date, publish_hour, data_date) == (
            4210,
            "2024-03-23",
            12,
            "2024-03-23",
        )

    @patch("overture_osm.history.geometry.requests.get")
    def test_read_state_rejects_http_error(self, mock_get):
        mock_get.return_value.status_code = 503

        with pytest.raises(Exception, match="Failed to read state"):
            OSCData._read_state("https://example.test/state.txt")

    def test_iterparse_xml_reads_node_way_relation(self, tmp_path):
        xml_path = tmp_path / "changes.osc"
        xml_path.write_text(
            """<osmChange>
              <create>
                <node id="1" version="1" timestamp="2024-03-23T12:00:00Z"
                      uid="10" user="mapper" changeset="100" lat="1.25" lon="2.5">
                  <tag k="amenity" v="cafe"/>
                </node>
                <way id="2" version="1" timestamp="2024-03-23T12:01:00Z"
                     uid="10" user="mapper" changeset="101">
                  <nd ref="1"/>
                </way>
                <relation id="3" version="1"
                          timestamp="2024-03-23T12:02:00Z"
                          uid="10" user="mapper" changeset="102">
                  <member type="way" ref="2" role="outer"/>
                </relation>
              </create>
              <delete>
                <node id="4" version="2"
                      timestamp="2024-03-23T12:03:00Z"
                      uid="10" user="mapper" changeset="103"/>
              </delete>
            </osmChange>""",
            encoding="utf-8",
        )
        osc = OSCData(file_path=str(xml_path))

        assert osc.data["create"]["node"][0][0:3] == [
            1,
            1,
            "2024-03-23T12:00:00Z",
        ]
        assert osc.data["create"]["way"][0][9] == [1]
        assert osc.data["create"]["relation"][0][10] == [
            {"type": "way", "ref": "2", "role": "outer"}
        ]
        deleted_node = osc.data["delete"]["node"][0]
        assert deleted_node[7] is None
        assert deleted_node[8] is None

    def test_osc_data_instances_keep_separate_rows(self, tmp_path):
        first_path = tmp_path / "first.osc"
        second_path = tmp_path / "second.osc"
        first_path.write_text(
            '<osmChange><create><node id="1" version="1" '
            'timestamp="2024-03-23T12:00:00Z" uid="10" user="mapper" '
            'changeset="100" lat="1" lon="2"/></create></osmChange>',
            encoding="utf-8",
        )
        second_path.write_text(
            '<osmChange><create><node id="2" version="1" '
            'timestamp="2024-03-23T12:01:00Z" uid="11" user="other" '
            'changeset="101" lat="3" lon="4"/></create></osmChange>',
            encoding="utf-8",
        )

        first = OSCData(file_path=str(first_path))
        second = OSCData(file_path=str(second_path))

        assert [row[0] for row in first.data["create"]["node"]] == [1]
        assert [row[0] for row in second.data["create"]["node"]] == [2]

    @patch("overture_osm.history.geometry.GzipFile")
    @patch("overture_osm.history.geometry.requests.get")
    def test_read_osc_data_success_and_http_error(self, mock_get, mock_gzip):
        osc = object.__new__(OSCData)
        osc._iterparse_xml = MagicMock()
        mock_get.return_value.status_code = 200
        mock_get.return_value.raw = BytesIO(b"gz")
        mock_gzip.return_value = BytesIO(b"xml")

        osc._read_osc_data(
            "https://planet.openstreetmap.org/replication",
            "day",
            4210,
        )

        osc._iterparse_xml.assert_called_once()
        mock_get.return_value.status_code = 404
        with pytest.raises(Exception, match="Failed to read state"):
            osc._read_osc_data(
                "https://planet.openstreetmap.org/replication",
                "day",
                4210,
            )

    @patch("overture_osm.history.geometry.OSCData")
    def test_download_daily_osc_data_writes_partitioned_views(self, mock_osc_data):
        osc = mock_osc_data.return_value
        osc.data_date = "2024-03-23"
        osc.data = {
            op: {osm_type: [] for osm_type in ("node", "way", "relation")}
            for op in ("create", "modify", "delete")
        }
        spark = MagicMock()

        download_daily_osc_data(
            spark,
            publish_date="2024-03-23",
            target_path="s3a://bucket/osc",
            include_ds_partition=False,
        )

        assert spark.createDataFrame.call_count == 9
        assert spark.sql.call_count == 9
