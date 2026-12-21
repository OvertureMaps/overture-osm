"""Bootstrap the OSM full-history Iceberg table from a history planet file."""

from datetime import datetime, timedelta

from overture_spark.test_area import area_point_predicate_sql
from overture_spark.job import SparkSedonaJob
from overture_spark.iceberg.tables import create_iceberg_table
from typing_extensions import override

from overture_osm.history import core, geometry
from overture_osm.history.core import (
    drop_all_history_tags,
    set_last_osc_date,
    tag_history_snapshot,
    unset_last_osc_date,
)


class OSMHistoryBootstrap(SparkSedonaJob):
    """Load a converted full-history planet parquet into the history Iceberg table.

    Reads the parquet output of the pbf-to-parquet ECS task run against the
    weekly full-history planet PBF (every version of every entity, with a
    `visible` column), computes the is_latest / is_last_visible flags, builds
    geometry for the last-visible version of every way and relation (alive AND
    deleted — deleted-entity geometry is the whole point of keeping history),
    and atomically replaces the entire history table.

    Nodes do not store geometry (lat/lon suffice). Way/relation geometry is
    built from the last-visible coordinates of member nodes/ways, which is
    exact for co-deleted members and an approximation otherwise (see
    overture_osm.history module docs).

    Params:
        history_parquet_path: Root of the converted history parquet
            (hive-partitioned by type).
        history_table: Fully qualified history Iceberg table name.
        planet_date: Publication date (YYYY-MM-DD) of the history planet
            file. The file contains data through the day before, so the
            last-OSC-date watermark is stamped as planet_date - 1.
        test_area: Optional bbox "min_lon,min_lat,max_lon,max_lat" or
            (MULTI)POLYGON WKT filter for cheap dev-namespace tables (e.g.
            Iceland). See `_apply_test_area_filter()` for what is kept. Leave
            unset for the full planet.
    """

    @override
    def execute_job(self):
        history_parquet_path = self.get_param("history_parquet_path")
        history_table = self.get_param("history_table")
        planet_date = self.get_param("planet_date")
        test_area = self.get_test_area_param()

        create_iceberg_table(self.spark, history_table, "osm_history")
        unset_last_osc_date(self.spark, history_table)

        self.spark.read.parquet(history_parquet_path).createOrReplaceTempView(
            "v_history"
        )

        source_view = "v_history"
        if test_area:
            source_view = self._apply_test_area_filter("v_history", test_area)

        # Normalize each type into history-table shape with flags.
        for osm_type in ["node", "way", "relation"]:
            core.create_history_rows_view(
                self.spark,
                source_view=source_view,
                osm_type=osm_type,
                result_view=f"{osm_type}_history",
            )

        # Geometry inputs: the last-visible version of every entity. Using
        # last-visible (rather than alive-only) node coordinates lets deleted
        # ways/relations get geometry from their co-deleted members.
        for osm_type in ["node", "way", "relation"]:
            self.spark.sql(f"""
                SELECT id, version, timestamp, uid, user, changeset, tags,
                    lat, lon, refs, members, latest_ts
                FROM {osm_type}_history
                WHERE is_last_visible
                """).createOrReplaceTempView(f"{osm_type}s_data")

        geometry.build_node_geometry(
            self.spark,
            nodes_data="nodes_data",
            result_view="nodes_geometry",
        )

        geometry.build_valid_ways_geometry(
            self.spark,
            ways_data="ways_data",
            nodes_geometry="nodes_geometry",
            result_view="ways_geometry",
        )

        # Relations are assembled from the repaired way geometry, as the daily
        # merge does.
        geometry.build_relations_geometry(
            self.spark,
            relations_data="relations_data",
            member_ways_geometry="ways_geometry",
            result_view="relations_geometry",
        )

        # Assemble the final rows: all versions of all types, with geometry
        # attached to the last-visible way/relation rows only.
        node_columns = self._history_columns("h", geometry="NULL")
        way_columns = self._history_columns(
            "h",
            geometry="CASE WHEN g.geom IS NOT NULL THEN ST_AsBinary(g.geom) END",
            latest_ts="GREATEST(h.latest_ts, COALESCE(g.latest_ts, h.latest_ts))",
        )

        # Static overwrite mode with no PARTITION clause replaces the entire
        # table atomically, giving clean re-run semantics for the bootstrap.
        self.spark.sql(
            "SET spark.sql.sources.partitionOverwriteMode = static"
        ).collect()
        self.spark.sql(f"""
            INSERT OVERWRITE {history_table}
            SELECT {node_columns}
            FROM node_history h
            UNION ALL
            SELECT {way_columns}
            FROM way_history h
            LEFT JOIN ways_geometry g
            ON h.id = g.id AND h.is_last_visible
            UNION ALL
            SELECT {way_columns}
            FROM relation_history h
            LEFT JOIN relations_geometry g
            ON h.id = g.id AND h.is_last_visible
            """).collect()

        # Planet files are published on planet_date with data through the
        # previous day; stamp the watermark so OSC merges know where to start.
        baseline = (
            datetime.strptime(planet_date, "%Y-%m-%d") - timedelta(days=1)
        ).strftime("%Y-%m-%d")
        # Re-baseline the tags: pre-reset tags pin snapshots whose contents
        # no longer relate to their ds names, so drop them all before
        # tagging the fresh baseline.
        drop_all_history_tags(self.spark, history_table)
        tag_history_snapshot(self.spark, history_table, baseline)

        set_last_osc_date(self.spark, history_table, baseline)

    def _apply_test_area_filter(self, source_view: str, test_area: str) -> str:
        """Restrict the planet to entities around a test area (dev/testing only).

        Keeps every version of: nodes with any version inside the test area, ways
        referencing any such node, and relations with any kept node/way
        member (nested relation members are not chased). To build complete
        geometry for kept entities, the closure is then widened with the
        member ways of kept relations and every node referenced by any kept
        way. Pass the same test_area param to dataset_osm_history_dag so subsequent
        daily OSC merges stay area-scoped instead of re-diluting the table
        with planet-wide rows.

        Each view is cached eagerly so downstream statements reuse the
        materialized closure instead of re-scanning the planet input every
        time the view's lineage is re-executed.
        """
        point_in_area = area_point_predicate_sql(test_area)
        self.spark.sql(f"""
            SELECT DISTINCT id FROM {source_view}
            WHERE type = 'node'
                AND {point_in_area}
            """).createOrReplaceTempView("area_seed_node_ids")
        self.spark.sql("CACHE TABLE area_seed_node_ids")
        self.spark.sql(f"""
            SELECT DISTINCT w.id
            FROM (
                SELECT id, explode(nds.ref) AS node_ref
                FROM {source_view}
                WHERE type = 'way'
            ) w
            JOIN area_seed_node_ids n ON w.node_ref = n.id
            """).createOrReplaceTempView("area_seed_way_ids")
        self.spark.sql("CACHE TABLE area_seed_way_ids")
        self.spark.sql(f"""
            SELECT DISTINCT rel.id
            FROM (
                SELECT id, explode(members) AS member
                FROM {source_view}
                WHERE type = 'relation'
            ) rel
            LEFT JOIN area_seed_node_ids n
                ON rel.member.type = 'node' AND rel.member.ref = n.id
            LEFT JOIN area_seed_way_ids w
                ON rel.member.type = 'way' AND rel.member.ref = w.id
            WHERE n.id IS NOT NULL OR w.id IS NOT NULL
            """).createOrReplaceTempView("area_relation_ids")
        self.spark.sql("CACHE TABLE area_relation_ids")
        # Widen with member ways of kept relations so relation geometry
        # builds completely (e.g. a boundary relation pulls all its ways).
        self.spark.sql(f"""
            SELECT id FROM area_seed_way_ids
            UNION
            SELECT DISTINCT rel.member.ref AS id
            FROM (
                SELECT id, explode(members) AS member
                FROM {source_view}
                WHERE type = 'relation'
            ) rel
            JOIN area_relation_ids k ON rel.id = k.id
            WHERE rel.member.type = 'way'
            """).createOrReplaceTempView("area_way_ids")
        self.spark.sql("CACHE TABLE area_way_ids")
        # Widen with every node referenced by a kept way so way geometry
        # builds completely.
        self.spark.sql(f"""
            SELECT id FROM area_seed_node_ids
            UNION
            SELECT DISTINCT w.node_ref AS id
            FROM (
                SELECT id, explode(nds.ref) AS node_ref
                FROM {source_view}
                WHERE type = 'way'
            ) w
            JOIN area_way_ids k ON w.id = k.id
            """).createOrReplaceTempView("area_node_ids")
        self.spark.sql("CACHE TABLE area_node_ids")
        self.spark.sql(f"""
            SELECT h.*
            FROM {source_view} h
            JOIN (
                SELECT 'node' AS type, id FROM area_node_ids
                UNION ALL
                SELECT 'way' AS type, id FROM area_way_ids
                UNION ALL
                SELECT 'relation' AS type, id FROM area_relation_ids
            ) keep
            ON h.type = keep.type AND h.id = keep.id
            """).createOrReplaceTempView("v_history_area")
        self.spark.sql("CACHE TABLE v_history_area")
        return "v_history_area"

    @staticmethod
    def _history_columns(
        alias: str, geometry: str, latest_ts: str | None = None
    ) -> str:
        """Render the history-table column list (in table order) for one type."""
        overrides = {"geometry": geometry}
        if latest_ts is not None:
            overrides["latest_ts"] = latest_ts
        columns = []
        for column in core.HISTORY_TABLE_COLUMNS:
            if column in overrides:
                columns.append(f"{overrides[column]} AS {column}")
            else:
                columns.append(f"{alias}.{column}")
        return ",\n                ".join(columns)
