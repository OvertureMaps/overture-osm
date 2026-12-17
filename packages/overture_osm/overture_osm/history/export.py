"""Export the alive OSM world at a tagged history snapshot to geo-parquet."""

from overture_spark.job import SparkSedonaJob
from overture_spark.test_area import area_point_predicate_sql
from typing_extensions import override

from overture_osm.history import geometry
from overture_osm.history.core import geometry_in_test_area_sql, history_as_of


class OSMHistoryExport(SparkSedonaJob):
    """Export is_latest AND visible rows at a per-day tag to geo-parquet.

    Cheap snapshot export from the full-history Iceberg table: way/relation
    geometry is already materialized on alive rows and node geometry is
    rebuilt from lat/lon, so no geometry reconstruction is needed. Reads the
    table `VERSION AS OF` the day's tag (see osm_history.tag_history_snapshot),
    so the export is immune to concurrent merges.

    Output is geo-parquet hive-partitioned by type, with bbox and WKB
    geometry columns, schema-identical to the retired geometry_daily bundle
    so consumers that read the parquet files directly (the divisions Scala
    jobs, the internal Meta copy) need no changes. The history table stores
    `version` as INT; it is widened back to BIGINT here because those
    consumers read it as a long.

    Params:
        history_table: Fully qualified history Iceberg table name.
        ds: Day (YYYY-MM-DD) whose tag to export.
        output_path: Root path for the geo-parquet output.
        test_area: Optional bbox "min_lon,min_lat,max_lon,max_lat" or
            (MULTI)POLYGON WKT (dev/testing only). Exports only the nodes
            inside the area and the ways and relations whose stored geometry
            intersects it (`geometry_in_test_area_sql` says how an invalid
            geometry is tested), each with its complete geometry. Rows whose
            geometry is NULL or empty (e.g. route relations, zero-area ways)
            are left out, unlike `apply_test_area_filter`: they cannot be
            placed in the area, and keeping them would export every one on
            the planet. Leave unset for the full planet.
    """

    @override
    def execute_job(self):
        history_table = self.get_param("history_table")
        ds = self.get_param("ds")
        output_path = self.get_param("output_path")
        test_area = self.get_test_area_param()

        self.check_output_writable(output_path)

        history_source = history_as_of(history_table, ds)

        # The area predicates sit on the tagged reads themselves, so only the
        # scan covers the whole table: nothing outside the area is shuffled,
        # sorted or written.
        node_in_area = geometry_in_area = ""
        if test_area:
            self.log(f"Restricting export to test area {test_area}")
            node_in_area = f"AND ({area_point_predicate_sql(test_area)})"
            geometry_in_area = "AND " + geometry_in_test_area_sql(
                test_area, "ST_GeomFromWKB(geometry)"
            )

        self.spark.sql(f"""
            SELECT id, CAST(version AS BIGINT) AS version, timestamp, uid, user, changeset, tags,
                lat, lon, refs, members, latest_ts,
                ST_ReducePrecision(ST_Point(lon, lat), 7) AS geom
            FROM {history_source}
            WHERE type = 'node' AND is_latest AND visible {node_in_area}
            """).createOrReplaceTempView("nodes_geometry")

        for osm_type in ["way", "relation"]:
            self.spark.sql(f"""
                SELECT id, CAST(version AS BIGINT) AS version, timestamp, uid, user, changeset, tags,
                    lat, lon, refs, members, latest_ts,
                    ST_GeomFromWKB(geometry) AS geom
                FROM {history_source}
                WHERE type = {osm_type!r} AND is_latest AND visible {geometry_in_area}
                """).createOrReplaceTempView(f"{osm_type}s_geometry")

        for osm_type in ["node", "way", "relation"]:
            geometry.save_geo_parquet_osm(
                self.spark,
                data_view=f"{osm_type}s_geometry",
                table_path=output_path,
                osm_type=osm_type,
            )
