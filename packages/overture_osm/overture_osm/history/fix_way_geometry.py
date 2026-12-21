"""One-off repair of invalid way geometry already stored in the history table."""

import pyspark.sql.functions as F
from overture_spark.job import SparkSedonaJob
from typing_extensions import override

from overture_osm.history import geometry
from overture_osm.history.geometry import WAY_GEOMETRY_MAKE_VALID_SQL

REPAIR_BRANCH = "fix_way_geometry"


class OSMHistoryFixWayGeometry(SparkSedonaJob):
    """Make invalid way geometry in the history table valid, in place.

    The history jobs now repair way geometry as they build it (see
    `make_valid_ways_geometry()`); this job applies the same repair to rows
    written before that. It scans last-visible way rows (the only way rows
    that carry geometry) and repairs the invalid ones. Alive relations with
    an alive repaired member way are then rebuilt from the repaired member
    geometry, the same way the daily merge rebuilds relations, so a relation
    whose member became a MultiPolygon loses its geometry.

    Every read is pinned to the starting main snapshot. Ways and relations are
    written in one MERGE on a branch cut at that snapshot, and main is then
    fast-forwarded to the branch. If a daily merge committed in the meantime
    the fast-forward fails and nothing is published; re-run the job.

    Existing ``ds-`` tags keep pointing at their pre-repair snapshots (the
    newest one is the rollback point); the next daily merge's tag includes
    the repaired rows.

    Params:
        history_table: Fully qualified history Iceberg table name.
        dry_run: When true, only report what would be repaired.
    """

    @override
    def execute_job(self):
        history_table = self.get_param("history_table")
        dry_run = self.get_bool_param("dry_run", False)

        main_ref = self.spark.sql(
            f"SELECT snapshot_id FROM {history_table}.refs WHERE name = 'main'"
        ).collect()
        if not main_ref:
            self.log(f"{history_table} has no snapshot; nothing written")
            return
        snapshot_id = main_ref[0]["snapshot_id"]
        self.log(f"{history_table} main snapshot before repair: {snapshot_id}")
        source = f"{history_table} VERSION AS OF {snapshot_id}"

        # Checkpointed so the count, the summary and the MERGE share one scan
        # and the MERGE source no longer reads the table it writes.
        repaired = (
            self.spark.sql(f"""
                SELECT id, version, is_latest AND visible AS alive,
                    ST_GeomFromWKB(geometry) AS geom
                FROM {source}
                WHERE type = 'way' AND is_last_visible AND geometry IS NOT NULL
                """)
            .where("NOT ST_IsValid(geom)")
            .withColumn("fixed_geom", F.expr(WAY_GEOMETRY_MAKE_VALID_SQL))
            .select(
                "id",
                "version",
                "alive",
                F.expr("ST_GeometryType(geom)").alias("old_type"),
                F.expr("ST_GeometryType(fixed_geom)").alias("new_type"),
                F.expr("ST_AsBinary(fixed_geom)").alias("geometry"),
            )
            .localCheckpoint(eager=True)
        )

        invalid_count = repaired.count()
        self.log(f"Invalid way geometries found: {invalid_count}")
        for row in (
            repaired.groupBy("old_type", "new_type")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        ):
            self.log(f"  {row['old_type']} -> {row['new_type']}: {row['count']}")

        if invalid_count == 0:
            self.log("Nothing written")
            return

        repaired.createOrReplaceTempView("repaired_way_geometry")
        relations = self._rebuild_relations(source)
        relation_count = relations.count()
        nulled_count = relations.where("geometry IS NULL").count()
        self.log(
            f"Relation geometries changed by the repair: {relation_count} "
            f"({nulled_count} become NULL)"
        )

        if dry_run:
            self.log("Nothing written (dry run)")
            return

        repaired.selectExpr("'way' AS type", "id", "version", "geometry").unionByName(
            relations
        ).createOrReplaceTempView("geometry_updates")
        self._merge_and_publish(history_table, snapshot_id, "geometry_updates")
        self.log(
            f"Merged {invalid_count} way and {relation_count} relation "
            f"geometries into {history_table}"
        )

    def _merge_and_publish(self, history_table: str, snapshot_id: int, updates: str):
        """MERGE on a branch cut at snapshot_id, then fast-forward main to it.

        The fast-forward is atomic and fails if main is no longer at
        snapshot_id, so updates built from a superseded state are never
        published.
        """
        catalog, db_table = history_table.split(".", 1)
        self.spark.sql(
            f"ALTER TABLE {history_table} CREATE OR REPLACE BRANCH {REPAIR_BRANCH} "
            f"AS OF VERSION {snapshot_id}"
        ).collect()
        try:
            self.spark.sql(f"""
                MERGE INTO {history_table}.branch_{REPAIR_BRANCH} t
                USING {updates} s
                ON t.type IN ('way', 'relation') AND t.type = s.type
                    AND t.id = s.id AND t.version = s.version AND t.is_last_visible
                WHEN MATCHED THEN UPDATE SET t.geometry = s.geometry
                """).collect()
            self.spark.sql(
                f"CALL {catalog}.system.fast_forward("
                f"'{db_table}', 'main', '{REPAIR_BRANCH}')"
            ).collect()
        finally:
            self.spark.sql(
                f"ALTER TABLE {history_table} DROP BRANCH IF EXISTS {REPAIR_BRANCH}"
            ).collect()

    def _rebuild_relations(self, source: str):
        """Rebuild alive relations that have an alive repaired member way.

        Returns the relations whose geometry changes, checkpointed, with
        columns type, id, version and geometry (WKB).
        """
        affected = self.spark.sql(f"""
            SELECT id, version, timestamp, uid, user, changeset, tags,
                lat, lon, refs, members, latest_ts, geometry AS old_geometry
            FROM {source}
            WHERE type = 'relation' AND is_latest AND visible
                AND id IN (
                    SELECT r.id
                    FROM (
                        SELECT id, explode(members) AS member
                        FROM {source}
                        WHERE type = 'relation' AND is_latest AND visible
                    ) r
                    JOIN repaired_way_geometry w
                    ON r.member.ref = w.id
                    WHERE r.member.type = 'way' AND w.alive
                )
            """).localCheckpoint(eager=True)
        affected.createOrReplaceTempView("affected_relations")

        # Alive member ways as the daily merge reads them, with the repaired
        # geometry swapped in.
        self.spark.sql(f"""
            SELECT w.id, w.latest_ts,
                ST_GeomFromWKB(COALESCE(f.geometry, w.geometry)) AS geom
            FROM {source} w
            LEFT JOIN repaired_way_geometry f
            ON w.id = f.id AND w.version = f.version
            WHERE w.type = 'way' AND w.is_latest AND w.visible
                AND w.geometry IS NOT NULL
                AND w.id IN (
                    SELECT member.ref
                    FROM (
                        SELECT explode(members) AS member
                        FROM affected_relations
                    )
                    WHERE member.type = 'way'
                )
            """).createOrReplaceTempView("member_ways_geometry")

        geometry.build_relations_geometry(
            self.spark,
            relations_data="affected_relations",
            member_ways_geometry="member_ways_geometry",
            result_view="rebuilt_relations",
        )

        return self.spark.sql("""
            SELECT 'relation' AS type, a.id, a.version,
                ST_AsBinary(b.geom) AS geometry
            FROM affected_relations a
            JOIN rebuilt_relations b
            ON a.id = b.id
            WHERE NOT (a.old_geometry <=> ST_AsBinary(b.geom))
            """).localCheckpoint(eager=True)
