"""Apply daily OSC (OsmChange) diffs to the OSM full-history Iceberg table."""

import json

from overture_spark.test_area import area_point_predicate_sql
from overture_spark.job import SparkSedonaJob
from overture_spark.iceberg.tables import create_iceberg_table
from typing_extensions import override

from overture_osm.history import core, geometry
from overture_osm.history.core import (
    get_last_osc_date,
    set_last_osc_date,
    tag_history_snapshot,
    tag_history_snapshot_if_missing,
)

OSC_TEMP_VIEW = "osc_raw"


class OSMHistoryOSC(SparkSedonaJob):
    """Merge daily OSC diffs into the history table, preserving every version.

    Each OSC day is merged as its own batch. For each OSM type (nodes first,
    then ways, then relations) the job runs three Iceberg MERGEs (see
    overture_osm.history):

    1. Demote: rows superseded by the batch lose is_latest / is_last_visible
       (and geometry, when a newer visible version arrives). A bare delete
       demotes only is_latest, keeping the old last-visible row and its
       geometry frozen — that row is the deleted-entity signal.
    2. Append: every distinct (id, version) in the batch is inserted (or
       refreshed on re-runs) with flags computed against both the batch and
       the current table state, making application idempotent and safe
       against out-of-order replays. Note that when OSC days are replayed
       out of order the flags still converge, but way/relation geometry may
       be stale until a later run dirties the affected entities again.
    3. Geometry update: freshly built geometry is written onto the
       is_last_visible rows of dirty ways/relations (both those in the batch
       and those whose member nodes/ways changed). Dirty sets are derived
       from the newest *visible* incoming version per entity, so an entity
       modified and then deleted within the same day still gets its final
       visible geometry frozen.

    The table is its own geometry cache: node coordinates for way building
    are read back from the just-merged table, and way geometry for relation
    building likewise. Way linestrings
    join against last-visible node coordinates, so a way referencing a
    node deleted in the same batch keeps that node's final position instead
    of dropping it.

    The job is self-healing: it reads the table's last-OSC-date watermark,
    merges only the offered bundles that come after it (all missing days,
    not just yesterday), no-ops when the table is already current, and fails
    loudly when the gap is older than the offered bundles (run
    dataset_osm_history_reset_dag to re-baseline). Missing days are merged
    one at a time, oldest first, and each day's snapshot tag and then the
    watermark are written after its merge: every applied day gets a real
    `VERSION AS OF` snapshot (the check DAGs read D-1..D-3 by tag, also
    right after a multi-day reset catch-up), and an interrupted catch-up
    resumes from the last completed day.

    Params:
        osc_bundles: JSON-encoded list of {"date": "YYYY-MM-DD", "uri": ...}
            dicts, one per collected OSC day.
        history_table: Fully qualified history Iceberg table name.
        test_area: Optional bbox "min_lon,min_lat,max_lon,max_lat" or
            (MULTI)POLYGON WKT filter matching an area-bootstrapped dev table.
            See `_apply_test_area_filter()` for what is kept. Leave unset for
            the full planet.
    """

    @override
    def execute_job(self):
        osc_bundles_json = self.get_param("osc_bundles")
        history_table = self.get_param("history_table")
        test_area = self.get_test_area_param()

        create_iceberg_table(self.spark, history_table, "osm_history")

        bundles = json.loads(osc_bundles_json)
        last_applied = get_last_osc_date(self.spark, history_table)
        to_apply = core.select_osc_bundles_to_apply(bundles, last_applied)
        if not to_apply:
            print(f"History table already at {last_applied}; nothing to merge.")
            # The merge path tags before it stamps, but the bootstrap stamps
            # before it tags, so heal a missing baseline tag without replacing
            # an existing tag and overwriting a repair snapshot.
            # select_osc_bundles_to_apply raises when the watermark is unset.
            assert last_applied is not None
            tag_history_snapshot_if_missing(self.spark, history_table, last_applied)
            return

        print(
            f"Table at {last_applied}; merging {len(to_apply)} day(s) "
            f"{to_apply[0]['date']}..{to_apply[-1]['date']} one day at a time."
        )
        # One merge pass per day rather than one batch for the whole gap: a
        # snapshot "as of day D" only exists if the merge stops at D, and
        # consumers read intermediate days (D-2, D-3) by tag. Costs one
        # daily-merge pass per healed day, which only matters for catch-ups.
        for bundle in to_apply:
            self._merge_osc_day(history_table, bundle, test_area)

    def _merge_osc_day(
        self, history_table: str, bundle: dict[str, str], test_area: str
    ):
        """Merge one OSC day into the table, then tag it and stamp its watermark."""
        day, data_uri = bundle["date"], bundle["uri"]
        print(f"Merging OSC day {day}: {data_uri}")
        self.spark.read.parquet(data_uri).createOrReplaceTempView(OSC_TEMP_VIEW)

        osc_view = OSC_TEMP_VIEW
        if test_area:
            osc_view = self._apply_test_area_filter(
                history_table, OSC_TEMP_VIEW, test_area
            )

        # Every distinct (type, id, version) in the batch: appended to history.
        core.dedup_osc_versions(
            self.spark, osc_view=osc_view, result_view="osc_history_rows"
        )

        # Newest visible (create/modify) version per (type, id) in the batch:
        # drives geometry rebuilds. Deduping over visible ops only — rather
        # than taking the newest op overall and then filtering — matters
        # because an entity modified and then deleted on the same day still
        # surfaces its final visible version here, so the newly appended
        # is_last_visible row gets its frozen geometry rebuilt instead of
        # staying NULL or stale.
        self.spark.sql(f"""
            SELECT *
            FROM {osc_view}
            WHERE op IN ('create', 'modify')
            """).createOrReplaceTempView("osc_visible_ops")
        geometry.osc_dedup(
            self.spark, osc_view="osc_visible_ops", result_view="osc_latest_items"
        )
        for osm_type in ["node", "way", "relation"]:
            self.spark.sql(f"""
                SELECT *
                FROM osc_latest_items
                WHERE type = {osm_type!r}
                """).createOrReplaceTempView(f"diff_{osm_type}_create_or_modify")

        # --- Nodes: merge first so way geometry sees post-batch coordinates.
        self._merge_type_into_history(history_table, "node")

        # Node coordinates read back from the table. Last-visible (rather
        # than alive-only) coordinates let ways keep the final position of a
        # node deleted in the same batch.
        self.spark.sql(f"""
            SELECT id, latest_ts, ST_ReducePrecision(ST_Point(lon, lat), 7) AS geom
            FROM {history_table}
            WHERE type = 'node' AND is_last_visible
            """).createOrReplaceTempView("nodes_geometry")

        # --- Ways.
        self.spark.sql(f"""
            SELECT id, version, timestamp, uid, user, changeset, tags,
                lat, lon, refs, members, latest_ts
            FROM {history_table}
            WHERE type = 'way' AND is_latest AND visible
            """).createOrReplaceTempView("base_ways")

        geometry.all_dirty_ways(
            self.spark,
            base_ways="base_ways",
            new_or_property_updated_ways="diff_way_create_or_modify",
            dirty_nodes="diff_node_create_or_modify",
            result_view="dirty_ways",
        )

        geometry.build_valid_ways_geometry(
            self.spark,
            ways_data="dirty_ways",
            nodes_geometry="nodes_geometry",
            result_view="dirty_ways_geometry",
        )

        self._merge_type_into_history(history_table, "way")
        core.merge_update_geometry(
            self.spark,
            history_table=history_table,
            geometry_view="dirty_ways_geometry",
            osm_type="way",
        )

        # --- Relations. Member-way geometry read back from the table.
        self.spark.sql(f"""
            SELECT id, latest_ts, ST_GeomFromWKB(geometry) AS geom
            FROM {history_table}
            WHERE type = 'way' AND is_latest AND visible AND geometry IS NOT NULL
            """).createOrReplaceTempView("alive_ways_geometry")

        self.spark.sql(f"""
            SELECT id, latest_ts, ST_GeomFromWKB(geometry) AS geom
            FROM {history_table}
            WHERE type = 'way' AND is_last_visible AND geometry IS NOT NULL
            """).createOrReplaceTempView("last_visible_ways_geometry")

        self.spark.sql(f"""
            SELECT id, version, timestamp, uid, user, changeset, tags,
                lat, lon, refs, members, latest_ts
            FROM {history_table}
            WHERE type = 'relation' AND is_latest AND visible
            """).createOrReplaceTempView("base_relations")

        self.spark.sql(f"""
            SELECT id
            FROM (
                SELECT id, max_by(op, version) AS latest_op
                FROM {osc_view}
                WHERE type = 'relation'
                GROUP BY id
            )
            WHERE latest_op = 'delete'
            """).createOrReplaceTempView("latest_deleted_relation_ids")

        geometry.all_dirty_relations(
            self.spark,
            base_relations="base_relations",
            new_or_property_updated_relations="diff_relation_create_or_modify",
            dirty_ways="dirty_ways",
            result_view="dirty_relations",
        )

        self.spark.sql("""
            SELECT d.*
            FROM dirty_relations d
            LEFT ANTI JOIN latest_deleted_relation_ids x ON d.id = x.id
            """).createOrReplaceTempView("live_dirty_relations")

        self.spark.sql(
            """
            SELECT d.id, d.version, d.timestamp, d.uid, d.user, d.changeset,
                d.tags, d.lat, d.lon, d.refs, d.members, d.latest_ts
            FROM diff_relation_create_or_modify d
            JOIN latest_deleted_relation_ids x ON d.id = x.id
            UNION ALL
            SELECT h.id, h.version, h.timestamp, h.uid, h.user, h.changeset,
                h.tags, h.lat, h.lon, h.refs, h.members, h.latest_ts
            FROM {history_table} h
            JOIN latest_deleted_relation_ids x ON h.id = x.id
            LEFT ANTI JOIN diff_relation_create_or_modify d ON h.id = d.id
            WHERE h.type = 'relation' AND h.is_last_visible
            """.format(history_table=history_table)
        ).createOrReplaceTempView("deleted_relations")

        geometry.build_relations_geometry(
            self.spark,
            relations_data="live_dirty_relations",
            member_ways_geometry="alive_ways_geometry",
            result_view="updated_relations_with_geometry",
        )

        geometry.build_relations_geometry(
            self.spark,
            relations_data="deleted_relations",
            member_ways_geometry="last_visible_ways_geometry",
            result_view="deleted_relations_with_geometry",
        )

        self.spark.sql("""
            SELECT id, latest_ts, geom
            FROM updated_relations_with_geometry
            UNION ALL
            SELECT id, latest_ts, geom
            FROM deleted_relations_with_geometry
            """).localCheckpoint(eager=True).createOrReplaceTempView(
            "relation_geometries"
        )

        self._merge_type_into_history(history_table, "relation")
        core.merge_update_geometry(
            self.spark,
            history_table=history_table,
            geometry_view="relation_geometries",
            osm_type="relation",
        )

        # Freeze this day's end state under a per-day tag so consumers can
        # read the table as of this OSC day via VERSION AS OF. Tag before
        # stamping the watermark: if the job dies in between, the retry
        # re-merges this day (idempotent) and re-tags it, whereas a watermark
        # already past an untagged day would make the retry skip the day and
        # leave its tag missing for good. SET TBLPROPERTIES adds no snapshot,
        # so the tag and the stamp describe the same table state.
        tag_history_snapshot(self.spark, history_table, day)
        set_last_osc_date(self.spark, history_table, day)

    def _apply_test_area_filter(
        self, history_table: str, osc_view: str, test_area: str
    ) -> str:
        """Restrict an OSC batch to a area-bootstrapped table's scope.

        Complements the bootstrap test-area filter: without it, the append merge
        inserts every unmatched planet-wide OSC row and the dev table
        dilutes back toward planet scale. Keeps rows whose entity is already
        tracked in the table (so moves out of the test area and deletes still
        apply), plus new nodes inside the test area, new ways referencing an
        in-scope node, and new relations with an in-scope way/node member.
        Mirroring the bootstrap closure, the scope is then widened with the
        member ways of scoped relations and every ref of a scoped way, so
        admitted way/relation geometry builds from all of its nodes present
        in the batch instead of being truncated to the in-scope subset.

        Dev-only caveats: a new way whose refs are all untracked and outside
        the batch keeps NULL geometry; new relations whose only in-scope
        members are other relations are dropped; scope only ever grows.

        Every view here is materialized via localCheckpoint, which truncates
        its plan lineage. Plain temp views (and even cached ones) keep the
        closure's history-table scans and joins in their plan; each
        downstream Iceberg MERGE then re-plans that lineage, and — because
        the MERGE writes the very table the closure reads — invalidates and
        recomputes any cache of it, stalling the driver for minutes per
        statement. Checkpointing leaves downstream plans a plain scan of the
        materialized rows and freezes the tracked-id sets at pre-batch table
        state. Checkpointed blocks are not recomputable on executor loss,
        which is acceptable for this dev-only path.
        """
        point_in_area = area_point_predicate_sql(test_area)

        def materialize(sql: str, view: str):
            self.spark.sql(sql).localCheckpoint().createOrReplaceTempView(view)

        materialize(
            f"""
            SELECT DISTINCT id FROM (
                SELECT id FROM {history_table} WHERE type = 'node'
                UNION ALL
                SELECT id FROM {osc_view}
                WHERE type = 'node'
                    AND {point_in_area}
            )
            """,
            "area_seed_node_ids",
        )

        materialize(
            f"""
            SELECT DISTINCT id FROM (
                SELECT id FROM {history_table} WHERE type = 'way'
                UNION ALL
                SELECT w.id
                FROM (
                    SELECT id, explode(refs) AS ref
                    FROM {osc_view} WHERE type = 'way'
                ) w
                JOIN area_seed_node_ids n ON w.ref = n.id
            )
            """,
            "area_seed_way_ids",
        )

        materialize(
            f"""
            SELECT DISTINCT id FROM (
                SELECT id FROM {history_table} WHERE type = 'relation'
                UNION ALL
                SELECT r.id
                FROM (
                    SELECT id, explode(members) AS member
                    FROM {osc_view} WHERE type = 'relation'
                ) r
                JOIN (
                    SELECT id, 'way' AS type FROM area_seed_way_ids
                    UNION ALL
                    SELECT id, 'node' AS type FROM area_seed_node_ids
                ) s ON r.member.ref = s.id AND r.member.type = s.type
            )
            """,
            "area_scope_relation_ids",
        )

        # Widen with the member ways of scoped relations so relation
        # geometry builds completely.
        materialize(
            f"""
            SELECT DISTINCT id FROM (
                SELECT id FROM area_seed_way_ids
                UNION ALL
                SELECT r.member.ref AS id
                FROM (
                    SELECT id, explode(members) AS member
                    FROM {osc_view} WHERE type = 'relation'
                ) r
                JOIN area_scope_relation_ids k ON r.id = k.id
                WHERE r.member.type = 'way'
            )
            """,
            "area_scope_way_ids",
        )

        # Widen with every ref of a scoped way so way geometry builds from
        # all of its nodes in the batch, not just the in-area ones.
        materialize(
            f"""
            SELECT DISTINCT id FROM (
                SELECT id FROM area_seed_node_ids
                UNION ALL
                SELECT w.ref AS id
                FROM (
                    SELECT id, explode(refs) AS ref
                    FROM {osc_view} WHERE type = 'way'
                ) w
                JOIN area_scope_way_ids k ON w.id = k.id
            )
            """,
            "area_scope_node_ids",
        )

        result_view = "osc_area"
        materialize(
            f"""
            SELECT o.* FROM {osc_view} o
            WHERE (o.type = 'node'
                    AND o.id IN (SELECT id FROM area_scope_node_ids))
                OR (o.type = 'way'
                    AND o.id IN (SELECT id FROM area_scope_way_ids))
                OR (o.type = 'relation'
                    AND o.id IN (SELECT id FROM area_scope_relation_ids))
            """,
            result_view,
        )
        return result_view

    def _merge_type_into_history(self, history_table: str, osm_type: str):
        """Run the demote + append merges for one OSM type.

        The append source view reads current table flags, and Spark evaluates
        it lazily at merge time — i.e. after the demote merge has committed —
        which is exactly what the flag guards require.
        """
        rows_view = f"{osm_type}_osc_rows"
        core.create_osc_history_rows_view(
            self.spark,
            osc_rows_view="osc_history_rows",
            history_table=history_table,
            osm_type=osm_type,
            result_view=rows_view,
        )
        core.merge_demote_flags(
            self.spark,
            history_table=history_table,
            osc_rows_view="osc_history_rows",
            osm_type=osm_type,
        )
        core.merge_append_versions(
            self.spark,
            history_table=history_table,
            rows_view=rows_view,
            osm_type=osm_type,
        )
