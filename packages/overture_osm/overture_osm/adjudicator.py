"""OSM Adjudicator Spark jobs.

Selects the OSM features whose published version may fast-forward from the
sprint reset to today. The weekly release is a hybrid: every feature ships at
its sprint-reset version unless the adjudicator proves the newer version is
safe, in which case the merge publishes today's version instead. Reads the
managed Iceberg entity_violations and entity_fast_forward tables.

The adjudicator runs as three jobs in `dataset_osm_adjudicator_dag`, each
writing a directory of the `overture_rc` bundle in the ops schema (id,
version_at_reset, violations_at_reset, violation_geometry):

1. adjudicator_base_ops/ (`OSMAdjudicator`) -- the base pass over the
   event-style names (`critical_violations`): features unpin via the
   (id, version) violation store or the fast-forward store.
2. adjudicator_state_seeds/ (`OSMAdjudicatorStateSeeds`) -- features the
   sprint-reset day's check run flagged with a state check (admin/coastline,
   `state_violations`) unpin when today's full run no longer reports them -- even when the fix was indirect and
   never bumped the flagged feature's version -- and their current version
   passes the base pass's event guard (no event violation, or a fast-forward
   override). Features deleted since the reset unpin too (the merge drops
   them, which takes the fix).
3. adjudicator_ops/ (`OSMAdjudicatorFixContent`) -- reads the two outputs
   above, computes one-hop fix content for the state seeds only, and writes
   the final ops (base ops, state seeds, and fix content, deduplicated by
   id) that `OSMAdjudicatorMerge` applies to each theme/type.

Fix content -- elements created or edited since the reset that a fix depends
on -- keeps the admins/coastline internally consistent in the merged output:

- counterparts named by the seeds' reset violation rows,
- elements adjacent to a seed (sharing a node with it, referencing it, or
  referenced by it, in either epoch) that changed since the reset and are
  clean today, or that were deleted since the reset (they ship-as-deleted:
  the merge takes "today's version", which is absence). This covers a third
  way closing a coastline gap, a moved shared node, neighbors whose geometry
  was re-materialized by a shared-node move, and healing edits that removed
  the linking reference or deleted the neighbor outright.

Expansion is deliberately one hop and deliberately NOT applied to the
event-style seeds (they keep the base pass's semantics). Fixes whose
consistency footprint chains further are not healed here; any residual
cross-epoch inconsistencies surface downstream when the data is consumed
(e.g. by the divisions pipeline).
"""

from overture_osm.history.core import read_job_osm_snapshot
from overture_spark.bbox import BBOX_FIELDS
from overture_spark.hadoop_fs import list_files
from overture_spark.job import SparkSedonaJob
from overture_spark.iceberg.tables import create_iceberg_table
from typing_extensions import override

# Param names shared by the adjudicator jobs for their two OSM snapshots.
RESET_SNAPSHOT = {"path_param": "osm_geometry_path", "ds_param": "reset_snapshot_ds"}
TODAY_SNAPSHOT = {
    "path_param": "osm_geometry_today_path",
    "ds_param": "today_snapshot_ds",
}

# Ops-schema version format. unix_timestamp() parses at second precision, so
# the write/parse round trip between jobs is exact as long as versions carry
# second precision -- which OSM timestamps and the violation store both do.
OPS_VERSION_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"


def read_reset_snapshot(job):
    """OSM snapshot as of the sprint reset, in geometry_daily shape."""
    return read_job_osm_snapshot(job, **RESET_SNAPSHOT)


def read_today_snapshot(job):
    """OSM snapshot for today's run, in geometry_daily shape."""
    return read_job_osm_snapshot(job, **TODAY_SNAPSHOT)


def parse_violation_names(names):
    """Accept a comma-separated string or a list and return a clean list."""
    if isinstance(names, str):
        return [n.strip().strip("'\"") for n in names.split(",") if n.strip()]
    return list(names or [])


def _sql_name_list(names):
    """Render violation names for a SQL IN clause ('' matches nothing)."""
    return ", ".join(f"'{n}'" for n in names) if names else "''"


def create_reset_geometry_view(spark):
    """Normalize the raw sprint-reset snapshot view for the base pass.

    Reads `osm_geometry` (sprint reset, geometry_daily shape) and creates
    `osm_reset` with the type-prefixed id ('n'/'w'/'r' + id) used by the
    violation store, and latest_ts as version.
    """
    spark.sql("""
        SELECT
            concat(substring(type, 1, 1), cast(id AS string)) AS id,
            latest_ts AS version,
            geometry
        FROM osm_geometry
    """).createOrReplaceTempView("osm_reset")


def create_epoch_geometry_views(spark):
    """Normalize the raw OSM snapshot views for the state-seeds and
    fix-content jobs.

    Reads `osm_geometry` (sprint reset) and `osm_geometry_today`, both in
    geometry_daily shape and scoped to the job's test_area, plus their
    unscoped `*_unscoped` counterparts. Creates `osm_reset` / `osm_today` and
    `osm_reset_unscoped` / `osm_today_unscoped` with the type-prefixed id used
    by the violation store and check outputs, latest_ts as version, and the
    refs/members the fix-content adjacency needs.

    The scoped views drive the scans that select candidates and adjacency;
    lookups by id use the unscoped views, so a feature that crossed the
    test_area boundary is not mistaken for created or deleted.
    """
    for source, view in (
        ("osm_geometry", "osm_reset"),
        ("osm_geometry_today", "osm_today"),
        ("osm_geometry_unscoped", "osm_reset_unscoped"),
        ("osm_geometry_today_unscoped", "osm_today_unscoped"),
    ):
        spark.sql(f"""
            SELECT
                concat(substring(type, 1, 1), cast(id AS string)) AS id,
                latest_ts AS version,
                geometry,
                refs,
                members
            FROM {source}
        """).createOrReplaceTempView(view)


def _materialize(spark, df, view):
    """Persist a small intermediate DataFrame, register it as a temp view, and
    return its row count. Persisting stops Spark from re-deriving the full
    planet-scale lineage every time the view is referenced downstream."""
    df.persist()
    count = df.count()
    df.createOrReplaceTempView(view)
    print(f"{view}: {count} rows")
    return count


def _fast_forward_sql(entity_fast_forward_table, sprint_reset_ds, today_ds):
    """Fast-forward store rows that override the event checks this sprint:
    'fixed'/'already_fixed' records created in [sprint_reset_ds, today_ds)."""
    return f"""
        SELECT *
        FROM {entity_fast_forward_table}
        WHERE
            dataset = 'OpenStreetMap'
            AND status IN ('fixed', 'already_fixed')
            AND CAST(
                from_unixtime(
                    unix_timestamp(created_date, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                ) AS DATE
            ) >= CAST('{sprint_reset_ds}' AS DATE)
            AND CAST(
                from_unixtime(
                    unix_timestamp(created_date, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                ) AS DATE
            ) < CAST('{today_ds}' AS DATE)
    """


def _create_today_guard_views(
    spark, entity_violations_table, event_violations, state_violations
):
    """Register the two checks a changed feature must pass today:
    adj_flagged_today (ids today's state-check run still reports) and
    adj_event_rows (distinct (id, version) pairs with an event violation)."""
    spark.sql(f"""
        SELECT DISTINCT id
        FROM todays_violations
        WHERE violation_name IN ({_sql_name_list(state_violations)})
    """).createOrReplaceTempView("adj_flagged_today")

    spark.sql(f"""
        SELECT DISTINCT
            id,
            cast(from_unixtime(
                unix_timestamp(version, 'yyyy-MM-dd HH:mm:ss')
            ) AS timestamp) AS version
        FROM {entity_violations_table}
        WHERE
            dataset = 'OpenStreetMap'
            AND violation_name IN ({_sql_name_list(event_violations)})
    """).createOrReplaceTempView("adj_event_rows")


def run_base_ops(
    spark,
    entity_violations_table,
    entity_fast_forward_table,
    critical_violations,
    sprint_reset_ds,
    today_ds,
):
    """Run the base-pass query and return its ops DataFrame.

    Expects these views to exist:
        osm_reset: normalized sprint-reset geometry (see
            create_reset_geometry_view)
        osm_in_overture_format: today's published OSM-in-Overture rows

    Args:
        entity_violations_table: violations store table (or view) name
        entity_fast_forward_table: fast-forward store table (or view) name
        critical_violations: list of critical violation names
        sprint_reset_ds: sprint reset date (YYYY-MM-DD)
        today_ds: today's date (YYYY-MM-DD)

    Returns:
        DataFrame with columns id, version_at_reset, violations_at_reset,
        violation_geometry.
    """
    violations_sql = _sql_name_list(critical_violations)

    # The entity_fast_forward table replaces the legacy feature_fast_forward_sprint
    # snapshot; we filter by created_date range instead of a pre-materialized partition.
    return spark.sql(f"""
        WITH entity_fast_forward AS (
            {_fast_forward_sql(entity_fast_forward_table, sprint_reset_ds, today_ds)}
        ),
        osm_fff AS (
            SELECT
                osm.id,
                osm.version,
                fff.violation_name,
                to_json(map('fast_forward_status', fff.status)) AS context,
                1 AS severity,
                osm.geometry
            FROM entity_fast_forward fff
            JOIN osm_reset osm
                ON osm.id = fff.id
        ),
        osm_violations AS (
            SELECT
                id,
                cast(from_unixtime(
                    unix_timestamp(version, 'yyyy-MM-dd HH:mm:ss')
                ) AS timestamp) AS version,
                violation_name,
                context,
                severity,
                geometry
            FROM {entity_violations_table}
            WHERE
                dataset = 'OpenStreetMap'
                AND violation_name IN ({violations_sql})
        ),
        osm_candidates_at_reset AS (
            SELECT
                id,
                version,
                collect_list(
                    named_struct(
                        'violation_name', violation_name,
                        'context', context,
                        'severity', severity
                    )
                ) AS violations,
                first(geometry) AS violation_geometry
            FROM (
                SELECT
                    osm.id,
                    osm.version,
                    coalesce(violations.violation_name, fff.violation_name) AS violation_name,
                    coalesce(violations.context, fff.context) AS context,
                    coalesce(violations.severity, fff.severity) AS severity,
                    coalesce(violations.geometry, fff.geometry) AS geometry
                FROM osm_reset osm
                LEFT JOIN osm_violations violations
                    ON osm.id = violations.id
                    AND osm.version = violations.version
                LEFT JOIN osm_fff fff
                    ON osm.id = fff.id
                WHERE fff.id IS NOT NULL OR violations.id IS NOT NULL
            )
            GROUP BY id, version
        ),
        osm_in_overture_format_without_violations_today AS (
            SELECT
                osm.id
            FROM (
                SELECT
                    split(sources[0].record_id, '@')[0] AS id,
                    cast(to_timestamp(sources[0].update_time) AS timestamp) AS version
                FROM osm_in_overture_format
            ) osm
            LEFT JOIN (
                SELECT
                    id,
                    cast(from_unixtime(
                        unix_timestamp(version, 'yyyy-MM-dd HH:mm:ss')
                    ) AS timestamp) AS version
                FROM {entity_violations_table}
                WHERE
                    dataset = 'OpenStreetMap'
                    AND violation_name IN ({violations_sql})
            ) violations
                ON osm.id = violations.id
                AND osm.version = violations.version
            WHERE
                violations.id IS NULL
        )
        SELECT
            id,
            date_format(version, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'") AS version_at_reset,
            violations AS violations_at_reset,
            violation_geometry
        FROM osm_candidates_at_reset
        WHERE
            id IN (SELECT id FROM osm_in_overture_format_without_violations_today)
            OR id IN (SELECT id FROM entity_fast_forward)
    """)


def run_state_seeds(
    spark,
    entity_violations_table,
    entity_fast_forward_table,
    event_violations,
    state_violations,
    sprint_reset_ds,
    today_ds,
):
    """Compute the state-stage seeds and return them in the ops schema.

    Expects these views to exist:
        osm_reset, osm_today_unscoped: normalized geometry views (see
            create_epoch_geometry_views)
        reset_violations, todays_violations: the sprint-reset day's and
            today's state-check run output (the complete planet state for
            every name in state_violations)

    A feature flagged with a state check at the sprint reset unpins when it
    was deleted since the reset, or when today's full check run no longer
    reports it (however the fix happened) and its current version passes the
    base pass's event guard: no event violation at that version, or a
    fast-forward override this sprint.

    "Flagged at the reset" means reported by the reset day's run. A state
    violation can clear without the flagged feature's version changing, so
    a store row at its reset version alone may be stale.

    Returns:
        DataFrame with columns id, version_at_reset, violations_at_reset,
        violation_geometry.
    """
    _create_today_guard_views(
        spark, entity_violations_table, event_violations, state_violations
    )

    spark.sql(f"""
        SELECT DISTINCT id
        FROM ({_fast_forward_sql(entity_fast_forward_table, sprint_reset_ds, today_ds)})
    """).createOrReplaceTempView("adj_fast_forward_ids")

    state_names_sql = _sql_name_list(state_violations)
    spark.sql(f"""
        SELECT
            v.id,
            cast(from_unixtime(
                unix_timestamp(v.version, 'yyyy-MM-dd HH:mm:ss')
            ) AS timestamp) AS version,
            v.violation_name,
            v.context,
            v.severity,
            v.geometry
        FROM {entity_violations_table} v
        LEFT SEMI JOIN (
            SELECT DISTINCT id, violation_name
            FROM reset_violations
            WHERE violation_name IN ({state_names_sql})
        ) r
            ON v.id = r.id AND v.violation_name = r.violation_name
        WHERE
            v.dataset = 'OpenStreetMap'
            AND v.violation_name IN ({state_names_sql})
    """).createOrReplaceTempView("adj_state_store_rows")

    # State candidates: one planet scan of osm_reset against the (small)
    # state store rows.
    state_candidates = spark.sql("""
        SELECT
            osm.id,
            osm.version,
            collect_list(
                named_struct(
                    'violation_name', v.violation_name,
                    'context', v.context,
                    'severity', v.severity
                )
            ) AS violations,
            first(coalesce(v.geometry, osm.geometry)) AS violation_geometry
        FROM osm_reset osm
        JOIN adj_state_store_rows v
            ON osm.id = v.id AND osm.version = v.version
        GROUP BY osm.id, osm.version
    """)
    _materialize(spark, state_candidates, "adj_state_candidates")

    spark.sql("""
        SELECT /*+ BROADCAST(c) */ t.id, t.version
        FROM osm_today_unscoped t
        JOIN (SELECT DISTINCT id FROM adj_state_candidates) c ON t.id = c.id
    """).createOrReplaceTempView("adj_cand_today")

    return spark.sql(f"""
        SELECT
            c.id,
            date_format(c.version, "{OPS_VERSION_FORMAT}") AS version_at_reset,
            c.violations AS violations_at_reset,
            c.violation_geometry
        FROM adj_state_candidates c
        LEFT JOIN adj_cand_today t ON c.id = t.id
        LEFT JOIN adj_flagged_today ft ON c.id = ft.id
        LEFT JOIN adj_event_rows ev ON t.id = ev.id AND t.version = ev.version
        LEFT JOIN adj_fast_forward_ids ff ON c.id = ff.id
        WHERE
            t.id IS NULL    -- deleted since reset
            OR (
                ft.id IS NULL   -- absent from today's full check run
                AND (ev.id IS NULL OR ff.id IS NOT NULL)
            )
    """)


def run_fix_content(spark, entity_violations_table, event_violations, state_violations):
    """Compute one-hop fix content for the state seeds, in the ops schema.

    Expects these views to exist:
        osm_reset, osm_today and their *_unscoped counterparts: normalized
            geometry views (see create_epoch_geometry_views)
        todays_violations: today's state-check run output
        adj_state_seeds: the state-seeds job output (ops schema)

    The seed link sets are small; the only planet-scale work is a
    refs/members scan of both epochs (osm_today and osm_reset) joined
    against the broadcast target-id set. Both epochs matter: a healing edit
    may remove the very reference that linked a neighbor to the seed, or
    delete the neighbor outright, leaving the adjacency visible only at the
    reset -- and the neighbor's reset version would recreate the violation
    if left behind. Event-style seeds never expand: expansion is seeded
    exclusively from the state seeds so the admins/coastline stay
    internally consistent.

    Returns:
        DataFrame with columns id, version_at_reset, violations_at_reset,
        violation_geometry. Each row carries a synthetic
        'adjudicator_fix_content' violation naming the seed it supports.
    """
    state_names_sql = _sql_name_list(state_violations)

    seeds = spark.sql(f"""
        SELECT
            id,
            cast(from_unixtime(
                unix_timestamp(version_at_reset, "{OPS_VERSION_FORMAT}")
            ) AS timestamp) AS version,
            transform(violations_at_reset, v -> v.violation_name) AS violation_names
        FROM adj_state_seeds
    """)
    seed_count = _materialize(spark, seeds, "adj_seeds")

    if seed_count == 0:
        print("No state seeds; no fix content to compute")
        return spark.sql("""
            SELECT
                id,
                version_at_reset,
                array(named_struct(
                    'violation_name', 'adjudicator_fix_content',
                    'context', CAST(NULL AS STRING),
                    'severity', 1
                )) AS violations_at_reset,
                violation_geometry
            FROM adj_state_seeds
            WHERE 1 = 0
        """)

    # A changed neighbor ships only if it is clean today: not flagged by
    # today's state run and no event violation at its current version.
    _create_today_guard_views(
        spark, entity_violations_table, event_violations, state_violations
    )

    # Counterpart source: the seeds' reset violation rows, limited to the
    # violations the state-seeds job kept (those the reset day's run flagged).
    spark.sql(f"""
        SELECT
            id,
            cast(from_unixtime(
                unix_timestamp(version, 'yyyy-MM-dd HH:mm:ss')
            ) AS timestamp) AS version,
            violation_name,
            counterpart
        FROM {entity_violations_table}
        WHERE
            dataset = 'OpenStreetMap'
            AND violation_name IN ({state_names_sql})
    """).createOrReplaceTempView("adj_state_store_rows")

    # Attachment points of each seed, from both epochs: referenced nodes,
    # members, and (for node seeds) the node itself.
    seed_links = spark.sql("""
        SELECT /*+ BROADCAST(s) */
            s.id AS seed_id, concat('n', cast(ref AS string)) AS linked_id
        FROM adj_seeds s
        JOIN osm_reset_unscoped g ON s.id = g.id
        LATERAL VIEW explode(coalesce(g.refs, array())) refs_t AS ref
        UNION
        SELECT /*+ BROADCAST(s) */
            s.id, concat('n', cast(ref AS string))
        FROM adj_seeds s
        JOIN osm_today_unscoped g ON s.id = g.id
        LATERAL VIEW explode(coalesce(g.refs, array())) refs_t AS ref
        UNION
        SELECT /*+ BROADCAST(s) */
            s.id, concat(substring(m.type, 1, 1), cast(m.ref AS string))
        FROM adj_seeds s
        JOIN osm_reset_unscoped g ON s.id = g.id
        LATERAL VIEW explode(coalesce(g.members, array())) mem_t AS m
        UNION
        SELECT /*+ BROADCAST(s) */
            s.id, concat(substring(m.type, 1, 1), cast(m.ref AS string))
        FROM adj_seeds s
        JOIN osm_today_unscoped g ON s.id = g.id
        LATERAL VIEW explode(coalesce(g.members, array())) mem_t AS m
        UNION
        SELECT s.id, s.id
        FROM adj_seeds s
        WHERE s.id LIKE 'n%'
    """)
    _materialize(spark, seed_links, "adj_seed_links")

    # Counterparts named by the seeds' reset violations (filtered for
    # changed/deleted + clean below, once the lookup sets exist).
    cp_pairs = spark.sql("""
        SELECT DISTINCT v.counterpart.id AS id, s.id AS seed_id
        FROM adj_state_store_rows v
        JOIN adj_seeds s
            ON v.id = s.id
            AND v.version = s.version
            AND array_contains(s.violation_names, v.violation_name)
        WHERE
            v.counterpart.id IS NOT NULL
            AND (v.counterpart.dataset IS NULL
                 OR v.counterpart.dataset = 'OpenStreetMap')
    """)
    _materialize(spark, cp_pairs, "adj_cp_pairs")

    spark.sql("""
        SELECT linked_id AS id FROM adj_seed_links
        UNION
        SELECT id FROM adj_seeds
    """).createOrReplaceTempView("adj_targets")

    # The planet-scale link scan, over both epochs: elements that reference
    # a seed or one of its attachment points today OR did at the reset. The
    # reset side matters when the healing edit removed the linking reference
    # or deleted the element -- such neighbors are invisible in osm_today.
    links_to_targets = spark.sql("""
        SELECT /*+ BROADCAST(tg) */ l.id, l.linked_id
        FROM (
            SELECT t.id, concat('n', cast(ref AS string)) AS linked_id
            FROM osm_today t
            LATERAL VIEW explode(coalesce(t.refs, array())) refs_t AS ref
            UNION ALL
            SELECT t.id, concat(substring(m.type, 1, 1), cast(m.ref AS string))
            FROM osm_today t
            LATERAL VIEW explode(coalesce(t.members, array())) mem_t AS m
            UNION ALL
            SELECT r.id, concat('n', cast(ref AS string))
            FROM osm_reset r
            LATERAL VIEW explode(coalesce(r.refs, array())) refs_t AS ref
            UNION ALL
            SELECT r.id, concat(substring(m.type, 1, 1), cast(m.ref AS string))
            FROM osm_reset r
            LATERAL VIEW explode(coalesce(r.members, array())) mem_t AS m
        ) l
        JOIN adj_targets tg ON l.linked_id = tg.id
    """)
    _materialize(spark, links_to_targets, "adj_links_to_targets")

    # Adjacency pairs (element, seed): elements sharing an attachment point
    # with a seed or referencing it, plus elements the seed itself references.
    spark.sql("""
        SELECT DISTINCT id, seed_id
        FROM (
            SELECT l.id, sl.seed_id
            FROM adj_links_to_targets l
            JOIN adj_seed_links sl ON l.linked_id = sl.linked_id
            UNION ALL
            SELECT l.id, s.id AS seed_id
            FROM adj_links_to_targets l
            JOIN adj_seeds s ON l.linked_id = s.id
            UNION ALL
            SELECT sl.linked_id AS id, sl.seed_id
            FROM adj_seed_links sl
        )
    """).createOrReplaceTempView("adj_adjacent_pairs")

    # Liveness lookups for every id the expansion might ship, computed once
    # over the union of adjacency and counterpart ids.
    spark.sql("""
        SELECT id FROM adj_adjacent_pairs
        UNION
        SELECT id FROM adj_cp_pairs
    """).createOrReplaceTempView("adj_lookup_ids")

    lookup_today = spark.sql("""
        SELECT /*+ BROADCAST(x) */ t.id, t.version
        FROM osm_today_unscoped t
        JOIN adj_lookup_ids x ON t.id = x.id
    """)
    _materialize(spark, lookup_today, "adj_lookup_today")

    lookup_reset = spark.sql("""
        SELECT /*+ BROADCAST(x) */ r.id, r.version
        FROM osm_reset_unscoped r
        JOIN adj_lookup_ids x ON r.id = x.id
    """)
    _materialize(spark, lookup_reset, "adj_lookup_reset")

    # Elements created or edited since the reset that the checks consider
    # clean today (evaluated only over the lookup ids).
    spark.sql("""
        SELECT t.id
        FROM adj_lookup_today t
        LEFT JOIN adj_lookup_reset r ON t.id = r.id
        LEFT JOIN adj_flagged_today ft ON t.id = ft.id
        LEFT JOIN adj_event_rows ev
            ON t.id = ev.id AND t.version = ev.version
        WHERE
            (r.id IS NULL OR t.version > r.version)
            AND ft.id IS NULL
            AND ev.id IS NULL
    """).createOrReplaceTempView("adj_changed_clean")

    spark.sql("""
        SELECT r.id
        FROM adj_lookup_reset r
        LEFT JOIN adj_lookup_today t ON r.id = t.id
        WHERE t.id IS NULL
    """).createOrReplaceTempView("adj_deleted")

    expansion = spark.sql("""
        SELECT id, min(seed_id) AS seed_id
        FROM (
            -- Counterparts that changed since the reset (edited, created,
            -- or deleted) and are clean: the fix landed on the counterpart,
            -- so it ships too.
            SELECT cp.id, cp.seed_id
            FROM adj_cp_pairs cp
            JOIN (
                SELECT id FROM adj_changed_clean
                UNION
                SELECT id FROM adj_deleted
            ) x ON cp.id = x.id
            UNION ALL
            -- Elements attached to a seed (in either epoch) that changed
            -- and are clean, or were deleted since the reset. Deleted
            -- adjacents ship-as-deleted, same as deleted counterparts:
            -- listing them in ops makes the merge take today's version,
            -- which is absence.
            SELECT p.id, p.seed_id
            FROM adj_adjacent_pairs p
            JOIN (
                SELECT id FROM adj_changed_clean
                UNION
                SELECT id FROM adj_deleted
            ) x ON p.id = x.id
        )
        GROUP BY id
    """)
    _materialize(spark, expansion, "adj_expansion")

    # These fed the expansion only; free their blocks before the final pass.
    for intermediate in (
        seed_links,
        cp_pairs,
        links_to_targets,
        lookup_today,
        lookup_reset,
    ):
        intermediate.unpersist()

    # Version/geometry for the fix-content rows (broadcast lookups).
    spark.sql("""
        SELECT /*+ BROADCAST(e) */ r.id, r.version, r.geometry
        FROM osm_reset_unscoped r
        JOIN adj_expansion e ON r.id = e.id
    """).createOrReplaceTempView("adj_exp_reset")

    spark.sql("""
        SELECT /*+ BROADCAST(e) */ t.id, t.geometry
        FROM osm_today_unscoped t
        JOIN adj_expansion e ON t.id = e.id
    """).createOrReplaceTempView("adj_exp_today")

    return spark.sql(f"""
        SELECT
            e.id,
            date_format(r.version, "{OPS_VERSION_FORMAT}") AS version_at_reset,
            array(named_struct(
                'violation_name', 'adjudicator_fix_content',
                'context', to_json(map('seed_id', e.seed_id)),
                'severity', 1
            )) AS violations_at_reset,
            coalesce(t.geometry, r.geometry) AS violation_geometry
        FROM adj_expansion e
        LEFT JOIN adj_exp_reset r ON e.id = r.id
        LEFT JOIN adj_exp_today t ON e.id = t.id
    """)


def combine_ops(spark):
    """Union the three job outputs into the final ops set.

    Expects the views adj_base_ops, adj_state_seeds, and adj_fix_content,
    all in the ops schema. When a feature appears in more than one output the
    base row wins, then the state seed, then fix content.

    Base ops rows are dropped when today's STATE-check run still flags the
    feature (todays_violations is loaded with state names only): an
    event-unpinned feature must not fast-forward while it breaks the
    admins/coastline. Event checks are deliberately NOT part of this filter
    -- the base pass's (id, version) store check already covers re-flagged
    edits, and filtering on them would let a check veto a human fast-forward
    override.
    """
    return spark.sql("""
        SELECT id, version_at_reset, violations_at_reset, violation_geometry
        FROM (
            SELECT *, row_number() OVER (PARTITION BY id ORDER BY precedence) AS rn
            FROM (
                SELECT
                    b.id, b.version_at_reset, b.violations_at_reset,
                    b.violation_geometry, 1 AS precedence
                FROM adj_base_ops b
                LEFT ANTI JOIN (
                    SELECT DISTINCT id FROM todays_violations
                ) ft ON b.id = ft.id
                UNION ALL
                SELECT
                    id, version_at_reset, violations_at_reset,
                    violation_geometry, 2 AS precedence
                FROM adj_state_seeds
                UNION ALL
                SELECT
                    id, version_at_reset, violations_at_reset,
                    violation_geometry, 3 AS precedence
                FROM adj_fix_content
            )
        )
        WHERE rn = 1
    """)


def _load_epoch_snapshots(job):
    """Register both OSM snapshots, scoped to the job's test_area and
    unscoped, and normalize them (see create_epoch_geometry_views)."""
    for read_snapshot, view in (
        (read_reset_snapshot, "osm_geometry"),
        (read_today_snapshot, "osm_geometry_today"),
    ):
        print(f"Reading OSM snapshot for {view}")
        snapshot = read_snapshot(job)
        snapshot.createOrReplaceTempView(f"{view}_unscoped")
        job.apply_test_area_filter(snapshot).createOrReplaceTempView(view)
    create_epoch_geometry_views(job.spark)


def _load_check_run(spark, run_path, state_names, view):
    """Register a daily state-check run's output as view.

    The per-run bundle also contains non-violation subdirectories
    (geometry_mr_fallback, ...), so only the per-name paths are read.
    """
    run_paths = [
        f"{run_path.rstrip('/')}/violation_name={name}" for name in state_names
    ]
    print(f"Reading {view} from {run_paths}")
    spark.read.parquet(*run_paths).createOrReplaceTempView(view)


def _prepare_state_stage(job):
    """Shared setup of the state-seeds and fix-content jobs: ensures the
    violations table exists and registers both OSM snapshots and today's check
    run. Returns the violations table name and the event and state violation
    names."""
    entity_violations_table = job.get_param("entity_violations_table")
    event_names = parse_violation_names(job.get_param("critical_violations"))
    state_names = parse_violation_names(job.get_param("state_violations"))
    create_iceberg_table(
        job.spark,
        entity_violations_table,
        "entity_violations",
    )
    _load_epoch_snapshots(job)
    _load_check_run(
        job.spark,
        job.get_param("todays_violations_path"),
        state_names,
        "todays_violations",
    )
    return entity_violations_table, event_names, state_names


def _write_ops(df, output_path):
    df.write.format("parquet").option("compression", "zstd").mode("overwrite").save(
        output_path
    )


class OSMAdjudicator(SparkSedonaJob):
    """Job 1: the base pass over event-style violations. Identifies features
    to adjudicate by joining violations, fast-forward records, and today's
    OSM-in-Overture-format data.

    Parameters (via get_param):
        entity_violations_table: Fully qualified Iceberg table name for violations
        entity_fast_forward_table: Fully qualified Iceberg table name for fast-forward
        history_table: Fully qualified Iceberg table name for the OSM history table
        reset_snapshot_ds: History tag day (YYYY-MM-DD) of the sprint-reset
            snapshot; read as VERSION AS OF 'ds-<reset_snapshot_ds>'
        osm_geometry_path: Test fallback: geometry_daily-shaped parquet read
            instead of history_table + reset_snapshot_ds
        osm_in_overture_path: S3 path to today's osm_in_overture_format data
        critical_violations: Comma-separated list of critical violation names
        sprint_reset_ds: Sprint reset date (YYYY-MM-DD)
        today_ds: Today's date (YYYY-MM-DD)
        output_path: S3 path for the base-ops output
        test_area: Optional bbox 'min_lon,min_lat,max_lon,max_lat' or
            (MULTI)POLYGON WKT scope for dev runs
    """

    @override
    def execute_job(self):
        entity_violations_table = self.get_param("entity_violations_table")
        entity_fast_forward_table = self.get_param("entity_fast_forward_table")
        osm_in_overture_path = self.get_param("osm_in_overture_path")
        critical_violations = self.get_param("critical_violations")
        sprint_reset_ds = self.get_param("sprint_reset_ds")
        today_ds = self.get_param("today_ds")
        output_path = self.get_param("output_path")

        spark = self.spark

        violations_list = parse_violation_names(critical_violations)

        # Ensure Iceberg tables exist
        create_iceberg_table(
            spark,
            entity_violations_table,
            "entity_violations",
        )
        create_iceberg_table(
            spark,
            entity_fast_forward_table,
            "entity_fast_forward",
        )

        # Read the OSM snapshot at the sprint reset
        print("Reading sprint-reset OSM snapshot")
        self.apply_test_area_filter(read_reset_snapshot(self)).createOrReplaceTempView(
            "osm_geometry"
        )

        # Read today's OSM-in-Overture-format
        print(f"Reading osm_in_overture_format from {osm_in_overture_path}")
        self.apply_test_area_filter(
            spark.read.parquet(osm_in_overture_path)
        ).createOrReplaceTempView("osm_in_overture_format")

        create_reset_geometry_view(spark)

        # Run the base-pass query using managed Iceberg tables directly.
        print("Running base-pass query")
        result_df = run_base_ops(
            spark,
            entity_violations_table,
            entity_fast_forward_table,
            violations_list,
            sprint_reset_ds,
            today_ds,
        )

        count = result_df.count()
        print(f"Base pass identified {count} features to adjudicate")

        _write_ops(result_df, output_path)

        print(f"Base ops written to {output_path}")


class OSMAdjudicatorStateSeeds(SparkSedonaJob):
    """Job 2: state-stage seeds (admin/coastline).

    Parameters (via get_param):
        entity_violations_table: Fully qualified Iceberg table name for violations
        entity_fast_forward_table: Fully qualified Iceberg table name for fast-forward
        history_table: Fully qualified Iceberg table name for the OSM history table
        reset_snapshot_ds: History tag day of the sprint-reset snapshot
        today_snapshot_ds: History tag day of today's snapshot
        osm_geometry_path / osm_geometry_today_path: Test fallbacks:
            geometry_daily-shaped parquet read instead of the history table
        todays_violations_path: S3 path to today's daily check-run output (the
            per-run bundle containing violation_name=<name> subdirectories)
        reset_violations_path: S3 path to the sprint-reset day's daily
            check-run output, laid out like todays_violations_path
        state_violations: Comma-separated state-style violation names
        critical_violations: Comma-separated event-style violation names
        sprint_reset_ds: Sprint reset date (YYYY-MM-DD)
        today_ds: Today's date (YYYY-MM-DD)
        output_path: S3 path for the state-seeds output (ops schema)
        test_area: Optional bbox 'min_lon,min_lat,max_lon,max_lat' or
            (MULTI)POLYGON WKT scope for dev runs
    """

    @override
    def execute_job(self):
        entity_fast_forward_table = self.get_param("entity_fast_forward_table")
        output_path = self.get_param("output_path")
        entity_violations_table, event_names, state_names = _prepare_state_stage(self)
        create_iceberg_table(
            self.spark,
            entity_fast_forward_table,
            "entity_fast_forward",
        )
        _load_check_run(
            self.spark,
            self.get_param("reset_violations_path"),
            state_names,
            "reset_violations",
        )

        seeds_df = run_state_seeds(
            self.spark,
            entity_violations_table,
            entity_fast_forward_table,
            event_names,
            state_names,
            self.get_param("sprint_reset_ds"),
            self.get_param("today_ds"),
        )

        count = seeds_df.count()
        print(f"State stage identified {count} seeds")

        _write_ops(seeds_df, output_path)

        print(f"State seeds written to {output_path}")


class OSMAdjudicatorFixContent(SparkSedonaJob):
    """Job 3: one-hop fix content and the final adjudicator ops.

    Reads the base-ops output (job 1) and the state-seeds output (job 2),
    computes the fix content for the state seeds, and writes the combined ops
    that the merge applies.

    Parameters (via get_param): those of OSMAdjudicatorStateSeeds except
    entity_fast_forward_table, reset_violations_path, sprint_reset_ds and
    today_ds, with output_path the S3 path for the final adjudicator ops, plus:
        base_ops_path: S3 path to the base-ops job output
        state_seeds_path: S3 path to the state-seeds job output
    """

    @override
    def execute_job(self):
        base_ops_path = self.get_param("base_ops_path")
        state_seeds_path = self.get_param("state_seeds_path")
        output_path = self.get_param("output_path")

        spark = self.spark
        entity_violations_table, event_names, state_names = _prepare_state_stage(self)

        print(f"Reading base ops from {base_ops_path}")
        spark.read.parquet(base_ops_path).createOrReplaceTempView("adj_base_ops")
        print(f"Reading state seeds from {state_seeds_path}")
        spark.read.parquet(state_seeds_path).createOrReplaceTempView("adj_state_seeds")

        fix_df = run_fix_content(
            spark, entity_violations_table, event_names, state_names
        )
        _materialize(spark, fix_df, "adj_fix_content")

        ops_df = combine_ops(spark)
        count = ops_df.count()
        print(f"Adjudicator identified {count} features to adjudicate")

        _write_ops(ops_df, output_path)

        print(f"Adjudicator ops written to {output_path}")


class OSMAdjudicatorMerge(SparkSedonaJob):
    """Merges adjudicated features into the final overture_rc output for a single theme/type.

    For features identified by the adjudicator:
    - Uses the sprint-reset version from osm_in_overture_format (features without current violations)
    - Uses today's version for features that have been fixed

    For all other features:
    - Uses today's osm_in_overture_format directly

    Parameters (via get_param):
        adjudicator_output_path: S3 path to the final adjudicator ops
            (`OSMAdjudicatorFixContent` output)
        osm_in_overture_reset_path: S3 path to osm_in_overture_format at sprint reset date for this theme/type.
            If it has no files (e.g. a theme/type newer than the reset), today's path is used instead.
        osm_in_overture_today_path: S3 path to osm_in_overture_format at today for this theme/type
        geoparquet_output_path: S3 path for GeoParquet merged output
        parquet_output_path: S3 path for Parquet merged output
        test_area: Optional bbox 'min_lon,min_lat,max_lon,max_lat' or
            (MULTI)POLYGON WKT scope for dev runs
    """

    @override
    def execute_job(self):
        adjudicator_output_path = self.get_param("adjudicator_output_path")
        osm_reset_path = self.get_param("osm_in_overture_reset_path")
        osm_today_path = self.get_param("osm_in_overture_today_path")
        geoparquet_output_path = self.get_param("geoparquet_output_path")
        parquet_output_path = self.get_param(
            "parquet_output_path", default_value="", is_required=False
        )

        spark = self.spark

        # A theme/type added after the current sprint reset has no reset data yet.
        # Fall back to today's data so the rest of the adjudicator isn't blocked;
        # the merge then emits today's features unchanged until the next reset.
        if not list_files(spark, osm_reset_path):
            print(
                f"Sprint-reset path {osm_reset_path} has no files; "
                f"falling back to today's data at {osm_today_path}"
            )
            osm_reset_path = osm_today_path

        # Read adjudicator ops (IDs to replace)
        adjudicator_df = spark.read.parquet(adjudicator_output_path)
        adjudicator_df.createOrReplaceTempView("adjudicator_ops")

        # Read sprint-reset and today's data for this theme/type
        self.apply_test_area_filter(
            spark.read.parquet(osm_reset_path)
        ).createOrReplaceTempView("osm_reset")
        self.apply_test_area_filter(
            spark.read.parquet(osm_today_path)
        ).createOrReplaceTempView("osm_today")

        # Get common columns for the union, excluding internal debug columns
        internal_cols = {"ext_osm_id", "ext_debug"}
        reset_df = spark.table("osm_reset")
        today_df = spark.table("osm_today")
        common_cols = sorted(
            (set(reset_df.columns) & set(today_df.columns)) - internal_cols
        )
        cols_sql = ", ".join(f"`{c}`" for c in common_cols)

        # Sprint-reset features NOT in adjudicator
        df_reset = spark.sql(f"""
            SELECT {cols_sql}
            FROM osm_reset
            WHERE split(sources[0].record_id, '@')[0] NOT IN (
                SELECT id FROM adjudicator_ops
            )
        """)

        # Today's features IN adjudicator
        df_today = spark.sql(f"""
            SELECT {cols_sql}
            FROM osm_today
            WHERE split(sources[0].record_id, '@')[0] IN (
                SELECT id FROM adjudicator_ops
            )
        """)

        merged_df = df_reset.unionByName(df_today, allowMissingColumns=True)

        from pyspark.sql import functions as F

        # unionByName keeps the reset side's struct field order, and a reset
        # bundle can predate the GeoParquet 1.1 bbox order.
        if "bbox" in merged_df.columns and set(BBOX_FIELDS) == set(
            merged_df.selectExpr("bbox.*").columns
        ):
            merged_df = merged_df.withColumn(
                "bbox",
                F.when(
                    F.isnotnull(F.col("bbox")),
                    F.struct(*[F.col(f"bbox.{f}").alias(f) for f in BBOX_FIELDS]),
                ),
            )

        count = merged_df.count()
        print(f"Merged {count} features")

        if parquet_output_path:
            print(f"Writing Parquet to {parquet_output_path}")
            merged_df.write.format("parquet").option("compression", "zstd").mode(
                "overwrite"
            ).save(parquet_output_path)

        # Convert WKB geometry to GeometryUDT for geoparquet output
        geoparquet_df = merged_df.withColumn(
            "geometry", F.expr("ST_GeomFromWKB(geometry)")
        )

        print(f"Writing to {geoparquet_output_path}")
        geoparquet_df.write.format("geoparquet").option("compression", "zstd").mode(
            "overwrite"
        ).save(geoparquet_output_path)

        print("Adjudicator merge completed successfully")
