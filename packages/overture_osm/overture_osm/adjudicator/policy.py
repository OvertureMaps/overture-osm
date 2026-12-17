"""Spark SQL policy for base, state-seed, and fix-content adjudication."""

from overture_osm.adjudicator.core import (
    OPS_VERSION_FORMAT,
    _create_today_guard_views,
    _fast_forward_sql,
    _materialize,
    _sql_name_list,
)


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
