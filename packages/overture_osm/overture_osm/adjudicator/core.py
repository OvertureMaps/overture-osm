"""Shared snapshot, violation, and SQL helpers for OSM adjudication."""

from overture_osm.history.core import read_job_osm_snapshot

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
