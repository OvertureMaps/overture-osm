"""Write- and read-side helpers for the OSM full-history Iceberg table.

The history table stores every version of every OSM entity, including
deleted versions (visible = false). Two flag columns identify the
interesting rows per (type, id):

- is_latest: the newest known version.
- is_last_visible: the newest visible version. This is where geometry is
  materialized for ways and relations. For entities that still exist the
  same row is both is_latest and is_last_visible; for deleted entities the
  is_latest row has visible = false and the is_last_visible row keeps the
  last known geometry (frozen at deletion time).

Common reads:
- OSM snapshot (the latest visible version of every entity): is_latest AND
  visible. `read_osm_snapshot` returns it in geometry_daily shape.
- Deleted entities: is_latest AND NOT visible (geometry available on the
  companion is_last_visible row).

Snapshot tags: after each daily merge the table snapshot is tagged
``ds-YYYY-MM-DD`` for the last applied OSC day (`tag_history_snapshot`), so
consumers read a frozen, named daily state with ``VERSION AS OF`` and never
race a concurrent merge. A missing tag fails fast (Iceberg: "Cannot find
snapshot with reference name"), which is the freshness contract.

Date contract: the history DAG run for day D merges OSC day D-1 and tags the
result ``ds-{D-1}``, so a consumer running for day D reads
``VERSION AS OF 'ds-{D-1}'``.

Geometry note: geometry for a last-visible way/relation version is built
from the *last-visible* coordinates of its member nodes/ways, not from a
strict as-of-timestamp temporal resolution. For entities deleted together
in one changeset (the common case, e.g. a demolished building) this is
exact; for entities whose members changed after the entity's last visible
version it is an approximation.
"""

from datetime import datetime, timedelta

from overture_spark.test_area import area_intersects_sql
from overture_spark.iceberg.schema import get_spark_schema

from overture_osm.history.tags import (
    HISTORY_TAG_PREFIX as HISTORY_TAG_PREFIX,
)
from overture_osm.history.tags import history_tag_name

HISTORY_TAG_RETAIN_DAYS = 30

# Data columns shared by the OSC parquet schema and the history table
# (excludes type and the derived flag/geometry columns).
HISTORY_DATA_COLUMNS = [
    "id",
    "version",
    "visible",
    "timestamp",
    "changeset",
    "uid",
    "user",
    "tags",
    "lat",
    "lon",
    "refs",
    "members",
    "latest_ts",
]

# Full history table column order, derived from the registered core schema.
HISTORY_TABLE_COLUMNS = [field.name for field in get_spark_schema("osm_history").fields]


def create_history_rows_view(spark, source_view: str, osm_type: str, result_view: str):
    """Normalize raw full-history planet parquet rows into history-table shape.

    Reads one OSM type from the converted history planet parquet (see the
    pbf-to-parquet ECS task), normalizes column names/types, and computes the
    is_latest / is_last_visible flags with window functions over (id).

    Args:
        spark: Active Spark session.
        source_view: View over the raw history parquet (all types, with the
            hive partition column `type`).
        osm_type: One of "node", "way", "relation".
        result_view: Name of the temp view to create.
    """
    spark.sql(f"""
        SELECT
            *,
            version = MAX(version) OVER (PARTITION BY id) AS is_latest,
            COALESCE(
                visible
                AND version = MAX(IF(visible, version, NULL)) OVER (PARTITION BY id),
                FALSE
            ) AS is_last_visible
        FROM (
            SELECT
                id,
                type,
                CAST(version AS INT) AS version,
                COALESCE(visible, TRUE) AS visible,
                timestamp,
                changeset,
                CAST(uid AS BIGINT) AS uid,
                user,
                tags,
                lat,
                lon,
                nds.ref AS refs,
                members,
                timestamp AS latest_ts
            FROM {source_view}
            WHERE type = {osm_type!r}
        )
        """).createOrReplaceTempView(result_view)


def dedup_osc_versions(spark, osc_view: str, result_view: str):
    """Deduplicate OSC rows to one row per (type, id, version).

    Unlike `osc_dedup()` in osm_geometry (which keeps only the latest version
    per entity), this keeps every distinct version so the full history is
    preserved. Duplicate (type, id, version) rows across OSC bundles are
    collapsed, preferring the newest timestamp (and delete ops on ties, since
    a delete carries no data to lose). Adds `visible` = (op <> 'delete').
    """
    spark.sql(f"""
        SELECT
            id,
            type,
            CAST(version AS INT) AS version,
            op <> 'delete' AS visible,
            timestamp,
            changeset,
            CAST(uid AS BIGINT) AS uid,
            user,
            tags,
            lat,
            lon,
            refs,
            members,
            latest_ts
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY type, id, version
                    ORDER BY timestamp DESC, (op = 'delete') DESC
                ) AS rn
            FROM {osc_view}
        )
        WHERE rn = 1
        """).createOrReplaceTempView(result_view)


def create_osc_history_rows_view(
    spark, osc_rows_view: str, history_table: str, osm_type: str, result_view: str
):
    """Shape deduped OSC rows of one type into history rows with flags.

    Flags are computed against both the incoming batch and the current table
    state so that application is idempotent and safe against out-of-order
    replays:

    - is_latest: the row is the newest version in the batch AND not older
      than the version currently flagged is_latest in the table.
    - is_last_visible: the row is the newest visible version in the batch AND
      not older than the version currently flagged is_last_visible.

    This view must be evaluated AFTER `merge_demote_flags()` has run for the
    same batch (Spark evaluates views lazily, so simply run the demote merge
    before the merge that consumes this view). After demotion, rows superseded
    by the batch have lost their flags, so the guards resolve correctly for
    the normal, re-run, and out-of-order cases alike.
    """
    data_columns = ", ".join(f"o.{c}" for c in HISTORY_DATA_COLUMNS)
    spark.sql(f"""
        SELECT
            {data_columns},
            o.type,
            (
                o.version = m.max_version
                AND o.version >= COALESCE(el.version, -1)
            ) AS is_latest,
            COALESCE(
                o.visible
                AND o.version = m.max_visible_version
                AND o.version >= COALESCE(ev.version, -1),
                FALSE
            ) AS is_last_visible
        FROM (SELECT * FROM {osc_rows_view} WHERE type = {osm_type!r}) o
        JOIN (
            SELECT
                id,
                MAX(version) AS max_version,
                MAX(IF(visible, version, NULL)) AS max_visible_version
            FROM {osc_rows_view}
            WHERE type = {osm_type!r}
            GROUP BY id
        ) m
        ON o.id = m.id
        LEFT JOIN (
            SELECT id, version FROM {history_table}
            WHERE type = {osm_type!r} AND is_latest
        ) el
        ON o.id = el.id
        LEFT JOIN (
            SELECT id, version FROM {history_table}
            WHERE type = {osm_type!r} AND is_last_visible
        ) ev
        ON o.id = ev.id
        """).createOrReplaceTempView(result_view)


def merge_demote_flags(spark, history_table: str, osc_rows_view: str, osm_type: str):
    """Demote is_latest / is_last_visible on rows superseded by an OSC batch.

    The source is pre-aggregated to one row per id (Iceberg MERGE requires
    source cardinality <= 1 per matched target row). A row loses is_latest if
    the batch contains a strictly newer version, and loses is_last_visible
    (and its geometry) only if the batch contains a strictly newer VISIBLE
    version — a bare delete keeps the old last-visible row and its geometry
    frozen. Equal versions (idempotent re-runs) keep their flags.
    """
    spark.sql(f"""
        MERGE INTO {history_table} t
        USING (
            SELECT
                id,
                MAX(version) AS max_version,
                MAX(IF(visible, version, NULL)) AS max_visible_version
            FROM {osc_rows_view}
            WHERE type = {osm_type!r}
            GROUP BY id
        ) s
        ON t.id = s.id AND t.type = {osm_type!r} AND (t.is_latest OR t.is_last_visible)
        WHEN MATCHED THEN UPDATE SET
            t.is_latest = CASE
                WHEN s.max_version > t.version THEN FALSE
                ELSE t.is_latest
            END,
            t.is_last_visible = CASE
                WHEN s.max_visible_version > t.version THEN FALSE
                ELSE t.is_last_visible
            END,
            t.geometry = CASE
                WHEN t.is_last_visible AND s.max_visible_version > t.version THEN NULL
                ELSE t.geometry
            END
        """).collect()


def merge_append_versions(spark, history_table: str, rows_view: str, osm_type: str):
    """Insert (or refresh, on re-runs) OSC batch rows into the history table.

    Matches on (type, id, version): unmatched rows are inserted, matched rows
    (re-runs) have their data and flags refreshed. Geometry is never written
    here — it is left NULL on insert and untouched on update; the follow-up
    `merge_update_geometry()` populates it on last-visible rows.
    """
    update_columns = [c for c in HISTORY_DATA_COLUMNS if c not in ("id", "version")]
    update_set = ",\n            ".join(
        f"t.{c} = s.{c}" for c in update_columns + ["is_latest", "is_last_visible"]
    )
    insert_columns = ", ".join(HISTORY_TABLE_COLUMNS)
    insert_values = ", ".join(
        "NULL" if c == "geometry" else f"s.{c}" for c in HISTORY_TABLE_COLUMNS
    )
    spark.sql(f"""
        MERGE INTO {history_table} t
        USING (SELECT * FROM {rows_view} WHERE type = {osm_type!r}) s
        ON t.id = s.id AND t.type = {osm_type!r} AND t.version = s.version
        WHEN MATCHED THEN UPDATE SET
            {update_set}
        WHEN NOT MATCHED THEN INSERT ({insert_columns})
        VALUES ({insert_values})
        """).collect()


def merge_update_geometry(spark, history_table: str, geometry_view: str, osm_type: str):
    """Write freshly built geometry onto last-visible rows.

    The source view must have one row per id with columns: id, latest_ts, and
    geom (a Sedona geometry; converted to WKB here). Only rows currently
    flagged is_last_visible are touched, so demoted historical versions and
    frozen deleted-entity geometry are never overwritten.
    """
    spark.sql(f"""
        MERGE INTO {history_table} t
        USING (
            SELECT id, latest_ts, ST_AsBinary(geom) AS geometry
            FROM {geometry_view}
        ) s
        ON t.id = s.id AND t.type = {osm_type!r} AND t.is_last_visible
        WHEN MATCHED THEN UPDATE SET
            t.geometry = s.geometry,
            t.latest_ts = GREATEST(t.latest_ts, s.latest_ts)
        """).collect()


def select_osc_bundles_to_apply(
    bundles: list[dict[str, str]], last_osc_date: str | None
) -> list[dict[str, str]]:
    """Select which dated OSC bundles to merge, healing gaps automatically.

    Given the bundles the DAG collected (each a dict with "date" YYYY-MM-DD
    and "uri") and the table's last-applied-day watermark, returns the
    bundles strictly after the watermark in date order — every missing day
    since the watermark, not just yesterday. Returns [] when the table is
    already up to date.

    Raises ValueError when the history cannot be advanced contiguously:
    - the watermark is unset (table not bootstrapped by a watermark-aware
      job),
    - the day after the watermark is not among the bundles (gap older than
      the DAG's collection window),
    - or the selected bundles themselves skip a day.
    In all three cases run dataset_osm_history_reset_dag to re-baseline.
    """
    if last_osc_date is None:
        raise ValueError(
            "History table has no last-OSC-date watermark; run "
            "dataset_osm_history_reset_dag to (re)bootstrap it."
        )
    watermark = datetime.strptime(last_osc_date, "%Y-%m-%d").date()

    selected = sorted(
        (b for b in bundles if _parse_date(b["date"]) > watermark),
        key=lambda b: b["date"],
    )
    if not selected:
        return []

    expected = watermark
    for bundle in selected:
        expected += timedelta(days=1)
        if _parse_date(bundle["date"]) != expected:
            raise ValueError(
                f"OSC continuity gap: table is at {last_osc_date} but day "
                f"{expected.isoformat()} is missing from the collected bundles "
                f"(have {[b['date'] for b in selected]}). The gap exceeds the "
                "collection window; run dataset_osm_history_reset_dag."
            )
    return selected


def _parse_date(ds: str):
    return datetime.strptime(ds, "%Y-%m-%d").date()


# Iceberg table property holding the last OSC day (YYYY-MM-DD) applied to the
# table. Days up to and including this date are fully merged.
LAST_OSC_DATE_PROPERTY = "overture.osm.last_osc_date"

# Iceberg tags: after each successful merge/bootstrap the table snapshot is
# tagged for its last applied OSC day, giving consumers a frozen, named daily
# state (read with `VERSION AS OF 'ds-YYYY-MM-DD'`). Tag existence doubles as
# the "is day D available?" signal. A run that heals multiple missing days
# merges them one at a time and tags each, so every applied day has a tag.


def history_as_of(history_table: str, ds: str) -> str:
    """FROM-clause table reference pinned to the tag for OSC day ds.

    For SQL readers of a single frozen day. Jobs that read two days of the
    same table must use `read_history_at_tag` / `read_osm_snapshot` instead.
    """
    return f"{history_table} VERSION AS OF '{history_tag_name(ds)}'"


def geometry_in_test_area_sql(test_area: str, geometry_expr: str) -> str:
    """SQL predicate: geometry_expr intersects the test area.

    `area_intersects_sql` from `overture_spark.test_area`, except that a NULL
    geometry does not pass: on the history table that is every relation that
    has none, planet-wide. An empty geometry does not pass either.

    As in the shared predicate, an invalid geometry does not fail the query.
    With a WKT area it passes when its envelope intersects the area, so one
    just outside the area can pass too.

    Args:
        test_area: Validated bbox or (MULTI)POLYGON WKT.
        geometry_expr: SQL expression that evaluates to a Sedona geometry.
    """
    return (
        f"({geometry_expr} IS NOT NULL "
        f"AND {area_intersects_sql(test_area, geometry_expr)})"
    )


def tag_history_snapshot(
    spark, table_name: str, ds: str, retain_days: int = HISTORY_TAG_RETAIN_DAYS
):
    """Tag the table's current snapshot as the frozen state through day ds.

    CREATE OR REPLACE makes tagging idempotent across re-runs: a retried day
    re-tags the same ds, and a no-op merge can re-assert the watermark day's
    tag. Retention bounds how long tagged snapshots block expire-snapshots
    cleanup.
    """
    spark.sql(
        f"ALTER TABLE {table_name} "
        f"CREATE OR REPLACE TAG `{history_tag_name(ds)}` "
        f"RETAIN {int(retain_days)} DAYS"
    ).collect()


def history_tag_exists(spark, table_name: str, ds: str) -> bool:
    """Return whether the table already has the tag for an OSC day."""
    tag_name = history_tag_name(ds)
    refs = spark.sql(f"SELECT name FROM {table_name}.refs WHERE type = 'TAG'").collect()
    return any(row["name"] == tag_name for row in refs)


def tag_history_snapshot_if_missing(
    spark,
    table_name: str,
    ds: str,
    retain_days: int = HISTORY_TAG_RETAIN_DAYS,
) -> None:
    """Create a daily tag only when it does not already exist."""
    if not history_tag_exists(spark, table_name, ds):
        tag_history_snapshot(spark, table_name, ds, retain_days)


def drop_all_history_tags(spark, table_name: str):
    """Drop every tag on the history table.

    Used when re-baselining (bootstrap/reset): existing tags pin pre-reset
    snapshots whose contents no longer relate to their ds names.
    """
    refs = spark.sql(f"SELECT name FROM {table_name}.refs WHERE type = 'TAG'").collect()
    for row in refs:
        spark.sql(f"ALTER TABLE {table_name} DROP TAG `{row['name']}`").collect()


def get_last_osc_date(spark, table_name) -> str | None:
    """Return the last OSC day (YYYY-MM-DD) applied to the history table.

    Returns None when the property is unset (table never bootstrapped by a
    watermark-aware job).
    """
    rows = spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()
    props = {row["key"]: row["value"] for row in rows}
    val = props.get(LAST_OSC_DATE_PROPERTY)
    return str(val) if val is not None else None


def set_last_osc_date(spark, table_name, last_osc_date: str):
    """Stamp the last applied OSC day on the history table.

    The stamp is a separate Iceberg commit from the data merge and from the
    day's tag, which the OSC job writes first; if a job dies before the
    stamp, the next run simply re-applies the last day (merges are
    idempotent) and re-tags it.
    """
    # Validate the format before splicing into SQL.
    datetime.strptime(last_osc_date, "%Y-%m-%d")
    spark.sql(
        f"ALTER TABLE {table_name} SET TBLPROPERTIES "
        f"('{LAST_OSC_DATE_PROPERTY}' = '{last_osc_date}')"
    ).collect()


def unset_last_osc_date(spark, table_name: str) -> None:
    """Remove the OSC watermark before replacing a history table."""
    spark.sql(
        f"ALTER TABLE {table_name} UNSET TBLPROPERTIES IF EXISTS "
        f"('{LAST_OSC_DATE_PROPERTY}')"
    ).collect()


# Read side: the OSM snapshot as of a tagged day, in geometry_daily shape.

OSM_SNAPSHOT_COLUMNS = [
    "id",
    "version",
    "timestamp",
    "uid",
    "user",
    "changeset",
    "tags",
    "lat",
    "lon",
    "refs",
    "members",
    "latest_ts",
    "geometry",
    "type",
]


OSM_SNAPSHOT_FILTER = "is_latest AND visible"

# `user` and `timestamp` are backticked: with ANSI reserved keywords enforced
# (spark.sql.ansi.enabled + spark.sql.ansi.enforceReservedKeywords) a bare
# `user` parses as the current_user() keyword function.
# strict readers of history-derived parquet expect BIGINT.
OSM_SNAPSHOT_SELECT_EXPRS = [
    "id",
    "CAST(version AS BIGINT) AS version",
    "`timestamp`",
    "uid",
    "`user`",
    "changeset",
    "tags",
    "lat",
    "lon",
    "refs",
    "members",
    "latest_ts",
    "CASE WHEN type = 'node'"
    " THEN ST_AsBinary(ST_ReducePrecision(ST_Point(lon, lat), 7))"
    " ELSE geometry END AS geometry",
    "type",
]


def osm_snapshot_from_history(history_df):
    """Project history rows (one tagged day) into the OSM snapshot shape."""
    return history_df.where(OSM_SNAPSHOT_FILTER).selectExpr(*OSM_SNAPSHOT_SELECT_EXPRS)


def read_history_at_tag(spark, history_table: str, ds: str):
    """Raw history table rows as of the tag for day ds.

    Reads through the DataFrame API with the Iceberg `tag` read option rather
    than SQL `VERSION AS OF`: Iceberg's SparkTable compares equal by name only,
    so two `VERSION AS OF` reads of the same table at different tags produce
    indistinguishable logical plans and Spark's cache manager substitutes a
    persisted DataFrame derived from one tag into a same-shaped query over the
    other. The `tag` option is part of the relation and keeps them distinct.
    """
    return spark.read.option("tag", history_tag_name(ds)).table(history_table)


def read_osm_snapshot(
    spark,
    input_path: str | None = None,
    history_table: str | None = None,
    ds: str | None = None,
):
    """Load the OSM snapshot as of a day as a DataFrame."""
    history_table = history_table or None
    input_path = input_path or None
    ds = ds or None
    if history_table is not None and input_path is not None:
        raise ValueError("Pass either history_table or input_path, not both.")
    if history_table is not None:
        if ds is None:
            raise ValueError("ds is required when reading from history_table.")
        return osm_snapshot_from_history(read_history_at_tag(spark, history_table, ds))
    if input_path is not None:
        return spark.read.parquet(input_path.rstrip("/"))
    raise ValueError("One of history_table (with ds) or input_path is required.")


def read_job_osm_snapshot(
    job, path_param: str = "input_path", ds_param: str = "snapshot_ds"
):
    """Load a job's OSM input from its params via `read_osm_snapshot`."""
    return read_osm_snapshot(
        job.spark,
        input_path=job.get_param(path_param, is_required=False),
        history_table=job.get_param("history_table", is_required=False),
        ds=job.get_param(ds_param, is_required=False),
    )
