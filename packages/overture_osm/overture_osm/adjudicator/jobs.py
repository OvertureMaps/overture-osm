"""Spark job entry points for OSM adjudicator stages."""

from overture_spark.iceberg.tables import create_iceberg_table
from overture_spark.job import SparkSedonaJob
from typing_extensions import override

from overture_osm.adjudicator.core import (
    _materialize,
    create_epoch_geometry_views,
    create_reset_geometry_view,
    parse_violation_names,
    read_reset_snapshot,
    read_today_snapshot,
)
from overture_osm.adjudicator.merge import combine_ops
from overture_osm.adjudicator.policy import (
    run_base_ops,
    run_fix_content,
    run_state_seeds,
)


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
