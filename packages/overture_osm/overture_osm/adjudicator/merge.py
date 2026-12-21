"""Combines adjudicator outputs and merges them into bundle formats."""

from overture_spark.bbox import BBOX_FIELDS
from overture_spark.hadoop_fs import list_files
from overture_spark.job import SparkSedonaJob
from typing_extensions import override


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
