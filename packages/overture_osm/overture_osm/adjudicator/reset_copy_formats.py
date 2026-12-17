"""Lightweight Spark job that copies staging Parquet to both output paths.

Used on sprint reset days when adjudication is skipped — the staging data is
clean and just needs to be written to the bundle in both the data/ and legacy_data/
locations.
"""

from pyspark.sql import functions as F

from overture_spark.job import SparkSedonaJob
from typing_extensions import override


class ResetCopyFormats(SparkSedonaJob):
    """Reads staging Parquet and writes to both bundle output paths as Parquet.

    Parameters (via get_param):
        input_path: S3 path to staging Parquet for a single theme/type
        geoparquet_output_path: S3 path for primary output
        parquet_output_path: S3 path for parquet output
        test_area: Optional bbox 'min_lon,min_lat,max_lon,max_lat' or
            (MULTI)POLYGON WKT scope for dev runs
    """

    @override
    def execute_job(self):
        input_path = self.get_param("input_path")
        geoparquet_output_path = self.get_param("geoparquet_output_path")
        parquet_output_path = self.get_param("parquet_output_path")

        df = self.apply_test_area_filter(self.spark.read.parquet(input_path))

        # Drop internal debug columns that should not appear in final output
        internal_cols = [c for c in ("ext_osm_id", "ext_debug") if c in df.columns]
        if internal_cols:
            df = df.drop(*internal_cols)

        count = df.count()
        print(f"Read {count} features from {input_path}")

        print(f"Writing Parquet to {parquet_output_path}")
        df.write.format("parquet").option("compression", "zstd").mode("overwrite").save(
            parquet_output_path
        )

        # GeoParquetWriteSupport requires a GeometryUDT column; the ingest bundle
        # stores geometry as WKB binary, so convert before writing.
        geoparquet_df = df.withColumn("geometry", F.expr("ST_GeomFromWKB(geometry)"))
        print(f"Writing GeoParquet to {geoparquet_output_path}")
        geoparquet_df.write.format("geoparquet").option("compression", "zstd").mode(
            "overwrite"
        ).save(geoparquet_output_path)
