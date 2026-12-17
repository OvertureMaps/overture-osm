from unittest.mock import MagicMock, patch

from overture_osm.adjudicator.reset_copy_formats import ResetCopyFormats


@patch("overture_osm.adjudicator.reset_copy_formats.F.expr")
def test_reset_copy_formats_writes_parquet_and_geoparquet(mock_expr):
    mock_expr.side_effect = lambda expression: expression
    job = ResetCopyFormats()
    spark = MagicMock()
    job.spark = spark
    job.result = MagicMock()
    job.result.params = {
        "input_path": "s3a://bucket/staging",
        "geoparquet_output_path": "s3a://bucket/geo",
        "parquet_output_path": "s3a://bucket/parquet",
    }

    source = MagicMock()
    source.columns = ["id", "geometry", "ext_osm_id", "ext_debug"]
    source.count.return_value = 2
    source.drop.return_value = source
    source.withColumn.return_value = source
    job.apply_test_area_filter = MagicMock(return_value=source)
    spark.read.parquet.return_value = source

    job.execute_job()

    job.apply_test_area_filter.assert_called_once_with(source)
    source.drop.assert_called_once_with("ext_osm_id", "ext_debug")
    mock_expr.assert_called_once_with("ST_GeomFromWKB(geometry)")
    source.write.format.assert_any_call("parquet")
    source.write.format.assert_any_call("geoparquet")


def test_reset_copy_formats_top_level_shim():
    from overture_osm.adjudicator.reset_copy_formats import (
        ResetCopyFormats as AdjudicatorResetCopyFormats,
    )
    from overture_osm.reset_copy_formats import (
        ResetCopyFormats as CompatibilityResetCopyFormats,
    )

    assert CompatibilityResetCopyFormats is AdjudicatorResetCopyFormats
