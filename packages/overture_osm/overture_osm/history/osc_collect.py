"""Download a single day of OSC (OpenStreetMap Change) data."""

from overture_spark.job import SparkSedonaJob
from typing_extensions import override

from overture_osm.history import geometry


class OSMOscCollect(SparkSedonaJob):
    """Download one day of OSC (OpenStreetMap Change) data.

    Downloads a single OSC file for a given publish date and writes the
    result to ``output_path``.

    Due to the OSC replication model, ``publish_date=D`` fetches the
    changeset representing changes on ``D-1``.

    Parameters
    ----------
    output_path : str
        S3 path to write the downloaded OSC parquet data, e.g.
        ``s3://bucket/datasets/provider=osm/resource=osc/version=2024-01-01/run=xxx/data``
    publish_date : str
        OSC replication publish date (YYYY-MM-DD).
    """

    @override
    def execute_job(self):
        output_path = self.get_param("output_path")
        publish_date = self.get_param("publish_date")

        geometry.download_daily_osc_data(
            self.spark,
            publish_date=publish_date,
            target_path=output_path,
            include_ds_partition=False,
        )
