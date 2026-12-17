"""Tests for the OSMOscCollect Spark job.

Mocks the OSC download and verifies that the job calls it with the right
arguments.
"""

from unittest.mock import MagicMock, patch


class TestOSMOscCollect:
    """Tests for OSMOscCollect.execute_job."""

    def _make_job(self, params):
        from overture_osm.history.osc_collect import OSMOscCollect

        job = OSMOscCollect()
        job.spark = MagicMock()
        job.result = MagicMock()
        job.result.params = params
        return job

    @patch("overture_osm.history.geometry.download_daily_osc_data")
    def test_execute_calls_download(self, mock_download):
        params = {
            "output_path": "s3a://bucket/osc/data",
            "publish_date": "2026-03-27",
        }
        job = self._make_job(params)

        job.execute_job()

        mock_download.assert_called_once_with(
            job.spark,
            publish_date="2026-03-27",
            target_path="s3a://bucket/osc/data",
            include_ds_partition=False,
        )

    @patch("overture_osm.history.geometry.download_daily_osc_data")
    def test_s3_prefix_replaced(self, mock_download):
        """get_param replaces s3:// with s3a://."""
        params = {
            "output_path": "s3://bucket/osc/data",
            "publish_date": "2026-03-27",
        }
        job = self._make_job(params)

        job.execute_job()

        _, kwargs = mock_download.call_args
        assert kwargs["target_path"] == "s3a://bucket/osc/data"
