"""Convert an OSM PBF file on S3 to parquet on S3.

Replaces ``containers/pbf-to-parquet/run.sh`` from tf-data-platform. The class follows the
``runner-python`` contract: it is instantiated with no arguments and ``run`` receives the job
parameters as a JSON string.

Expects ``s5cmd`` and ``osm-pbf-parquet`` on ``PATH`` (both ship in the runner image), and has no
third-party Python dependencies.
"""

from __future__ import annotations

import json
import os
import posixpath
import subprocess
from collections.abc import Sequence

try:
    import resource
except ImportError:  # not available on Windows
    resource = None


class PbfToParquetJob:
    """Copy a PBF from S3 into the working directory, then run ``osm-pbf-parquet`` on it.

    Params (JSON object): ``input_s3_path`` and ``output_s3_path``.

    The copy comes first because PBF files are read serially, which is much faster from local
    disk than through the converter's own S3 reads.
    """

    def run(self, params: str) -> None:
        input_s3_path, output_s3_path = self._parse_params(params)
        filename = posixpath.basename(input_s3_path.rstrip("/"))
        if not filename:
            raise ValueError(f"input_s3_path has no file name: {input_s3_path!r}")

        print("Configuration:", flush=True)
        print(f"  input_s3_path: {input_s3_path}", flush=True)
        print(f"  output_s3_path: {output_s3_path}", flush=True)

        print("Downloading PBF file...", flush=True)
        self._stream(self._copy_command(input_s3_path, filename))
        print(f"Downloaded PBF file ({os.path.getsize(filename)} bytes)", flush=True)

        print("Running PBF to parquet conversion...", flush=True)
        self._stream(
            ["osm-pbf-parquet", "--input", filename, "--output", output_s3_path]
        )
        print("Completed PBF to parquet conversion", flush=True)
        self._log_resource_usage()

    @staticmethod
    def _parse_params(params: str) -> tuple[str, str]:
        try:
            parsed = json.loads(params)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"params is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("params must be a JSON object")
        values = []
        for key in ("input_s3_path", "output_s3_path"):
            value = parsed.get(key)
            if not isinstance(value, str) or not value:
                raise ValueError(
                    f"params.{key} is required and must be a non-empty string"
                )
            values.append(value)
        return values[0], values[1]

    @staticmethod
    def _copy_command(input_s3_path: str, filename: str) -> list[str]:
        command = ["s5cmd"]
        # s5cmd does not read AWS_ENDPOINT_URL itself. Only set when testing against localstack.
        endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
        if endpoint_url is not None and endpoint_url != "":
            command += ["--endpoint-url", endpoint_url]
        return command + ["cp", input_s3_path, f"./{filename}"]

    @staticmethod
    def _stream(command: Sequence[str]) -> None:
        """Run a command, echoing its output line by line, and raise on a non-zero exit."""
        with subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
        ) as process:
            if process.stdout is not None:
                for line in process.stdout:
                    print(line, end="", flush=True)
        if process.returncode != 0:
            raise subprocess.CalledProcessError(process.returncode, list(command))

    @staticmethod
    def _log_resource_usage() -> None:
        """Peak memory and CPU time of the finished child processes, in place of `time -v`."""
        if resource is None:
            return
        getrusage = getattr(resource, "getrusage")
        rusage_children = getattr(resource, "RUSAGE_CHILDREN")
        usage = getrusage(rusage_children)
        # ru_maxrss is KiB on Linux.
        print(
            f"Resource usage: max RSS {usage.ru_maxrss / 1024:.0f} MiB, "
            f"user CPU {usage.ru_utime:.0f}s, system CPU {usage.ru_stime:.0f}s",
            flush=True,
        )


__all__ = ["PbfToParquetJob"]
