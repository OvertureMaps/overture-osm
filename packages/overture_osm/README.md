# overture-osm

[![PyPI](https://img.shields.io/pypi/v/overture-osm.svg)](https://pypi.org/project/overture-osm/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-osm.svg)](https://pypi.org/project/overture-osm/)

Common SparkSQL helper functions for converting OSM data to Overture format, plus the prompts and SQL builders for the OSM name vandalism check.

Shared by `overture_base`, `overture_buildings`, and other theme packages that process [OpenStreetMap](https://www.openstreetmap.org) data. Moved from `tf-data-platform`'s `overture_osm` module; the import path `overture_osm.osm_common` is unchanged.

## Modules

- `overture_osm.osm_common`: functions that return SparkSQL strings for OSM-to-Overture conversion (names, heights, surfaces, elevation, sources, bbox, lifecycle-prefix deletion checks) and `OvertureNameSpace`, the UUID v3 namespaces per theme. It uses `overture-core`'s `strings_sql` and `uuids_sql`, and re-exports `bbox_from_geometry_sql` from `overture-spark`.
- `overture_osm.name_vandalism`: the Bedrock prompts (`SYSTEM_PROMPT`, `LANGUAGE_DETECTION_PROMPT`) and the Athena/Trino SQL builders (`get_raw_inference_cte`, `get_json_parse_expression`, `get_language_detection_ctes`) the name vandalism check DAG runs. The strings are pinned byte for byte by tests, so any edit is a deliberate change. Table names, S3 paths, thresholds and task functions stay in the DAG.
- `overture_osm.history.tags`: `HISTORY_TAG_PREFIX` and `history_tag_name(ds)`, the `ds-YYYY-MM-DD` tag name for the OSM history Iceberg table state through an OSC day. `history_tag_name` raises `ValueError` unless `ds` is a zero-padded calendar date. Standard library only.
- `overture_osm.history_tags`: compatibility shim for the published `HISTORY_TAG_PREFIX` and `history_tag_name` import path.
- `overture_osm.pbf_to_parquet`: `PbfToParquetJob`, a `runner-python` job that converts an OSM PBF file on S3 to parquet on S3. It replaces `containers/pbf-to-parquet/run.sh` in `tf-data-platform`. Standard library only.
- `overture_osm.history.core` and `overture_osm.history.geometry`: OSM history table, snapshot, merge, and geometry helpers.
- `overture_osm.history.bootstrap`, `overture_osm.history.osc`, `overture_osm.history.export`, `overture_osm.history.fix_way_geometry`, and `overture_osm.history.osc_collect`: Spark job entry points for history bootstrap, OSC merge, snapshot export, way-geometry repair, and OSC collection.
- `overture_osm.adjudicator.core`, `overture_osm.adjudicator.policy`, `overture_osm.adjudicator.jobs`, and `overture_osm.adjudicator.merge`: adjudication snapshot helpers, policy queries, Spark jobs, and output merge.
- `overture_osm.adjudicator.reset_copy_formats` and `overture_osm.reset_copy_formats`: reset-copy output format support.


## PbfToParquetJob

Runner contract: the runner instantiates the class with no arguments and calls `run(params)`. `params` is a JSON object with two keys:

```json
{"input_s3_path": "s3://bucket/path/file.osm.pbf", "output_s3_path": "s3://bucket/output/"}
```

The job copies the PBF into the working directory with `s5cmd cp` (PBF files are read serially, so local disk is much faster than reading from S3), then runs `osm-pbf-parquet --input <file name> --output <output_s3_path>`. A non-zero exit from either command fails the job. Command output is streamed to the log as it arrives. The downloaded file is left in place, as `run.sh` did.

Tools expected on `PATH`:

- `s5cmd`: in `runner-python` 1.0.0 and later.
- `osm-pbf-parquet`: in `runner-python` 1.1.0 and later.

Set `AWS_ENDPOINT_URL` to point `s5cmd` at another endpoint (for example localstack in tests). It is passed as `--endpoint-url`, because `s5cmd` does not read the variable itself.

## Install

```sh
pip install overture-osm
```

Consumers should pin a compatible range, for example `overture-osm>=1.0.0,<2.0.0`.

## Development

```sh
uv sync --extra dev
uv run pytest -v --cov
```

The history, adjudicator, and geometry Spark tests evaluate generated SQL and Iceberg behavior in a local Spark session, so they need JDK 17 on the machine, the version CI installs.
