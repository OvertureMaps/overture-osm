# overture-osm

[![PyPI](https://img.shields.io/pypi/v/overture-osm.svg)](https://pypi.org/project/overture-osm/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-osm.svg)](https://pypi.org/project/overture-osm/)

Common SparkSQL helper functions for converting OSM data to Overture format, plus the prompts and SQL builders for the OSM name vandalism check.

Shared by `overture_base`, `overture_buildings`, and other theme packages that process [OpenStreetMap](https://www.openstreetmap.org) data. Moved from `tf-data-platform`'s `overture_osm` module; the import path `overture_osm.osm_common` is unchanged.

## Modules

- `overture_osm.osm_common`: functions that return SparkSQL strings for OSM-to-Overture conversion (names, heights, surfaces, elevation, sources, bbox, lifecycle-prefix deletion checks) and `OvertureNameSpace`, the UUID v3 namespaces per theme. It uses `overture-core`'s `strings_sql` and `uuids_sql`.
- `overture_osm.name_vandalism`: the Bedrock prompts (`SYSTEM_PROMPT`, `LANGUAGE_DETECTION_PROMPT`) and the Athena/Trino SQL builders (`get_raw_inference_cte`, `get_json_parse_expression`, `get_language_detection_ctes`) the name vandalism check DAG runs. The strings are pinned byte for byte by tests, so any edit is a deliberate change. Table names, S3 paths, thresholds and task functions stay in the DAG.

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

The `osm_names` and `osm_elevation` tests evaluate the generated SQL in a local Spark session, so they need JDK 17 on the machine, the version CI installs.
