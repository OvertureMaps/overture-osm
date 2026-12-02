![overture-osm: OSM-to-Overture helpers for the data platform](docs/assets/hero.svg)

[![Test Python](https://github.com/OvertureMaps/overture-osm/actions/workflows/test_python.yml/badge.svg?branch=main)](https://github.com/OvertureMaps/overture-osm/actions/workflows/test_python.yml)
[![Lint](https://github.com/OvertureMaps/overture-osm/actions/workflows/lint.yml/badge.svg?branch=main)](https://github.com/OvertureMaps/overture-osm/actions/workflows/lint.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-4051CC?labelColor=001A39)](.python-version)
[![uv](https://img.shields.io/badge/managed%20with-uv-0EC1BD?labelColor=001A39)](https://docs.astral.sh/uv/)
[![Ruff](https://img.shields.io/badge/lint-ruff-0EC1BD?labelColor=001A39)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/license-MIT-05A5AF?labelColor=001A39)](LICENSE)

Code for turning raw [OpenStreetMap](https://www.openstreetmap.org) (OSM) data into a versioned internal dataset for Overture. This repo is the OSM home that [RFD 102](https://github.com/OvertureMaps/rfd/discussions/102) carves out of tf-data-platform.

A monorepo of independently versioned, independently published Python packages. Each directory under [`packages/`](packages) with a `pyproject.toml` and a `tests/` directory is one package.

## Packages

| Package | Description | PyPI |
| --- | --- | --- |
| [`overture_osm`](packages/overture_osm) | SparkSQL helpers that convert OSM data to Overture form, plus the prompts and SQL builders for the OSM name vandalism check. | [![PyPI](https://img.shields.io/pypi/v/overture-osm?color=4051CC&labelColor=001A39)](https://pypi.org/project/overture-osm/) |

## What lives here (and what doesn't)

Libraries for handling OSM data: code that runs the same under Airflow, ECS, Spark or a laptop. Each package is published to PyPI and consumed as a pinned version. OSM-specific data checks belong here too, as they are ported.

Does not belong here:

- DAGs, schedules and cloud topology: those live in the orchestration repos.
- Generic data checks that apply to every theme: those live in overture-checks.
- Infrastructure as code and deployment config.
- Anything consumed via a git ref. Downstream consumption is published packages only.

Not yet ported from tf-data-platform, and tracked as follow-ups: the OSM history utilities in `omf`, the OSM-specific checks, and the PBF-to-Parquet container.

## CI

- PR: [Test Python](.github/workflows/test_python.yml) (pytest with a 95% coverage gate, then build and `twine check`) and [Lint](.github/workflows/lint.yml) (ruff format and check) cover every package that matches the shape above. DCO and PR title checks come from the org-level [Overture PR Checks](https://github.com/OvertureMaps/.github/blob/main/docs/pull-request-checks.md).
- Merge to main: [Publish Python Packages](.github/workflows/publish_packages.yml) releases each changed package. PR titles must be Conventional Commits because PRs are squash-merged and the title decides the version bump.

## Local development

Requires [uv](https://docs.astral.sh/uv/), Python 3.11+, and a JDK (Java 17 works) for the Spark-backed tests.

```sh
cd packages/overture_osm
uv sync --extra dev
uv run pytest
```

## Contributing

See [`CONTRIBUTING.md`](.github/CONTRIBUTING.md) for how to add a package and run tests and lint locally. See [`PACKAGE_VERSIONING.md`](docs/PACKAGE_VERSIONING.md) for how a version bump turns into a PyPI release.
