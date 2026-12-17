# OSM adjudication

The adjudicator package decides which OSM features may advance from a
baseline snapshot to the current snapshot.

This package owns reusable OSM adjudication policy and Spark entry points.
It does not own GERS registry generation or validation.

## Stages

```mermaid
flowchart LR
    Baseline[Baseline snapshot] --> Base[Base policy]
    Violations[Violation records] --> Base
    FastForward[Fast-forward records] --> Base
    Base --> BaseOps[Base ops]

    Baseline --> Seeds[State seeds]
    Today[Today's snapshot] --> Seeds
    StateChecks[State check results] --> Seeds

    BaseOps --> Fix[Fix content]
    Seeds --> Fix
    Fix --> Merge[Merge]
    Baseline --> Merge
    Today --> Merge
    Merge --> Geo[GeoParquet]
    Merge --> Legacy[Parquet]

    Reset[Reset/copy bypass] --> Geo
    Reset --> Legacy
```

- `core.py` normalizes baseline and today's geometry snapshots and holds shared
  violation-name, fast-forward, and SQL view helpers.
- `policy.py` computes base operations, state-stage seeds, and one-hop fix
  content.
- `jobs.py` provides Spark job entry points for the base pass, state seeds,
  and fix-content pass.
- `merge.py` combines stage outputs and writes the baseline/current merge.
- `reset_copy_formats.py` writes staging data directly to both output formats
  when adjudication is skipped.

## Operation policy

The base pass uses event-style violation names. A baseline violation or
fast-forward record can unpin a feature only when today's published version
passes the event guard.

The state pass uses state-style check runs. A feature unpins when it was
flagged at baseline and is deleted, absent from today's full state run, or
has a clean current version that passes the base event guard.

Fix content is one-hop only. It includes named counterparts and adjacent or
referenced elements that changed or disappeared since baseline. Event-seeded
features do not expand fix content.

## Parameters

The job classes preserve the legacy parameter names, including snapshot paths,
snapshot dates, violation-name lists, baseline/current data paths, and output
paths. The merge job preserves the optional `parquet_output_path` behavior.
