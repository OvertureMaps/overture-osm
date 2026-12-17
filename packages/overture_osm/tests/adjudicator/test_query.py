"""Tests for the OSMAdjudicator query.

The output is the set of features allowed to fast-forward to today's version.
A feature qualifies when it was flagged with a critical violation at the
sprint reset and today's published version has no violation store row, or
when it was marked fixed/already_fixed in the entity_fast_forward store
within [sprint_reset_ds, today_ds).

Scenarios (reset ts T1, edit ts T2):
- w1: flagged at the reset, edited, today's published version has no store
  row -> in the output with the reset version and violations
- w2: flagged at the reset, never edited (store row still matches today's
  published version) -> stays pinned
- w3: flagged at the reset, edited, but the new version was re-flagged ->
  stays pinned
- w4: flagged at the reset and still flagged today, but marked 'fixed' in
  the fast-forward store within the sprint window -> in the output
- w5: fast-forward row created before the sprint window -> does not qualify
- w6: fast-forward row with a non-qualifying status -> does not qualify
- w7: never flagged -> not in the output
- w8: two violations on the same (id, version), edited and clean today ->
  a single output row carrying both violation structs
- w9: flagged only with a name outside the critical list -> ignored entirely
"""

import pytest

from overture_osm.adjudicator import (
    _sql_name_list,
    create_reset_geometry_view,
    parse_violation_names,
    run_base_ops,
    run_fix_content,
)

T1 = "2026-08-01 00:00:00"
T2 = "2026-08-20 12:00:00"
T1_ISO = "2026-08-01T00:00:00.000Z"

CRITICAL_VIOLATIONS = ["violation_a", "violation_b"]


def _geometry_sql(rows):
    selects = [
        f"SELECT '{type_}' AS type, {id_}L AS id, timestamp'{ts}' AS latest_ts, "
        "CAST(NULL AS BINARY) AS geometry"
        for type_, id_, ts in rows
    ]
    return " UNION ALL ".join(selects)


def _violation_sql(id_, version, name):
    return (
        f"SELECT '{id_}' AS id, '{version}' AS version, '{name}' AS violation_name, "
        "'{}' AS context, 2 AS severity, CAST(NULL AS BINARY) AS geometry, "
        "'OpenStreetMap' AS dataset"
    )


def _fast_forward_sql(id_, status, created_date):
    return (
        "SELECT 'OpenStreetMap' AS dataset, 'violation_a' AS violation_name, "
        f"'{id_}' AS id, '{status}' AS status, '{created_date}' AS created_date"
    )


def _overture_sql(entities):
    selects = [
        "SELECT array(named_struct("
        f"'record_id', '{id_}@1', 'update_time', '{ts}')) AS sources"
        for id_, ts in entities
    ]
    return " UNION ALL ".join(selects)


def _materialize_view(spark, sql, name):
    # localCheckpoint truncates the logical plan: the big UNION ALL fixture
    # selects would otherwise be re-inlined at every reference in the
    # adjudication query and blow up the driver during planning
    spark.sql(sql).localCheckpoint().createOrReplaceTempView(name)


@pytest.fixture(scope="module")
def ops(spark):
    reset_rows = [("way", i, T1) for i in range(1, 10)]
    _materialize_view(spark, _geometry_sql(reset_rows), "osm_geometry")
    create_reset_geometry_view(spark)

    violations = [
        _violation_sql("w1", T1, "violation_a"),
        _violation_sql("w2", T1, "violation_a"),
        _violation_sql("w3", T1, "violation_a"),
        _violation_sql("w3", T2, "violation_a"),  # re-flagged after the edit
        _violation_sql("w4", T1, "violation_a"),
        _violation_sql("w5", T1, "violation_a"),
        _violation_sql("w6", T1, "violation_a"),
        _violation_sql("w8", T1, "violation_a"),
        _violation_sql("w8", T1, "violation_b"),
        _violation_sql("w9", T1, "noncritical_thing"),
    ]
    _materialize_view(spark, " UNION ALL ".join(violations), "test_entity_violations")

    fast_forward = [
        _fast_forward_sql("w4", "fixed", "2026-08-10T00:00:00.000Z"),
        _fast_forward_sql("w5", "fixed", "2026-07-01T00:00:00.000Z"),  # before window
        _fast_forward_sql("w6", "open", "2026-08-10T00:00:00.000Z"),  # bad status
    ]
    _materialize_view(
        spark, " UNION ALL ".join(fast_forward), "test_entity_fast_forward"
    )

    published = [
        ("w1", T2),  # edited, clean today
        ("w2", T1),  # unedited, store row still matches
        ("w3", T2),  # edited but re-flagged
        ("w4", T1),  # unedited, still flagged, fast-forwarded
        ("w5", T1),
        ("w6", T1),
        ("w7", T2),  # never flagged
        ("w8", T2),  # edited, clean today
        ("w9", T1),  # only a non-critical violation
    ]
    _materialize_view(spark, _overture_sql(published), "osm_in_overture_format")

    result_df = run_base_ops(
        spark,
        "test_entity_violations",
        "test_entity_fast_forward",
        CRITICAL_VIOLATIONS,
        "2026-08-02",
        "2026-08-21",
    )
    return {row["id"]: row.asDict() for row in result_df.collect()}


def test_ops_set(ops):
    assert set(ops) == {"w1", "w4", "w8"}


def test_flagged_then_edited_clean_fast_forwards(ops):
    w1 = ops["w1"]
    assert w1["version_at_reset"] == T1_ISO
    violations = w1["violations_at_reset"]
    assert len(violations) == 1
    assert violations[0]["violation_name"] == "violation_a"
    assert violations[0]["context"] == "{}"
    assert violations[0]["severity"] == 2


def test_unedited_stays_pinned(ops):
    assert "w2" not in ops


def test_reflagged_new_version_stays_pinned(ops):
    assert "w3" not in ops


def test_fast_forward_fixed_qualifies_despite_violation_today(ops):
    w4 = ops["w4"]
    assert w4["version_at_reset"] == T1_ISO
    names = {v["violation_name"] for v in w4["violations_at_reset"]}
    assert "violation_a" in names


def test_fast_forward_outside_window_does_not_qualify(ops):
    assert "w5" not in ops


def test_fast_forward_bad_status_does_not_qualify(ops):
    assert "w6" not in ops


def test_never_flagged_not_in_output(ops):
    assert "w7" not in ops


def test_multiple_violations_collapse_to_single_row(ops):
    w8 = ops["w8"]
    assert w8["version_at_reset"] == T1_ISO
    names = {v["violation_name"] for v in w8["violations_at_reset"]}
    assert names == {"violation_a", "violation_b"}


def test_noncritical_violation_ignored(ops):
    assert "w9" not in ops


def test_parse_violation_names_string():
    assert parse_violation_names(" 'violation_a' , \"violation_b\" ,violation_c") == [
        "violation_a",
        "violation_b",
        "violation_c",
    ]


def test_parse_violation_names_list_passthrough():
    assert parse_violation_names(["violation_a", "violation_b"]) == [
        "violation_a",
        "violation_b",
    ]


def test_parse_violation_names_empty():
    assert parse_violation_names("") == []
    assert parse_violation_names(None) == []
    assert parse_violation_names([]) == []


def test_sql_name_list():
    assert _sql_name_list(["violation_a", "violation_b"]) == (
        "'violation_a', 'violation_b'"
    )
    assert _sql_name_list([]) == "''"


def test_run_fix_content_with_no_seeds_returns_empty_schema():
    from unittest.mock import MagicMock

    spark = MagicMock()
    seeds_df = MagicMock()
    seeds_df.persist.return_value = seeds_df
    seeds_df.count.return_value = 0
    empty_df = MagicMock()
    spark.sql.side_effect = [seeds_df, empty_df]

    result = run_fix_content(
        spark,
        "test_entity_violations",
        ["building_huge"],
        ["broken_coastline_crossing"],
    )

    assert result is empty_df
