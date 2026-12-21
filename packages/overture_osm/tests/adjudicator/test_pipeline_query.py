"""Tests for the adjudicator pipeline: three chained jobs, mirroring
the adjudicator DAG. Job 1 is the base pass over the event-style names, job 2
computes the state-stage seeds (check-driven unpinning), and job 3 pulls
one-hop fix content for the state seeds only and combines the three outputs.

Scenarios (reset ts T1, edit ts T2):
- w1: state-violated with counterpart w2; w2 edited (fix on the counterpart)
  and w1 absent from today's check run -> w1 unpinned without inference,
  w2 ships as fix content
- w50: state-violated with counterpart w51; w51 edited but today's run still
  flags w50 -> both stay pinned
- r10: state-violated relation fixed via member edits (relation object
  unchanged, propagated latest_ts bumped) and absent from today's run ->
  r10 unpinned; changed members w21/n33 ship as one-hop fix content;
  unchanged members w22/n32 do not; w21's own node n31 is two hops out and
  is deliberately NOT healed (that residual tear surfaces downstream)
- w40: event-violated, unedited (store row at published version) -> pinned
- w41: event-violated, edited and clean today -> unpinned (baseline)
- w60: state-violated with counterpart w61; w61 deleted -> w60 unpinned via
  run absence, w61 ships so the deletion propagates
- w70: coastline way with a dangling endpoint at n75; fixed by third way w71
  snapping onto n75 (neither w70 nor n75 edited) -> w70 unpinned via run
  absence, w71 ships via the shared-node adjacency rule
- w80: coastline way still dangling in today's run -> pinned
- w90/w100: event-violated, fixed by edits that moved shared nodes n92/n102
  -> the seeds unpin with base-pass semantics, but event seeds get NO
  fix-content expansion: the moved nodes and propagated neighbors
  (n92/w96/n102) stay at the reset epoch; any tear surfaces downstream
- w110: event-violated and still flagged, but marked fixed in the
  fast-forward store -> unpinned unconditionally (base pass)
- w115: state-violated at the reset, deleted since -> unpinned (the merge
  drops it, taking the fix)
- w120: coastline way healed by neighbor w121 detaching from their shared
  node n125 (the adjacency exists only at the reset epoch) -> w120 unpinned
  via run absence, w121 ships via reset-epoch adjacency so its reset version
  cannot re-attach and recreate the violation
- w130: coastline way healed by deleting neighbor w131 -> w130 unpinned via
  run absence, w131 ships-as-deleted so the merge drops it instead of
  resurrecting its reset version
- w140: coastline way absent from today's run, but its edited version has an
  event violation -> pinned; its changed counterpart w141 does not ship
- w150: same as w140, but fast-forwarded -> unpinned, and its counterpart
  w151 ships as fix content
- w160: store row at its reset version, but the reset day's check run no
  longer reported it (the violation cleared before the reset) and its
  counterpart w161 was edited since -> neither ships
- w1 also has a stale broken_coastline_connectivity row at its reset
  version, absent from the reset day's run, naming w165 (not adjacent, edited
  since) -> not among w1's reset violations, and w165 does not ship
"""

import json

import pytest

from overture_osm.adjudicator import (
    combine_ops,
    create_epoch_geometry_views,
    run_base_ops,
    run_fix_content,
    run_state_seeds,
)

T1 = "2026-08-01 00:00:00"
T2 = "2026-08-20 12:00:00"
T1_ISO = "2026-08-01T00:00:00.000Z"
SPRINT_RESET_DS = "2026-08-02"
TODAY_DS = "2026-08-21"

EVENT_VIOLATIONS = ["building_huge"]
STATE_VIOLATIONS = [
    "broken_coastline_crossing",
    "broken_coastline_connectivity",
    "open_admin_polygon",
]

NULL_REFS = "CAST(NULL AS ARRAY<BIGINT>)"
NULL_MEMBERS = "CAST(NULL AS ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>)"
NULL_COUNTERPART = "CAST(NULL AS STRUCT<dataset: STRING, id: STRING, version: STRING>)"

R10_MEMBERS = (
    "array("
    "named_struct('type', 'way', 'ref', 21L, 'role', 'outer'), "
    "named_struct('type', 'way', 'ref', 22L, 'role', 'outer'), "
    "named_struct('type', 'node', 'ref', 33L, 'role', 'admin_centre'))"
)
R97_MEMBERS = "array(named_struct('type', 'way', 'ref', 96L, 'role', 'outer'))"


def _geometry_sql(rows):
    selects = [
        f"SELECT '{type_}' AS type, {id_}L AS id, timestamp'{ts}' AS latest_ts, "
        f"CAST(NULL AS BINARY) AS geometry, {refs} AS refs, {members} AS members"
        for type_, id_, ts, refs, members in rows
    ]
    return " UNION ALL ".join(selects)


def _refs(ids):
    return "array(" + ", ".join(f"{i}L" for i in ids) + ")"


def _violation_sql(id_, version, name, counterpart=NULL_COUNTERPART):
    return (
        f"SELECT '{id_}' AS id, '{version}' AS version, '{name}' AS violation_name, "
        "'{}' AS context, 2 AS severity, CAST(NULL AS BINARY) AS geometry, "
        f"{counterpart} AS counterpart, 'OpenStreetMap' AS dataset"
    )


def _counterpart(id_, version):
    return f"named_struct('dataset', 'OpenStreetMap', 'id', '{id_}', 'version', '{version}')"


def _overture_sql(entities):
    selects = [
        "SELECT array(named_struct("
        f"'record_id', '{id_}@1', 'update_time', '{ts}')) AS sources"
        for id_, ts in entities
    ]
    return " UNION ALL ".join(selects)


def _check_run_sql(flagged):
    if not flagged:
        return (
            "SELECT CAST(NULL AS STRING) AS id, "
            "CAST(NULL AS STRING) AS violation_name WHERE 1 = 0"
        )
    return " UNION ALL ".join(
        f"SELECT '{id_}' AS id, '{name}' AS violation_name" for id_, name in flagged
    )


def _materialize_view(spark, sql, name):
    # localCheckpoint truncates the logical plan: the big UNION ALL fixture
    # selects would otherwise be re-inlined at every reference in the
    # adjudication query and blow up the driver during planning
    spark.sql(sql).localCheckpoint().createOrReplaceTempView(name)


@pytest.fixture(scope="module")
def ops(spark):
    reset_rows = [
        ("way", 1, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 2, T1, NULL_REFS, NULL_MEMBERS),
        ("relation", 10, T1, NULL_REFS, R10_MEMBERS),
        ("way", 21, T1, _refs([31, 32]), NULL_MEMBERS),
        ("way", 22, T1, _refs([32]), NULL_MEMBERS),
        ("node", 31, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 32, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 33, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 40, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 41, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 50, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 51, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 60, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 61, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 70, T1, _refs([74, 75]), NULL_MEMBERS),
        ("way", 71, T1, _refs([77, 76]), NULL_MEMBERS),
        ("node", 75, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 80, T1, _refs([84, 85]), NULL_MEMBERS),
        ("node", 85, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 90, T1, _refs([91, 92]), NULL_MEMBERS),
        ("node", 91, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 92, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 96, T1, _refs([92, 95]), NULL_MEMBERS),
        ("node", 95, T1, NULL_REFS, NULL_MEMBERS),
        ("relation", 97, T1, NULL_REFS, R97_MEMBERS),
        ("way", 98, T1, _refs([95, 99]), NULL_MEMBERS),
        ("node", 99, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 100, T1, _refs([101, 102]), NULL_MEMBERS),
        ("node", 101, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 102, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 106, T1, _refs([102, 105]), NULL_MEMBERS),
        ("node", 105, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 110, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 115, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 120, T1, _refs([124, 125]), NULL_MEMBERS),
        ("way", 121, T1, _refs([125, 126]), NULL_MEMBERS),
        ("node", 124, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 125, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 126, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 130, T1, _refs([134, 135]), NULL_MEMBERS),
        ("way", 131, T1, _refs([135, 136]), NULL_MEMBERS),
        ("node", 134, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 135, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 136, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 140, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 141, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 150, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 151, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 160, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 161, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 165, T1, NULL_REFS, NULL_MEMBERS),
    ]
    today_rows = [
        ("way", 1, T1, NULL_REFS, NULL_MEMBERS),  # flagged way unedited
        ("way", 2, T2, NULL_REFS, NULL_MEMBERS),  # counterpart edited
        ("relation", 10, T2, NULL_REFS, R10_MEMBERS),  # propagated member edits
        ("way", 21, T2, _refs([31, 32]), NULL_MEMBERS),  # member way edited
        ("way", 22, T1, _refs([32]), NULL_MEMBERS),  # member way unchanged
        ("node", 31, T2, NULL_REFS, NULL_MEMBERS),  # member way's node edited
        ("node", 32, T1, NULL_REFS, NULL_MEMBERS),  # node unchanged
        ("node", 33, T2, NULL_REFS, NULL_MEMBERS),  # node member edited
        ("way", 40, T1, NULL_REFS, NULL_MEMBERS),  # violated, unedited
        ("way", 41, T2, NULL_REFS, NULL_MEMBERS),  # violated, edited clean
        ("way", 50, T1, NULL_REFS, NULL_MEMBERS),  # still flagged today
        ("way", 51, T2, NULL_REFS, NULL_MEMBERS),  # edited but fix incomplete
        ("way", 60, T1, NULL_REFS, NULL_MEMBERS),  # flagged way unedited
        # w61 deleted: absent from today's geometry
        ("way", 70, T1, _refs([74, 75]), NULL_MEMBERS),  # unedited
        # connector snapped onto n75, closing w70's dangling end
        ("way", 71, T2, _refs([75, 76]), NULL_MEMBERS),
        ("node", 75, T1, NULL_REFS, NULL_MEMBERS),  # endpoint node unedited
        ("way", 80, T1, _refs([84, 85]), NULL_MEMBERS),  # still dangling
        ("node", 85, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 90, T2, _refs([91, 92]), NULL_MEMBERS),  # flagged way edited
        ("node", 91, T1, NULL_REFS, NULL_MEMBERS),  # untouched node
        ("node", 92, T2, NULL_REFS, NULL_MEMBERS),  # shared node moved by the fix
        ("way", 96, T2, _refs([92, 95]), NULL_MEMBERS),  # untouched, propagated
        ("node", 95, T1, NULL_REFS, NULL_MEMBERS),  # untouched shared node
        ("relation", 97, T2, NULL_REFS, R97_MEMBERS),  # untouched, propagated
        ("way", 98, T2, _refs([95, 99]), NULL_MEMBERS),  # edited independently
        ("node", 99, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 100, T2, _refs([101, 102]), NULL_MEMBERS),  # flagged way edited
        ("node", 101, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 102, T2, NULL_REFS, NULL_MEMBERS),  # shared node moved by the fix
        ("way", 106, T2, _refs([102, 105]), NULL_MEMBERS),  # propagated, dirty today
        ("node", 105, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 110, T1, NULL_REFS, NULL_MEMBERS),  # unedited, fast-forwarded
        # w115 deleted: absent from today's geometry
        ("way", 120, T1, _refs([124, 125]), NULL_MEMBERS),  # flagged, unedited
        # healing edit detached w121 from the shared node n125: the
        # adjacency to w120 is now visible only at the reset epoch
        ("way", 121, T2, _refs([126]), NULL_MEMBERS),
        ("node", 124, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 125, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 126, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 130, T1, _refs([134, 135]), NULL_MEMBERS),  # flagged, unedited
        # w131 deleted by the healing edit: absent from today's geometry
        ("node", 134, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 135, T1, NULL_REFS, NULL_MEMBERS),
        ("node", 136, T1, NULL_REFS, NULL_MEMBERS),
        # edited off the state check but onto an event check
        ("way", 140, T2, NULL_REFS, NULL_MEMBERS),
        ("way", 141, T2, NULL_REFS, NULL_MEMBERS),
        ("way", 150, T2, NULL_REFS, NULL_MEMBERS),
        ("way", 151, T2, NULL_REFS, NULL_MEMBERS),
        ("way", 160, T1, NULL_REFS, NULL_MEMBERS),
        ("way", 161, T2, NULL_REFS, NULL_MEMBERS),
        ("way", 165, T2, NULL_REFS, NULL_MEMBERS),
    ]
    for view, rows in (
        ("osm_geometry", reset_rows),
        ("osm_geometry_today", today_rows),
    ):
        _materialize_view(spark, _geometry_sql(rows), view)
        spark.table(view).createOrReplaceTempView(f"{view}_unscoped")
    create_epoch_geometry_views(spark)

    violations = [
        _violation_sql("w1", T1, "broken_coastline_crossing", _counterpart("w2", T1)),
        _violation_sql(
            "w1", T1, "broken_coastline_connectivity", _counterpart("w165", T1)
        ),
        _violation_sql("r10", T1, "open_admin_polygon"),
        _violation_sql("w40", T1, "building_huge"),
        _violation_sql("w41", T1, "building_huge"),
        _violation_sql("w50", T1, "broken_coastline_crossing", _counterpart("w51", T1)),
        _violation_sql("w60", T1, "broken_coastline_crossing", _counterpart("w61", T1)),
        _violation_sql(
            "w70", T1, "broken_coastline_connectivity", _counterpart("n75", T1)
        ),
        _violation_sql(
            "w80", T1, "broken_coastline_connectivity", _counterpart("n85", T1)
        ),
        _violation_sql("w90", T1, "building_huge"),
        _violation_sql("w100", T1, "building_huge"),
        # emitted today at w106's current version: keeps w106 out of the
        # fix-content expansion
        _violation_sql("w106", T2, "building_huge"),
        _violation_sql("w110", T1, "building_huge"),
        _violation_sql("w115", T1, "broken_coastline_crossing"),
        _violation_sql("w120", T1, "broken_coastline_connectivity"),
        _violation_sql("w130", T1, "broken_coastline_connectivity"),
        _violation_sql(
            "w140", T1, "broken_coastline_crossing", _counterpart("w141", T1)
        ),
        _violation_sql("w140", T2, "building_huge"),
        _violation_sql(
            "w150", T1, "broken_coastline_crossing", _counterpart("w151", T1)
        ),
        _violation_sql("w150", T2, "building_huge"),
        _violation_sql(
            "w160", T1, "broken_coastline_crossing", _counterpart("w161", T1)
        ),
    ]
    _materialize_view(spark, " UNION ALL ".join(violations), "test_entity_violations")

    _materialize_view(
        spark,
        " UNION ALL ".join(
            "SELECT 'OpenStreetMap' AS dataset, 'building_huge' AS violation_name, "
            f"'{id_}' AS id, CAST(NULL AS STRING) AS version, 'fixed' AS status, "
            "'someone' AS created_by, '2026-08-10T00:00:00.000Z' AS created_date"
            for id_ in ("w110", "w150")
        ),
        "test_entity_fast_forward",
    )

    # The reset day's run: every state-flagged feature except w160, whose
    # violation cleared before the reset.
    _materialize_view(
        spark,
        _check_run_sql(
            [
                ("w1", "broken_coastline_crossing"),
                ("r10", "open_admin_polygon"),
                ("w50", "broken_coastline_crossing"),
                ("w60", "broken_coastline_crossing"),
                ("w70", "broken_coastline_connectivity"),
                ("w80", "broken_coastline_connectivity"),
                ("w115", "broken_coastline_crossing"),
                ("w120", "broken_coastline_connectivity"),
                ("w130", "broken_coastline_connectivity"),
                ("w140", "broken_coastline_crossing"),
                ("w150", "broken_coastline_crossing"),
            ]
        ),
        "reset_violations",
    )

    # Today's full state-check run: only w50 and w80 are still broken. Every
    # other state-flagged feature is absent, however its fix happened.
    _materialize_view(
        spark,
        _check_run_sql(
            [
                ("w50", "broken_coastline_crossing"),
                ("w80", "broken_coastline_connectivity"),
            ]
        ),
        "todays_violations",
    )

    published = [
        ("w1", T1),
        ("w2", T2),
        ("r10", T2),
        ("w21", T2),
        ("w22", T1),
        ("w40", T1),
        ("w41", T2),
        ("w50", T1),
        ("w51", T2),
        ("w60", T1),
        ("w70", T1),
        ("w71", T2),
        ("w80", T1),
        ("w90", T2),
        ("w96", T2),
        ("r97", T2),
        ("w98", T2),
        ("w100", T2),
        ("w106", T2),
        ("w110", T1),
    ]
    _materialize_view(spark, _overture_sql(published), "osm_in_overture_format")

    # Chain the three jobs the way the DAG does, with localCheckpoint
    # standing in for the parquet handoff between jobs.
    stores = ("test_entity_violations", "test_entity_fast_forward")
    sprint = (SPRINT_RESET_DS, TODAY_DS)
    base_df = run_base_ops(spark, *stores, EVENT_VIOLATIONS, *sprint)
    base_df.localCheckpoint().createOrReplaceTempView("adj_base_ops")

    seeds_df = run_state_seeds(
        spark, *stores, EVENT_VIOLATIONS, STATE_VIOLATIONS, *sprint
    )
    seeds_df.localCheckpoint().createOrReplaceTempView("adj_state_seeds")

    fix_df = run_fix_content(
        spark, "test_entity_violations", EVENT_VIOLATIONS, STATE_VIOLATIONS
    )
    fix_df.localCheckpoint().createOrReplaceTempView("adj_fix_content")

    result_df = combine_ops(spark)
    return {row["id"]: row.asDict() for row in result_df.collect()}


def _fix_content(row):
    violations = row["violations_at_reset"]
    assert len(violations) == 1
    violation = violations[0]
    assert violation["violation_name"] == "adjudicator_fix_content"
    return json.loads(violation["context"])


def test_ops_set(ops):
    assert set(ops) == {
        "w1",
        "w2",
        "r10",
        "w21",
        "n33",
        "w41",
        "w60",
        "w61",
        "w70",
        "w71",
        "w90",
        "w100",
        "w110",
        "w115",
        "w120",
        "w121",
        "w130",
        "w131",
        "w150",
        "w151",
    }


def test_state_violation_unpins_via_run_absence(ops):
    # w1 was never edited; its counterpart fix cleared it from today's run
    w1 = ops["w1"]
    assert w1["version_at_reset"] == T1_ISO
    assert w1["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_crossing"
    )
    # counterpart ships as fix content
    assert _fix_content(ops["w2"])["seed_id"] == "w1"
    assert ops["w2"]["version_at_reset"] == T1_ISO

    # r10's own row never changed; member edits cleared it from today's run
    assert ops["r10"]["violations_at_reset"][0]["violation_name"] == (
        "open_admin_polygon"
    )


def test_state_violation_still_flagged_stays_pinned(ops):
    assert "w50" not in ops and "w51" not in ops
    assert "w80" not in ops and "n85" not in ops


def test_event_violation_semantics_unchanged(ops):
    # store row at the published version -> pinned
    assert "w40" not in ops
    # edited with no store row at the new version -> unpinned
    assert ops["w41"]["version_at_reset"] == T1_ISO
    assert ops["w41"]["violations_at_reset"][0]["violation_name"] == "building_huge"


def test_deleted_counterpart_ships(ops):
    assert ops["w60"]["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_crossing"
    )
    w61 = ops["w61"]
    assert _fix_content(w61)["seed_id"] == "w60"
    # deleted since the reset: reset version reported, merge drops the row
    assert w61["version_at_reset"] == T1_ISO


def test_third_way_fix_ships_via_shared_node(ops):
    assert ops["w70"]["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_connectivity"
    )
    # the connector snapped onto w70's endpoint node ships
    assert _fix_content(ops["w71"])["seed_id"] == "w70"
    # the untouched endpoint node itself does not
    assert "n75" not in ops


def test_relation_member_fix_content_is_one_hop(ops):
    # changed members of the unpinned relation ship
    assert _fix_content(ops["w21"])["seed_id"] == "r10"
    assert _fix_content(ops["n33"])["seed_id"] == "r10"
    # unchanged members do not
    assert "w22" not in ops and "n32" not in ops
    # w21's own edited node is two hops from r10 and is NOT healed here:
    # the resulting mixed-epoch tear is caught downstream, not here
    assert "n31" not in ops


def test_event_seed_does_not_pull_fix_content(ops):
    # Event-style fixes fast-forward only the flagged feature itself --
    # base-pass semantics. One-hop expansion is reserved for the state
    # stage (admins/coastline), so the moved shared nodes and propagated
    # neighbors stay at the reset epoch; any resulting tear surfaces
    # downstream, not here.
    assert ops["w90"]["violations_at_reset"][0]["violation_name"] == "building_huge"
    assert ops["w100"]["violations_at_reset"][0]["violation_name"] == "building_huge"
    for absent in ("n91", "n92", "n95", "w96", "r97", "w98", "n99"):
        assert absent not in ops
    for absent in ("n101", "n102", "n105", "w106"):
        assert absent not in ops


def test_fast_forward_unpins_unconditionally(ops):
    w110 = ops["w110"]
    assert w110["version_at_reset"] == T1_ISO
    names = {v["violation_name"] for v in w110["violations_at_reset"]}
    assert "building_huge" in names


def test_deleted_flagged_feature_unpins(ops):
    w115 = ops["w115"]
    assert w115["version_at_reset"] == T1_ISO
    assert w115["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_crossing"
    )


def test_reference_removing_fix_ships_via_reset_adjacency(ops):
    # w121's healing edit removed its reference to the shared node n125, so
    # the adjacency is visible only at the reset epoch; without the reset
    # link scan, w121's reset version would re-attach at n125 and recreate
    # the violation
    assert ops["w120"]["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_connectivity"
    )
    assert _fix_content(ops["w121"])["seed_id"] == "w120"
    assert ops["w121"]["version_at_reset"] == T1_ISO
    # the untouched nodes do not ship
    assert "n124" not in ops and "n125" not in ops and "n126" not in ops


def test_deleted_adjacent_ships(ops):
    # w131 was deleted by the healing edit; shipping it makes the merge take
    # today's version -- absence -- instead of resurrecting its reset version
    assert ops["w130"]["violations_at_reset"][0]["violation_name"] == (
        "broken_coastline_connectivity"
    )
    w131 = ops["w131"]
    assert _fix_content(w131)["seed_id"] == "w130"
    assert w131["version_at_reset"] == T1_ISO
    assert "n134" not in ops and "n135" not in ops and "n136" not in ops


def test_state_seed_with_event_violation_today_stays_pinned(ops):
    # cleared the state check, but its current version is event-flagged: the
    # base pass's event guard applies, so neither it nor its fix content ships
    assert "w140" not in ops and "w141" not in ops


def test_fast_forward_overrides_event_guard_on_state_seeds(ops):
    assert "w150" in ops
    assert _fix_content(ops["w151"])["seed_id"] == "w150"


def test_state_violation_cleared_before_the_reset_is_not_a_seed(ops):
    # w160's store row is stale: without the reset day's run it would seed
    # and pull its post-reset-edited counterpart w161 along
    assert "w160" not in ops and "w161" not in ops


def test_stale_violation_of_a_seed_brings_no_fix_content(ops):
    # w1 seeds via its reset-flagged crossing; its stale connectivity row
    # names w165, which must not ship as w1's fix content
    names = [v["violation_name"] for v in ops["w1"]["violations_at_reset"]]
    assert names == ["broken_coastline_crossing"]
    assert "w165" not in ops
