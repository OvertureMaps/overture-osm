from overture_osm.osm_common import (
    height_case_sql,
    height_transform_sql,
    osm_layer_to_level_sql,
    osm_lifecycle_deleted_sql,
    source_tags_filter_sql,
)


def test_osm_lifecycle_deleted_sql_ors_every_prefix():
    sql = osm_lifecycle_deleted_sql("building")

    assert sql.startswith("(") and sql.endswith(")")
    assert "element_at(tags, 'demolished:building') <> 'no'" in sql
    assert sql.count("\n        OR ") == sql.count("<> 'no'") - 1


def test_osm_lifecycle_deleted_sql_accepts_custom_tags_and_prefixes():
    assert (
        osm_lifecycle_deleted_sql("road", tags="t", prefixes=("razed",))
        == "(element_at(t, 'razed:road') <> 'no')"
    )


def test_source_tags_filter_sql_excludes_wikidata_layer_and_names():
    sql = source_tags_filter_sql()

    assert "k NOT IN ('wikidata', 'layer')" in sql
    assert "k NOT LIKE 'name%'" in sql


def test_osm_layer_to_level_sql_casts_layer_tag():
    assert osm_layer_to_level_sql() == "try_cast(element_at(tags, 'layer') AS int)"


def test_height_transform_sql_keeps_only_positive_heights():
    case = height_case_sql("h")

    assert (
        height_transform_sql("h")
        == f"""
    (CASE
        WHEN {case} > 0 THEN {case} ELSE NULL
    END)"""
    )
