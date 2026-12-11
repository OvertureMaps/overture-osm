from overture_osm.osm_common import (
    height_case_sql,
    height_transform_sql,
    osm_id_prefix_sql,
    osm_layer_to_level_sql,
    osm_lifecycle_deleted_sql,
    osm_to_overture_sources_sql,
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


def test_osm_id_prefix_sql_maps_each_element_type(spark):
    df = spark.createDataFrame(
        [("node",), ("way",), ("relation",), ("area",)], "type string"
    )
    got = {
        r.type: r.prefix
        for r in df.selectExpr("type", f"{osm_id_prefix_sql()} AS prefix").collect()
    }

    assert got == {"node": "n", "way": "w", "relation": "r", "area": "a"}


def test_sources_record_id_uses_element_type_prefix(spark):
    df = spark.sql(
        "SELECT 'way' AS type, 42L AS id, 7 AS version, "
        "timestamp'2025-01-01 00:00:00' AS updated_at"
    )
    sql = osm_to_overture_sources_sql(
        pull_date="2025-06-01", provider="p", resource="r", license_type="l"
    )
    record_id = df.selectExpr(f"{sql}[0].record_id AS record_id").first().record_id

    assert record_id == "w42@7"
