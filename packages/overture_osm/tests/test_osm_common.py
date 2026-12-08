import pytest
from overture_core.uuids_sql import generate_uuid3_sql
from overture_osm.osm_common import (
    OvertureNameSpace,
    bbox_from_geometry_sql,
    osm_to_overture_sources_sql,
    uuid_v3_sql,
    wikidata_tag_sql,
)


@pytest.mark.parametrize("namespace", ["LAND", "BUILDING_PART"])
def test_uuid_v3_sql_uses_rfc_4122_generation(namespace):
    value_expr = "'example.com'"

    assert uuid_v3_sql(namespace, value_expr) == generate_uuid3_sql(
        OvertureNameSpace[namespace].value, value_expr
    )


def test_bbox_from_geometry_sql_defaults_to_wkb_geometry_column():
    sql = bbox_from_geometry_sql()

    # GeoParquet 1.1 requires xmin, ymin, xmax, ymax field order.
    positions = [
        sql.index(f"'{corner}'") for corner in ("xmin", "ymin", "xmax", "ymax")
    ]
    assert positions == sorted(positions)
    assert "ST_XMin(ST_GeomFromWKB(geometry))" in sql
    assert "ST_YMax(ST_GeomFromWKB(geometry))" in sql
    # float32 bounds must round outward so the bbox contains the geometry.
    assert "CAST(" in sql and "AS FLOAT" in sql
    assert "0.9999998807907104" in sql and "1.0000001192092896" in sql


def test_bbox_from_geometry_sql_accepts_geometry_expression():
    sql = bbox_from_geometry_sql("geom")

    assert "ST_XMin(geom)" in sql
    assert "ST_GeomFromWKB" not in sql


def test_wikidata_tag_sql_uses_trino_regex_function():
    sql = wikidata_tag_sql()

    assert "regexp_extract(element_at(tags, 'wikidata'), '^(Q[0-9]+)', 1)" in sql
    # \d must not appear: Spark SQL strips the backslash from string literals,
    # turning the pattern into '^(Qd+)' which matches nothing.
    assert "\\d" not in sql
    assert "nullif(" in sql
    assert "regexp_like" not in sql
    assert "RLIKE" not in sql


def test_osm_to_overture_sources_sql_uses_source_metadata():
    sql = osm_to_overture_sources_sql(
        pull_date="2025-06-01",
        provider="test_provider",
        resource="test_resource",
        license_type="LicenseRef-Test",
    )

    assert "'license', 'LicenseRef-Test'" in sql
    assert "'provider', 'test_provider'" in sql
    assert "'resource', 'test_resource'" in sql
    assert "'license', 'ODbL-1.0'" not in sql
    assert "'provider', 'osm'" not in sql
    assert "'resource', 'planet'" not in sql


def test_osm_to_overture_sources_sql_escapes_source_metadata_literals():
    sql = osm_to_overture_sources_sql(
        pull_date="2025-06-01",
        provider="provider's",
        resource="resource's",
        license_type="license's",
    )

    assert "'provider', 'provider''s'" in sql
    assert "'resource', 'resource''s'" in sql
    assert "'license', 'license''s'" in sql
