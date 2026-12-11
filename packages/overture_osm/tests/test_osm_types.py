from overture_osm.osm_types import NODE, OSM_TYPES, RELATION, WAY


def test_osm_types_have_partition_names_and_id_prefixes():
    assert [(t.name, t.short_name) for t in (NODE, WAY, RELATION)] == [
        ("node", "n"),
        ("way", "w"),
        ("relation", "r"),
    ]
    assert OSM_TYPES == (NODE, WAY, RELATION)
