from overture_osm.osm_types import OsmType


def test_osm_types_have_partition_names_and_id_prefixes():
    assert [(t.value, t.short_name) for t in OsmType] == [
        ("node", "n"),
        ("way", "w"),
        ("relation", "r"),
    ]
    assert OsmType("way") is OsmType.WAY
