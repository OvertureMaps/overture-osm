"""Common SparkSQL helper functions for OSM-to-Overture conversion."""

from enum import Enum
from uuid import UUID

from overture_core.strings_sql import stripped_string_sql
from overture_core.uuids_sql import generate_uuid3_sql


class OvertureNameSpace(Enum):
    INFRASTRUCTURE = UUID("a3fbee78-be68-4a26-a099-d5722fbba3cf")
    LAND = UUID("bcd48754-c8c7-4f07-8746-f6c3e0af0945")
    LAND_USE = UUID("e043daee-53fa-4e87-96c5-1b58a74e804e")
    WATER = UUID("3d6a33ba-1abe-4aaa-abcd-5aa7ccb6ca42")
    BATHYMETRY = UUID("aedbcb94-2ca3-4f55-b665-410856b63a66")
    LAND_COVER = UUID("ea180a5d-c662-4b72-8f32-4fc88460d6fd")
    BUILDING_PART = UUID("3482fc70-1cfe-47e7-a341-4971e4fc2037")


LANGUAGE_REGEXP = r"(?:(?:[A-Za-z]{2,3}(?:-[A-Za-z]{3}){0,3}?)|(?:[A-Za-z]{4,8}))(?:-[A-Za-z]{4})?(?:-[A-Za-z]{2}|[0-9]{3})?(?:-(?:[A-Za-z0-9]{5,8}|[0-9][A-Za-z0-9]{3}))*(?:-[A-WY-Za-wy-z0-9](?:-[A-Za-z0-9]{2,8})+)*$"
LANG_PSEUDO_NUMBER_REGEXP = r"[a-z]{2}[0-9]+$"

OSM_NAME_KEYS_MAPPING = {
    "int_name": "alternate",
    "loc_name": "alternate",
    "nat_name": "alternate",
    "official_name": "official",
    "old_name": "alternate",
    "ref_name": "alternate",
    "reg_name": "alternate",
    "short_name": "short",
    "alt_name": "alternate",
    "nickname": "alternate",
}

# OSM lifecycle prefixes that indicate a feature no longer exists on the
# ground (https://wiki.openstreetmap.org/wiki/Lifecycle_prefix). Applied to a
# tag key, e.g. "building" -> demolished:building=yes.
OSM_LIFECYCLE_DELETION_PREFIXES = (
    "demolished",
    "razed",
    "destroyed",
    "was",
)


def osm_lifecycle_deleted_sql(
    key: str = "building",
    tags: str = "tags",
    prefixes: tuple[str, ...] = OSM_LIFECYCLE_DELETION_PREFIXES,
) -> str:
    """SparkSQL predicate: tags mark `key` as removed via a lifecycle prefix.

    True when any `<prefix>:<key>` tag is present with a value other than
    'no' (the value usually carries the old primary value, e.g.
    razed:building=house). NULL (falsy) when no prefixed tag is present, so
    wrap in COALESCE(..., FALSE) before negating.

    Args:
        key: Tag key the lifecycle prefixes apply to (e.g. "building").
        tags: SQL expression for the tags map column.
        prefixes: Lifecycle prefixes to test; extend for other prefix:key
            combinations as needed.
    """
    checks = "\n        OR ".join(
        f"element_at({tags}, '{prefix}:{key}') <> 'no'" for prefix in prefixes
    )
    return f"({checks})"


def uuid_v3_sql(namespace: str, value_expr: str) -> str:
    """Generate SparkSQL expression to create a UUID v3.

    Uses overture-core's RFC 4122 implementation so OSM-derived base features
    retain the UUIDs produced before the Spark ingest migration.
    """
    ns_uuid = OvertureNameSpace[namespace].value
    return generate_uuid3_sql(ns_uuid, value_expr)


def _sql_string_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def osm_to_overture_sources_sql(
    osm_id="id",
    osm_type="type",
    osm_version="version",
    updated_at="updated_at",
    *,
    pull_date: str,
    provider: str,
    resource: str,
    license_type: str,
) -> str:
    """SparkSQL expression to create the Overture sources array from OSM fields.

    update_time is the OSM feature's last-edited timestamp. version is the
    date the snapshot was pulled from OSM (pull_date, formatted as
    YYYY-MM-DDT00:00:00.000Z). If the feature's update_time is later
    than pull_date (e.g. clock skew or a mid-import edit) version falls
    back to update_time so version >= update_time is always true.

    Args:
        pull_date: Date string in YYYY-MM-DD format for when the OSM snapshot was pulled.
        provider: OSM source provider label from the caller DAG.
        resource: OSM source resource label from the caller DAG.
        license_type: OSM source license type from the Dataset catalogue.
    """
    update_time = f"date_format({updated_at}, \"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\")"
    pull_ts = f"concat('{pull_date}', 'T00:00:00.000Z')"
    version_expr = f"greatest({pull_ts}, {update_time})"
    provider_literal = _sql_string_literal(provider)
    resource_literal = _sql_string_literal(resource)
    license_literal = _sql_string_literal(license_type)

    return f"""
    array(
        named_struct(
            'property', '',
            'dataset', 'OpenStreetMap',
            'license', {license_literal},
            'record_id', concat(
                substring({osm_type}, 1, 1),
                cast({osm_id} as string),
                '@',
                cast({osm_version} as string)
            ),
            'update_time', {update_time},
            'confidence', cast(null as double),
            'between', cast(null as array<double>),
            'provider', {provider_literal},
            'resource', {resource_literal},
            'version', {version_expr}
        )
    )"""


def clean_name_value_sql(value: str) -> str:
    """SparkSQL expression to clean a name value.

    Normalizes every Unicode whitespace character (and U+200B zero-width
    space, which Unicode does not class as White_Space) to a plain space,
    collapses runs of spaces, then strips leading/trailing whitespace and
    control characters and turns an empty result into NULL. The strip is
    `overture_core.strings_sql.stripped_string_sql`, which owns the schema's
    StrippedString boundary rule. The result satisfies that constraint on
    names.primary, names.common values and names.rules[].value.
    """
    collapsed = rf"""regexp_replace(
        {value},
        '(?U)(\\s|\u200b)+',
        ' '
    )"""
    return stripped_string_sql(collapsed)


def _generate_rules_when_statements() -> str:
    statements = ""
    for key, variant in OSM_NAME_KEYS_MAPPING.items():
        statements += f"""
            WHEN kv.key = '{key}' OR kv.key rlike '^{key}:{LANGUAGE_REGEXP}' THEN named_struct(
                'variant', '{variant}',
                'language', IF(
                    kv.key = '{key}',
                    cast(null as string),
                    substring(kv.key, length('{key}:') + 1)
                ),
                'perspectives', cast(null as struct<mode: string, countries: array<string>>),
                'value', {clean_name_value_sql("kv.value")},
                'between', cast(null as array<double>),
                'side', cast(null as string)
            )"""
    return statements


def _nullif_empty_sql(expr: str) -> str:
    """SparkSQL equivalent of nullif(collection, empty) since Spark doesn't support = on MAP/ARRAY of structs."""
    return f"if(size({expr}) = 0, null, {expr})"


def osm_tags_to_names_sql() -> str:
    """SparkSQL expression to convert OSM tags map to Overture names struct."""
    common_expr = f"""map_filter(
                transform_values(
                    transform_keys(
                        map_filter(
                            tags, (k, v) -> CASE
                                WHEN k IN (
                                    'name:botanical',
                                    'name:cadastre',
                                    'name:etymology',
                                    'name:etymology:wikidata',
                                    'name:etymology:wikipedia',
                                    'name:ga:genitive',
                                    'name:historic',
                                    'name:int_name',
                                    'name:language',
                                    'name:prefix',
                                    'name:pronunciation',
                                    'name:signed',
                                    'name:source',
                                    'name:start_date',
                                    'name:statcan_rbuid'
                                ) THEN FALSE
                                WHEN k rlike '^name:{LANG_PSEUDO_NUMBER_REGEXP}' THEN FALSE
                                WHEN lower(k) = 'name:ja_kana' AND array_contains(map_keys(tags), 'name:ja-kana') THEN FALSE
                                WHEN lower(k) = 'name:ja_hira' AND array_contains(map_keys(tags), 'name:ja-hira') THEN FALSE
                                WHEN lower(k) = 'name:zh_pinyin' AND array_contains(map_keys(tags), 'name:zh-pinyin') THEN FALSE
                                WHEN lower(k) = 'name:zh_zhuyin' AND array_contains(map_keys(tags), 'name:zh-zhuyin') THEN FALSE
                                WHEN lower(k) IN ('name:zh_pinyin', 'name:zh-pinyin') AND array_contains(map_keys(tags), 'name:zh-Latn-pinyin') THEN FALSE
                                WHEN lower(k) IN ('name:zh_zhuyin', 'name:zh-zhuyin') AND array_contains(map_keys(tags), 'name:zh-Bopo') THEN FALSE
                                WHEN lower(k) = 'name:be-tarask' AND array_contains(map_keys(tags), 'name:be-Latn-tarask') THEN FALSE
                                WHEN lower(k) = 'name:nan-poj' AND array_contains(map_keys(tags), 'name:nan-Latn') THEN FALSE
                                WHEN k rlike '^name:' THEN TRUE
                                ELSE FALSE
                            END
                        ),
                        (k, v) -> CASE
                            WHEN lower(k) IN ('name:ja_kana', 'name:ja-kana') THEN 'ja-Kana'
                            WHEN lower(k) IN ('name:ja_hira', 'name:ja-hira') THEN 'ja-Hira'
                            WHEN lower(k) IN ('name:zh_pinyin', 'name:zh-pinyin') THEN 'zh-Latn-pinyin'
                            WHEN lower(k) IN ('name:zh_zhuyin', 'name:zh-zhuyin') THEN 'zh-Bopo'
                            WHEN lower(k) = 'name:be-tarask' THEN 'be-Latn-tarask'
                            WHEN lower(k) = 'name:nan-poj' THEN 'nan-Latn'
                            ELSE substring(k, 6)
                        END
                    ),
                    (k, v) -> {clean_name_value_sql("v")}
                ),
                (k, v) -> CASE
                    WHEN v = '' THEN FALSE
                    WHEN v IS NULL THEN FALSE
                    WHEN k rlike '^{LANGUAGE_REGEXP}' THEN TRUE
                    ELSE FALSE
                END
            )"""

    rules_expr = f"""filter(
                transform(
                    map_entries(tags),
                    kv -> CASE
                        {_generate_rules_when_statements()}
                    END
                ),
                x -> x IS NOT NULL AND x.value IS NOT NULL
            )"""

    return f"""
    named_struct(
        'primary', {clean_name_value_sql("element_at(tags, 'name')")},
        'common', {_nullif_empty_sql(common_expr)},
        'rules', {_nullif_empty_sql(rules_expr)}
    )"""


def source_tags_filter_sql() -> str:
    """SparkSQL expression to filter source tags."""
    return """
    map_filter(tags, (k, v) -> k NOT IN ('wikidata', 'layer') AND k NOT LIKE 'name%')"""


def wikidata_tag_sql() -> str:
    # Use [0-9] instead of \d: Spark SQL consumes backslash escapes in string
    # literals, so '\\d' would reach the regex engine as literal 'd'.
    return (
        """nullif(regexp_extract(element_at(tags, 'wikidata'), '^(Q[0-9]+)', 1), '')"""
    )


def osm_layer_to_level_sql() -> str:
    return """try_cast(element_at(tags, 'layer') AS int)"""


def height_case_sql(value: str) -> str:
    return f"""
    (CASE
        WHEN {value} rlike '^\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*$'
            THEN try_cast({value} AS DOUBLE)
        WHEN {value} rlike '^\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*(m|meter|metre)s?\\\\s*$' THEN
            try_cast(regexp_extract({value}, '\\\\d+(\\\\.\\\\d+)?', 0) AS DOUBLE)
        WHEN {value} rlike '^\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*(''|ft|feet)\\\\s*$' THEN
            round(try_cast(regexp_extract({value}, '\\\\d+(\\\\.\\\\d+)?', 0) AS DOUBLE) * 0.3048, 2)
        WHEN {value} rlike '^\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*''\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*"\\\\s*$' THEN (
            round(
                (
                    try_cast(regexp_extract({value}, '\\\\s*\\\\d*(\\\\.\\\\d+)?', 0) AS DOUBLE) * 12 +
                    try_cast(regexp_extract(regexp_extract({value}, '\\\\d*(\\\\.\\\\d*)?\\\\s*"', 0), '\\\\d*(\\\\.\\\\d+)?', 0) AS DOUBLE)
                ) * 0.0254, 2
            )
        )
        WHEN {value} rlike '^\\\\s*\\\\d+(\\\\.\\\\d*)?\\\\s*"\\\\s*$' THEN
            round(try_cast(regexp_extract({value}, '\\\\d+(\\\\.\\\\d+)?', 0) AS DOUBLE) * 0.0254, 2)
        ELSE NULL
    END)"""


def height_transform_sql(value: str) -> str:
    return f"""
    (CASE
        WHEN {height_case_sql(value)} > 0 THEN {height_case_sql(value)} ELSE NULL
    END)"""


def osm_surface_tag_transform_sql() -> str:
    return """
    CASE
        WHEN element_at(tags,'leisure') IN ('pitch', 'playground', 'track', 'stadium') OR element_at(tags,'sport') IS NOT NULL THEN CASE
            WHEN element_at(tags,'natural') = 'sand' OR element_at(tags,'surface') IN (
                'dirt', 'earth', 'fine_gravel', 'gravel', 'ground', 'unpaved', 'sand'
            ) OR element_at(tags,'golf') IN ('bunker') THEN 'recreation_sand'
            WHEN element_at(tags,'surface') IN ('artificial_turf', 'grass', 'grass_paver')
                THEN 'recreation_grass'
            WHEN element_at(tags,'surface') IN (
                'acrylic', 'asphalt', 'clay', 'compacted', 'concrete', 'hard', 'paved'
            ) THEN 'recreation_paved'
            WHEN element_at(tags,'surface') IS NULL AND element_at(tags,'sport') IN ('basketball')
                THEN 'recreation_paved'
            WHEN element_at(tags,'surface') IS NULL AND element_at(tags,'sport') IN ('soccer', 'football')
                THEN 'recreation_grass'
        END
        WHEN element_at(tags,'golf') = 'bunker' THEN 'recreation_sand'
        WHEN element_at(tags,'surface') IN (
            'asphalt', 'cobblestone', 'compacted', 'concrete', 'dirt', 'earth',
            'fine_gravel', 'grass', 'gravel', 'ground', 'paved', 'paving_stones',
            'pebblestone', 'recreation_grass', 'recreation_paved', 'recreation_sand',
            'rubber', 'sand', 'sett', 'tartan', 'unpaved', 'wood', 'woodchips'
        ) THEN element_at(tags,'surface')
        WHEN element_at(tags,'surface') = 'concrete:plates' THEN 'concrete_plates'
        ELSE NULL
    END"""


def osm_elevation_tag_transform_sql() -> str:
    return f"""
    CASE
        WHEN element_at(tags,'ele') rlike '^\\\\s*\\\\d*(\\\\.\\\\d*)?\\\\s*(m|meter|metre)?s?\\\\s*$' THEN
            IF(
                try_cast(regexp_extract(element_at(tags,'ele'), '\\\\d+(\\\\.\\\\d+)?', 0) AS DOUBLE) < 8850,
                cast(round(try_cast(regexp_extract(element_at(tags,'ele'), '\\\\d+(\\\\.\\\\d+)?', 0) AS DOUBLE)) AS INTEGER),
                NULL
            )
        ELSE NULL
    END"""


# Float32 bbox rounding factors. Casting a double bound to float32 may land on
# the wrong side of the original value; nudge by one float32 mantissa ULP
# toward the correct side.
_RND_TOWARDS_ZERO = "0.9999998807907104"  # 1 - 2**-23
_RND_AWAY_FROM_ZERO = "1.0000001192092896"  # 1 + 2**-23


def _next_float_below_sql(value: str) -> str:
    return f"""(CASE
        WHEN CAST({value} AS FLOAT) > {value} AND {value} < 0
            THEN CAST({value} * {_RND_AWAY_FROM_ZERO} AS FLOAT)
        WHEN CAST({value} AS FLOAT) > {value}
            THEN CAST({value} * {_RND_TOWARDS_ZERO} AS FLOAT)
        ELSE CAST({value} AS FLOAT)
    END)"""


def _next_float_above_sql(value: str) -> str:
    return f"""(CASE
        WHEN CAST({value} AS FLOAT) < {value} AND {value} < 0
            THEN CAST({value} * {_RND_TOWARDS_ZERO} AS FLOAT)
        WHEN CAST({value} AS FLOAT) < {value}
            THEN CAST({value} * {_RND_AWAY_FROM_ZERO} AS FLOAT)
        ELSE CAST({value} AS FLOAT)
    END)"""


def bbox_from_geometry_sql(geometry: str = "ST_GeomFromWKB(geometry)") -> str:
    """SparkSQL expression: Overture bbox struct from a Sedona geometry.

    Bounds are float32, rounded outward so the float bbox always contains
    the double-precision geometry.
    """
    return f"""named_struct(
        'xmin', {_next_float_below_sql(f"ST_XMin({geometry})")},
        'xmax', {_next_float_above_sql(f"ST_XMax({geometry})")},
        'ymin', {_next_float_below_sql(f"ST_YMin({geometry})")},
        'ymax', {_next_float_above_sql(f"ST_YMax({geometry})")}
    )"""
