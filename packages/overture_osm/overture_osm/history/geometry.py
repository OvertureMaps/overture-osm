import copy
from datetime import datetime, timedelta, timezone
from gzip import GzipFile
from posixpath import join as urljoin
from xml.etree import ElementTree

import pyspark.sql.functions as F
import pyspark.sql.types as T
import requests
from overture_spark.bbox import bbox_from_geometry_sql

# Anything larger than this starts to cause issues in some query engines (e.g. Athena)
MAXIMUM_RELATION_GEOMETRY_SIZE = 30000000
# Minimal simplification factor for geometries that can reduce the largest geometries by ~1-10%
HUGE_GEOMETRY_SIMPLIFICATION_FACTOR = 0.000001


# Get latest update in osc view
def osc_dedup(spark, osc_view: str, result_view: str):
    spark.sql(f"""
        SELECT
            id,
            type,
            max_by(op, version) AS op,
            max(version) AS version,
            max_by(timestamp, version) AS timestamp,
            max_by(uid, version) AS uid,
            max_by(user, version) AS user,
            max_by(changeset, version) AS changeset,
            max_by(tags, version) AS tags,
            max_by(lat, version) AS lat,
            max_by(lon, version) AS lon,
            max_by(refs, version) AS refs,
            max_by(members, version) AS members,
            max_by(timestamp, version) AS latest_ts
        FROM {osc_view}
        GROUP BY id, type
        """).createOrReplaceTempView(result_view)


# Builds geometries for all nodes by creating a new column called "geom"
# which contains the point representation of the node's latitude and longitude.
def build_node_geometry(spark, nodes_data: str, result_view: str):
    spark.sql(f"""
        SELECT id, version, timestamp, uid, user, changeset, tags, lat, lon, refs, members, latest_ts,
        ST_ReducePrecision(ST_Point(lon, lat), 7) AS geom
        FROM {nodes_data}
        """).createOrReplaceTempView(result_view)


# New ways, and ways with new properties or component nodes have new geometries
def all_dirty_ways(
    spark,
    base_ways: str,
    new_or_property_updated_ways: str,
    dirty_nodes: str,
    result_view: str,
):
    """
    This function selects all dirty ways (ways that have been updated or have
    new properties) and creates a temporary view with the results.

    Args:
        spark (SparkSession): The SparkSession object used to execute the query.
        base_ways (str): The name of the table containing the base ways.
        new_or_property_updated_ways (str): The name of the table containing the new or property updated ways.
        dirty_nodes (str): The name of the table containing the dirty nodes.
        result_view (str): The name of the temporary view to create.

    Returns:
        None
    """
    spark.sql(f"""
        SELECT
            IF(a.id IS NULL, b.id, a.id) AS id,
            IF(a.id IS NULL, b.version, a.version) AS version,
            IF(a.id IS NULL, b.timestamp, a.timestamp) AS timestamp,
            IF(a.id IS NULL, b.uid, a.uid) AS uid,
            IF(a.id IS NULL, b.user, a.user) AS user,
            IF(a.id IS NULL, b.changeset, a.changeset) AS changeset,
            IF(a.id IS NULL, b.tags, a.tags) AS tags,
            IF(a.id IS NULL, b.lat, a.lat) AS lat,
            IF(a.id IS NULL, b.lon, a.lon) AS lon,
            IF(a.id IS NULL, b.refs, a.refs) AS refs,
            IF(a.id IS NULL, b.members, a.members) AS members,
            IF(a.id IS NULL, b.latest_ts, a.latest_ts) AS latest_ts
        FROM {new_or_property_updated_ways} a
        FULL OUTER JOIN (
            SELECT id, version, timestamp, uid, user, changeset, tags, lat, lon, refs, members, latest_ts
            FROM {base_ways}
            WHERE id IN (
                SELECT a.id
                FROM (
                    SELECT
                        id,
                        explode(refs) AS node_id
                    FROM {base_ways}
                ) a
                JOIN {dirty_nodes} b
                ON a.node_id = b.id
            )
        ) b
        ON a.id = b.id
        """).createOrReplaceTempView(result_view)


# New relations, and relations with new properties or component ways have new geometries
def all_dirty_relations(
    spark,
    base_relations: str,
    new_or_property_updated_relations: str,
    dirty_ways: str,
    result_view: str,
):
    spark.sql(f"""
        SELECT
            IF(a.id IS NULL, b.id, a.id) AS id,
            IF(a.id IS NULL, b.version, a.version) AS version,
            IF(a.id IS NULL, b.timestamp, a.timestamp) AS timestamp,
            IF(a.id IS NULL, b.uid, a.uid) AS uid,
            IF(a.id IS NULL, b.user, a.user) AS user,
            IF(a.id IS NULL, b.changeset, a.changeset) AS changeset,
            IF(a.id IS NULL, b.tags, a.tags) AS tags,
            IF(a.id IS NULL, b.lat, a.lat) AS lat,
            IF(a.id IS NULL, b.lon, a.lon) AS lon,
            IF(a.id IS NULL, b.refs, a.refs) AS refs,
            IF(a.id IS NULL, b.members, a.members) AS members,
            IF(a.id IS NULL, b.latest_ts, a.latest_ts) AS latest_ts
        FROM {new_or_property_updated_relations} a
        FULL OUTER JOIN (
            SELECT
                rel.id,
                version,
                timestamp,
                uid,
                user,
                changeset,
                tags,
                lat,
                lon,
                refs,
                members,
                GREATEST(rel.latest_ts, COALESCE(way_ts.latest_ts, timestamp_seconds(0))) AS latest_ts
            FROM {base_relations} rel
            LEFT JOIN (
                SELECT
                    a.id,
                    MAX(b.latest_ts) AS latest_ts
                FROM (
                    SELECT
                        id,
                        explode(members) AS member
                    FROM {base_relations}
                    WHERE tags['type'] IN ('boundary', 'multipolygon')
                ) a
                JOIN {dirty_ways} b
                ON a.member.ref = b.id
                WHERE a.member.type = 'way'
                  AND COALESCE(a.member.role, '') != 'subarea'
                GROUP BY a.id
            ) way_ts
            ON rel.id = way_ts.id
            WHERE way_ts.id IS NOT NULL
        ) b
        ON a.id = b.id
        """).createOrReplaceTempView(result_view)


# Filters out relation records that do not need geometry calculations by selecting
# only those records that have a "type" tag of either "boundary" or "multipolygon".
def relations_need_geometry(spark, relations_data: str, result_view: str):
    spark.sql(f"""
        SELECT id, members, latest_ts
        FROM {relations_data}
        WHERE tags['type'] IN ('boundary', 'multipolygon')
        """).createOrReplaceTempView(result_view)


# Builds linestrings for ways by collecting the geometries of all nodes in the way,
# sorting them by position, and then creating a linestring from the collected points.
# It also filters out any ways that have less than 2 nodes or are not closed loops.
def build_linestring_for_ways(
    spark, ways_data: str, nodes_geometry: str, result_view: str
):
    spark.sql(f"""
        SELECT
            a.id, a.version, a.timestamp, a.uid, a.user, a.changeset, a.tags, a.lat, a.lon, a.refs, a.members,
            GREATEST(a.timestamp, b.latest_ts) AS latest_ts,
            IF (
                b.node_geom IS NOT NULL AND cardinality(b.node_geom) > 1,
                ST_LineFromMultiPoint(ST_Collect(b.node_geom.geom)),
                NULL
            ) AS geom
        FROM {ways_data} a
        LEFT OUTER JOIN (
            SELECT
                id,
                MAX(latest_ts) AS latest_ts,
                sort_array(collect_list(struct(node_pos, geom))) AS node_geom
            FROM (
                -- This section is to remove adjacent duplicate nodes, which can cause problems for some functions
                SELECT
                    a.id,
                    a.node_pos,
                    b.latest_ts,
                    b.geom,
                    LAG(b.geom, 1) OVER (PARTITION BY a.id ORDER BY a.node_pos) AS prev_node_geom
                FROM (
                    SELECT
                        id,
                        posexplode(refs) AS (node_pos, node_id)
                    FROM {ways_data}
                ) a
                JOIN {nodes_geometry} b
                ON a.node_id = b.id
            )
            WHERE
                geom != prev_node_geom OR prev_node_geom IS NULL
            GROUP BY id
        ) b
        ON a.id = b.id
        """).createOrReplaceTempView(result_view)


# Builds polygons for the ways that have special tags
def build_ways_geometry_from_linestring(spark, ways_linestrings: str, result_view: str):
    """
    # Builds polygons for the ways that have special tags by checking if the way has at least 3 nodes,
    # is a closed loop, and has one of the specified tags. If these conditions are met, it creates
    # a polygon from the linestring, otherwise it keeps the original linestring.
    # The tags key list is defined in OsmiumExportMobiusConfig.cpp  However, some of them may not be
    # built as polygons, such as tags['natural'] = 'coastline', tags['sport'] = 'track'
    # We may want to change them later.
    """
    spark.sql(f"""
        SELECT
            id, version, timestamp, uid, user, changeset, tags, lat, lon, refs, members, latest_ts,
            IF (
                geom IS NOT NULL
                AND ST_NumPoints(geom) > 3
                AND ST_IsClosed(geom)
                AND (
                    tags['aeroway'] IS NOT NULL
                    OR tags['amenity'] IS NOT NULL
                    OR (tags['boundary'] IS NOT NULL AND tags['boundary'] <> 'place')
                    OR tags['building'] IS NOT NULL
                    OR tags['building:part'] IS NOT NULL
                    OR tags['golf'] IS NOT NULL
                    OR tags['harbour'] IS NOT NULL
                    OR tags['historic'] IS NOT NULL
                    OR tags['landuse'] IS NOT NULL
                    OR (tags['leisure'] IS NOT NULL AND tags['leisure'] <> 'track')
                    OR tags['man_made'] IS NOT NULL
                    OR tags['military'] IS NOT NULL
                    OR tags['natural'] IS NOT NULL
                    OR tags['office'] IS NOT NULL
                    OR tags['place'] IS NOT NULL
                    OR tags['power'] IS NOT NULL
                    OR tags['public_transport'] IS NOT NULL
                    OR tags['shop'] IS NOT NULL
                    OR tags['sport'] IS NOT NULL
                    OR tags['tourism'] IS NOT NULL
                    OR tags['water'] IS NOT NULL
                    OR tags['waterway'] IS NOT NULL
                    OR tags['wetland'] IS NOT NULL
                    OR tags['area'] IS NOT NULL
                    OR aggregate(transform(map_keys(tags), k -> position('area:', k) = 1), FALSE,  (acc, x) -> acc OR x)
                )
                AND (
                    tags['area'] IS NULL
                    OR tags['area'] <> 'no'
                ),
                ST_ForcePolygonCCW(ST_MakePolygon(geom)),
                geom
            ) AS geom
        FROM {ways_linestrings}
        """).createOrReplaceTempView(result_view)


# Repair applied to every way's geom: invalid shapes become valid, e.g. a
# self-intersecting closed way becomes a CCW MultiPolygon and a zero-area one
# an empty geometry.
WAY_GEOMETRY_MAKE_VALID_SQL = (
    "IF(ST_IsValid(geom), geom, ST_ForcePolygonCCW(ST_MakeValid(geom)))"
)


def make_valid_ways_geometry(spark, ways_geometry: str, result_view: str):
    """Repair invalid way geometry with `WAY_GEOMETRY_MAKE_VALID_SQL`.

    Replaces the geom column of ways_geometry; other columns and their order
    are kept.
    """
    spark.table(ways_geometry).withColumn(
        "geom", F.expr(WAY_GEOMETRY_MAKE_VALID_SQL)
    ).createOrReplaceTempView(result_view)


def build_valid_ways_geometry(
    spark, ways_data: str, nodes_geometry: str, result_view: str
):
    """Build way geometry from member nodes, then make it valid.

    Runs `build_linestring_for_ways()`, `build_ways_geometry_from_linestring()`
    and `make_valid_ways_geometry()`. Intermediate views are prefixed with
    result_view.
    """
    linestrings = f"{result_view}_linestrings"
    raw_geometry = f"{result_view}_raw"
    build_linestring_for_ways(
        spark,
        ways_data=ways_data,
        nodes_geometry=nodes_geometry,
        result_view=linestrings,
    )
    build_ways_geometry_from_linestring(
        spark, ways_linestrings=linestrings, result_view=raw_geometry
    )
    make_valid_ways_geometry(spark, ways_geometry=raw_geometry, result_view=result_view)


# This function finds out all the smaller cycles in a given LineString
def _get_all_cycles(line):
    results = []
    while True:
        unique_elements = set(line)
        if (
            len(line) - len(unique_elements) == 1
            and len(line) > 3
            and line[0] == line[-1]
        ):
            # If all elements form a cycle, add the line as it is and then break
            results.append(line)
            break
        else:
            visited = {}  # Key: node, Value: index of first occurrence
            for i, node in enumerate(line):
                if node in visited:
                    # Found a cycle, update results and source accordingly
                    start_index = visited[node]
                    if i - start_index > 2:  # needs at lease 4 nodes to form a cycle
                        results.append(line[start_index : i + 1])
                        # Remove the found cycle, then handle consecutive cycles
                        line[start_index:i] = []
                        break
                else:
                    visited[node] = i
            else:
                # If no cycle is found, exit the loop
                break
    return results


# The UDF that merge lines into rings
# It takes in a multi-line string as input and returns a multi-polygon string.
# It first checks if the input is a valid multi-line string, then it splits the string
# into individual lines, merges any lines that form closed loops, and finally converts
# the merged lines into polygons.
def _merge_lines(multi_line):
    if multi_line[:15] != "MULTILINESTRING":
        return []  # incorrect input

    multi_line = multi_line[18:-2]
    all_lines = [line.split(", ") for line in multi_line.split("), (")]

    # Closed lines do not need to be merged with other lines
    merged_lines = [line for line in all_lines if len(line) > 3 and line[0] == line[-1]]
    lines = [line for line in all_lines if line[0] != line[-1]]

    # Merge open lines
    while lines:
        current_line = lines.pop()
        while True:
            for target in lines:
                # Try to find another line that can be connected to the current line
                if current_line[-1] == target[0]:
                    current_line.extend(target[1:])
                    lines.remove(target)
                    break

                if current_line[-1] == target[-1]:
                    current_line.extend(target[::-1][1:])
                    lines.remove(target)
                    break
            else:
                # No other lines can be connected to current line
                break

        # If the current line has become a closed line, add it to the merged_lines list
        if len(current_line) > 3 and current_line[0] == current_line[-1]:
            merged_lines.append(current_line)
        else:
            return []  # do not create geometry if lines cannot construct rings

    # A closed line may contain multiple smaller cycles, we need to seperate them
    if merged_lines:
        result_lines = []
        for line in merged_lines:
            if len(line) - len(set(line)) == 1:
                result_lines.append(line)
            else:
                # If the line has self-intersections, get all cycles (polygons) from the line
                cycles = _get_all_cycles(line)
                result_lines.extend(cycles)

        return [f"POLYGON(({','.join(line)}))" for line in result_lines]
    else:
        return []  # no valid rings found


# Build multipolygons for all ways
def merge_ways_into_multipolygon(spark, relations_data, ways_geometry, result_view):
    """
    Builds multiple polygons for all ways in a relation.
    Results saved as "multipolygon" wkt column.
    """
    spark.udf.register("merge_lines", _merge_lines, T.ArrayType(T.StringType()))

    spark.sql(f"""
        SELECT
            id,
            latest_ts,
            merge_lines(ST_AsText(ST_Collect(way_geom.geom))) AS polygons
        FROM (
            SELECT
                mapping.id,
                MAX(lines.latest_ts) AS latest_ts,
                sort_array(collect_list(struct(
                    mapping.pos,
                    IF(ST_GeometryType(lines.geom) = 'ST_Polygon', ST_ExteriorRing(lines.geom), lines.geom) AS geom
                ))) AS way_geom
            FROM (
                SELECT
                    id,
                    member.ref AS way_id,
                    MIN(pos) AS pos
                FROM (
                    SELECT
                        id,
                        posexplode(members) AS (pos, member)
                    FROM {relations_data}
                ) a
                WHERE member.type = 'way'
                  AND COALESCE(member.role, '') != 'subarea'
                GROUP BY id, member.ref
            ) mapping
            JOIN {ways_geometry} lines
            ON mapping.way_id = lines.id
            WHERE lines.geom IS NOT NULL
            GROUP BY mapping.id
        )
        """).createOrReplaceTempView(result_view)


def aggregate_polygons_query():
    """
    This function returns a SQL query that aggregates all polygons in an array using ST_SymDifference.

    The aggregate() function is an earlier version of the reduce() function. It applies the ST_SymDifference
    operator to an initial polygon and all polygons in the array, reducing them to a single polygon.
    It takes three arguments:

    1. The array: A collect_list() of all grouped polygons for a given grouping key. The array only
    contains elements from index 2 to the end, as the first element is used as the initial state.

    2. The initial value: The first polygon in a group.

    3. The aggregation: Performed using the ST_SymDifference() function, which calculates the symmetric
    difference between two polygons. It checks if the operator is a polygon type, as the result of a
    symmetric difference can sometimes be a "GeometryCollection". Since "GeometryCollection" cannot
    be passed into ST_SymDifference again, it also calls "ST_Buffer(ST_MakeValid(x), 0)" to convert an
    invalid polygon to a valid one.

    The final result is stored in a column named "geom".
    """
    return """
        aggregate(
            slice(collect_list(geom), 2, cardinality(collect_list(geom)) - 1),
            IF(
                ST_IsValid(element_at(collect_list(geom), 1)),
                element_at(collect_list(geom), 1),
                ST_Buffer(ST_MakeValid(element_at(collect_list(geom), 1)), 0)
            ),
            (acc, x) -> ST_SymDifference(
                ST_ReducePrecision(
                    ST_MakeValid(
                        IF(ST_GeometryType(acc) = 'ST_GeometryCollection', ST_CollectionExtract(acc, 3), acc)
                    ),
                    7
                ),
                IF(ST_IsValid(x), x, ST_Buffer(ST_MakeValid(x), 0))
            )
        ) AS geom
    """


def aggregate_polygons_for_relation(spark, member_polygons: str, result_view: str):
    """
    Builds a relation geometry by aggregating all polygons of the relation.
    Results saved as "geom" column.

    Args:
        spark (SparkSession): The SparkSession object used to execute the query.
        member_polygons (str): The name of the table containing the polygons of the member ways.
        result_view (str): The name of the temporary view to create.

    Returns:
        None
    """
    spark.sql(f"""
        SELECT id, MAX(latest_ts) as latest_ts, {aggregate_polygons_query()}
        FROM (
            SELECT id, group_no, MAX(latest_ts) as latest_ts, {aggregate_polygons_query()}
            FROM (
                SELECT id, latest_ts, ST_ReducePrecision(ST_MakeValid(ST_GeomFromText(polygon)), 7) AS geom,
                -- Divide the members of a relation into groups, so a single relation can be
                -- processed on multiple workers in parallel. We currently use 700 as the
                -- MAX size of each group.  This number is arbitrary, but we are evaluating
                -- it and will update it once we find better options.
                pos DIV 700 AS group_no
                FROM (
                    SELECT
                        id, latest_ts,
                        CARDINALITY(polygons) AS total_size,
                        posexplode(polygons) AS (pos, polygon)
                    FROM {member_polygons}
                    WHERE CARDINALITY(polygons) > 0
                )
            )
            GROUP BY id, group_no
        )
        GROUP BY id
        """).createOrReplaceTempView(result_view)


# Create a data view for all relations with geometry
def relation_merge_geometry_data(
    spark, relations_data: str, geometry_only_data: str, result_view: str
):
    spark.sql(f"""
        SELECT
            a.id, a.version, a.timestamp, a.uid, a.user, a.changeset, a.tags, a.lat, a.lon, a.refs, a.members,
            GREATEST(a.latest_ts, COALESCE(b.latest_ts, timestamp_seconds(0))) AS latest_ts,
            IF(ST_IsEmpty(b.geom), NULL, ST_ForcePolygonCCW(ST_MakeValid(b.geom))) AS geom
        FROM {relations_data} a
        LEFT OUTER JOIN {geometry_only_data} b
        ON a.id = b.id
        """).createOrReplaceTempView(result_view)


def build_relations_geometry(
    spark, relations_data: str, member_ways_geometry: str, result_view: str
):
    """Attach multipolygon geometry assembled from member ways to relations_data.

    member_ways_geometry needs id, latest_ts and geom columns. Ways with NULL
    or empty geom are skipped like missing members. Intermediate views are
    prefixed with result_view.
    """
    member_ways = f"{result_view}_member_ways"
    need_geometry = f"{result_view}_need_geometry"
    member_polygons = f"{result_view}_member_polygons"
    polygons = f"{result_view}_polygons"
    spark.sql(f"""
        SELECT id, latest_ts, geom
        FROM {member_ways_geometry}
        WHERE geom IS NOT NULL AND NOT ST_IsEmpty(geom)
        """).createOrReplaceTempView(member_ways)
    relations_need_geometry(
        spark, relations_data=relations_data, result_view=need_geometry
    )
    merge_ways_into_multipolygon(
        spark,
        relations_data=need_geometry,
        ways_geometry=member_ways,
        result_view=member_polygons,
    )
    aggregate_polygons_for_relation(
        spark, member_polygons=member_polygons, result_view=polygons
    )
    relation_merge_geometry_data(
        spark,
        relations_data=relations_data,
        geometry_only_data=polygons,
        result_view=result_view,
    )


def save_geo_parquet_osm(
    spark,
    data_view: str,
    table_path: str,
    osm_type: str,
    partition_number: int = 200,
):
    """
    Saves a parquet file of the geometry of the OSM data.

    Args:
        spark (SparkSession): The SparkSession object used to execute the query.
        data_view (str): The name of the temporary view containing the data.
        osm_type (str): The type of the data (node, way, or relation).
        partition_number (int): The partition number of the data.
        table_path (str): The path to the table.
    """
    spark.sql(f"""
        SELECT id, version, timestamp, uid, user, changeset, tags, lat, lon, refs, members, latest_ts, geom
        FROM {data_view}
        """).withColumn(
        "bbox",
        F.expr(bbox_from_geometry_sql("geom")),
    ).withColumn("geohash15", F.expr("ST_GeoHash(geom, 15)")).repartitionByRange(
        partition_number, F.col("geohash15")
    ).sortWithinPartitions("geohash15").drop("geohash15").withColumn(
        "geometry",
        (
            F.expr("ST_AsBinary(geom)")
            if osm_type != "relation"
            else F.expr(f"""
                IF(
                    LENGTH(ST_AsBinary(geom)) < {MAXIMUM_RELATION_GEOMETRY_SIZE},
                    ST_AsBinary(geom),
                    ST_AsBinary(ST_SimplifyPreserveTopology(geom, {HUGE_GEOMETRY_SIMPLIFICATION_FACTOR}))
                )
            """)
        ),
    ).drop("geom").write.mode("overwrite").parquet(f"{table_path}/type={osm_type}/")


# Calculates the OSC sequence number of a given date based on a
# reference date and a reference number.
def get_osc_day_sequence_number(publish_date: str):

    # Use the following date and number as reference
    ref_date = datetime.strptime("2024-03-23", "%Y-%m-%d")
    ref_number = 4210

    # Convert the given publish_date from string to datetime object
    given_date = datetime.strptime(publish_date, "%Y-%m-%d")

    # Calculate the difference in days between the given date and reference date
    # Add the reference number to this difference and return the result
    return int((given_date - ref_date).days) + ref_number


# Define OSCData class to handle OpenStreetMap Change files
class OSCData(object):
    data = {
        "create": {"node": [], "way": [], "relation": []},
        "modify": {"node": [], "way": [], "relation": []},
        "delete": {"node": [], "way": [], "relation": []},
    }
    sequence_number, publish_date, publish_hour, data_date = None, None, None, None

    def __init__(
        self,
        file_path=None,
        frequency="minute",
        sequence_number=None,
    ):
        self.data = {
            "create": {"node": [], "way": [], "relation": []},
            "modify": {"node": [], "way": [], "relation": []},
            "delete": {"node": [], "way": [], "relation": []},
        }
        if file_path:  # If file_path is given, load data from file
            with open(file_path, "r", encoding="utf-8") as xml:
                self._iterparse_xml(xml)

        else:  # Else, load data from openstreetmap site
            base_url = "https://planet.openstreetmap.org/replication"
            # Read state file first
            if sequence_number:  # read specific sequence_number
                state_url = self._build_state_url(base_url, frequency, sequence_number)
            else:  # read latest data
                state_url = urljoin(base_url, frequency, "state.txt")

            # Get sequence number, publish date, publish hour, and data date
            (
                self.sequence_number,
                self.publish_date,
                self.publish_hour,
                self.data_date,
            ) = self._read_state(state_url)
            # Read osc data
            self._read_osc_data(base_url, frequency, self.sequence_number)

    # Method to read state file
    @staticmethod
    def _read_state(url):
        sequence_number, publish_date, publish_hour, data_date = None, None, None, None
        response = requests.get(url, timeout=10)
        if response.status_code != 200:
            raise Exception(
                f"Failed to read state file: {url}; error code: {response.status_code}"
            )

        # Parse state file
        for line in response.text.split("\n"):
            if line.startswith("sequenceNumber"):
                sequence_number = int(line[15:])
            if line.startswith("timestamp"):
                time_str = line[10:].replace("Z", "").replace("\\", "")
                date_obj = datetime.fromisoformat(time_str).replace(tzinfo=timezone.utc)
                publish_date = date_obj.strftime("%Y-%m-%d")
                publish_hour = date_obj.hour
                data_date = (date_obj - timedelta(hours=1)).strftime("%Y-%m-%d")

        return sequence_number, publish_date, publish_hour, data_date

    @staticmethod
    def _build_file_url(base_url, frequency, sequence_number, suffix):
        sequence_string = str(sequence_number).zfill(9)
        url = urljoin(
            base_url,
            frequency,
            sequence_string[:3],
            sequence_string[3:6],
            "{}{}".format(sequence_string[6:], suffix),
        )
        return url

    @staticmethod
    def _build_state_url(base_url, frequency, sequence_number):
        return OSCData._build_file_url(
            base_url, frequency, sequence_number, ".state.txt"
        )

    @staticmethod
    def _build_osc_url(base_url, frequency, sequence_number):
        return OSCData._build_file_url(base_url, frequency, sequence_number, ".osc.gz")

    # Method to parse XML data
    def _iterparse_xml(self, xml):
        context = ElementTree.iterparse(xml, events=("start", "end"))
        _, root = next(context)
        operation = ""
        for event, elem in context:
            if event == "start" and elem.tag in ("create", "modify", "delete"):
                operation = elem.tag
            elif event == "end" and elem.tag == "node":
                lat = elem.attrib.get("lat")
                lon = elem.attrib.get("lon")
                uid = elem.attrib.get("uid")
                changeset = elem.attrib.get("changeset")
                self.data[operation][elem.tag].append(
                    [
                        int(elem.attrib["id"]),
                        int(elem.attrib["version"]),
                        elem.attrib["timestamp"],
                        int(uid) if uid is not None else None,
                        elem.attrib.get("user"),
                        int(changeset) if changeset is not None else None,
                        {
                            tag.attrib["k"]: tag.attrib["v"]
                            for tag in elem.findall("tag")
                        },
                        float(lat) if lat is not None else None,
                        float(lon) if lon is not None else None,
                        None,
                        None,
                    ]
                )
                root.clear()
            elif event == "end" and elem.tag == "way":
                self.data[operation][elem.tag].append(
                    [
                        int(elem.attrib["id"]),
                        int(elem.attrib["version"]),
                        elem.attrib["timestamp"],
                        int(elem.attrib["uid"]),
                        elem.attrib["user"],
                        int(elem.attrib["changeset"]),
                        {
                            tag.attrib["k"]: tag.attrib["v"]
                            for tag in elem.findall("tag")
                        },
                        None,
                        None,
                        [int(node.attrib["ref"]) for node in elem.findall("nd")],
                        None,
                    ]
                )
                root.clear()
            elif event == "end" and elem.tag == "relation":
                self.data[operation][elem.tag].append(
                    [
                        int(elem.attrib["id"]),
                        int(elem.attrib["version"]),
                        elem.attrib["timestamp"],
                        int(elem.attrib["uid"]),
                        elem.attrib["user"],
                        int(elem.attrib["changeset"]),
                        {
                            tag.attrib["k"]: tag.attrib["v"]
                            for tag in elem.findall("tag")
                        },
                        None,
                        None,
                        None,
                        [copy.copy(m.attrib) for m in elem.findall("member")],
                    ]
                )
                root.clear()

    def _read_osc_data(self, base_url, frequency, sequence_number):
        osc_url = self._build_osc_url(base_url, frequency, sequence_number)
        response = requests.get(osc_url, stream=True)
        if response.status_code != 200:
            raise Exception(
                f"Failed to read state file: {osc_url}; error code: {response.status_code}"
            )
        xml = GzipFile(fileobj=response.raw)
        self._iterparse_xml(xml)


# Download daily OSC data from openstreetmap.org
def download_daily_osc_data(
    spark,
    publish_date: str,
    target_path: str,
    include_ds_partition: bool = True,
):
    # Define parquet table schema for data
    schema = "id bigint, version bigint, timestamp string, uid bigint, user string, changeset bigint, tags map<string,string>, lat double, lon double, refs array<bigint>, members array<map<string,string>>"

    # Download new osc files
    sequence_number = get_osc_day_sequence_number(publish_date)
    osc = OSCData(frequency="day", sequence_number=sequence_number)
    ds = osc.data_date
    print(f"Download OSC data for {ds}")

    # Save new osc data into tables
    for op in ["create", "modify", "delete"]:
        for osm_type in ["node", "way", "relation"]:
            spark.createDataFrame(
                osc.data[op][osm_type], schema
            ).createOrReplaceTempView(f"osc_{osm_type}_{op}")
            if include_ds_partition:
                output_path = f"{target_path}/ds={ds}/type={osm_type}/op={op}/"
            else:
                output_path = f"{target_path}/type={osm_type}/op={op}/"
            print(f"Save {osm_type} {op} data into {output_path}")
            spark.sql(f"""
                SELECT
                    id, version, to_timestamp(timestamp) AS timestamp, uid, user, changeset, tags, lat, lon, refs,
                    transform(members, x -> named_struct('type', x['type'], 'ref', CAST(x['ref'] AS BIGINT), 'role', x['role'])) AS members,
                    to_timestamp(timestamp) AS latest_ts
                FROM osc_{osm_type}_{op}
                """).coalesce(200).write.mode("overwrite").parquet(path=output_path)
