"""OSM element types and their one-letter id prefixes."""

from dataclasses import dataclass


@dataclass(frozen=True)
class OsmType:
    """An OSM element type.

    Attributes:
        name: Value of the `type` partition in OSM parquet (`type=<name>`).
        short_name: One-letter prefix in Overture OSM ids, for example `w123`.
    """

    name: str
    short_name: str


NODE = OsmType("node", "n")
WAY = OsmType("way", "w")
RELATION = OsmType("relation", "r")

OSM_TYPES: tuple[OsmType, ...] = (NODE, WAY, RELATION)
