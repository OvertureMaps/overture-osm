"""OSM element types and their one-letter id prefixes."""

from enum import Enum


class OsmType(Enum):
    """An OSM element type.

    The value is the `type` partition in OSM parquet (`type=<value>`).
    """

    NODE = "node"
    WAY = "way"
    RELATION = "relation"

    @property
    def short_name(self) -> str:
        """One-letter prefix in Overture OSM ids, for example `w123`."""
        return self.value[0]
