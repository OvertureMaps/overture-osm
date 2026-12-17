"""Tag naming convention for the OSM full-history Iceberg table.

After each applied OSC day ``ds`` the history table snapshot is tagged ``ds-<ds>``, and consumers
read that day with ``VERSION AS OF``. The writer and the readers share this naming, so it lives in
one place. Standard library only: importable from Airflow without Spark or Iceberg installed.
"""

from __future__ import annotations

from datetime import datetime

HISTORY_TAG_PREFIX = "ds-"


def _validate_ds(ds: str) -> str:
    parsed = datetime.strptime(ds, "%Y-%m-%d")
    if parsed.strftime("%Y-%m-%d") != ds:
        raise ValueError("ds must use YYYY-MM-DD format")
    return ds


def history_tag_name(ds: str) -> str:
    """Tag name for the history table state through OSC day ``ds`` (zero-padded YYYY-MM-DD).

    Raises ``ValueError`` if ``ds`` is not a valid zero-padded calendar date.
    """
    return f"{HISTORY_TAG_PREFIX}{_validate_ds(ds)}"
