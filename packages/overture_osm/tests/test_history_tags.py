"""Pin the history tag naming to the behavior tf-data-platform's omf has today."""

from datetime import datetime

import pytest

from overture_osm.history_tags import HISTORY_TAG_PREFIX, history_tag_name


def _legacy_history_tag_name(ds: str) -> str:
    """Verbatim copy of omf.utilities.osm_history.history_tag_name (tf-data-platform dev)."""

    def _validate_ds(ds: str) -> str:
        parsed = datetime.strptime(ds, "%Y-%m-%d")
        if parsed.strftime("%Y-%m-%d") != ds:
            raise ValueError("ds must use YYYY-MM-DD format")
        return ds

    return f"ds-{_validate_ds(ds)}"


def test_prefix():
    assert HISTORY_TAG_PREFIX == "ds-"


def test_history_tag_name():
    assert history_tag_name("2025-06-15") == "ds-2025-06-15"


@pytest.mark.parametrize(
    "ds",
    [
        "2025-06-15",  # valid day
        "2024-02-29",  # leap day
        "2025-6-15",  # non-padded
        "2025-02-30",  # impossible day
        "",  # empty
        "20250615",
        "2025-06-15T00",
        "not-a-date",
    ],
)
def test_matches_legacy_behavior(ds):
    try:
        expected = _legacy_history_tag_name(ds)
    except ValueError as legacy_error:
        with pytest.raises(ValueError) as raised:
            history_tag_name(ds)
        assert str(raised.value) == str(legacy_error)
    else:
        assert history_tag_name(ds) == expected


@pytest.mark.parametrize("ds", ["2025-6-15", "2025-02-30", "", "not-a-date"])
def test_rejects_invalid_ds(ds):
    with pytest.raises(ValueError):
        history_tag_name(ds)
