"""The fixtures are real records from the live feeds, trimmed, from 25 December 2026."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from winter_roads.parse import PARSERS, clean_location, interval_hours

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 12, 26, 0, 31, tzinfo=UTC)


def parse(source: str, scope: str) -> list[dict]:
    parser, schema = PARSERS[source]
    rows = parser(json.loads((FIXTURES / f"{source}.json").read_text()), scope, NOW, "key")
    assert set(rows[0]) == set(schema.names)
    return rows


def test_chain_control_times_become_utc():
    [row] = parse("chain_controls", "d03")
    assert row["status"] == "R-0"
    assert row["published_at"] == datetime(2026, 12, 26, 0, 31, 2, tzinfo=UTC)
    assert row["status_changed_at"] == datetime(2026, 12, 25, 19, 58, 6, tzinfo=UTC)


def test_lane_closure():
    [row] = parse("lane_closures", "d03")
    assert row["scheduled_start_at"] == datetime(2026, 12, 29, 5, 1, tzinfo=UTC)
    assert row["in_place_at"] is None
    assert row["estimated_delay"] is None
    assert row["route"] == "I-5"
    assert (row["end_latitude"], row["end_longitude"]) == (38.525371, -121.521261)


def test_weather_totals_are_spread_and_readings_are_repeated():
    rows = {row["valid_hour"].hour: row for row in parse("weather", "donner")}
    assert sum(row["snowfall_mm"] or 0 for row in rows.values()) == pytest.approx(40.64)
    assert rows[15]["snowfall_mm"] == pytest.approx(12.7)
    assert rows[18]["temperature_c"] == rows[16]["temperature_c"]
    assert rows[20]["temperature_c"] is None


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("Jct. 270 / Bodie Rd. _ _ _ _(20)4 _ (25)50", "Jct. 270 / Bodie Rd."),
        ("6 Mi. S of Jct. 203_ _ _ _(14)6", "6 Mi. S of Jct. 203"),
        ("Jct. 108  / 26 Mi. S of Nevada", "Jct. 108 / 26 Mi. S of Nevada"),
        ("Luther Pass", "Luther Pass"),
        ("Not Reported", None),
    ],
)
def test_clean_location(raw, clean):
    assert clean_location(raw) == clean


def test_interval_hours():
    assert interval_hours("2026-12-25T15:00:00+00:00/P1DT6H")[1] == 30
    with pytest.raises(ValueError, match="unexpected duration"):
        interval_hours("2026-12-25T15:00:00+00:00/PT30M")
