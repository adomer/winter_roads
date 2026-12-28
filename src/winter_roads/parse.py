"""Turn raw feed files into flat rows with typed columns."""

import re
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pyarrow as pa

PACIFIC = ZoneInfo("America/Los_Angeles")
TIMESTAMP = pa.timestamp("us", tz="UTC")

CHAIN_CONTROLS = pa.schema(
    [
        ("point_id", pa.string()),
        ("observed_at", TIMESTAMP),
        ("published_at", TIMESTAMP),
        ("status_changed_at", TIMESTAMP),
        ("in_service", pa.bool_()),
        ("status", pa.string()),
        ("status_description", pa.string()),
        ("district", pa.int32()),
        ("county", pa.string()),
        ("route", pa.string()),
        ("direction", pa.string()),
        ("location_name", pa.string()),
        ("nearby_place", pa.string()),
        ("postmile", pa.string()),
        ("elevation_ft", pa.int32()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("raw_key", pa.string()),
    ]
)

LANE_CLOSURES = pa.schema(
    [
        ("closure_key", pa.string()),
        ("closure_id", pa.string()),
        ("observed_at", TIMESTAMP),
        ("published_at", TIMESTAMP),
        ("requested_at", TIMESTAMP),
        ("scheduled_start_at", TIMESTAMP),
        ("scheduled_end_at", TIMESTAMP),
        ("is_end_indefinite", pa.bool_()),
        ("in_place_at", TIMESTAMP),
        ("cleared_at", TIMESTAMP),
        ("cancelled_at", TIMESTAMP),
        ("closure_type", pa.string()),
        ("work_type", pa.string()),
        ("facility", pa.string()),
        ("lanes_closed", pa.string()),
        ("total_lanes", pa.string()),
        ("estimated_delay", pa.string()),
        ("district", pa.int32()),
        ("county", pa.string()),
        ("route", pa.string()),
        ("travel_direction", pa.string()),
        ("begin_location", pa.string()),
        ("end_location", pa.string()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("end_latitude", pa.float64()),
        ("end_longitude", pa.float64()),
        ("raw_key", pa.string()),
    ]
)

WEATHER = pa.schema(
    [
        ("pass_id", pa.string()),
        ("observed_at", TIMESTAMP),
        ("issued_at", TIMESTAMP),
        ("valid_hour", TIMESTAMP),
        ("snowfall_mm", pa.float64()),
        ("precipitation_mm", pa.float64()),
        ("precipitation_probability", pa.float64()),
        ("temperature_c", pa.float64()),
        ("wind_gust_kmh", pa.float64()),
        ("snow_level_m", pa.float64()),
        ("raw_key", pa.string()),
    ]
)

# Feed name -> (column, whether the value is a total to spread across its hours)
WEATHER_FIELDS = {
    "snowfallAmount": ("snowfall_mm", True),
    "quantitativePrecipitation": ("precipitation_mm", True),
    "probabilityOfPrecipitation": ("precipitation_probability", False),
    "temperature": ("temperature_c", False),
    "windGust": ("wind_gust_kmh", False),
    "snowLevel": ("snow_level_m", False),
}


def _text(value: str | None) -> str | None:
    value = (value or "").strip()
    return None if value in ("", "Not Reported") else value


def _number(value: str | None) -> float | None:
    text = _text(value)
    try:
        return float(text) if text else None
    except ValueError:
        return None


def _integer(value: str | None) -> int | None:
    number = _number(value)
    return None if number is None else round(number)


def _pacific(date: str | None, time: str | None) -> datetime | None:
    """Caltrans chain control times are Pacific with no offset, so convert to UTC."""
    if not _text(date) or not _text(time):
        return None
    local = datetime.fromisoformat(f"{date}T{time}").replace(tzinfo=PACIFIC)
    return local.astimezone(UTC)


def _epoch(value: str | None) -> datetime | None:
    seconds = _integer(value)
    return datetime.fromtimestamp(seconds, UTC) if seconds else None


def clean_location(name: str | None) -> str | None:
    """District 9 pads names with '_ _ _(15)8', which is layout for its own display."""
    text = _text(name)
    if text is None:
        return None
    text = re.sub(r"\s*_(\s*_)+.*$", "", text)
    return re.sub(r"\s+", " ", text).strip() or None


def parse_chain_controls(doc: dict, scope: str, observed_at: datetime, key: str) -> list[dict]:
    rows = []
    for item in doc["data"]:
        cc = item["cc"]
        location, status = cc["location"], cc["statusData"]
        published, changed = cc["recordTimestamp"], status["statusTimestamp"]
        rows.append(
            {
                "point_id": cc["index"],
                "observed_at": observed_at,
                "published_at": _pacific(published["recordDate"], published["recordTime"]),
                "status_changed_at": _pacific(changed["statusDate"], changed["statusTime"]),
                "in_service": cc["inService"] == "true",
                "status": (status["status"] or "").strip().upper() or "NOT REPORTED",
                "status_description": _text(status["statusDescription"]),
                "district": _integer(location["district"]),
                "county": _text(location["county"]),
                "route": _text(location["route"]),
                "direction": _text(location["direction"]),
                "location_name": clean_location(location["locationName"]),
                "nearby_place": _text(location["nearbyPlace"]),
                "postmile": _text(location["postmile"]),
                "elevation_ft": _integer(location["elevation"]),
                "latitude": _number(location["latitude"]),
                "longitude": _number(location["longitude"]),
                "raw_key": key,
            }
        )
    return rows


def parse_lane_closures(doc: dict, scope: str, observed_at: datetime, key: str) -> list[dict]:
    rows = []
    for item in doc["data"]:
        lcs = item["lcs"]
        closure, location = lcs["closure"], lcs["location"]
        times, begin, end = closure["closureTimestamp"], location["begin"], location["end"]

        # Caltrans radio codes: 1097 = crew on scene, 1098 = finished, 1022 = cancelled.
        def code(number: int, closure: dict = closure) -> datetime | None:
            entry = closure[f"code{number}"]
            if entry[f"isCode{number}"] != "true":
                return None
            return _epoch(entry[f"code{number}Timestamp"][f"code{number}Epoch"])

        indefinite = times["isClosureEndIndefinite"] == "true"
        rows.append(
            {
                "closure_key": lcs["index"],
                "closure_id": closure["closureID"],
                "observed_at": observed_at,
                "published_at": _epoch(lcs["recordTimestamp"]["recordEpoch"]),
                "requested_at": _epoch(times["closureRequestEpoch"]),
                "scheduled_start_at": _epoch(times["closureStartEpoch"]),
                "scheduled_end_at": None if indefinite else _epoch(times["closureEndEpoch"]),
                "is_end_indefinite": indefinite,
                "in_place_at": code(1097),
                "cleared_at": code(1098),
                "cancelled_at": code(1022),
                "closure_type": _text(closure["typeOfClosure"]),
                "work_type": _text(closure["typeOfWork"]),
                "facility": _text(closure["facility"]),
                "lanes_closed": _text(closure["lanesClosed"]),
                "total_lanes": _text(closure["totalExistingLanes"]),
                "estimated_delay": _text(closure["estimatedDelay"]),
                "district": _integer(begin["beginDistrict"]),
                "county": _text(begin["beginCounty"]),
                "route": _text(begin["beginRoute"]),
                "travel_direction": _text(location["travelFlowDirection"]),
                "begin_location": clean_location(begin["beginLocationName"]),
                "end_location": clean_location(end["endLocationName"]),
                "latitude": _number(begin["beginLatitude"]),
                "longitude": _number(begin["beginLongitude"]),
                "end_latitude": _number(end["endLatitude"]),
                "end_longitude": _number(end["endLongitude"]),
                "raw_key": key,
            }
        )
    return rows


def interval_hours(valid_time: str) -> tuple[datetime, int]:
    """Split '2026-12-25T15:00:00+00:00/P1DT6H' into its start and length in hours."""
    start, duration = valid_time.split("/")
    match = re.fullmatch(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?)?", duration)
    if not match:
        raise ValueError(f"unexpected duration {duration!r}")
    days, hours = (int(part or 0) for part in match.groups())
    return datetime.fromisoformat(start).astimezone(UTC), days * 24 + hours


def parse_weather(doc: dict, scope: str, observed_at: datetime, key: str) -> list[dict]:
    """One row per forecast hour. Multi-hour snow and rain totals are spread evenly."""
    properties = doc["properties"]
    issued_at = datetime.fromisoformat(properties["updateTime"]).astimezone(UTC)
    hours: dict[datetime, dict] = {}
    for field, (column, is_total) in WEATHER_FIELDS.items():
        for entry in properties.get(field, {}).get("values", []):
            if entry["value"] is None:
                continue
            start, length = interval_hours(entry["validTime"])
            value = entry["value"] / length if is_total and length else entry["value"]
            for offset in range(length):
                hours.setdefault(start + timedelta(hours=offset), {})[column] = float(value)
    empty = {column: None for column, _ in WEATHER_FIELDS.values()}
    return [
        {
            "pass_id": scope,
            "observed_at": observed_at,
            "issued_at": issued_at,
            "valid_hour": hour,
            **empty,
            **values,
            "raw_key": key,
        }
        for hour, values in sorted(hours.items())
    ]


PARSERS = {
    "chain_controls": (parse_chain_controls, CHAIN_CONTROLS),
    "lane_closures": (parse_lane_closures, LANE_CLOSURES),
    "weather": (parse_weather, WEATHER),
}
