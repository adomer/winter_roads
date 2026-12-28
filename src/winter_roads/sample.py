"""Make a fictional storm and run the whole pipeline on it.

python -m winter_roads.sample

Everything goes to data_sample/, away from real data. The storm, its dates and the
closures are invented. Only the file layouts match the real feeds.
"""

import json
import os
from datetime import UTC, datetime, timedelta

from winter_roads.config import FEEDS, data_dir
from winter_roads.parse import PACIFIC
from winter_roads.raw_store import LocalStore, make_key

DAYS = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]
START = datetime(2026, 12, 1, tzinfo=UTC)
END = datetime(2026, 12, 4, 12, tzinfo=UTC)


def _pacific(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=PACIFIC)


# The collector is down for two hours after the storm.
OUTAGE = (_pacific(3, 14), _pacific(3, 16))

# Status changes per pass. Passes not listed stay at R-0.
STORMS = {
    "donner": [
        (_pacific(2, 9, 12), "R-1"),
        (_pacific(2, 11, 47), "R-2"),
        (_pacific(2, 16, 5), "HT"),
        (_pacific(2, 18, 31), "R-2"),
        (_pacific(3, 5, 20), "R-0"),
    ],
    "echo": [(_pacific(2, 10, 26), "R-2"), (_pacific(2, 23, 3), "R-0")],
    "conway": [(_pacific(2, 13, 41), "R-1"), (_pacific(2, 19, 8), "R-0")],
    "ebbetts": [(datetime(2026, 11, 14, 18, tzinfo=UTC), "ROAD CLOSED")],
}
# Inches forecast for 2 December. Conway is a miss and Carson is a false alarm.
FORECAST_SNOW = {"donner": 14, "echo": 9, "carson": 4, "conway": 0.2}
DISTRICTS = {"donner": 3, "echo": 3, "luther": 3, "conway": 9, "crestview": 9}


def _stamp(at: datetime, prefix: str) -> dict:
    local = at.astimezone(PACIFIC)
    return {f"{prefix}Date": f"{local:%Y-%m-%d}", f"{prefix}Time": f"{local:%H:%M:%S}"}


def _chain_point(place: dict, at: datetime) -> dict:
    status, changed = "R-0", datetime(2026, 11, 20, 20, tzinfo=UTC)
    for moment, new_status in STORMS.get(place["id"], []):
        if moment <= at:
            status, changed = new_status, moment
    return {
        "cc": {
            "index": f"SAMPLE-{place['id'].upper()}",
            "recordTimestamp": _stamp(at, "record"),
            "location": {
                "district": str(DISTRICTS.get(place["id"], 10)),
                "locationName": f"{place['name']} _ _ _ _ _(15)8",
                "nearbyPlace": "Sample",
                "longitude": str(place["longitude"]),
                "latitude": str(place["latitude"]),
                "elevation": "7000",
                "direction": "East",
                "county": "Sample",
                "route": place["route"],
                "routeSuffix": "",
                "postmilePrefix": "",
                "postmile": "1.00",
                "alignment": "",
                "milepost": "1.00",
            },
            "inService": "true",
            "statusData": {
                "statusTimestamp": _stamp(changed, "status"),
                "status": status,
                "statusDescription": "Sample data",
            },
        }
    }


def _code(number: int, at: datetime | None) -> dict:
    stamp = {"Date": "", "Time": "", "Epoch": ""}
    if at:
        stamp = {**_stamp(at, ""), "Epoch": str(int(at.timestamp()))}
    return {
        f"isCode{number}": "true" if at else "false",
        f"code{number}Timestamp": {f"code{number}{name}": v for name, v in stamp.items()},
    }


def _closure(name: str, now: datetime, start: datetime, **codes: datetime) -> dict:
    end, requested = start + timedelta(hours=6), start - timedelta(days=5)
    times: dict[str, str] = {"isClosureEndIndefinite": "false"}
    for label, at in (("Request", requested), ("Start", start), ("End", end)):
        times |= _stamp(at, f"closure{label}")
        times[f"closure{label}Epoch"] = str(int(at.timestamp()))
    reached = {number: at if at and at <= now else None for number, at in codes.items()}

    def side(prefix: str) -> dict:
        values = {
            "District": "3",
            "LocationName": f"Sample {prefix}",
            "County": "Sample",
            "Route": "I-80",
            "Latitude": "39.3426",
            "Longitude": "-120.3387",
        }
        return {prefix + key: value for key, value in values.items()}

    return {
        "lcs": {
            "index": f"SAMPLE-{name}",
            "recordTimestamp": {
                **_stamp(now, "record"),
                "recordEpoch": str(int(now.timestamp())),
            },
            "location": {
                "travelFlowDirection": "East",
                "begin": side("begin"),
                "end": side("end"),
            },
            "closure": {
                "closureID": name,
                "logNumber": "1",
                "closureTimestamp": times,
                "facility": "Mainline",
                "typeOfClosure": "Lane",
                "typeOfWork": "Sign Work",
                "durationOfClosure": "Standard",
                "estimatedDelay": "Not Reported",
                "lanesClosed": "1",
                "totalExistingLanes": "2",
                "isCHINReportable": "false",
                "code1097": _code(1097, reached.get("c1097")),
                "code1098": _code(1098, reached.get("c1098")),
                "code1022": _code(1022, reached.get("c1022")),
            },
        }
    }


def _forecast(place: dict, at: datetime) -> dict:
    issued = at.replace(minute=0)
    storm_start = _pacific(2, 0).astimezone(UTC)
    snow = [
        {
            "validTime": f"{(storm_start + timedelta(hours=h)).isoformat()}/PT6H",
            "value": FORECAST_SNOW.get(place["id"], 0) * 25.4 / 4,
        }
        for h in range(0, 24, 6)
    ]
    return {
        "properties": {
            "updateTime": issued.isoformat(),
            "snowfallAmount": {"uom": "wmoUnit:mm", "values": snow},
            "temperature": {
                "uom": "wmoUnit:degC",
                "values": [{"validTime": f"{issued.isoformat()}/P7D", "value": -4}],
            },
        }
    }


def write_sample(store: LocalStore) -> None:
    def write(source: str, scope: str, at: datetime, doc: dict) -> None:
        store.write(make_key(source, scope, at), json.dumps(doc).encode())

    at = START
    while at < END:
        if not OUTAGE[0] <= at < OUTAGE[1]:
            points = [_chain_point(place, at) for place in FEEDS["passes"]]
            write("chain_controls", "d03", at, {"data": points})
            if at.minute == 0:
                closures = [
                    _closure(
                        "FINISHED",
                        at,
                        _pacific(1, 9),
                        c1097=_pacific(1, 9, 25),
                        c1098=_pacific(1, 14),
                    ),
                    _closure("CANCELLED", at, _pacific(2, 9), c1022=_pacific(2, 7)),
                ]
                write("lane_closures", "d03", at, {"data": closures})
            if at.minute == 0 and at.hour % 6 == 0:
                for place in FEEDS["passes"]:
                    write("weather", place["id"], at, _forecast(place, at))
        at += timedelta(minutes=10)


def main() -> None:
    # Always local and always separate, whatever the environment says.
    os.environ["WINTER_ROADS_DATA_DIR"] = "data_sample"
    os.environ["WINTER_ROADS_LOCAL_ONLY"] = "1"
    write_sample(LocalStore(data_dir()))

    from winter_roads.definitions import defs

    job = defs.get_job_def("refresh")
    for day in DAYS:
        job.execute_in_process(partition_key=day)
    print(f"\nDone. See {data_dir() / 'exports' / 'pass_report.json'}")


if __name__ == "__main__":
    main()
