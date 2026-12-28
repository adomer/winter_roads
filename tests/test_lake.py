"""A bad file must never lose the rest of the day."""

import copy
import gzip
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from winter_roads.lake import load_day
from winter_roads.raw_store import LocalStore

FIXTURE = Path(__file__).parent / "fixtures" / "chain_controls.json"
GOOD = json.loads(FIXTURE.read_text())
DAY = "2026-12-26"
FOLDER = f"raw/chain_controls/dt={DAY}/d03"


def with_elevation(value: object) -> bytes:
    doc = copy.deepcopy(GOOD)
    doc["data"][0]["cc"]["location"]["elevation"] = value
    return gzip.compress(json.dumps(doc).encode())


def with_index(value: object) -> bytes:
    doc = copy.deepcopy(GOOD)
    doc["data"][0]["cc"]["index"] = value
    return gzip.compress(json.dumps(doc).encode())


PACKED = gzip.compress(json.dumps(GOOD).encode())
BAD_FILES = {
    "cut off": PACKED[: len(PACKED) // 2],
    "damaged": PACKED[:20] + bytes(20) + PACKED[40:],
    "not gzip": b"<html>Service unavailable</html>",
    "not JSON": gzip.compress(b'{"data": ['),
    "not text": gzip.compress(b"\xff\xfe\xfa"),
    "number for text": with_elevation(7000),
    "infinite number": with_elevation("inf"),
    "wrong column type": with_index(5),
}


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("WINTER_ROADS_DATA_DIR", str(tmp_path))
    return LocalStore(tmp_path)


def save(store: LocalStore, time: str, packed: bytes) -> None:
    path = store.root / FOLDER / f"20261226T{time}00Z.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(packed)


@pytest.mark.parametrize("bad", BAD_FILES.values(), ids=BAD_FILES.keys())
def test_bad_file_is_reported_and_skipped(store, bad):
    save(store, "0000", PACKED)
    save(store, "0005", bad)
    save(store, "0010", PACKED)
    result = load_day(store, "chain_controls", DAY)
    assert (result.files, result.rows, len(result.failed)) == (3, 2, 1)


def test_day_with_only_bad_files_keeps_what_was_loaded(store):
    save(store, "0000", PACKED)
    load_day(store, "chain_controls", DAY)
    save(store, "0000", b"")
    with pytest.raises(ValueError, match="none of the 1 files"):
        load_day(store, "chain_controls", DAY)
    [parquet] = (store.root / "lake" / "chain_controls" / f"dt={DAY}").iterdir()
    assert pq.read_table(parquet, partitioning=None).num_rows == 1


def test_storage_failure_stops_the_load(store, monkeypatch):
    save(store, "0000", PACKED)
    save(store, "0005", PACKED)

    def fail(key: str) -> bytes:
        raise ConnectionError("storage is down")

    monkeypatch.setattr(store, "read", fail)
    with pytest.raises(ConnectionError):
        load_day(store, "chain_controls", DAY)
