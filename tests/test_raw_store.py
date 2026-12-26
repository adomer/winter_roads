import gzip
import io

from winter_roads.raw_store import LocalStore, R2Store

FOLDER = "raw/weather/dt=2026-12-26/donner"
REMOTE = f"{FOLDER}/20261226T000000Z.json.gz"
LOCAL = f"{FOLDER}/20261226T000500Z.json.gz"


class FakeR2:
    """Just enough of the S3 client, holding one file."""

    def __init__(self):
        self.reads = 0

    def get_object(self, Bucket: str, Key: str) -> dict:
        self.reads += 1
        return {"Body": io.BytesIO(gzip.compress(b'{"a": 1}'))}

    def get_paginator(self, name: str) -> "FakeR2":
        return self

    def paginate(self, **kwargs: str) -> list[dict]:
        return [{"Contents": [{"Key": REMOTE}]}]


def test_r2_files_are_downloaded_once(tmp_path):
    client = FakeR2()
    store = R2Store(client, "bucket", LocalStore(tmp_path))
    assert store.read(REMOTE) == store.read(REMOTE) == b'{"a": 1}'
    assert client.reads == 1


def test_files_collected_on_this_computer_still_count(tmp_path):
    cache = LocalStore(tmp_path)
    cache.write(LOCAL, b"{}")
    store = R2Store(FakeR2(), "bucket", cache)
    assert store.keys("weather", "2026-12-26") == [REMOTE, LOCAL]
