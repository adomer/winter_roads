"""Read and write raw snapshots, on disk or in Cloudflare R2.

Keys look like raw/<source>/dt=<UTC date>/<scope>/<UTC timestamp>.json.gz.
"""

import gzip
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from winter_roads.config import data_dir

STAMP = "%Y%m%dT%H%M%SZ"


@dataclass(frozen=True)
class RawKey:
    key: str
    scope: str
    observed_at: datetime

    @classmethod
    def parse(cls, key: str) -> "RawKey":
        _, _, _, scope, filename = key.split("/")
        stamp = filename.removesuffix(".json.gz")
        return cls(key, scope, datetime.strptime(stamp, STAMP).replace(tzinfo=UTC))


def make_key(source: str, scope: str, at: datetime) -> str:
    at = at.astimezone(UTC)
    return f"raw/{source}/dt={at:%Y-%m-%d}/{scope}/{at.strftime(STAMP)}.json.gz"


class RawStore(Protocol):
    def dates(self, source: str) -> list[str]: ...
    def keys(self, source: str, date: str) -> list[str]: ...
    def read(self, key: str) -> bytes: ...


class LocalStore:
    def __init__(self, root: Path):
        self.root = root

    def dates(self, source: str) -> list[str]:
        folders = (self.root / "raw" / source).glob("dt=*")
        return sorted(p.name.removeprefix("dt=") for p in folders)

    def keys(self, source: str, date: str) -> list[str]:
        files = (self.root / "raw" / source / f"dt={date}").glob("*/*.json.gz")
        return sorted(p.relative_to(self.root).as_posix() for p in files)

    def read(self, key: str) -> bytes:
        return gzip.decompress((self.root / key).read_bytes())

    def write(self, key: str, body: bytes) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write then rename, so a reader never sees half a file.
        partial = path.with_suffix(".partial")
        partial.write_bytes(gzip.compress(body))
        partial.replace(path)


class R2Store:
    """Raw files in R2, each downloaded once and then kept in the local data folder.

    Raw files never change, so the local copy is always good. This keeps reads close to
    one per file, however often a day is reloaded. Files that collect.py saved on this
    computer are included too.
    """

    def __init__(self, client: Any, bucket: str, cache: LocalStore):
        self.client = client
        self.bucket = bucket
        self.cache = cache

    def _pages(self, **kwargs: str) -> Iterator[dict]:
        paginator = self.client.get_paginator("list_objects_v2")
        yield from paginator.paginate(Bucket=self.bucket, **kwargs)

    def dates(self, source: str) -> list[str]:
        pages = self._pages(Prefix=f"raw/{source}/dt=", Delimiter="/")
        prefixes = [p["Prefix"] for page in pages for p in page.get("CommonPrefixes", [])]
        remote = {p.rstrip("/").rsplit("dt=", 1)[1] for p in prefixes}
        return sorted(remote.union(self.cache.dates(source)))

    def keys(self, source: str, date: str) -> list[str]:
        pages = self._pages(Prefix=f"raw/{source}/dt={date}/")
        remote = {o["Key"] for page in pages for o in page.get("Contents", [])}
        return sorted(remote.union(self.cache.keys(source, date)))

    def read(self, key: str) -> bytes:
        if not (self.cache.root / key).exists():
            packed = self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            self.cache.write(key, gzip.decompress(packed))
        return self.cache.read(key)


def open_store() -> RawStore:
    """R2 when R2_BUCKET is set, otherwise the local data folder."""
    bucket = os.environ.get("R2_BUCKET")
    if not bucket:
        return LocalStore(data_dir())

    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )
    return R2Store(client, bucket, LocalStore(data_dir()))
