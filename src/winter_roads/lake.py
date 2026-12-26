"""Load one day of raw snapshots into a Parquet partition."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq

from winter_roads.config import data_dir
from winter_roads.parse import PARSERS
from winter_roads.raw_store import RawKey, RawStore


@dataclass
class LoadResult:
    files: int = 0
    rows: int = 0
    failed: list[str] = field(default_factory=list)


def load_day(store: RawStore, source: str, date: str) -> LoadResult:
    """Rebuild the partition from every raw file for that UTC date.

    The partition is replaced as a whole, so replaying a day never duplicates rows.
    A file that cannot be parsed is reported and skipped; the raw copy stays put.
    """
    parse, schema = PARSERS[source]
    keys = store.keys(source, date)
    result = LoadResult(files=len(keys))
    folder = data_dir() / "lake" / source / f"dt={date}"
    folder.mkdir(parents=True, exist_ok=True)
    target, partial = folder / "data.parquet", folder / "data.partial"

    with (
        ThreadPoolExecutor(max_workers=8) as pool,
        pq.ParquetWriter(partial, schema) as writer,
    ):
        # An empty first batch keeps the file readable on a day with no rows.
        writer.write_table(schema.empty_table())
        # Small batches keep a full day of snapshots out of memory.
        for start in range(0, len(keys), 32):
            batch = keys[start : start + 32]
            rows: list[dict] = []
            for key, body in zip(batch, pool.map(store.read, batch), strict=True):
                try:
                    raw = RawKey.parse(key)
                    rows.extend(parse(json.loads(body), raw.scope, raw.observed_at, key))
                except (ValueError, KeyError, TypeError) as error:
                    result.failed.append(f"{key}: {type(error).__name__} {error}")
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=schema))
            result.rows += len(rows)
    partial.replace(target)
    return result
