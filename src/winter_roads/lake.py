"""Load one day of raw snapshots into a Parquet partition."""

import json
import zlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from gzip import BadGzipFile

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


def _read(store: RawStore, key: str) -> bytes | Exception:
    """The file's contents, or the error if it cannot be unzipped.

    Any other error means that the storage failed, so it must stop the run.
    """
    try:
        return store.read(key)
    except (BadGzipFile, EOFError, zlib.error) as error:
        return error


def load_day(store: RawStore, source: str, date: str) -> LoadResult:
    """Rebuild the partition from every raw file for that UTC date.

    The partition is replaced as a whole, so replaying a day never duplicates rows.
    A file that cannot be read or parsed is reported and skipped; the raw copy stays put.
    If every file is bad, the day fails and keeps the partition it had.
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
            tables = [schema.empty_table()]
            bodies = pool.map(lambda key: _read(store, key), batch)
            for key, body in zip(batch, bodies, strict=True):
                try:
                    if isinstance(body, Exception):
                        raise body
                    raw = RawKey.parse(key)
                    rows = parse(json.loads(body), raw.scope, raw.observed_at, key)
                    tables.append(pa.Table.from_pylist(rows, schema=schema))
                # Feeds can break in any way, and nothing here touches storage.
                except Exception as error:
                    result.failed.append(f"{key}: {type(error).__name__} {error}")
            table = pa.concat_tables(tables)
            if table.num_rows:
                writer.write_table(table.combine_chunks())
            result.rows += table.num_rows
    if keys and len(result.failed) == len(keys):
        partial.unlink()
        raise ValueError(f"none of the {len(keys)} files could be read, such as {result.failed[0]}")
    partial.replace(target)
    return result
