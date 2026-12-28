"""Load every day that has new raw files, then stop: python -m winter_roads.update

For a scheduled job, where Dagster is not left running and so its sensor cannot do this.
"""

import json

from winter_roads.config import data_dir
from winter_roads.definitions import days_with_new_files, defs, refresh
from winter_roads.raw_store import open_store


def main() -> None:
    # The number of raw files each day had when it was loaded, like the sensor's cursor.
    record = data_dir() / "loaded.json"
    loaded = json.loads(record.read_text(encoding="utf-8")) if record.exists() else {}
    new = days_with_new_files(open_store(), loaded)
    if not new:
        raise SystemExit("No new raw files. Is the collector running, and is the R2 login set?")

    job = defs.get_job_def(refresh.name)
    for date, files in new.items():
        print(f"Loading {date} ({files} files)", flush=True)
        job.execute_in_process(partition_key=date)
        loaded[date] = files
        record.write_text(json.dumps(loaded), encoding="utf-8")


if __name__ == "__main__":
    main()
