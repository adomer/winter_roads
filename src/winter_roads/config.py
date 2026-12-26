"""Paths and feed settings shared by the collector, Dagster and dbt."""

import json
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
FEEDS = json.loads((REPO_ROOT / "config" / "feeds.json").read_text(encoding="utf-8"))
SOURCES = ("chain_controls", "lane_closures", "weather")


def data_dir() -> Path:
    """Folder holding raw/, lake/, exports/ and the DuckDB warehouse."""
    path = Path(os.environ.get("WINTER_ROADS_DATA_DIR", "data"))
    return path if path.is_absolute() else REPO_ROOT / path


def feed_urls() -> list[tuple[str, str, str]]:
    """Every feed as (source, scope, url). Mirrors collector/src/schedule.ts."""
    base = "https://cwwp2.dot.ca.gov/data"
    urls = []
    for d in FEEDS["districts"]:
        urls.append(("chain_controls", f"d{d:02}", f"{base}/d{d}/cc/ccStatusD{d:02}.json"))
        urls.append(("lane_closures", f"d{d:02}", f"{base}/d{d}/lcs/lcsStatusD{d:02}.json"))
    for p in FEEDS["passes"]:
        urls.append(("weather", p["id"], f"https://api.weather.gov/gridpoints/{p['grid']}"))
    return urls
