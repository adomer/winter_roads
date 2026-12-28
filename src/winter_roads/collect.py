"""Collect the live feeds onto this computer, without Cloudflare.

python -m winter_roads.collect              one snapshot of every feed
python -m winter_roads.collect --every 5    repeat every five minutes until Ctrl+C
"""

import argparse
import http.client
import json
import time
import urllib.request
from datetime import UTC, datetime

from winter_roads.config import data_dir, feed_urls
from winter_roads.raw_store import LocalStore, make_key

USER_AGENT = "winter-roads-pipeline/0.1"


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=20) as response:
        body = response.read()
    if not isinstance(json.loads(body), dict):
        raise ValueError("expected a JSON object")
    return body


def collect_once(store: LocalStore) -> int:
    """Store every feed that answers, and return how many failed."""
    failures = 0
    for source, scope, url in feed_urls():
        try:
            body = fetch(url)
        except (OSError, ValueError, http.client.HTTPException) as error:
            failures += 1
            print(f"FAILED {source}/{scope}: {error}")
            continue
        key = make_key(source, scope, datetime.now(UTC))
        store.write(key, body)
        print(f"stored {key}")
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect the live road and weather feeds.")
    parser.add_argument("--every", type=float, metavar="MINUTES", help="repeat until stopped")
    args = parser.parse_args()
    store = LocalStore(data_dir())

    if not args.every:
        raise SystemExit(1 if collect_once(store) else 0)
    try:
        while True:
            collect_once(store)
            time.sleep(args.every * 60)
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()
