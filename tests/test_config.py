import csv

from winter_roads.config import FEEDS, REPO_ROOT


def test_dbt_passes_match_feed_settings():
    with open(REPO_ROOT / "dbt" / "seeds" / "passes.csv", newline="") as file:
        seeds = {row["pass_id"]: row for row in csv.DictReader(file)}
    assert list(seeds) == [place["id"] for place in FEEDS["passes"]]
    for place in FEEDS["passes"]:
        seed = seeds[place["id"]]
        assert (seed["pass_name"], seed["route"]) == (place["name"], place["route"])
        assert float(seed["latitude"]) == place["latitude"]
        assert float(seed["longitude"]) == place["longitude"]
