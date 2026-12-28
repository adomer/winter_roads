import http.client

from winter_roads import collect
from winter_roads.config import feed_urls
from winter_roads.raw_store import LocalStore


def test_cut_off_download_does_not_stop_the_collector(tmp_path, monkeypatch):
    urls = [url for _, _, url in feed_urls()]

    def fetch(url: str) -> bytes:
        if url == urls[0]:
            raise http.client.IncompleteRead(b"half")
        return b"{}"

    monkeypatch.setattr(collect, "fetch", fetch)
    assert collect.collect_once(LocalStore(tmp_path)) == 1
    assert len(list(tmp_path.rglob("*.json.gz"))) == len(urls) - 1
