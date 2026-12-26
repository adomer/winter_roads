import json

import keyring
import pytest
from botocore.exceptions import ClientError
from keyring.errors import NoKeyringError

from winter_roads import r2_login
from winter_roads.raw_store import LocalStore, R2Store, open_store

ACCOUNT = "0123456789abcdef0123456789abcdef"


@pytest.fixture
def saved(monkeypatch, tmp_path):
    """A stand-in for Credential Manager, so tests never touch the real one."""
    entries = {}
    monkeypatch.setattr(keyring, "get_password", lambda *key: entries.get(key))
    monkeypatch.setattr(keyring, "set_password", lambda *args: entries.update({args[:2]: args[2]}))
    monkeypatch.setenv("WINTER_ROADS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("WINTER_ROADS_LOCAL_ONLY", raising=False)
    monkeypatch.delenv("R2_BUCKET", raising=False)
    answers = iter(["", f"https://{ACCOUNT}.r2.cloudflarestorage.com", " key-id "])
    monkeypatch.setattr("builtins.input", lambda prompt: next(answers))
    monkeypatch.setattr(r2_login, "getpass", lambda prompt: "hidden-value")
    return entries


class Bucket:
    def __init__(self, error=None):
        self.error = error

    def list_objects_v2(self, **kwargs):
        if self.error:
            raise self.error


def test_working_login_is_saved_and_used(saved, monkeypatch, capsys):
    assert isinstance(open_store(), LocalStore)
    monkeypatch.setattr(r2_login, "connect", lambda login: Bucket())
    r2_login.main()
    [entry] = saved.values()
    assert json.loads(entry)["R2_ACCOUNT_ID"] == ACCOUNT
    assert "hidden-value" not in capsys.readouterr().out

    store = open_store()
    assert isinstance(store, R2Store)
    assert store.bucket == "winter-roads-raw"
    monkeypatch.setenv("WINTER_ROADS_LOCAL_ONLY", "1")
    assert isinstance(open_store(), LocalStore)


def test_refused_login_is_not_saved(saved, monkeypatch):
    error = ClientError({"Error": {"Code": "403", "Message": "Forbidden"}}, "ListObjectsV2")
    monkeypatch.setattr(r2_login, "connect", lambda login: Bucket(error))
    with pytest.raises(SystemExit, match="Nothing was saved"):
        r2_login.main()
    assert not saved


def test_no_credential_store_means_local_files(saved, monkeypatch):
    def missing(*key):
        raise NoKeyringError

    monkeypatch.setattr(keyring, "get_password", missing)
    assert isinstance(open_store(), LocalStore)
