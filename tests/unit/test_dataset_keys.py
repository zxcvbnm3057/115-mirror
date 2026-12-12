import json
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from io import StringIO

import pytest

from app.errors import IntegrityError, ValidationError
from app.web.runtime import RuntimeStore


FIRST = "1a" * 32
SECOND = "2b" * 32


def test_dataset_keys_are_independent_stable_and_sealed(tmp_path):
    path = tmp_path / "runtime.json"
    path.write_text(json.dumps({"security": {"repo_key_hex": "fe" * 32}}))
    store = RuntimeStore(path)
    assert store.dataset_key("tank/first") is None
    store.save_dataset_key("tank/first", FIRST)
    store.save_dataset_key("tank/second", SECOND)
    store.save_dataset_key("tank/first", FIRST.upper())
    fresh = RuntimeStore(path)
    assert fresh.dataset_key("tank/first") == bytes.fromhex(FIRST)
    assert fresh.dataset_key("tank/second") == bytes.fromhex(SECOND)
    assert fresh.dataset_key("tank/third") is None
    assert fresh.configured_datasets() == {"tank/first", "tank/second"}
    key_store = tmp_path / "dataset-keys.json"
    raw = key_store.read_text()
    assert FIRST not in raw and SECOND not in raw
    for secret_path in (key_store, tmp_path / "local-key"):
        assert secret_path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(ValidationError, match="immutable"):
        fresh.save_dataset_key("tank/first", "ff" * 32)
    with pytest.raises(ValidationError, match="different key"):
        fresh.save_dataset_key("tank/third", FIRST)
    with pytest.raises(ValidationError, match="64 hexadecimal"):
        fresh.save_dataset_key("tank/first", "")


def test_dataset_key_is_bound_to_dataset_and_lost_local_secret_is_not_replaced(tmp_path):
    store = RuntimeStore(tmp_path / "runtime.json")
    store.save_dataset_key("tank/first", FIRST)
    store.save_dataset_key("tank/second", SECOND)
    path = tmp_path / "dataset-keys.json"
    original = path.read_text()
    data = json.loads(original)
    data["keys"]["tank/first"] = data["keys"]["tank/second"]
    path.write_text(json.dumps(data))
    with pytest.raises(IntegrityError, match="cannot be unsealed"):
        store.dataset_key("tank/first")
    path.write_text(original)
    (tmp_path / "local-key").unlink()
    with pytest.raises(IntegrityError, match="cannot be unsealed"):
        store.dataset_key("tank/first")
    assert not (tmp_path / "local-key").exists()


def test_conflicting_initial_writes_cannot_replace_dataset_key(tmp_path):
    path = tmp_path / "runtime.json"

    def save(key):
        try:
            RuntimeStore(path).save_dataset_key("tank/first", key)
        except ValidationError:
            return None
        return bytes.fromhex(key)

    with ThreadPoolExecutor(2) as executor:
        winners = [result for result in executor.map(save, [FIRST, SECOND]) if result]
    assert len(winners) == 1
    assert RuntimeStore(path).dataset_key("tank/first") == winners[0]


def test_damaged_dataset_store_is_not_overwritten(tmp_path):
    path = tmp_path / "dataset-keys.json"
    path.write_text("{broken")
    store = RuntimeStore(tmp_path / "runtime.json")
    with pytest.raises(IntegrityError, match="cannot be read"):
        store.save_dataset_key("tank/first", FIRST)
    assert path.read_text() == "{broken"


def test_cli_configures_key_without_repository_or_secret_output(tmp_path, monkeypatch, capsys):
    from app import cli
    from app.config import load_settings

    base = load_settings()
    paths = replace(base.paths, **{
        name: tmp_path / name for name in (
            "data_dir", "database_dir", "log_dir", "temp_dir", "state_dir", "secret_dir",
        )
    })
    monkeypatch.setattr(cli, "load_settings", lambda _: replace(base, paths=paths))
    monkeypatch.setattr(cli, "_configure_logging", lambda _: None)
    monkeypatch.setattr("sys.stdin", StringIO(FIRST + "\n"))
    assert cli.main(["keys", "set", "--dataset", "tank/one", "--key-stdin"]) == 0
    assert FIRST not in capsys.readouterr().out
    assert cli.main(["keys", "status", "--dataset", "tank/one"]) == 0
    assert capsys.readouterr().out.strip() == "configured"
    assert cli.main(["keys", "status", "--dataset", "tank/two"]) == 0
    assert capsys.readouterr().out.strip() == "not configured"
    assert not (paths.state_dir / "repositories.json").exists()


def test_delete_dataset_key_removes_only_the_requested_dataset(tmp_path):
    store = RuntimeStore(tmp_path / "runtime.json")
    store.save_dataset_key("tank/first", FIRST)
    store.save_dataset_key("tank/second", SECOND)
    assert store.delete_dataset_key("tank/first") is True
    assert store.dataset_key("tank/first") is None
    assert store.dataset_key("tank/second") == bytes.fromhex(SECOND)
    assert store.delete_dataset_key("tank/first") is False
    assert store.configured_datasets() == {"tank/second"}
