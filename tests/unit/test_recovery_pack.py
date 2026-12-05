import os

import pytest

from app.crypto.keys import (
    KdfParams,
    create_recovery_pack,
    extract_master_key,
    key_payload,
    open_recovery_pack,
)
from app.errors import IntegrityError, ValidationError

PARAMS = KdfParams(time_cost=1, memory_kib=8 * 1024, parallelism=1)


def test_recovery_pack_roundtrip_and_wrong_passphrase():
    master = os.urandom(32)
    payload = key_payload(
        repo_id="repo1",
        remote_root_id="123",
        master_key=master,
        catalogs=[{"generation": 7, "commit_id": "abc"}],
    )
    first = create_recovery_pack("correct horse", payload, params=PARAMS)
    second = create_recovery_pack("correct horse", payload, params=PARAMS)
    assert first != second  # fresh salt/nonce
    opened = open_recovery_pack("correct horse", first)
    assert opened["repo_id"] == "repo1"
    assert extract_master_key(opened, "repo1") == master
    with pytest.raises(IntegrityError, match="passphrase"):
        open_recovery_pack("wrong", first)


def test_recovery_pack_rejects_version_and_empty_passphrase():
    with pytest.raises(ValidationError):
        create_recovery_pack("", key_payload(repo_id="r", remote_root_id="1", master_key=os.urandom(32)))
    data = bytearray(create_recovery_pack("pw", key_payload(repo_id="r", remote_root_id="1", master_key=os.urandom(32)), params=PARAMS))
    data[8] = 99
    with pytest.raises(IntegrityError, match="version"):
        open_recovery_pack("pw", bytes(data))


def test_runtime_repo_key_is_sealed(tmp_path):
    from app.web.runtime import RuntimeStore

    store = RuntimeStore(tmp_path / "runtime.json")
    key = os.urandom(32)
    store.save_repo_key(key.hex())
    assert store.repo_key() == key
    raw = (tmp_path / "runtime.json").read_text()
    assert key.hex() not in raw
    assert "repo_key_sealed" in raw
    assert (tmp_path / "local-key").stat().st_mode & 0o777 == 0o600


def test_repository_key_cannot_be_replaced_or_cleared(tmp_path):
    from app.errors import ValidationError
    from app.web.runtime import RuntimeStore

    store = RuntimeStore(tmp_path / "runtime.json")
    first = os.urandom(32)
    store.save_repo_key(first.hex())
    with pytest.raises(ValidationError, match="immutable"):
        store.save_repo_key(os.urandom(32).hex())
    with pytest.raises(ValidationError, match="immutable"):
        store.save_repo_key(None)
    assert store.repo_key() == first
