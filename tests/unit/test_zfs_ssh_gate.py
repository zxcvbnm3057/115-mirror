import pytest

from app.config import ZfsSettings
from app.errors import ZfsEnvironmentError
from app.snapshot.zfs import ZfsAdapter


def test_ssh_transport_is_disabled_without_test_flag(monkeypatch):
    monkeypatch.delenv("NASB_ZFS_SSH_TEST", raising=False)
    with pytest.raises(ZfsEnvironmentError, match="test-only"):
        ZfsAdapter(ZfsSettings(dataset="tank/data", ssh_target="root@example"))


def test_ssh_transport_is_allowed_only_with_test_flag(monkeypatch):
    monkeypatch.setenv("NASB_ZFS_SSH_TEST", "1")
    adapter = ZfsAdapter(
        ZfsSettings(
            dataset="tank/data",
            ssh_target="root@example",
            ssh_identity_file=None,
        )
    )
    assert adapter.settings.ssh_target == "root@example"
