"""Real OpenZFS command test through the SSH zfsbox proxy.

Set:
  ZFSBOX_SSH_TARGET=root@192.168.137.50
  ZFSBOX_SSH_KEY=/home/dsh/projects/115/.zfsbox/data/.zfsbox/state/linux-qemu/id_ed25519
  ZFSBOX_SSH_PORT=12023
  ZFSBOX_DATASET=tank/data
"""

from __future__ import annotations

import contextlib
import os
import subprocess
import time

import pytest

from app.config import ZfsSettings
from app.snapshot.zfs import ZfsAdapter

TARGET = os.environ.get("ZFSBOX_SSH_TARGET", "")
KEY = os.environ.get("ZFSBOX_SSH_KEY", "")
PORT = int(os.environ.get("ZFSBOX_SSH_PORT", "12023"))
DATASET = os.environ.get("ZFSBOX_DATASET", "tank/data")
if TARGET:
    # The SSH transport is intentionally test-only; production adapters reject
    # this setting without the explicit test flag.
    os.environ.setdefault("NASB_ZFS_SSH_TEST", "1")

pytestmark = pytest.mark.skipif(
    not TARGET or not KEY or not os.path.exists(KEY),
    reason="zfsbox SSH proxy is not configured",
)


def _guest_shell(command: str) -> str:
    result = subprocess.run(
        [
            "ssh", "-i", KEY, "-p", str(PORT),
            "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            TARGET, "--", "sh", "-lc", command,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return result.stdout


@pytest.mark.timeout(300)
def test_real_zfs_commands_through_ssh_proxy():
    adapter = ZfsAdapter(
        ZfsSettings(
            dataset=DATASET,
            binary="zfs",
            hold_tag="nasbackup-test",
            snapshot_prefix="s115test",
            ssh_target=TARGET,
            ssh_port=PORT,
            ssh_identity_file=KEY,
            ssh_strict_host_key=False,
            command_timeout_seconds=30,
        )
    )
    env = adapter.check_environment()
    assert env.ok, env.problems
    assert env.zfs_version
    assert env.dataset_guid
    assert env.mountpoint == "/mnt/tank/data"
    assert env.snapdir in {"hidden", "visible"}

    first = "s115test-live-a"
    second = "s115test-live-b"
    marker = f"/mnt/tank/data/zfsbox-{int(time.time())}.txt"
    try:
        adapter.create_snapshot(first)
        _guest_shell(f"echo zfsbox-test > {marker}")
        adapter.create_snapshot(second)
        diff = adapter.diff(first, second)
        assert any(item.path.endswith(marker.encode()) for item in diff), diff
        snaps = {item.name for item in adapter.list_snapshots()}
        assert first in snaps and second in snaps
        held = adapter.create_and_hold("s115test-held")
        assert held.guid
        assert "nasbackup-test" in held.holds
    finally:
        for name in (first, second, "s115test-held"):
            with contextlib.suppress(Exception):
                adapter.cleanup_snapshot(name)
        _guest_shell(f"rm -f {marker} || true")
