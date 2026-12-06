from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from app.config import load_settings
from app.database.index import EntryVersion, ViewEntry
from app.errors import ConfigError, IntegrityError, OperationCancelled
from app.restore.engine import RestoreExecutor


class _Index:
    def __init__(self, *entries):
        self.entries = entries

    def get_snapshot(self, snapshot_id):
        return object()

    def view_entries(self, snapshot_id, *, prefix):
        yield from (entry for entry in self.entries if entry.path.startswith(prefix))

    def view_get(self, snapshot_id, relative_path):
        return next(entry for entry in self.entries if entry.path == relative_path)


def _entry(path, kind="FILE", **kwargs):
    return ViewEntry(path, EntryVersion("v", 1, kind, mode=0o700, **kwargs))


def _executor(target, *entries, **kwargs):
    return RestoreExecutor(
        index=_Index(*entries), storage=None, repository_key=None, target_root=target, **kwargs,
    )


def test_web_restore_root_config(tmp_path, monkeypatch):
    monkeypatch.delenv("NASB_WEB_RESTORE_ROOT", raising=False)
    cfg = tmp_path / "restore-config.toml"
    assert str(load_settings(cfg).web.restore_root) == "/restore"
    cfg.write_text(f'[web]\nrestore_root = "{tmp_path / "from-config"}"\n')
    assert load_settings(cfg).web.restore_root == tmp_path / "from-config"
    monkeypatch.setenv("NASB_WEB_RESTORE_ROOT", str(tmp_path / "from-env"))
    assert load_settings(cfg).web.restore_root == tmp_path / "from-env"
    for invalid in ("relative", "/", "/restore/../var"):
        monkeypatch.setenv("NASB_WEB_RESTORE_ROOT", invalid)
        with pytest.raises(ConfigError, match="web.restore_root"):
            load_settings(cfg)


def test_invalid_directory_component_is_reported(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    (target / "placeholder").write_bytes(b"existing regular file")
    result = _executor(target, _entry(b"/placeholder/child")).restore("s1")
    assert result.restored_files == 0
    assert len(result.failures) == 1
    assert (target / "placeholder").read_bytes() == b"existing regular file"


def test_directory_component_must_not_be_a_symlink(tmp_path):
    existing = tmp_path / "existing"
    existing.mkdir()
    (tmp_path / "link").symlink_to(existing, target_is_directory=True)
    result = _executor(tmp_path, _entry(b"/link/child")).restore("s1")
    assert len(result.failures) == 1
    assert list(existing.iterdir()) == []


def test_configured_root_must_already_exist(tmp_path):
    root = tmp_path / "unmounted"
    executor = _executor(root / "restore", _entry(b"/file"), trusted_root=root)
    with pytest.raises(FileNotFoundError):
        executor.restore("s1")
    assert not root.exists()


def test_failed_overwrite_preserves_old_file_and_cleans_staging(tmp_path, monkeypatch):
    dest = tmp_path / "file"
    dest.write_bytes(b"old")
    executor = _executor(tmp_path, _entry(b"/file"), overwrite=True)

    def refuse_attrs(*args, **kwargs):
        assert dest.read_bytes() == b"old"
        raise IntegrityError("metadata validation failed")

    monkeypatch.setattr(executor, "_apply_attrs", refuse_attrs)
    result = executor.restore("s1")
    assert result.restored_files == 0
    assert "metadata validation failed" in result.failures[0]
    assert dest.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [dest]


def test_corrupt_plaintext_does_not_replace_old_file(tmp_path, monkeypatch):
    dest = tmp_path / "file"
    dest.write_bytes(b"old")
    executor = _executor(tmp_path, _entry(b"/file", content_id="content"), overwrite=True)
    executor.repository_key = b"key"
    monkeypatch.setattr(executor, "_iter_plaintext", lambda entry: iter((b"bad",)))
    executor.index.get_content = lambda _: SimpleNamespace(
        plaintext_size=3, plaintext_sha1="0" * 40, plaintext_blake3="0" * 64,
    )
    result = executor.restore("s1")
    assert result.restored_files == 0
    assert "plaintext fingerprint mismatch" in result.failures[0]
    assert dest.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [dest]


def test_publish_respects_noclobber_when_destination_appears(tmp_path, monkeypatch):
    dest = tmp_path / "file"
    executor = _executor(tmp_path, _entry(b"/file"))
    apply_attrs = executor._apply_attrs

    def apply_and_create(*args, **kwargs):
        apply_attrs(*args, **kwargs)
        dest.write_bytes(b"arrived during restore")

    monkeypatch.setattr(executor, "_apply_attrs", apply_and_create)
    result = executor.restore("s1")
    assert result.restored_files == 0
    assert result.skipped and not result.failures
    assert dest.read_bytes() == b"arrived during restore"
    assert list(tmp_path.iterdir()) == [dest]


def test_cancel_last_file_prevents_publishing_and_propagates(tmp_path, monkeypatch):
    dest = tmp_path / "file"
    dest.write_bytes(b"old")
    cancel = threading.Event()
    executor = _executor(tmp_path, _entry(b"/file"), overwrite=True, cancel_event=cancel)

    def cancel_before_publish(*args, **kwargs):
        cancel.set()

    monkeypatch.setattr(executor, "_apply_attrs", cancel_before_publish)
    with pytest.raises(OperationCancelled):
        executor.restore("s1")
    assert dest.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [dest]


def test_restore_one_replaces_existing_file_after_validation(tmp_path):
    dest = tmp_path / "file"
    dest.write_bytes(b"old")
    executor = _executor(tmp_path, _entry(b"/file"), overwrite=True)
    original = dest.stat().st_ino
    executor.restore_one("s1", b"/file", dest)
    assert dest.read_bytes() == b""
    assert dest.stat().st_ino != original
    assert list(tmp_path.iterdir()) == [dest]


def test_subtree_only_restores_matching_path_components(tmp_path):
    executor = _executor(
        tmp_path,
        _entry(b"/photos", "DIRECTORY"),
        _entry(b"/photos/cat"),
        _entry(b"/photos-archive/dog"),
    )
    result = executor.restore("s1", prefix=b"/photos/")
    assert result.failures == ()
    assert list(tmp_path.iterdir()) == [tmp_path / "cat"]
