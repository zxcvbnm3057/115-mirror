import os

from app.backup.scanner import SnapshotScanner


def test_scanner_rich_tree(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "file").write_bytes(b"data")
    (root / "empty").write_bytes(b"")
    (root / "sp ace").write_bytes(b"space")
    (root / os.fsdecode(b"bad-\xff")).write_bytes(b"nonutf8")
    (root / "dir").mkdir()
    (root / "dir" / "nested").write_bytes(b"nested")
    os.symlink("file", root / "link")
    os.link(root / "file", root / "hardlink")
    if hasattr(os, "mkfifo"):
        os.mkfifo(root / "fifo")
    scanner = SnapshotScanner(root)
    entries = {entry.path: entry for entry in scanner.scan()}
    assert entries[b"/file"].entry_type == "FILE"
    assert entries[b"/empty"].size == 0
    assert entries[b"/sp ace"].entry_type == "FILE"
    assert b"/bad-\xff" in entries
    assert entries[b"/dir"].entry_type == "DIRECTORY"
    assert entries[b"/link"].entry_type == "SYMLINK"
    assert entries[b"/link"].link_target == b"file"
    assert entries[b"/file"].nlink == 2
    assert entries[b"/hardlink"].inode == entries[b"/file"].inode
    assert b"/fifo" in scanner.skipped_special
    assert scanner.report(len(entries)).entries == len(entries)
