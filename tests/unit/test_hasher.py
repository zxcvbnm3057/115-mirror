"""Tests for streaming plaintext fingerprints (requirement 3.3 / 6.2)."""

from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path

import blake3
import pytest

from app.hasher import (
    EMPTY_SHA1,
    Fingerprint,
    Fingerprinter,
    FingerprintError,
    UnstableFileError,
    compute_prefix_sha1,
    content_identity,
    fingerprints_match,
)

ABC_SHA1 = "A9993E364706816ABA3E25717850C26C9CD0D89D"
ABC_BLAKE3 = "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
EMPTY_BLAKE3 = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"

PREFIX = 128 * 1024


def sha1(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest().upper()


def test_blake3_available() -> None:
    fp = Fingerprinter().hash_stream(io.BytesIO(b"abc"))
    assert fp.blake3 == blake3.blake3(b"abc").hexdigest()
    assert len(fp.blake3) == 64
    assert fp.blake3 == fp.blake3.lower()


def test_known_vectors_abc(tmp_path: Path) -> None:
    target = tmp_path / "abc.bin"
    target.write_bytes(b"abc")
    fp = Fingerprinter().hash_file(target)
    assert fp.size == 3
    assert fp.sha1 == ABC_SHA1
    assert fp.blake3 == ABC_BLAKE3
    assert fp.prefix_sha1 == ABC_SHA1
    assert fp.prefix_size == 3


def test_empty_file(tmp_path: Path) -> None:
    target = tmp_path / "empty.bin"
    target.write_bytes(b"")
    fp = Fingerprinter().hash_file(target)
    assert fp.size == 0
    assert fp.sha1 == EMPTY_SHA1
    assert fp.prefix_sha1 == EMPTY_SHA1
    assert fp.prefix_size == 0
    assert fp.blake3 == EMPTY_BLAKE3


@pytest.mark.parametrize("extra", [0, 1])
def test_prefix_boundary(tmp_path: Path, extra: int) -> None:
    data = b"a" * PREFIX + b"b" * extra
    target = tmp_path / "boundary.bin"
    target.write_bytes(data)
    # Small chunks force the prefix hash to straddle chunk boundaries.
    fp = Fingerprinter(chunk_size=10_000).hash_file(target)
    assert fp.size == len(data)
    assert fp.prefix_size == min(len(data), PREFIX)
    assert fp.prefix_sha1 == sha1(data[:PREFIX])
    if extra:
        assert fp.prefix_sha1 != fp.sha1
    else:
        assert fp.prefix_sha1 == fp.sha1


def test_hash_stream_bytesio_and_iterable() -> None:
    fingerprinter = Fingerprinter(chunk_size=4)
    data = b"0123456789"
    from_stream = fingerprinter.hash_stream(io.BytesIO(data), total_size=len(data))
    from_chunks = fingerprinter.hash_stream([b"0123", b"456789"])
    assert from_stream == from_chunks
    assert from_stream.sha1 == sha1(data)
    assert from_stream.blake3 == blake3.blake3(data).hexdigest()


def test_hash_stream_size_mismatch() -> None:
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_stream(io.BytesIO(b"abc"), total_size=4)


def test_hash_stream_rejects_non_bytes() -> None:
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_stream(["text"])  # type: ignore[list-item]


def test_progress_snapshots(tmp_path: Path) -> None:
    target = tmp_path / "progress.bin"
    target.write_bytes(b"0123456789")
    snapshots = []
    fp = Fingerprinter(chunk_size=4).hash_file(target, progress=snapshots.append)
    assert fp.size == 10
    assert snapshots[0].done == 0
    assert snapshots[0].total == 10
    assert [s.done for s in snapshots][1:] == [4, 8, 10]
    assert snapshots[-1].total == 10
    assert snapshots[-1].done == 10
    assert snapshots[-1].fraction == 1.0
    assert all(s.total == 10 for s in snapshots)


def test_progress_empty_file(tmp_path: Path) -> None:
    target = tmp_path / "empty.bin"
    target.write_bytes(b"")
    snapshots = []
    Fingerprinter().hash_file(target, progress=snapshots.append)
    assert len(snapshots) == 1
    assert snapshots[0].done == 0
    assert snapshots[0].total == 0
    assert snapshots[0].fraction is None


def test_progress_stream_unknown_total() -> None:
    snapshots = []
    Fingerprinter(chunk_size=2).hash_stream(
        io.BytesIO(b"abcdef"), progress=snapshots.append
    )
    assert snapshots[0].total is None
    assert snapshots[-1].done == 6
    assert snapshots[-1].fraction is None


def test_region_inclusive_boundaries(tmp_path: Path) -> None:
    target = tmp_path / "region.bin"
    target.write_bytes(b"0123456789")
    fingerprinter = Fingerprinter(chunk_size=3)
    assert fingerprinter.hash_region(target, 0, 0) == sha1(b"0")
    assert fingerprinter.hash_region(target, 0, 4) == sha1(b"01234")
    assert fingerprinter.hash_region(target, 5, 9) == sha1(b"56789")
    assert fingerprinter.hash_region(target, 9, 9) == sha1(b"9")
    assert fingerprinter.hash_region(target, 0, 9) == sha1(b"0123456789")


@pytest.mark.parametrize(
    ("start", "end"),
    [(-1, 0), (0, -1), (5, 4), (0, 10), (10, 10)],
)
def test_region_invalid_range(tmp_path: Path, start: int, end: int) -> None:
    target = tmp_path / "region.bin"
    target.write_bytes(b"0123456789")
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_region(target, start, end)


def test_region_large_bounded(tmp_path: Path) -> None:
    target = tmp_path / "large.bin"
    data = os.urandom(300_000)
    target.write_bytes(data)
    result = Fingerprinter().hash_region(target, 1, 299_998, chunk_size=8192)
    assert result == sha1(data[1:299_999])


def test_symlink_rejected_by_default(tmp_path: Path) -> None:
    real = tmp_path / "real.bin"
    real.write_bytes(b"abc")
    link = tmp_path / "link.bin"
    link.symlink_to(real)
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_file(link)
    followed = Fingerprinter().hash_file(link, follow_symlinks=True)
    assert followed.sha1 == ABC_SHA1


def test_non_regular_file_rejected(tmp_path: Path) -> None:
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_file(tmp_path)
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_file(tmp_path / "missing.bin")


def test_fifo_rejected_without_blocking(tmp_path: Path) -> None:
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    with pytest.raises(FingerprintError):
        Fingerprinter().hash_file(fifo)


def test_unstable_file_detected(tmp_path: Path) -> None:
    target = tmp_path / "unstable.bin"
    target.write_bytes(b"x" * 64)
    mutated = False

    def progress(snapshot) -> None:
        nonlocal mutated
        if snapshot.done > 0 and not mutated:
            mutated = True
            with target.open("ab") as handle:
                handle.write(b"appended")

    with pytest.raises(UnstableFileError):
        Fingerprinter(chunk_size=8).hash_file(target, progress=progress)
    assert mutated


def test_unstable_detection_can_be_disabled(tmp_path: Path) -> None:
    target = tmp_path / "unstable.bin"
    target.write_bytes(b"x" * 16)
    mutated = False

    def progress(snapshot) -> None:
        nonlocal mutated
        if snapshot.done > 0 and not mutated:
            mutated = True
            with target.open("ab") as handle:
                handle.write(b"more")

    fp = Fingerprinter(chunk_size=4).hash_file(
        target, progress=progress, stable_check=False
    )
    assert fp.size >= 16


def test_replaced_file_detected(tmp_path: Path) -> None:
    target = tmp_path / "replace.bin"
    target.write_bytes(b"old")
    replacement = tmp_path / "replacement.bin"
    replacement.write_bytes(b"new")
    replaced = False

    def progress(snapshot) -> None:
        nonlocal replaced
        if snapshot.done > 0 and not replaced:
            replaced = True
            os.replace(replacement, target)

    with pytest.raises(UnstableFileError):
        Fingerprinter(chunk_size=2).hash_file(target, progress=progress)


def test_match_and_identity() -> None:
    fp = Fingerprint(3, ABC_SHA1, ABC_BLAKE3, ABC_SHA1, 3)
    same = Fingerprint(3, ABC_SHA1.lower(), ABC_BLAKE3.upper(), ABC_SHA1, 3)
    assert fingerprints_match(fp, same)
    assert content_identity(fp) == content_identity(same)
    assert content_identity(fp) == (3, ABC_SHA1, ABC_BLAKE3)

    assert not fingerprints_match(fp, Fingerprint(4, ABC_SHA1, ABC_BLAKE3, ABC_SHA1, 3))
    assert not fingerprints_match(
        fp, Fingerprint(3, EMPTY_SHA1, ABC_BLAKE3, ABC_SHA1, 3)
    )
    assert not fingerprints_match(
        fp, Fingerprint(3, ABC_SHA1, EMPTY_BLAKE3, ABC_SHA1, 3)
    )
    assert len({content_identity(fp), content_identity(same)}) == 1


def test_compute_prefix_sha1() -> None:
    assert compute_prefix_sha1(b"abc") == ABC_SHA1
    assert compute_prefix_sha1(b"abcdef", 3) == ABC_SHA1
    assert compute_prefix_sha1(b"", 10) == EMPTY_SHA1
    with pytest.raises(ValueError):
        compute_prefix_sha1(b"abc", -1)


def test_fingerprint_validation() -> None:
    with pytest.raises(ValueError):
        Fingerprint(3, ABC_SHA1, ABC_BLAKE3, ABC_SHA1, 4)
    with pytest.raises(ValueError):
        Fingerprint(-1, ABC_SHA1, ABC_BLAKE3, EMPTY_SHA1, 0)


def test_prefix_limit_zero(tmp_path: Path) -> None:
    target = tmp_path / "abc.bin"
    target.write_bytes(b"abc")
    fp = Fingerprinter(prefix_limit=0).hash_file(target)
    assert fp.prefix_size == 0
    assert fp.prefix_sha1 == EMPTY_SHA1
