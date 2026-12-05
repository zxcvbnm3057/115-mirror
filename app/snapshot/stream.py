"""Bounded-memory AES-256-GCM stream container.

Used for manifests and SQLite cloud copies.  Each object has a random salt; an
object key is derived from the repository key with HKDF-SHA256.  Records are
independently authenticated with a 96-bit nonce equal to the record number.
Associated data binds the versioned header, record number, plaintext length and
an explicit end marker.

The encrypted source is re-openable and supports random access, so upload
retries and Multipart part regeneration never need a temporary encrypted file.
"""

from __future__ import annotations

import hashlib
import os
import struct
from collections.abc import Iterator
from pathlib import Path

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from app.errors import IntegrityError, ValidationError
from app.utils.streams import DEFAULT_CHUNK_SIZE, PayloadSource

MAGIC = b"NBSTRM1\n"
VERSION = 1
FLAG_ENCRYPTED = 1
SALT_SIZE = 16
HEADER_STRUCT = struct.Struct(">8sBB I 16s Q")  # magic, version, flags, chunk, salt, size
HEADER_SIZE = HEADER_STRUCT.size
RECORD_LEN_STRUCT = struct.Struct(">I")
TAG_SIZE = 16
MAX_RECORD_SIZE = 16 * 1024 * 1024


def derive_object_key(repository_key: bytes, salt: bytes, *, context: bytes = b"") -> bytes:
    if len(repository_key) != 32:
        raise ValidationError("repository key must be 32 bytes")
    info = b"nasbackup-stream-v1" + context
    return HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=salt,
        info=info,
    ).derive(repository_key)


def derive_repo_key(master_key: bytes, repo_id: str) -> bytes:
    """Derive an independent 32-byte repository key from the master key."""
    if len(master_key) != 32:
        raise ValidationError("master repository key must be 32 bytes")
    if not repo_id:
        raise ValidationError("repository id is required for key derivation")
    return HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=b"nasbackup-repo-key-v1",
        info=f"repo:{repo_id}".encode(),
    ).derive(master_key)


def _aad(header: bytes, index: int, length: int, *, end: bool) -> bytes:
    return (
        header
        + struct.pack(">IBI", index & 0xFFFFFFFF, 1 if end else 0, length)
    )


def _nonce(index: int) -> bytes:
    return int(index).to_bytes(12, "big")


def build_header(*, chunk_size: int, plaintext_size: int) -> tuple[bytes, bytes]:
    if chunk_size <= 0 or chunk_size > MAX_RECORD_SIZE:
        raise ValidationError("stream chunk size is invalid")
    salt = os.urandom(SALT_SIZE)
    header = HEADER_STRUCT.pack(
        MAGIC, VERSION, FLAG_ENCRYPTED, int(chunk_size), salt, int(plaintext_size)
    )
    return header, salt


def parse_header(header: bytes) -> tuple[int, bytes, int]:
    if len(header) != HEADER_SIZE:
        raise IntegrityError("encrypted stream header is truncated")
    magic, version, flags, chunk_size, salt, size = HEADER_STRUCT.unpack(header)
    if magic != MAGIC:
        raise IntegrityError("encrypted stream magic is not recognized")
    if version != VERSION:
        raise IntegrityError(f"unsupported encrypted stream version {version}")
    if flags != FLAG_ENCRYPTED:
        raise IntegrityError("encrypted stream flags are not recognized")
    if chunk_size <= 0 or chunk_size > MAX_RECORD_SIZE:
        raise IntegrityError("encrypted stream chunk size is invalid")
    if size < 0:
        raise IntegrityError("encrypted stream plaintext size is invalid")
    return int(chunk_size), salt, int(size)


def ciphertext_size(plaintext_size: int, chunk_size: int) -> int:
    full = plaintext_size // chunk_size
    remainder = plaintext_size % chunk_size
    total = HEADER_SIZE
    total += full * (RECORD_LEN_STRUCT.size + chunk_size + TAG_SIZE)
    if remainder:
        total += RECORD_LEN_STRUCT.size + remainder + TAG_SIZE
    total += RECORD_LEN_STRUCT.size + TAG_SIZE  # end marker
    return total


class EncryptedPayloadSource:
    """Encrypt a re-openable plaintext source into a random-access byte source."""

    def __init__(
        self,
        plaintext: PayloadSource,
        repository_key: bytes,
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        context: bytes = b"",
        header: bytes | None = None,
    ) -> None:
        self.plaintext = plaintext
        self.chunk_size = int(chunk_size)
        self.context = context
        if header is None:
            header, self.salt = build_header(
                chunk_size=self.chunk_size,
                plaintext_size=plaintext.size,
            )
        else:
            parsed_chunk, self.salt, parsed_size = parse_header(header)
            if parsed_size != plaintext.size:
                raise IntegrityError("encrypted header plaintext size mismatch")
            self.chunk_size = parsed_chunk
        self.header = header
        self.key = derive_object_key(repository_key, self.salt, context=context)
        self._cipher = AESGCM(self.key)

    @property
    def size(self) -> int:
        return ciphertext_size(self.plaintext.size, self.chunk_size)

    @property
    def record_count(self) -> int:
        return (self.plaintext.size + self.chunk_size - 1) // self.chunk_size

    def _record_plaintext(self, index: int) -> bytes:
        start = index * self.chunk_size
        length = min(self.chunk_size, self.plaintext.size - start)
        return self.plaintext.read_at(start, length)

    def _record_ciphertext(self, index: int, *, end: bool = False) -> bytes:
        if end:
            length = 0
            plaintext = b""
        else:
            plaintext = self._record_plaintext(index)
            length = len(plaintext)
        aad = _aad(self.header, index, length, end=end)
        ciphertext = self._cipher.encrypt(_nonce(index), plaintext, aad)
        return RECORD_LEN_STRUCT.pack(length) + ciphertext

    def read_at(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValidationError("offset/length must be non-negative")
        total = self.size
        if offset >= total:
            return b""
        length = min(length, total - offset)
        end = offset + length
        result = bytearray()
        if offset < HEADER_SIZE:
            take = min(end, HEADER_SIZE) - offset
            result += self.header[offset : offset + take]
        if end <= HEADER_SIZE:
            return bytes(result)
        full_records = self.plaintext.size // self.chunk_size
        remainder = self.plaintext.size % self.chunk_size
        record_size = RECORD_LEN_STRUCT.size + self.chunk_size + TAG_SIZE
        data_end = HEADER_SIZE + full_records * record_size
        if remainder:
            data_end += RECORD_LEN_STRUCT.size + remainder + TAG_SIZE
        position = max(offset, HEADER_SIZE)

        def locate(pos: int) -> tuple[int, int]:
            if pos >= data_end:
                return self.record_count, data_end
            index = min(full_records, (pos - HEADER_SIZE) // record_size)
            start = HEADER_SIZE + index * record_size
            return index, start

        index, record_start = locate(position)
        guard = 0
        while record_start < end and guard <= self.record_count + 1:
            guard += 1
            if index == self.record_count:
                block = self._record_ciphertext(self.record_count, end=True)
            else:
                block = self._record_ciphertext(index, end=False)
            record_end = record_start + len(block)
            if record_end > position:
                slice_start = max(0, position - record_start)
                slice_end = min(len(block), end - record_start)
                if slice_end > slice_start:
                    result += block[slice_start:slice_end]
                    position = record_start + slice_end
            index += 1
            record_start = record_end
            if position >= end:
                break
        return bytes(result)

    def iter_range(self, start: int, end: int) -> Iterator[bytes]:
        if start < 0 or end < start:
            raise ValidationError("invalid range")
        end = min(end, self.size)
        position = start
        while position < end:
            block = self.read_at(position, min(DEFAULT_CHUNK_SIZE, end - position))
            if not block:
                return
            yield block
            position += len(block)


def decrypt_file(
    encrypted_path: str | Path,
    target_path: str | Path,
    repository_key: bytes,
    *,
    context: bytes = b"",
) -> Path:
    source_path = Path(encrypted_path)
    target = Path(target_path)
    with source_path.open("rb") as handle:
        header = handle.read(HEADER_SIZE)
        chunk_size, salt, plaintext_size = parse_header(header)
        key = derive_object_key(repository_key, salt, context=context)
        cipher = AESGCM(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        written = 0
        index = 0
        with target.open("wb") as output:
            while True:
                raw_len = handle.read(RECORD_LEN_STRUCT.size)
                if len(raw_len) != RECORD_LEN_STRUCT.size:
                    raise IntegrityError("encrypted stream is missing its end record")
                length = RECORD_LEN_STRUCT.unpack(raw_len)[0]
                if length > MAX_RECORD_SIZE:
                    raise IntegrityError("encrypted stream record is too large")
                payload = handle.read(length + TAG_SIZE)
                if len(payload) != length + TAG_SIZE:
                    raise IntegrityError("encrypted stream record is truncated")
                end = length == 0
                aad = _aad(header, index, length, end=end)
                try:
                    plaintext = cipher.decrypt(_nonce(index), payload, aad)
                except InvalidTag as exc:
                    raise IntegrityError("encrypted stream authentication failed") from exc
                if end:
                    if plaintext or written != plaintext_size:
                        raise IntegrityError("encrypted stream end marker is invalid")
                    if handle.read(1):
                        raise IntegrityError("encrypted stream has trailing data")
                    return target
                if written + len(plaintext) > plaintext_size:
                    raise IntegrityError("encrypted stream exceeds declared size")
                output.write(plaintext)
                written += len(plaintext)
                index += 1


def decrypt_bytes(
    payload: bytes, repository_key: bytes, *, context: bytes = b""
) -> bytes:
    """Decrypt a small in-memory stream (used by tests/diagnostics)."""
    if len(payload) < HEADER_SIZE:
        raise IntegrityError("encrypted stream is truncated")
    header = payload[:HEADER_SIZE]
    chunk_size, salt, plaintext_size = parse_header(header)
    key = derive_object_key(repository_key, salt, context=context)
    cipher = AESGCM(key)
    offset = HEADER_SIZE
    index = 0
    output = bytearray()
    while offset < len(payload):
        if offset + RECORD_LEN_STRUCT.size > len(payload):
            raise IntegrityError("encrypted stream is truncated")
        length = RECORD_LEN_STRUCT.unpack(
            payload[offset : offset + RECORD_LEN_STRUCT.size]
        )[0]
        offset += RECORD_LEN_STRUCT.size
        record = payload[offset : offset + length + TAG_SIZE]
        if len(record) != length + TAG_SIZE:
            raise IntegrityError("encrypted stream record is truncated")
        offset += length + TAG_SIZE
        end = length == 0
        try:
            plaintext = cipher.decrypt(
                _nonce(index), record, _aad(header, index, length, end=end)
            )
        except InvalidTag as exc:
            raise IntegrityError("encrypted stream authentication failed") from exc
        if end:
            if plaintext or len(output) != plaintext_size:
                raise IntegrityError("encrypted stream end marker is invalid")
            return bytes(output)
        output += plaintext
        index += 1
    raise IntegrityError("encrypted stream is missing its end record")


def stream_identity(
    source: PayloadSource, *, chunk_size: int = 1024 * 1024
) -> tuple[int, str, str]:
    """Return ``(size, uppercase SHA1, first-128KiB SHA1)`` of a payload source."""
    digest = hashlib.sha1(usedforsecurity=False)
    prefix = hashlib.sha1(usedforsecurity=False)
    size = 0
    for chunk in source.iter_range(0, source.size):
        if size < 128 * 1024:
            prefix.update(chunk[: 128 * 1024 - size])
        digest.update(chunk)
        size += len(chunk)
    return size, digest.hexdigest().upper(), prefix.hexdigest().upper()
