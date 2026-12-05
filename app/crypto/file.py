"""Per-file AES-256-GCM container with a wrapped DEK and random access.

Format (version 1)::

    magic "NBFILE1\n" | version u8 | flags u8 | chunk_size u32 |
    plaintext_size u64 | content_id 16 | wrap_nonce 12 |
    wrapped_dek_len u16 | wrapped_dek

Each record: plaintext length u32 | ciphertext | tag(16).  The nonce is the
96-bit record number; AAD binds the versioned header, record number, length and
end marker.  A zero-length end record authenticates termination.

The DEK is random per file and wrapped with the repository key, so files have
independent keys.  The ciphertext source is deterministic for a given header
and plaintext, enabling upload retries/Multipart regeneration after persistence
of the header.
"""

from __future__ import annotations

import hashlib
import os
import struct
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.errors import IntegrityError, ValidationError
from app.utils.streams import DEFAULT_CHUNK_SIZE, PayloadSource

MAGIC = b"NBFILE1\n"
VERSION = 1
FLAG_ENCRYPTED = 1
CHUNK_LIMIT = 16 * 1024 * 1024
HEADER_FIXED = struct.Struct(">8sBBIQ16s12sH")
HEADER_FIXED_SIZE = HEADER_FIXED.size  # 59
DEK_SIZE = 32
TAG_SIZE = 16
WRAPPED_DEK_SIZE = DEK_SIZE + TAG_SIZE
RECORD_LEN = struct.Struct(">I")
DEK_AAD = b"nasbackup-file-dek-v1"


@dataclass(frozen=True, slots=True)
class FileHeader:
    chunk_size: int
    plaintext_size: int
    content_id: bytes
    wrap_nonce: bytes
    wrapped_dek: bytes

    def encode(self) -> bytes:
        return (
            HEADER_FIXED.pack(
                MAGIC,
                VERSION,
                FLAG_ENCRYPTED,
                self.chunk_size,
                self.plaintext_size,
                self.content_id,
                self.wrap_nonce,
                len(self.wrapped_dek),
            )
            + self.wrapped_dek
        )

    @classmethod
    def decode(cls, raw: bytes) -> FileHeader:
        if len(raw) < HEADER_FIXED_SIZE:
            raise IntegrityError("file header is truncated")
        magic, version, flags, chunk, size, content_id, nonce, wrapped_len = HEADER_FIXED.unpack(
            raw[:HEADER_FIXED_SIZE]
        )
        if magic != MAGIC:
            raise IntegrityError("file header magic is not recognized")
        if version != VERSION:
            raise IntegrityError(f"unsupported file format version {version}")
        if flags != FLAG_ENCRYPTED:
            raise IntegrityError("file header flags are not recognized")
        if chunk <= 0 or chunk > CHUNK_LIMIT:
            raise IntegrityError("file header chunk size is invalid")
        if wrapped_len != WRAPPED_DEK_SIZE or len(raw) != HEADER_FIXED_SIZE + wrapped_len:
            raise IntegrityError("file wrapped DEK is malformed")
        return cls(
            chunk_size=chunk,
            plaintext_size=size,
            content_id=content_id,
            wrap_nonce=nonce,
            wrapped_dek=raw[HEADER_FIXED_SIZE:],
        )


def new_header(plaintext_size: int, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> tuple[FileHeader, bytes, bytes]:
    """Return ``(header, dek, content_id)`` with a fresh random DEK."""
    if plaintext_size < 0:
        raise ValidationError("plaintext size must be non-negative")
    if chunk_size <= 0 or chunk_size > CHUNK_LIMIT:
        raise ValidationError("invalid file chunk size")
    content_id = os.urandom(16)
    dek = os.urandom(DEK_SIZE)
    wrap_nonce = os.urandom(12)
    header = FileHeader(
        chunk_size=int(chunk_size),
        plaintext_size=int(plaintext_size),
        content_id=content_id,
        wrap_nonce=wrap_nonce,
        wrapped_dek=b"",
    )
    return header, dek, content_id


def wrap_dek(header: FileHeader, dek: bytes, repository_key: bytes) -> FileHeader:
    if len(repository_key) != 32:
        raise ValidationError("repository key must be 32 bytes")
    if len(dek) != DEK_SIZE:
        raise ValidationError("DEK must be 32 bytes")
    wrapped = AESGCM(repository_key).encrypt(
        header.wrap_nonce, dek, DEK_AAD + header.content_id
    )
    return FileHeader(
        chunk_size=header.chunk_size,
        plaintext_size=header.plaintext_size,
        content_id=header.content_id,
        wrap_nonce=header.wrap_nonce,
        wrapped_dek=wrapped,
    )


def unwrap_dek(header: FileHeader, repository_key: bytes) -> bytes:
    try:
        dek = AESGCM(repository_key).decrypt(
            header.wrap_nonce, header.wrapped_dek, DEK_AAD + header.content_id
        )
    except InvalidTag as exc:
        raise IntegrityError("file DEK unwrap failed (wrong repository key?)") from exc
    if len(dek) != DEK_SIZE:
        raise IntegrityError("file DEK is malformed")
    return dek


def _aad(header_bytes: bytes, index: int, length: int, *, end: bool) -> bytes:
    return header_bytes + struct.pack(">IBI", index & 0xFFFFFFFF, 1 if end else 0, length)


def _nonce(index: int) -> bytes:
    return int(index).to_bytes(12, "big")


def ciphertext_size(plaintext_size: int, chunk_size: int, header_size: int) -> int:
    full = plaintext_size // chunk_size
    remainder = plaintext_size % chunk_size
    total = header_size + full * (RECORD_LEN.size + chunk_size + TAG_SIZE)
    if remainder:
        total += RECORD_LEN.size + remainder + TAG_SIZE
    return total + RECORD_LEN.size + TAG_SIZE


class EncryptedFileSource:
    """Random-access ciphertext source for upload."""

    def __init__(
        self,
        plaintext: PayloadSource,
        repository_key: bytes,
        header: FileHeader,
    ) -> None:
        if header.plaintext_size != plaintext.size:
            raise ValidationError("file header plaintext size does not match source")
        self.plaintext = plaintext
        self.repository_key = repository_key
        self.header = header
        self.header_bytes = header.encode()
        self.dek = unwrap_dek(header, repository_key)
        self._cipher = AESGCM(self.dek)
        self.chunk_size = header.chunk_size
        self.full_records = plaintext.size // self.chunk_size
        self.remainder = plaintext.size % self.chunk_size

    @classmethod
    def create(
        cls,
        plaintext: PayloadSource,
        repository_key: bytes,
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> EncryptedFileSource:
        header, dek, _ = new_header(plaintext.size, chunk_size=chunk_size)
        wrapped = wrap_dek(header, dek, repository_key)
        return cls(plaintext, repository_key, wrapped)

    @classmethod
    def from_header(
        cls,
        plaintext: PayloadSource,
        repository_key: bytes,
        header_raw: bytes,
    ) -> EncryptedFileSource:
        return cls(plaintext, repository_key, FileHeader.decode(header_raw))

    @property
    def content_id(self) -> bytes:
        return self.header.content_id

    @property
    def size(self) -> int:
        return ciphertext_size(
            self.plaintext.size, self.chunk_size, len(self.header_bytes)
        )

    def _record(self, index: int, *, end: bool = False) -> bytes:
        if end:
            length = 0
            plaintext = b""
        else:
            start = index * self.chunk_size
            plaintext = self.plaintext.read_at(
                start, min(self.chunk_size, self.plaintext.size - start)
            )
            length = len(plaintext)
        aad = _aad(self.header_bytes, index, length, end=end)
        return RECORD_LEN.pack(length) + self._cipher.encrypt(
            _nonce(index), plaintext, aad
        )

    def read_at(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValidationError("offset/length must be non-negative")
        total = self.size
        if offset >= total:
            return b""
        end = min(total, offset + length)
        result = bytearray()
        if offset < len(self.header_bytes):
            result += self.header_bytes[offset:min(end, len(self.header_bytes))]
        if end <= len(self.header_bytes):
            return bytes(result)
        header_len = len(self.header_bytes)
        full_record_size = RECORD_LEN.size + self.chunk_size + TAG_SIZE
        data_end = header_len + self.full_records * full_record_size
        if self.remainder:
            data_end += RECORD_LEN.size + self.remainder + TAG_SIZE
        position = max(offset, header_len)

        def locate(pos: int) -> tuple[int, int]:
            if pos >= data_end:
                return self.full_records + (1 if self.remainder else 0), data_end
            index = min(self.full_records, (pos - header_len) // full_record_size)
            return index, header_len + index * full_record_size

        index, record_start = locate(position)
        guard = 0
        while record_start < end and guard <= self.full_records + 2:
            guard += 1
            is_end = index >= self.full_records + (1 if self.remainder else 0)
            block = self._record(
                self.full_records + (1 if self.remainder else 0), end=True
            ) if is_end else self._record(index)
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
            chunk = self.read_at(position, min(1024 * 1024, end - position))
            if not chunk:
                return
            yield chunk
            position += len(chunk)


def decrypt_file(
    encrypted_path: str | Path,
    target_path: str | Path,
    repository_key: bytes,
    *,
    expected_size: int | None = None,
) -> Path:
    source = Path(encrypted_path)
    target = Path(target_path)
    with source.open("rb") as handle:
        header_raw = _read_header(handle)
        header = FileHeader.decode(header_raw)
        if expected_size is not None and header.plaintext_size != expected_size:
            raise IntegrityError("file plaintext size does not match metadata")
        dek = unwrap_dek(header, repository_key)
        cipher = AESGCM(dek)
        target.parent.mkdir(parents=True, exist_ok=True)
        written = 0
        index = 0
        with target.open("wb") as output:
            while True:
                raw_len = handle.read(RECORD_LEN.size)
                if len(raw_len) != RECORD_LEN.size:
                    raise IntegrityError("encrypted file is missing end record")
                length = RECORD_LEN.unpack(raw_len)[0]
                if length > header.chunk_size:
                    raise IntegrityError("encrypted file record is too large")
                payload = handle.read(length + TAG_SIZE)
                if len(payload) != length + TAG_SIZE:
                    raise IntegrityError("encrypted file record is truncated")
                end = length == 0
                try:
                    plaintext = cipher.decrypt(
                        _nonce(index),
                        payload,
                        _aad(header_raw, index, length, end=end),
                    )
                except InvalidTag as exc:
                    raise IntegrityError("file authentication failed") from exc
                if end:
                    if plaintext or written != header.plaintext_size:
                        raise IntegrityError("file end marker is invalid")
                    if handle.read(1):
                        raise IntegrityError("file has trailing data")
                    return target
                if written + len(plaintext) > header.plaintext_size:
                    raise IntegrityError("file plaintext exceeds declared size")
                output.write(plaintext)
                written += len(plaintext)
                index += 1


def decrypt_bytes(payload: bytes, repository_key: bytes) -> bytes:
    if len(payload) < HEADER_FIXED_SIZE:
        raise IntegrityError("encrypted file is truncated")
    header_raw = _read_header_from_bytes(payload)
    header = FileHeader.decode(header_raw)
    dek = unwrap_dek(header, repository_key)
    cipher = AESGCM(dek)
    offset = len(header_raw)
    index = 0
    output = bytearray()
    while offset < len(payload):
        if offset + RECORD_LEN.size > len(payload):
            raise IntegrityError("encrypted file is truncated")
        length = RECORD_LEN.unpack(payload[offset : offset + RECORD_LEN.size])[0]
        offset += RECORD_LEN.size
        if length > header.chunk_size:
            raise IntegrityError("encrypted file record is too large")
        record = payload[offset : offset + length + TAG_SIZE]
        if len(record) != length + TAG_SIZE:
            raise IntegrityError("encrypted file record is truncated")
        offset += length + TAG_SIZE
        end = length == 0
        try:
            plaintext = cipher.decrypt(
                _nonce(index), record, _aad(header_raw, index, length, end=end)
            )
        except InvalidTag as exc:
            raise IntegrityError("file authentication failed") from exc
        if end:
            if plaintext or len(output) != header.plaintext_size:
                raise IntegrityError("file end marker is invalid")
            return bytes(output)
        output += plaintext
        index += 1
    raise IntegrityError("encrypted file is missing end record")


def header_of(payload: bytes) -> FileHeader:
    return FileHeader.decode(_read_header_from_bytes(payload))


def _read_header(handle) -> bytes:
    fixed = handle.read(HEADER_FIXED_SIZE)
    if len(fixed) != HEADER_FIXED_SIZE:
        raise IntegrityError("encrypted file header is truncated")
    wrapped_len = HEADER_FIXED.unpack(fixed)[-1]
    if wrapped_len != WRAPPED_DEK_SIZE:
        raise IntegrityError("encrypted file wrapped DEK is malformed")
    wrapped = handle.read(wrapped_len)
    if len(wrapped) != wrapped_len:
        raise IntegrityError("encrypted file wrapped DEK is truncated")
    return fixed + wrapped


def _read_header_from_bytes(payload: bytes) -> bytes:
    if len(payload) < HEADER_FIXED_SIZE:
        raise IntegrityError("encrypted file header is truncated")
    wrapped_len = HEADER_FIXED.unpack(payload[:HEADER_FIXED_SIZE])[-1]
    if wrapped_len != WRAPPED_DEK_SIZE:
        raise IntegrityError("encrypted file wrapped DEK is malformed")
    total = HEADER_FIXED_SIZE + wrapped_len
    if len(payload) < total:
        raise IntegrityError("encrypted file header is truncated")
    return payload[:total]


def source_identity(source: PayloadSource) -> tuple[int, str, str]:
    digest = hashlib.sha1(usedforsecurity=False)
    prefix = hashlib.sha1(usedforsecurity=False)
    size = 0
    for chunk in source.iter_range(0, source.size):
        if size < 128 * 1024:
            prefix.update(chunk[: 128 * 1024 - size])
        digest.update(chunk)
        size += len(chunk)
    return size, digest.hexdigest().upper(), prefix.hexdigest().upper()


class _ChunkReader:
    """Incremental fixed-size reader over an arbitrary chunk iterable."""

    def __init__(self, chunks: Iterator[bytes]) -> None:
        self._chunks = chunks
        self._buffer = bytearray()
        self._exhausted = False

    def _fill(self, need: int) -> None:
        while len(self._buffer) < need and not self._exhausted:
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self._exhausted = True
                return
            if not isinstance(chunk, (bytes, bytearray, memoryview)):
                raise IntegrityError("encrypted stream produced a non-bytes chunk")
            self._buffer += bytes(chunk)

    def read_exact(self, count: int) -> bytes:
        self._fill(count)
        if len(self._buffer) < count:
            raise IntegrityError("encrypted stream is truncated")
        result = bytes(self._buffer[:count])
        del self._buffer[:count]
        return result

    def at_end(self) -> bool:
        self._fill(1)
        return not self._buffer


def iter_decrypt_stream(
    chunks: Iterator[bytes] | Iterable[bytes],
    repository_key: bytes,
    *,
    expected_size: int | None = None,
) -> Iterator[bytes]:
    """Decrypt a ciphertext byte stream with bounded memory.

    The caller supplies the file header and record stream (for packed objects,
    the range containing the complete file ciphertext).  Every record is
    authenticated before its plaintext is yielded; the final zero-length record
    is required and trailing bytes are rejected.
    """
    reader = _ChunkReader(iter(chunks))
    header_raw = reader.read_exact(HEADER_FIXED_SIZE)
    wrapped_len = HEADER_FIXED.unpack(header_raw)[-1]
    if wrapped_len != WRAPPED_DEK_SIZE:
        raise IntegrityError("encrypted file wrapped DEK is malformed")
    header_raw += reader.read_exact(wrapped_len)
    header = FileHeader.decode(header_raw)
    if expected_size is not None and header.plaintext_size != expected_size:
        raise IntegrityError("file plaintext size does not match metadata")
    cipher = AESGCM(unwrap_dek(header, repository_key))
    written = 0
    index = 0
    while True:
        raw_len = reader.read_exact(RECORD_LEN.size)
        length = RECORD_LEN.unpack(raw_len)[0]
        if length > header.chunk_size:
            raise IntegrityError("encrypted file record is too large")
        payload = reader.read_exact(length + TAG_SIZE)
        end = length == 0
        try:
            plaintext = cipher.decrypt(
                _nonce(index), payload, _aad(header_raw, index, length, end=end)
            )
        except InvalidTag as exc:
            raise IntegrityError("file authentication failed") from exc
        if end:
            if plaintext or written != header.plaintext_size:
                raise IntegrityError("file end marker is invalid")
            if not reader.at_end():
                raise IntegrityError("file has trailing data")
            return
        if written + len(plaintext) > header.plaintext_size:
            raise IntegrityError("file plaintext exceeds declared size")
        written += len(plaintext)
        index += 1
        if plaintext:
            yield plaintext
