import os

import pytest

from app.errors import IntegrityError, ValidationError
from app.snapshot.stream import (
    EncryptedPayloadSource,
    decrypt_bytes,
    derive_object_key,
    parse_header,
    stream_identity,
)
from app.utils.streams import BytesPayloadSource


def test_stream_roundtrip_and_random_access():
    key = os.urandom(32)
    for size in (0, 1, 5, 1024, 4097, 10000):
        data = os.urandom(size)
        source = EncryptedPayloadSource(BytesPayloadSource(data), key, chunk_size=1024)
        blob = b"".join(source.iter_range(0, source.size))
        assert len(blob) == source.size
        assert decrypt_bytes(blob, key) == data
        for offset in (0, 1, 10, 1023, 1024, 1100, max(0, source.size - 2)):
            if offset > source.size:
                continue
            for length in (0, 1, 7, 2048):
                length = min(length, source.size - offset)
                assert source.read_at(offset, length) == blob[offset : offset + length]
        assert stream_identity(source)[0] == len(blob)


def test_stream_tamper_and_wrong_key():
    key = os.urandom(32)
    data = os.urandom(5000)
    source = EncryptedPayloadSource(BytesPayloadSource(data), key, chunk_size=1024)
    blob = b"".join(source.iter_range(0, source.size))
    with pytest.raises(IntegrityError):
        decrypt_bytes(blob, os.urandom(32))
    tampered = bytearray(blob)
    tampered[-1] ^= 1
    with pytest.raises(IntegrityError):
        decrypt_bytes(bytes(tampered), key)
    truncated = blob[:-1]
    with pytest.raises(IntegrityError):
        decrypt_bytes(truncated, key)


def test_header_and_key_validation():
    with pytest.raises(ValidationError):
        derive_object_key(b"short", b"x" * 16)
    key = os.urandom(32)
    source = EncryptedPayloadSource(BytesPayloadSource(b"abc"), key, chunk_size=1024)
    with pytest.raises(IntegrityError):
        parse_header(source.header[:-1])
    bad = bytearray(source.header)
    bad[8] = 9
    with pytest.raises(IntegrityError):
        parse_header(bytes(bad))
