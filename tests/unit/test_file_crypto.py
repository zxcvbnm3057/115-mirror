import os

import pytest

from app.crypto.file import (
    EncryptedFileSource,
    FileHeader,
    decrypt_bytes,
    decrypt_file,
    wrap_dek,
)
from app.errors import IntegrityError
from app.utils.streams import BytesPayloadSource


def test_encrypt_source_random_access_and_decrypt(tmp_path):
    key = os.urandom(32)
    for size in (0, 1, 10, 4096, 4097, 9000):
        data = os.urandom(size)
        source = EncryptedFileSource.create(
            BytesPayloadSource(data), key, chunk_size=1024
        )
        blob = b"".join(source.iter_range(0, source.size))
        assert len(blob) == source.size
        assert decrypt_bytes(blob, key) == data
        for offset in (0, 1, 100, 1024, 3000):
            if offset > source.size:
                continue
            for length in (0, 1, 7, 5000):
                length = min(length, source.size - offset)
                assert source.read_at(offset, length) == blob[offset : offset + length]
        encrypted = tmp_path / f"{size}.bin"
        encrypted.write_bytes(blob)
        target = tmp_path / f"{size}.out"
        decrypt_file(encrypted, target, key, expected_size=size)
        assert target.read_bytes() == data
        rebuilt = EncryptedFileSource.from_header(
            BytesPayloadSource(data), key, source.header_bytes
        )
        assert rebuilt.size == source.size
        assert b"".join(rebuilt.iter_range(0, rebuilt.size)) == blob


def test_wrong_key_tamper_and_header_validation():
    key = os.urandom(32)
    data = os.urandom(5000)
    source = EncryptedFileSource.create(BytesPayloadSource(data), key, chunk_size=1024)
    blob = b"".join(source.iter_range(0, source.size))
    with pytest.raises(IntegrityError):
        decrypt_bytes(blob, os.urandom(32))
    bad = bytearray(blob)
    bad[-1] ^= 1
    with pytest.raises(IntegrityError):
        decrypt_bytes(bytes(bad), key)
    with pytest.raises(IntegrityError):
        FileHeader.decode(blob[:10])
    header = FileHeader.decode(source.header_bytes)
    from app.errors import ValidationError
    with pytest.raises(ValidationError):
        wrap_dek(header, b"short", key)
