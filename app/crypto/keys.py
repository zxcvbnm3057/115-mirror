"""Versioned key recovery packs protected by Argon2id + AES-256-GCM."""

from __future__ import annotations

import base64
import json
import os
import struct
from dataclasses import dataclass
from typing import Any

from argon2.low_level import Type, hash_secret_raw
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.errors import IntegrityError, ValidationError

MAGIC = b"NBKEY1\n\x00"
VERSION = 1
_HEADER = struct.Struct(">8sBIIB16s12sI")
# magic, version, time_cost, memory_kib, parallelism, salt16, nonce12, cipher_len
SALT_SIZE = 16
NONCE_SIZE = 12
MAX_PACK_BYTES = 64 * 1024


@dataclass(frozen=True, slots=True)
class KdfParams:
    time_cost: int = 3
    memory_kib: int = 64 * 1024
    parallelism: int = 4

    def validate(self) -> None:
        if not 1 <= self.time_cost <= 10:
            raise ValidationError("Argon2id time_cost is out of range")
        if not 8 * 1024 <= self.memory_kib <= 1024 * 1024:
            raise ValidationError("Argon2id memory_kib is out of range")
        if not 1 <= self.parallelism <= 16:
            raise ValidationError("Argon2id parallelism is out of range")


def create_recovery_pack(
    passphrase: str,
    payload: dict[str, Any],
    *,
    params: KdfParams | None = None,
) -> bytes:
    """Encrypt a JSON key payload into a self-describing recovery pack.

    The payload should contain at least ``repo_id``, ``remote_root_id`` and
    ``keys`` (list of ``{version, key_b64}``).  Catalog generation/digest
    evidence may be included as ``catalogs``.
    """
    if not passphrase:
        raise ValidationError("recovery passphrase must not be empty")
    selected = params or KdfParams()
    selected.validate()
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    salt = os.urandom(SALT_SIZE)
    nonce = os.urandom(NONCE_SIZE)
    key = _derive(passphrase, salt, selected)
    header = _HEADER.pack(
        MAGIC,
        VERSION,
        selected.time_cost,
        selected.memory_kib,
        selected.parallelism,
        salt,
        nonce,
        len(raw) + 16,
    )
    sealed = AESGCM(key).encrypt(nonce, raw, header)
    return header + sealed


def open_recovery_pack(
    passphrase: str,
    data: bytes,
    *,
    max_memory_kib: int = 512 * 1024,
) -> dict[str, Any]:
    if not passphrase:
        raise ValidationError("recovery passphrase must not be empty")
    if len(data) < _HEADER.size or len(data) > MAX_PACK_BYTES:
        raise IntegrityError("recovery pack size is invalid")
    magic, version, time_cost, memory_kib, parallelism, salt, nonce, cipher_len = (
        _HEADER.unpack(data[: _HEADER.size])
    )
    if magic != MAGIC:
        raise IntegrityError("recovery pack magic is not recognized")
    if version != VERSION:
        raise IntegrityError(f"unsupported recovery pack version {version}")
    params = KdfParams(time_cost, memory_kib, parallelism)
    params.validate()
    if memory_kib > max_memory_kib:
        raise IntegrityError("recovery pack KDF memory exceeds import limit")
    sealed = data[_HEADER.size :]
    if len(sealed) != cipher_len or cipher_len < 16:
        raise IntegrityError("recovery pack ciphertext is truncated")
    key = _derive(passphrase, salt, params)
    try:
        raw = AESGCM(key).decrypt(nonce, sealed, data[: _HEADER.size])
    except InvalidTag as exc:
        raise IntegrityError("recovery pack passphrase is wrong or data is corrupt") from exc
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IntegrityError("recovery pack payload is not valid JSON") from exc
    if not isinstance(payload, dict) or not payload.get("repo_id"):
        raise IntegrityError("recovery pack payload is missing repo_id")
    return payload


def key_payload(
    *,
    repo_id: str,
    remote_root_id: str,
    master_key: bytes,
    catalogs: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if len(master_key) != 32:
        raise ValidationError("master key must be 32 bytes")
    return {
        "format": VERSION,
        "repo_id": repo_id,
        "remote_root_id": remote_root_id,
        "keys": [
            {
                "version": 1,
                "key_b64": base64.b64encode(master_key).decode("ascii"),
                "active": True,
            }
        ],
        "catalogs": catalogs or [],
    }


def extract_master_key(payload: dict[str, Any], repo_id: str) -> bytes:
    if payload.get("repo_id") != repo_id:
        raise IntegrityError("recovery pack belongs to a different repository")
    keys = payload.get("keys")
    if not isinstance(keys, list) or not keys:
        raise IntegrityError("recovery pack contains no keys")
    for item in keys:
        if item.get("active"):
            try:
                key = base64.b64decode(item.get("key_b64", ""), validate=True)
            except Exception as exc:  # noqa: BLE001
                raise IntegrityError("recovery pack key is malformed") from exc
            if len(key) != 32:
                raise IntegrityError("recovery pack key is not 32 bytes")
            return key
    raise IntegrityError("recovery pack has no active key version")


def _derive(passphrase: str, salt: bytes, params: KdfParams) -> bytes:
    return hash_secret_raw(
        secret=passphrase.encode("utf-8"),
        salt=salt,
        time_cost=params.time_cost,
        memory_cost=params.memory_kib,
        parallelism=params.parallelism,
        hash_len=32,
        type=Type.ID,
    )
