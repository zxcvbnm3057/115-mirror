"""POSIX/NFSv4 ACL capture and application for Linux/TrueNAS.

The raw kernel xattr is stored as an opaque byte string.  POSIX ACLs use
separate access/default xattrs, so they are wrapped in a small versioned
envelope; NFSv4 ACLs are stored as the raw ``system.nfs4_acl`` value.  Attribute
types are never guessed during restore: the SQLite record carries the type.
"""

from __future__ import annotations

import errno
import os
import struct
from dataclasses import dataclass

from app.database.schema import AclType
from app.errors import IntegrityError, ValidationError

_MAGIC = b"NBACL1\n\x00"
_ENVELOPE = struct.Struct(">8sBBHI")
_VERSION = 1
_TYPE_POSIX = 1
_TYPE_NFSV4 = 2
POSIX_ACCESS = b"system.posix_acl_access"
POSIX_DEFAULT = b"system.posix_acl_default"
NFSV4 = b"system.nfs4_acl"
_IGNORED = {errno.ENODATA, errno.ENOTSUP, errno.EOPNOTSUPP, getattr(errno, "ENOATTR", errno.ENODATA)}


class AclReadError(OSError):
    pass


@dataclass(frozen=True, slots=True)
class AclData:
    acl_type: str
    blob: bytes | None


def encode_posix(access: bytes, default: bytes | None) -> bytes:
    default = default or b""
    if len(access) > 0xFFFF or len(default) > 0xFFFF:
        raise ValidationError("POSIX ACL is too large")
    return _ENVELOPE.pack(
        _MAGIC, _VERSION, _TYPE_POSIX, len(access), len(default)
    ) + access + default


def decode_posix(blob: bytes) -> tuple[bytes, bytes | None]:
    if len(blob) < _ENVELOPE.size:
        raise IntegrityError("POSIX ACL envelope is truncated")
    magic, version, kind, access_len, default_len = _ENVELOPE.unpack(
        blob[: _ENVELOPE.size]
    )
    if magic != _MAGIC or version != _VERSION or kind != _TYPE_POSIX:
        raise IntegrityError("POSIX ACL envelope is invalid")
    if len(blob) != _ENVELOPE.size + access_len + default_len:
        raise IntegrityError("POSIX ACL envelope length mismatch")
    access = blob[_ENVELOPE.size : _ENVELOPE.size + access_len]
    default = blob[_ENVELOPE.size + access_len :]
    return access, (default if default_len else None)


def _xattr_target(path: str | bytes | os.PathLike | int) -> dict[str, bool]:
    # The fd already identifies the inode, so follow_symlinks is not applicable.
    return {} if isinstance(path, int) else {"follow_symlinks": False}


def read_acl(path: str | bytes | os.PathLike | int, *, is_dir: bool) -> AclData:
    options = _xattr_target(path)
    try:
        nfs4 = os.getxattr(path, NFSV4, **options)
        if nfs4:
            return AclData(AclType.NFSV4, nfs4)
    except OSError as exc:
        if exc.errno not in _IGNORED:
            raise AclReadError(exc.errno, f"read NFSv4 ACL failed: {exc}") from exc
    try:
        access = os.getxattr(path, POSIX_ACCESS, **options)
    except OSError as exc:
        if exc.errno in _IGNORED:
            access = b""
        else:
            raise AclReadError(exc.errno, f"read POSIX ACL failed: {exc}") from exc
    default: bytes | None = None
    if is_dir:
        try:
            default = os.getxattr(path, POSIX_DEFAULT, **options)
        except OSError as exc:
            if exc.errno not in _IGNORED:
                raise AclReadError(exc.errno, f"read default ACL failed: {exc}") from exc
    if access or default:
        return AclData(AclType.POSIX, encode_posix(access, default))
    return AclData(AclType.NONE, None)


def apply_acl(
    path: str | bytes | os.PathLike | int,
    *,
    acl_type: str,
    blob: bytes | None,
    is_dir: bool,
    root_mode: bool,
) -> None:
    options = _xattr_target(path)
    try:
        if acl_type == AclType.POSIX and blob is not None:
            access, default = decode_posix(blob)
            os.setxattr(path, POSIX_ACCESS, access, **options)
            if is_dir:
                if default:
                    os.setxattr(path, POSIX_DEFAULT, default, **options)
                else:
                    _removexattr(path, POSIX_DEFAULT)
        elif acl_type == AclType.NFSV4 and blob is not None:
            os.setxattr(path, NFSV4, blob, **options)
        elif acl_type == AclType.NONE and not root_mode:
            # Do not add ACLs to an entry recorded without one.
            return
    except OSError as exc:
        raise ValidationError(f"apply ACL failed: {exc}") from exc
    if root_mode:
        for name in (POSIX_ACCESS, POSIX_DEFAULT, NFSV4):
            _removexattr(path, name)


def verify_acl(
    path: str | bytes | os.PathLike | int,
    *,
    acl_type: str,
    blob: bytes | None,
    is_dir: bool,
    root_mode: bool,
) -> bool:
    if root_mode or acl_type == AclType.NONE:
        return read_acl(path, is_dir=is_dir).acl_type == AclType.NONE
    current = read_acl(path, is_dir=is_dir)
    return current.acl_type == acl_type and current.blob == blob


def _removexattr(path: str | bytes | os.PathLike | int, name: bytes) -> None:
    try:
        os.removexattr(path, name, **_xattr_target(path))
    except OSError as exc:
        if exc.errno not in _IGNORED:
            raise
