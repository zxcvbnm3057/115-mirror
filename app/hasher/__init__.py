"""Streaming plaintext fingerprinting.

Public API::

    Fingerprint, Fingerprinter
    FingerprintError, UnstableFileError
    fingerprints_match, content_identity, compute_prefix_sha1
"""

from __future__ import annotations

from app.hasher.fingerprint import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_PREFIX_LIMIT,
    EMPTY_SHA1,
    Fingerprint,
    Fingerprinter,
    FingerprintError,
    ProgressCallback,
    UnstableFileError,
    compute_prefix_sha1,
    content_identity,
    fingerprints_match,
)

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "DEFAULT_PREFIX_LIMIT",
    "EMPTY_SHA1",
    "Fingerprint",
    "FingerprintError",
    "Fingerprinter",
    "ProgressCallback",
    "UnstableFileError",
    "compute_prefix_sha1",
    "content_identity",
    "fingerprints_match",
]
