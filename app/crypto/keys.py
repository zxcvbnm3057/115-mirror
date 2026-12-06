"""Validation for independently generated, user-managed dataset keys."""

from __future__ import annotations

import re

from app.errors import ValidationError


def parse_dataset_key(value: str) -> bytes:
    """Parse a 32-byte key encoded as 64 hexadecimal characters."""
    value = value.strip()
    if not re.fullmatch(r"[0-9A-Fa-f]{64}", value):
        raise ValidationError("dataset key must be exactly 64 hexadecimal characters")
    return bytes.fromhex(value)
