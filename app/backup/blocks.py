"""Logical block objects used for file splitting and small-file packing."""

from __future__ import annotations

import random
import struct
from collections.abc import Iterator
from dataclasses import dataclass

from app.errors import ValidationError
from app.utils.streams import PayloadSource

BLOCK_MAGIC = b"NBBLK1\n"
BLOCK_VERSION = 1
BLOCK_HEADER_SIZE = 64
_BLOCK_HEADER = struct.pack(">8sB3xI", BLOCK_MAGIC, BLOCK_VERSION, BLOCK_HEADER_SIZE).ljust(
    BLOCK_HEADER_SIZE, b"\x00"
)


@dataclass(frozen=True, slots=True)
class BlockMember:
    source: PayloadSource
    source_offset: int
    length: int
    file_offset: int = 0

    def validate(self) -> None:
        if self.length < 0 or self.source_offset < 0 or self.file_offset < 0:
            raise ValidationError("negative logical block member range")
        if self.source_offset + self.length > self.source.size:
            raise ValidationError("logical block member exceeds its source")


def jittered_size(base: int, ratio: float, *, rng: random.Random | None = None) -> int:
    """Return a size uniformly chosen from base*(1-ratio) .. base*(1+ratio)."""
    if base <= 0:
        raise ValidationError("base size must be positive")
    if not 0.0 <= ratio < 1.0:
        raise ValidationError("jitter ratio must be in [0, 1)")
    if ratio == 0.0:
        return base
    low = max(1, int(base * (1.0 - ratio)))
    high = max(low, int(base * (1.0 + ratio)))
    generator = rng or random
    return generator.randint(low, high)


class LogicalBlockSource:
    """A concatenation of a fixed object header and member ciphertext ranges."""

    def __init__(self, members: list[BlockMember]) -> None:
        if not members:
            raise ValidationError("a logical block needs at least one member")
        for member in members:
            member.validate()
        self.members = members
        self.header = _BLOCK_HEADER

    @property
    def size(self) -> int:
        return BLOCK_HEADER_SIZE + sum(member.length for member in self.members)

    def member_offsets(self) -> list[int]:
        offsets: list[int] = []
        cursor = BLOCK_HEADER_SIZE
        for member in self.members:
            offsets.append(cursor)
            cursor += member.length
        return offsets

    def read_at(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValidationError("offset/length must be non-negative")
        total = self.size
        if offset >= total:
            return b""
        end = min(total, offset + length)
        result = bytearray()
        if offset < BLOCK_HEADER_SIZE:
            result += self.header[offset:min(end, BLOCK_HEADER_SIZE)]
        cursor = BLOCK_HEADER_SIZE
        for member in self.members:
            member_end = cursor + member.length
            if member_end <= offset or cursor >= end:
                cursor = member_end
                continue
            local_start = max(0, offset - cursor)
            local_end = min(member.length, end - cursor)
            if local_end > local_start:
                result += member.source.read_at(
                    member.source_offset + local_start, local_end - local_start
                )
            cursor = member_end
            if cursor >= end:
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
