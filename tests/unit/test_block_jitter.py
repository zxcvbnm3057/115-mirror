import random

import pytest

from app.backup.blocks import jittered_size
from app.errors import ValidationError


def test_jitter_stays_in_ratio_band_and_varies():
    base = 32 * 1024 * 1024
    rng = random.Random(20261212)
    values = [jittered_size(base, 0.2, rng=rng) for _ in range(200)]
    assert all(int(base * 0.8) <= value <= int(base * 1.2) for value in values)
    assert len(set(values)) > 1


def test_jitter_zero_is_fixed():
    assert jittered_size(123456, 0.0) == 123456


def test_jitter_rejects_invalid_ratio():
    with pytest.raises(ValidationError):
        jittered_size(1024, 1.0)
    with pytest.raises(ValidationError):
        jittered_size(0, 0.2)
