"""Volume parsing must survive float64 representation noise.

Free upstreams publish the volume column as float64, so ``str`` on a value such
as 14465954.0 can produce 14465954.999999998.  Requiring exact integrality made
the whole daily series unavailable — the display route answered 422 for every
symbol — while the value is plainly a share count.  These tests pin both sides:
representation noise is accepted, genuinely invalid volumes are not.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.data.free_market_data import FreeMarketDataError, _volume


@pytest.mark.parametrize(
    "raw,expected",
    [
        (45671100, 45671100),
        (45671100.0, 45671100),
        ("45671100", 45671100),
        ("45671100.0", 45671100),
        # Measured float64 noise from the Tencent daily series.  The value is
        # rounded to the nearest share; a one-share difference from float noise
        # is immaterial next to losing the entire series.
        (14465954.999999998, 14465955),
        (14673298.000000002, 14673298),
        (Decimal("29658734.000000004"), 29658734),
        (0, 0),
        ("0", 0),
    ],
)
def test_volume_accepts_integers_and_float_representation_noise(raw, expected) -> None:
    assert _volume(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        -1,
        -0.5,
        "not-a-number",
        "",
        float("nan"),
        float("inf"),
        # A genuinely fractional share count must still be refused.
        100.5,
        "1234.75",
    ],
)
def test_volume_still_rejects_genuinely_invalid_values(raw) -> None:
    with pytest.raises(FreeMarketDataError) as error:
        _volume(raw)
    assert error.value.code == "FREE_DATA_VOLUME_INVALID"


def test_volume_tolerance_is_far_below_a_fractional_share() -> None:
    # Guards the boundary: the tolerance must not be widened to the point where
    # a half-share would slip through.
    assert _volume(Decimal("100.0009")) == 100
    with pytest.raises(FreeMarketDataError):
        _volume(Decimal("100.01"))
