# SPDX-License-Identifier: MIT
"""Tests for core domain types, Dec128, and S1 ReasonCode."""

from __future__ import annotations

from decimal import Decimal

import pytest

from xynthex.errors import CodecError
from xynthex.types import Dec128, ReasonCode


def test_dec128_round_trip_positive_negative_and_wide() -> None:
    samples = [
        Decimal("0"),
        Decimal("0.001"),
        Decimal("0.01"),
        Decimal("100.25"),
        Decimal("-123456789012345678901234567890.123456"),
        Decimal("987654321098765432109876543210.000001"),
        Decimal("1E+6"),
    ]
    for sample in samples:
        encoded = Dec128.from_decimal(sample)
        assert encoded.to_decimal() == sample


def test_dec128_rejects_non_finite_and_out_of_range() -> None:
    with pytest.raises(CodecError):
        Dec128.from_decimal(Decimal("NaN"))
    with pytest.raises(CodecError):
        Dec128.from_decimal(Decimal("Infinity"))
    with pytest.raises(CodecError):
        Dec128(lo=-1, hi=0, scale=0)
    with pytest.raises(CodecError):
        Dec128(lo=0, hi=0, scale=256)


def test_reason_codes_cover_0_through_31() -> None:
    codes = list(ReasonCode)
    assert len(codes) == 32
    assert [int(c) for c in codes] == list(range(32))
    assert ReasonCode.UNKNOWN_INSTRUMENT.wire_name == "UnknownInstrument"
    assert ReasonCode.INSUFFICIENT_COLLATERAL.wire_name == "InsufficientCollateral"
    assert ReasonCode.REDUCE_ONLY.wire_name == "ReduceOnly"
    for code in codes:
        assert code.wire_name[0].isupper()
