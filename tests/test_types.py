# SPDX-License-Identifier: MIT
"""Tests for core domain types, Dec128, and S1 ReasonCode."""

from __future__ import annotations

from decimal import Decimal

import pytest

from xynthex import XYNTHEX_SERVER_VERSION
from xynthex.errors import CodecError
from xynthex.types import (
    EXEC_INST_LONG_LEG,
    EXEC_INST_POST_ONLY,
    EXEC_INST_REDUCE_ONLY,
    EXEC_INST_SHORT_LEG,
    SBE_POSITION_SIDE_LONG,
    SBE_POSITION_SIDE_NONE,
    SBE_POSITION_SIDE_SHORT,
    CancelReason,
    Dec128,
    MassCancelOutcome,
    MassCancelScope,
    MassCancelSide,
    PositionMode,
    PositionModeRejectReason,
    PositionSide,
    ReasonCode,
    Side,
    TriggerReject,
)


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


def test_reason_codes_cover_0_through_35() -> None:
    codes = list(ReasonCode)
    assert len(codes) == 36
    assert [int(c) for c in codes] == list(range(36))
    assert ReasonCode.UNKNOWN_INSTRUMENT.wire_name == "UnknownInstrument"
    assert ReasonCode.INSUFFICIENT_COLLATERAL.wire_name == "InsufficientCollateral"
    assert ReasonCode.REDUCE_ONLY.wire_name == "ReduceOnly"
    assert int(ReasonCode.POST_ONLY_WOULD_CROSS) == 32
    assert ReasonCode.POST_ONLY_WOULD_CROSS.wire_name == "PostOnlyWouldCross"
    assert int(ReasonCode.REDUCE_ONLY_WOULD_INCREASE) == 33
    assert ReasonCode.REDUCE_ONLY_WOULD_INCREASE.wire_name == "ReduceOnlyWouldIncrease"
    assert int(ReasonCode.UNKNOWN_POSITION) == 34
    assert ReasonCode.UNKNOWN_POSITION.wire_name == "UnknownPosition"
    assert int(ReasonCode.POSITION_SIDE) == 35
    assert ReasonCode.POSITION_SIDE.wire_name == "PositionSide"
    assert XYNTHEX_SERVER_VERSION == "1.2.76"
    for code in codes:
        assert code.wire_name[0].isupper()


def test_v114_cancel_reason_exec_inst_and_mass_cancel_enums() -> None:
    assert int(CancelReason.REDUCE_ONLY) == 10
    assert int(CancelReason.EXPIRED) == 11
    assert int(CancelReason.PRICE_BAND) == 12
    assert [int(r) for r in CancelReason] == list(range(13))
    assert EXEC_INST_POST_ONLY == 0x01
    assert EXEC_INST_REDUCE_ONLY == 0x02
    assert (EXEC_INST_POST_ONLY | EXEC_INST_REDUCE_ONLY) == 0x03
    assert int(MassCancelScope.ALL) == 0
    assert int(MassCancelScope.INSTRUMENT) == 1
    assert int(MassCancelSide.BUY) == 0
    assert int(MassCancelSide.SELL) == 1
    assert int(MassCancelSide.BOTH) == 2
    assert int(MassCancelOutcome.APPLIED) == 0
    assert int(MassCancelOutcome.REJECTED) == 1


def test_hedge_mode_types_sbe_and_fix_helpers() -> None:
    assert PositionMode.ONE_WAY.value == "oneWay"
    assert PositionMode.HEDGE.value == "hedge"
    assert PositionSide.LONG.value == "long"
    assert PositionSide.SHORT.value == "short"

    assert SBE_POSITION_SIDE_NONE == 0
    assert SBE_POSITION_SIDE_LONG == 1
    assert SBE_POSITION_SIDE_SHORT == 2
    assert PositionSide.LONG.to_sbe() == 1
    assert PositionSide.SHORT.to_sbe() == 2
    assert PositionSide.from_sbe(0) is None
    assert PositionSide.from_sbe(1) is PositionSide.LONG
    assert PositionSide.from_sbe(2) is PositionSide.SHORT
    with pytest.raises(CodecError):
        PositionSide.from_sbe(3)

    assert EXEC_INST_LONG_LEG == 4
    assert EXEC_INST_SHORT_LEG == 8
    assert PositionSide.LONG.to_exec_inst_bit() == 4
    assert PositionSide.SHORT.to_exec_inst_bit() == 8

    assert PositionSide.LONG.to_fix_position_effect("1") == "O"
    assert PositionSide.LONG.to_fix_position_effect(Side.BUY) == "O"
    assert PositionSide.SHORT.to_fix_position_effect("1") == "C"
    assert PositionSide.LONG.to_fix_position_effect("2") == "C"
    assert PositionSide.SHORT.to_fix_position_effect("2") == "O"
    assert PositionSide.SHORT.to_fix_position_effect(Side.SELL) == "O"

    assert PositionSide.from_fix_position_effect("1", "O") is PositionSide.LONG
    assert PositionSide.from_fix_position_effect("1", "C") is PositionSide.SHORT
    assert PositionSide.from_fix_position_effect("2", "C") is PositionSide.LONG
    assert PositionSide.from_fix_position_effect("2", "O") is PositionSide.SHORT
    assert PositionSide.from_fix_position_effect("1", None) is None
    with pytest.raises(CodecError):
        PositionSide.from_fix_position_effect("1", "R")

    assert PositionModeRejectReason.parse("OpenPosition") is PositionModeRejectReason.OPEN_POSITION
    assert PositionModeRejectReason.parse("LiveOrder") is PositionModeRejectReason.LIVE_ORDER
    assert PositionModeRejectReason.parse("OpenTrigger") is PositionModeRejectReason.OPEN_TRIGGER
    assert (
        PositionModeRejectReason.parse("UnknownAccount") is PositionModeRejectReason.UNKNOWN_ACCOUNT
    )
    assert PositionModeRejectReason.parse("SessionLimit") is None

    assert int(TriggerReject.POSITION_SIDE) == 8
    assert [int(r) for r in TriggerReject] == list(range(9))
