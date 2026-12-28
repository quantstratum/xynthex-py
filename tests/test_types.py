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
    ArbitragePackages,
    CancelReason,
    Dec128,
    Greeks,
    MarkGreeks,
    MassCancelOutcome,
    MassCancelScope,
    MassCancelSide,
    PositionGreeks,
    PositionMode,
    PositionModeRejectReason,
    PositionSide,
    ReasonCode,
    Side,
    TriggerReject,
    UnderlyingGreeks,
    parse_arbitrage_packages,
    parse_mark_greeks,
    parse_position_greeks,
    parse_underlying_greeks,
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


def test_reason_codes_cover_0_through_36() -> None:
    codes = list(ReasonCode)
    assert len(codes) == 37
    assert [int(c) for c in codes] == list(range(37))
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
    assert int(ReasonCode.INVALID_DISPLAY_QTY) == 36
    assert ReasonCode.INVALID_DISPLAY_QTY.wire_name == "InvalidDisplayQty"
    assert XYNTHEX_SERVER_VERSION == "1.2.83"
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


def test_greeks_and_arbitrage_packages_parsing_and_validation() -> None:
    mg = MarkGreeks.from_wire(
        {
            "forward": "100",
            "iv": "0.80000000001",
            "delta": "0.579259709439",
            "gamma": "0.009776067349",
            "vega": "0.195521346988",
            "theta": "-0.085707987721",
        }
    )
    assert mg.forward == Decimal("100")
    assert mg.iv == Decimal("0.80000000001")
    assert mg.delta == Decimal("0.579259709439")
    assert mg.theta == Decimal("-0.085707987721")

    intrinsic = MarkGreeks.from_wire(
        {
            "forward": "100",
            "delta": "0",
            "gamma": "0",
            "vega": "0",
            "theta": "0",
        }
    )
    assert intrinsic.iv is None
    assert intrinsic.delta == Decimal("0")

    pg = PositionGreeks.from_wire(
        {
            "forward": "100",
            "iv": "0.8",
            "unit": {
                "delta": "0.5",
                "gamma": "0.01",
                "vega": "0.2",
                "theta": "-0.05",
            },
            "position": {
                "delta": "1.5",
                "gamma": "0.03",
                "vega": "0.6",
                "theta": "-0.15",
            },
        }
    )
    assert pg.unit == Greeks(
        delta=Decimal("0.5"),
        gamma=Decimal("0.01"),
        vega=Decimal("0.2"),
        theta=Decimal("-0.05"),
    )
    assert pg.position.delta == Decimal("1.5")

    ug = UnderlyingGreeks.from_wire(
        {
            "underlying": "XYZ",
            "delta": "1.737779128317",
            "gamma": "0.029328202047",
            "vega": "0.586564040964",
            "theta": "-0.257123963163",
        }
    )
    assert ug.underlying == "XYZ"
    assert ug.delta == Decimal("1.737779128317")

    arb = ArbitragePackages.from_wire({"started": "12", "executed": "9"})
    assert arb == ArbitragePackages(started=12, executed=9)

    assert parse_mark_greeks({"instrument": 1, "value": "100"}) is None
    assert parse_mark_greeks(None) is None
    assert parse_position_greeks({"positionId": "1", "lots": "5"}) is None
    assert parse_position_greeks(None) is None
    assert parse_underlying_greeks({"type": "collateral"}) is None
    assert parse_underlying_greeks(None) is None
    assert parse_arbitrage_packages({"runId": "r1", "phase": "live", "sealed": False}) is None
    assert parse_arbitrage_packages(None) is None

    with pytest.raises(CodecError):
        MarkGreeks.from_wire(
            {"forward": 100.5, "delta": "0", "gamma": "0", "vega": "0", "theta": "0"}
        )
    with pytest.raises(CodecError):
        MarkGreeks.from_wire(
            {"forward": "NaN", "delta": "0", "gamma": "0", "vega": "0", "theta": "0"}
        )
    with pytest.raises(CodecError):
        MarkGreeks.from_wire({"forward": "100"})
    with pytest.raises(CodecError):
        ArbitragePackages.from_wire({"started": "-1", "executed": "0"})
    with pytest.raises(CodecError):
        ArbitragePackages.from_wire({"started": True, "executed": "0"})
    with pytest.raises(CodecError):
        parse_underlying_greeks({"greeks": "not-a-list"})
