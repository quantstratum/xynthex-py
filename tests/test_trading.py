# SPDX-License-Identifier: MIT
"""Unit, REST mock-transport, and local WebSocket tests for composite trading actions."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import httpx
import pytest
import websockets

from xynthex import (
    ApiError,
    CloseOrderTicket,
    CloseSkipReason,
    CodecError,
    InstrumentKind,
    InstrumentMeta,
    OpenOrderInfo,
    PositionInfo,
    ProtocolError,
    RestClient,
    RestTrading,
    TpSlRequest,
    TriggerTicket,
    WsClient,
    WsTrading,
    build_tp_sl_tickets,
    plan_close_all,
    plan_close_position,
)

if TYPE_CHECKING:
    from collections.abc import Callable


# ---------------------------------------------------------------------------
# Pure planning helpers
# ---------------------------------------------------------------------------


def test_plan_close_position_long_short_flat_spot_dust_unknown_and_oversize() -> None:
    perp = InstrumentMeta(
        instrument=1,
        symbol="XYZ-PERP",
        kind=InstrumentKind.PERPETUAL,
        min_qty=5,
        max_qty=100,
    )
    spot = InstrumentMeta(
        instrument=2,
        symbol="XYZ-USDC",
        kind="Spot",
        min_qty=1,
        max_qty=1000,
    )

    # Long -> sell reduce-only
    tickets, skipped = plan_close_position(PositionInfo(instrument=1, lots=25), perp)
    assert skipped is None
    assert tickets == (CloseOrderTicket(instrument=1, side="sell", qty=25, reduce_only=True),)

    # Short -> buy reduce-only (also accepts raw JSON mapping with string lots)
    tickets, skipped = plan_close_position({"instrument": 1, "lots": "-40"}, perp)
    assert skipped is None
    assert tickets == (CloseOrderTicket(instrument=1, side="buy", qty=40, reduce_only=True),)

    # Flat -> skipped
    tickets, skipped = plan_close_position(PositionInfo(instrument=1, lots=0), perp)
    assert tickets == ()
    assert skipped is not None
    assert skipped.reason == CloseSkipReason.FLAT_POSITION
    assert skipped.symbol == "XYZ-PERP"

    # Spot -> skipped (both string "Spot" and InstrumentKind.SPOT)
    tickets, skipped = plan_close_position(PositionInfo(instrument=2, lots=10), spot)
    assert tickets == ()
    assert skipped is not None
    assert skipped.reason == CloseSkipReason.SPOT_INSTRUMENT

    spot_enum = InstrumentMeta(instrument=2, symbol="XYZ-USDC", kind=InstrumentKind.SPOT)
    tickets, skipped = plan_close_position(PositionInfo(instrument=2, lots=10), spot_enum)
    assert tickets == ()
    assert skipped is not None
    assert skipped.reason == CloseSkipReason.SPOT_INSTRUMENT

    # Unknown instrument -> skipped
    tickets, skipped = plan_close_position(PositionInfo(instrument=99, lots=10), None)
    assert tickets == ()
    assert skipped is not None
    assert skipped.reason == CloseSkipReason.UNKNOWN_INSTRUMENT
    assert skipped.symbol is None

    # Dust (< min_qty) -> allowed!
    tickets, skipped = plan_close_position(PositionInfo(instrument=1, lots=2), perp)
    assert skipped is None
    assert tickets == (CloseOrderTicket(instrument=1, side="sell", qty=2, reduce_only=True),)

    # Oversize with split_oversize=False -> skipped with reason
    tickets, skipped = plan_close_position(
        PositionInfo(instrument=1, lots=250),
        perp,
        split_oversize=False,
    )
    assert tickets == ()
    assert skipped is not None
    assert skipped.reason == CloseSkipReason.EXCEEDS_MAX_QTY
    assert "split_oversize" in skipped.detail

    # Oversize with split_oversize=True -> max_qty chunks + remainder
    tickets, skipped = plan_close_position(
        PositionInfo(instrument=1, lots=-250),
        perp,
        split_oversize=True,
    )
    assert skipped is None
    assert tickets == (
        CloseOrderTicket(instrument=1, side="buy", qty=100, reduce_only=True),
        CloseOrderTicket(instrument=1, side="buy", qty=100, reduce_only=True),
        CloseOrderTicket(instrument=1, side="buy", qty=50, reduce_only=True),
    )

    # Exact multiple of max_qty produces no zero remainder
    tickets, skipped = plan_close_position(
        PositionInfo(instrument=1, lots=200),
        perp,
        split_oversize=True,
    )
    assert skipped is None
    assert tickets == (
        CloseOrderTicket(instrument=1, side="sell", qty=100, reduce_only=True),
        CloseOrderTicket(instrument=1, side="sell", qty=100, reduce_only=True),
    )


def test_plan_close_all_with_filter_and_raw_dicts() -> None:
    instruments = [
        {"instrument": 1, "symbol": "XYZ-PERP", "kind": "Perpetual", "minQty": "1", "maxQty": "50"},
        {"instrument": 2, "symbol": "XYZ-USDC", "kind": "Spot", "minQty": "1", "maxQty": "100"},
        {"instrument": 3, "symbol": "XYZ-FUT", "kind": "Future", "minQty": "5", "maxQty": "50"},
    ]
    positions = [
        {"instrument": 1, "lots": "120"},
        {"instrument": 2, "lots": "15"},
        {"instrument": 3, "lots": "-2"},  # dust
        {"instrument": 4, "lots": "5"},  # unknown
    ]

    plan_default = plan_close_all(positions, instruments, split_oversize=False)
    assert plan_default.tickets == (
        CloseOrderTicket(instrument=3, side="buy", qty=2, reduce_only=True),
    )
    assert [s.reason for s in plan_default.skipped] == [
        CloseSkipReason.EXCEEDS_MAX_QTY,
        CloseSkipReason.SPOT_INSTRUMENT,
        CloseSkipReason.UNKNOWN_INSTRUMENT,
    ]

    plan_split = plan_close_all(positions, instruments, instrument_filter=1, split_oversize=True)
    assert plan_split.skipped == ()
    assert plan_split.tickets == (
        CloseOrderTicket(instrument=1, side="sell", qty=50, reduce_only=True),
        CloseOrderTicket(instrument=1, side="sell", qty=50, reduce_only=True),
        CloseOrderTicket(instrument=1, side="sell", qty=20, reduce_only=True),
    )


def test_build_tp_sl_tickets_directions_and_validation() -> None:
    # Long position: sell; TP atOrAbove, SL atOrBelow (TP first)
    long_tickets = build_tp_sl_tickets(
        TpSlRequest(instrument=1, position_lots=10, tp_level=11_000, sl_level=9_000)
    )
    assert len(long_tickets) == 2
    assert long_tickets[0] == TriggerTicket(
        instrument=1,
        side="sell",
        qty=10,
        source="mark",
        op="atOrAbove",
        level=11_000,
        ord_type="market",
        price=0,
        tif=None,
        reduce_only=True,
    )
    assert long_tickets[1] == TriggerTicket(
        instrument=1,
        side="sell",
        qty=10,
        source="mark",
        op="atOrBelow",
        level=9_000,
        ord_type="market",
        price=0,
        tif=None,
        reduce_only=True,
    )

    # Short position: buy; TP atOrBelow, SL atOrAbove
    short_tickets = build_tp_sl_tickets(
        TpSlRequest(
            instrument=1,
            position_lots=-10,
            tp_level=9_000,
            sl_level=11_000,
            source="last",
            qty=4,
            max_qty=10,
        )
    )
    assert len(short_tickets) == 2
    assert short_tickets[0].side == "buy"
    assert short_tickets[0].op == "atOrBelow"
    assert short_tickets[0].qty == 4
    assert short_tickets[0].source == "last"
    assert short_tickets[1].side == "buy"
    assert short_tickets[1].op == "atOrAbove"

    # Single legs
    tp_only = build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=12_000))
    assert len(tp_only) == 1
    assert tp_only[0].op == "atOrAbove"

    sl_only = build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=-5, sl_level=12_000))
    assert len(sl_only) == 1
    assert sl_only[0].op == "atOrAbove"

    # Validation errors
    with pytest.raises(CodecError, match="no position"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=0, tp_level=10_000))
    with pytest.raises(CodecError, match="tp_level or sl_level"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5))
    with pytest.raises(CodecError, match="tp_level"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=0))
    with pytest.raises(CodecError, match="sl_level"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, sl_level=0))
    with pytest.raises(CodecError, match="qty"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=10_000, qty=0))
    with pytest.raises(CodecError, match="qty"):
        build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=10_000, qty=6))
    with pytest.raises(CodecError, match="max_qty"):
        build_tp_sl_tickets(
            TpSlRequest(instrument=1, position_lots=10, tp_level=10_000, qty=8, max_qty=5)
        )


# ---------------------------------------------------------------------------
# REST Composite Actions
# ---------------------------------------------------------------------------


async def test_rest_close_position_and_close_all_omit_tif_on_market_orders() -> None:
    posted_orders: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/positions":
            cursor = request.url.params.get("cursor")
            if cursor is None:
                return httpx.Response(
                    200,
                    json={
                        "seq": "1",
                        "t": "100",
                        "positions": [
                            {"positionId": "1", "instrument": 1, "lots": "15"},
                            {"positionId": "2", "instrument": 2, "lots": "50"},
                        ],
                        "next": "page2",
                    },
                )
            return httpx.Response(
                200,
                json={
                    "seq": "1",
                    "t": "100",
                    "positions": [
                        {"positionId": "3", "instrument": 3, "lots": "-25"},
                    ],
                    "next": None,
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments":
            return httpx.Response(
                200,
                json={
                    "instruments": [
                        {
                            "instrument": 1,
                            "symbol": "XYZ-PERP",
                            "kind": "Perpetual",
                            "minQty": "1",
                            "maxQty": "10",
                        },
                        {
                            "instrument": 2,
                            "symbol": "XYZ-USDC",
                            "kind": "Spot",
                            "minQty": "1",
                            "maxQty": "100",
                        },
                        {
                            "instrument": 3,
                            "symbol": "XYZ-FUT",
                            "kind": "Future",
                            "minQty": "1",
                            "maxQty": "100",
                        },
                    ]
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments/1":
            return httpx.Response(
                200,
                json={
                    "instrument": {
                        "instrument": 1,
                        "symbol": "XYZ-PERP",
                        "kind": "Perpetual",
                        "minQty": "1",
                        "maxQty": "10",
                    }
                },
            )
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
            posted_orders.append(body)
            # Contract check: REST market orders MUST omit tif and price
            assert body["ordType"] == "market"
            assert "tif" not in body
            assert "price" not in body
            assert body["reduceOnly"] is True
            if body["instrument"] == 3:
                return httpx.Response(
                    422, json={"outcome": "rejected", "reason": "NoOppositePrice"}
                )
            return httpx.Response(
                200,
                json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []},
            )
        return httpx.Response(404, json={"reason": "UnknownInstrument"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=100)

        # Single position: oversize skipped when split_oversize=False
        skipped_res = await trading.close_position(1, split_oversize=False)
        assert skipped_res.sent == ()
        assert skipped_res.skipped is not None
        assert skipped_res.skipped.reason == CloseSkipReason.EXCEEDS_MAX_QTY

        # Single position: split_oversize=True sends 2 orders (10 + 5)
        split_res = await trading.close_position(1, split_oversize=True)
        assert split_res.skipped is None
        assert split_res.failures == ()
        assert [s.ticket.qty for s in split_res.sent] == [10, 5]
        assert [s.cl_ord_id for s in split_res.sent] == [100, 101]

        # Close all: paginates positions, skips spot, splits inst 1, captures inst 3 rejection
        posted_orders.clear()
        all_res = await trading.close_all_positions(split_oversize=True)
        assert len(all_res.sent) == 2
        assert len(all_res.skipped) == 1
        assert all_res.skipped[0].reason == CloseSkipReason.SPOT_INSTRUMENT
        assert len(all_res.failures) == 1
        assert all_res.failures[0].ticket.instrument == 3
        assert all_res.failures[0].reason == "NoOppositePrice"


async def test_rest_close_position_unwraps_openapi_instrument_envelope() -> None:
    posted_orders: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/positions":
            return httpx.Response(
                200,
                json={
                    "seq": "1",
                    "t": "100",
                    "positions": [{"positionId": "60", "instrument": 6, "lots": "12"}],
                    "next": None,
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments/6":
            return httpx.Response(
                200,
                json={
                    "instrument": {
                        "instrument": 6,
                        "symbol": "XYZ-PERP",
                        "kind": "perpetual",
                        "minQty": "1",
                        "maxQty": "100",
                    }
                },
            )
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
            posted_orders.append(body)
            return httpx.Response(
                200,
                json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []},
            )
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=200)
        res = await trading.close_position(6)

    assert res.skipped is None
    assert res.failures == ()
    assert len(res.sent) == 1
    assert res.sent[0].ticket == CloseOrderTicket(
        instrument=6,
        side="sell",
        qty=12,
        reduce_only=True,
    )
    assert len(posted_orders) == 1
    assert posted_orders[0]["instrument"] == 6
    assert posted_orders[0]["side"] == "sell"
    assert posted_orders[0]["qty"] == "12"
    assert posted_orders[0]["ordType"] == "market"
    assert posted_orders[0]["reduceOnly"] is True


async def test_rest_cancel_all_orders_multi_session_and_partial_failure() -> None:
    calls: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path, request.url.query.decode("ascii")))
        if request.method == "GET" and request.url.path == "/api/v1/orders":
            return httpx.Response(
                200,
                json={
                    "orders": [
                        {"orderId": "10", "clOrdId": "1", "session": 5, "instrument": 1},
                        {"orderId": "11", "clOrdId": "2", "session": 5, "instrument": 1},
                        {"orderId": "20", "clOrdId": "3", "session": 9, "instrument": 1},
                        {"orderId": "21", "clOrdId": "4", "session": 9, "instrument": 1},
                        {"orderId": "30", "clOrdId": "5", "session": 9, "instrument": 2},
                    ]
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/session":
            return httpx.Response(200, json={"session": 5, "cod": "on"})
        if request.method == "DELETE" and request.url.path == "/api/v1/orders":
            return httpx.Response(200, json={"outcome": "accepted", "orders": 2, "reports": []})
        if request.method == "DELETE" and request.url.path == "/api/v1/orders/20":
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        if request.method == "DELETE" and request.url.path == "/api/v1/orders/21":
            return httpx.Response(422, json={"outcome": "rejected", "reason": "UnknownOrder"})
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest)
        result = await trading.cancel_all_orders(instrument=1)

    assert result.mass_cancelled_count == 2
    assert result.own_session_orders == (10, 11)
    assert result.individual_cancelled == (20,)
    assert len(result.failures) == 1
    assert result.failures[0].order_id == 21
    assert result.failures[0].reason == "UnknownOrder"
    # Instrument 2 order (30) was filtered out; mass cancel had instrument=1
    assert ("DELETE", "/api/v1/orders", "instrument=1") in calls
    assert ("DELETE", "/api/v1/orders/20", "") in calls
    assert ("DELETE", "/api/v1/orders/21", "") in calls
    assert ("DELETE", "/api/v1/orders/30", "") not in calls


async def test_rest_place_tp_sl_single_oco_and_rollback() -> None:
    events: list[tuple[str, str, dict[str, Any] | None]] = []
    reject_cl_ord_ids: set[str] = set()

    def handler(request: httpx.Request) -> httpx.Response:
        body: dict[str, Any] | None = (
            json.loads(request.content.decode("utf-8")) if request.content else None
        )
        events.append((request.method, request.url.path, body))
        if request.method == "POST" and request.url.path == "/api/v1/triggers":
            assert body is not None
            # REST market trigger must omit price and tif
            assert body["ordType"] == "market"
            assert "price" not in body
            assert "tif" not in body
            if body["clOrdId"] in reject_cl_ord_ids:
                return httpx.Response(
                    422,
                    json={"outcome": "rejected", "reason": "InvalidTriggerLevel"},
                )
            return httpx.Response(
                200,
                json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []},
            )
        if request.method == "DELETE" and request.url.path.startswith("/api/v1/triggers/"):
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=500)

        # 1. Single leg (TP only): no oco field
        single = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, tp_level=11_000)
        )
        assert single.oco_group == 0
        assert len(single.placed) == 1
        assert single.placed[0].cl_ord_id == 500
        assert single.rejected_leg is None
        assert events[-1][2] is not None
        assert "oco" not in events[-1][2]

        # 2. 2-leg OCO pair: both share oco == first_cl_ord_id (501)
        events.clear()
        pair = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, tp_level=11_000, sl_level=9_000)
        )
        assert pair.oco_group == 501
        assert [p.cl_ord_id for p in pair.placed] == [501, 502]
        assert pair.rolled_back == ()
        assert pair.rejected_leg is None
        assert events[0][2] is not None
        assert events[0][2]["oco"] == "501"
        assert events[1][2] is not None
        assert events[1][2]["oco"] == "501"

        # 3. 2-leg OCO where leg 2 is rejected -> automatic rollback cancel of leg 1 (503)
        events.clear()
        reject_cl_ord_ids.add("504")
        rolled = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=-10, tp_level=9_000, sl_level=11_000)
        )
        assert rolled.oco_group == 503
        assert rolled.placed == ()
        assert rolled.rolled_back == (503,)
        assert rolled.rejected_leg is not None
        assert rolled.rejected_leg.cl_ord_id == 504
        assert rolled.rejected_leg.reason == "InvalidTriggerLevel"
        assert rolled.rollback_errors == ()
        assert ("DELETE", "/api/v1/triggers/503", None) in events

        # 4. 2-leg OCO where leg 1 is rejected -> leg 2 is NOT sent
        events.clear()
        reject_cl_ord_ids.add("505")
        first_fail = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, tp_level=11_000, sl_level=9_000)
        )
        assert first_fail.placed == ()
        assert first_fail.rolled_back == ()
        assert first_fail.rejected_leg is not None
        assert first_fail.rejected_leg.cl_ord_id == 505
        assert len(events) == 1


async def test_rest_replace_triggers_happy_rejection_and_validation() -> None:
    ops: list[tuple[str, str]] = []
    reject_cid: set[str] = set()

    def handler(request: httpx.Request) -> httpx.Response:
        ops.append((request.method, request.url.path))
        if request.method == "POST" and request.url.path == "/api/v1/triggers":
            body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
            if body["clOrdId"] in reject_cid:
                return httpx.Response(
                    422, json={"outcome": "rejected", "reason": "QuantityOutOfRange"}
                )
            return httpx.Response(
                200, json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []}
            )
        if request.method == "DELETE" and request.url.path.startswith("/api/v1/triggers/"):
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        return httpx.Response(404, json={"reason": "NotFound"})

    new_pair = build_tp_sl_tickets(
        TpSlRequest(instrument=1, position_lots=10, tp_level=12_000, sl_level=8_500)
    )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=700)

        # Non-reduce_only rejected before network call
        bad_ticket = TriggerTicket(
            instrument=1,
            side="sell",
            qty=10,
            source="mark",
            op="atOrAbove",
            level=12_000,
            reduce_only=False,
        )
        with pytest.raises(CodecError, match="reduce_only"):
            await trading.replace_triggers(old_cl_ord_ids=[10, 11], new_tickets=[bad_ticket])
        assert ops == []

        # Happy path: places 700, 701 first, THEN cancels old 10, 11
        happy = await trading.replace_triggers(old_cl_ord_ids=[10, 11], new_tickets=new_pair)
        assert happy.old_kept is False
        assert happy.rejected_reason is None
        assert [p.cl_ord_id for p in happy.placed_new] == [700, 701]
        assert happy.cancelled_old == (10, 11)
        assert ops == [
            ("POST", "/api/v1/triggers"),
            ("POST", "/api/v1/triggers"),
            ("DELETE", "/api/v1/triggers/10"),
            ("DELETE", "/api/v1/triggers/11"),
        ]

        # Rejection path: leg 2 (703) rejected -> rolls back 702 AND leaves old 10, 11 UNTOUCHED
        ops.clear()
        reject_cid.add("703")
        kept = await trading.replace_triggers(old_cl_ord_ids=[10, 11], new_tickets=new_pair)
        assert kept.old_kept is True
        assert kept.rejected_reason == "QuantityOutOfRange"
        assert kept.placed_new == ()
        assert kept.cancelled_old == ()
        assert ops == [
            ("POST", "/api/v1/triggers"),
            ("POST", "/api/v1/triggers"),
            ("DELETE", "/api/v1/triggers/702"),
        ]


async def test_rest_place_triggers_again_mixed_groups_and_rollback() -> None:
    reject_cid: set[str] = {"904"}
    cancelled: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/api/v1/triggers":
            body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
            if body["clOrdId"] in reject_cid:
                return httpx.Response(422, json={"outcome": "rejected", "reason": "PriceBand"})
            return httpx.Response(
                200, json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []}
            )
        if request.method == "DELETE" and request.url.path.startswith("/api/v1/triggers/"):
            cancelled.append(request.url.path.rsplit("/", 1)[-1])
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        return httpx.Response(404, json={"reason": "NotFound"})

    lone = build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=11_000))
    pair = build_tp_sl_tickets(
        TpSlRequest(instrument=1, position_lots=5, tp_level=11_500, sl_level=9_500)
    )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=900)
        results = await trading.place_triggers_again(
            [
                lone,  # group 0: 900
                pair,  # group 1: 901, 902 (oco=901)
                (),  # group 2: invalid (0)
                (lone[0], pair[0], pair[1]),  # group 3: invalid (3)
                pair,  # group 4: 903 accepted, 904 rejected -> rollback 903
                lone,  # group 5: 905 still runs!
            ]
        )

    assert len(results) == 6
    assert results[0].placed_cl_ord_ids == (900,)
    assert results[0].oco_group == 0
    assert results[0].reason is None

    assert results[1].placed_cl_ord_ids == (901, 902)
    assert results[1].oco_group == 901
    assert results[1].reason is None

    assert results[2].reason == "not a single trigger or a pair"
    assert results[3].reason == "not a single trigger or a pair"

    assert results[4].placed_cl_ord_ids == ()
    assert results[4].rolled_back == (903,)
    assert results[4].reason == "PriceBand"
    assert cancelled == ["903"]

    assert results[5].placed_cl_ord_ids == (905,)
    assert results[5].reason is None


async def test_rest_trading_retries_503_ingress_full_on_reads() -> None:
    attempts: dict[str, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        key = f"{request.method} {request.url.path}"
        attempts[key] = attempts.get(key, 0) + 1
        if request.method == "GET" and request.url.path == "/api/v1/positions":
            if attempts[key] in (1, 2, 4):
                return httpx.Response(503, json={"reason": "IngressFull:hub"})
            return httpx.Response(
                200,
                json={
                    "seq": "1",
                    "t": "100",
                    "positions": [{"positionId": "1", "instrument": 1, "lots": "10"}],
                    "next": None,
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments/1":
            if attempts[key] == 1:
                return httpx.Response(503, json={"reason": "IngressFull:hub"})
            return httpx.Response(
                200,
                json={
                    "instrument": {
                        "instrument": 1,
                        "symbol": "XYZ-PERP",
                        "kind": "Perpetual",
                        "minQty": "1",
                        "maxQty": "100",
                    }
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments":
            if attempts[key] == 1:
                return httpx.Response(503, json={"reason": "IngressFull:hub"})
            return httpx.Response(
                200,
                json={
                    "instruments": [
                        {
                            "instrument": 1,
                            "symbol": "XYZ-PERP",
                            "kind": "Perpetual",
                            "minQty": "1",
                            "maxQty": "100",
                        }
                    ]
                },
            )
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                json={"outcome": "accepted", "clOrdId": body["clOrdId"], "reports": []},
            )
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(
            rest,
            start_cl_ord_id=100,
            read_retry_timeout=1.0,
            read_retry_initial_delay=0.01,
            read_retry_max_delay=0.02,
        )

        close_one = await trading.close_position(1)
        assert close_one.skipped is None
        assert close_one.failures == ()
        assert len(close_one.sent) == 1
        assert close_one.sent[0].ticket == CloseOrderTicket(
            instrument=1, side="sell", qty=10, reduce_only=True
        )

        close_all = await trading.close_all_positions()
        assert close_all.skipped == ()
        assert close_all.failures == ()
        assert len(close_all.sent) == 1

    assert attempts["GET /api/v1/positions"] == 5
    assert attempts["GET /api/v1/instruments/1"] == 2
    assert attempts["GET /api/v1/instruments"] == 2
    assert attempts["POST /api/v1/orders"] == 2


async def test_rest_trading_exhausted_503_ingress_full_preserves_status_and_reason() -> None:
    position_requests = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal position_requests
        if request.method == "GET" and request.url.path == "/api/v1/positions":
            position_requests += 1
            return httpx.Response(503, json={"reason": "IngressFull:hub"})
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(
            rest,
            read_retry_timeout=0.05,
            read_retry_initial_delay=0.01,
            read_retry_max_delay=0.02,
        )
        with pytest.raises(ApiError) as exc_info:
            await trading.close_all_positions()

    assert exc_info.value.status_code == 503
    assert exc_info.value.reason == "IngressFull:hub"
    assert position_requests >= 2


async def test_rest_trading_never_retries_503_on_order_write() -> None:
    order_requests = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal order_requests
        if request.method == "GET" and request.url.path == "/api/v1/positions":
            return httpx.Response(
                200,
                json={
                    "seq": "1",
                    "t": "100",
                    "positions": [{"positionId": "1", "instrument": 1, "lots": "10"}],
                    "next": None,
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/instruments/1":
            return httpx.Response(
                200,
                json={
                    "instrument": {
                        "instrument": 1,
                        "symbol": "XYZ-PERP",
                        "kind": "Perpetual",
                        "minQty": "1",
                        "maxQty": "100",
                    }
                },
            )
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            order_requests += 1
            return httpx.Response(503, json={"reason": "IngressFull:hub"})
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(
            rest,
            read_retry_timeout=1.0,
            read_retry_initial_delay=0.01,
            read_retry_max_delay=0.02,
        )
        res = await trading.close_position(1)

    assert order_requests == 1
    assert res.sent == ()
    assert res.skipped is None
    assert len(res.failures) == 1
    assert res.failures[0].reason == "IngressFull:hub"


# ---------------------------------------------------------------------------
# WebSocket Composite Actions (real local asyncio websockets server)
# ---------------------------------------------------------------------------


async def _run_ws_test(
    server_handler: Callable[[websockets.ServerConnection], Any],
    client_fn: Callable[[WsTrading], Any],
    *,
    start_req_id: int = 1,
    start_cl_ord_id: int = 100,
    reply_timeout: float = 2.0,
) -> None:
    async with websockets.serve(server_handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(token="ws-tok", url=f"ws://127.0.0.1:{port}") as ws:
            welcome = await ws.connect()
            assert welcome["type"] == "welcome"
            trading = WsTrading(
                ws,
                start_req_id=start_req_id,
                start_cl_ord_id=start_cl_ord_id,
                reply_timeout=reply_timeout,
            )
            await client_fn(trading)


async def test_ws_close_position_and_close_all_send_market_ioc_and_buffer_stream() -> None:
    received: list[dict[str, Any]] = []

    async def server_handler(websocket: websockets.ServerConnection) -> None:
        hello = json.loads(await websocket.recv())
        assert hello["type"] == "hello"
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for raw in websocket:
            frame: dict[str, Any] = json.loads(raw)
            received.append(frame)
            if frame["type"] == "newOrder":
                # Emit an unrelated streaming frame first to verify reqRef filtering
                await websocket.send(json.dumps({"type": "mark", "instrument": 1, "mark": "100.5"}))
                if frame["instrument"] == 3:
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "orderRejected",
                                "reqRef": frame["reqId"],
                                "clOrdId": frame["clOrdId"],
                                "reason": "NoOppositePrice",
                            }
                        )
                    )
                else:
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "orderAccepted",
                                "reqRef": frame["reqId"],
                                "clOrdId": frame["clOrdId"],
                                "orderId": "5001",
                            }
                        )
                    )

    perp = InstrumentMeta(instrument=1, symbol="XYZ-PERP", kind="Perpetual", min_qty=1, max_qty=50)
    fut = InstrumentMeta(instrument=3, symbol="XYZ-FUT", kind="Future", min_qty=1, max_qty=50)
    spot = InstrumentMeta(instrument=2, symbol="XYZ-USDC", kind="Spot", min_qty=1, max_qty=50)

    async def client_fn(trading: WsTrading) -> None:
        res = await trading.close_position(PositionInfo(instrument=1, lots=-20), perp)
        assert res.skipped is None
        assert res.failures == ()
        assert len(res.sent) == 1
        assert res.sent[0].ticket.side == "buy"
        assert res.sent[0].ticket.qty == 20

        all_res = await trading.close_all_positions(
            [
                PositionInfo(instrument=1, lots=75),
                PositionInfo(instrument=2, lots=10),
                PositionInfo(instrument=3, lots=-5),
            ],
            [perp, spot, fut],
            split_oversize=True,
        )
        assert len(all_res.sent) == 2
        assert len(all_res.skipped) == 1
        assert all_res.skipped[0].reason == CloseSkipReason.SPOT_INSTRUMENT
        assert len(all_res.failures) == 1
        assert all_res.failures[0].reason == "NoOppositePrice"
        unmatched = trading.drain_unmatched_frames()
        assert len(unmatched) == 4
        assert all(f["type"] == "mark" for f in unmatched)

    await _run_ws_test(server_handler, client_fn)

    # Verify WS market order wire contract: ordType="market", price="0", tif="ioc", reduceOnly=True
    assert len(received) == 4
    for frame in received:
        assert frame["type"] == "newOrder"
        assert frame["ordType"] == "market"
        assert frame["price"] == "0"
        assert frame["tif"] == "ioc"
        assert frame["reduceOnly"] is True


async def test_ws_cancel_all_orders_multi_session() -> None:
    received: list[dict[str, Any]] = []

    async def server_handler(websocket: websockets.ServerConnection) -> None:
        await websocket.recv()
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for raw in websocket:
            frame: dict[str, Any] = json.loads(raw)
            received.append(frame)
            if frame["type"] == "massCancel":
                await websocket.send(
                    json.dumps(
                        {
                            "type": "massCancelReport",
                            "reqRef": frame["reqId"],
                            "orders": 2,
                            "triggersCancelled": 0,
                        }
                    )
                )
            elif frame["type"] == "cancelOrder":
                if frame["orderId"] == "202":
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "cancelRejected",
                                "reqRef": frame["reqId"],
                                "reason": "UnknownOrder",
                            }
                        )
                    )
                else:
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "orderDone",
                                "reqRef": frame["reqId"],
                                "orderId": frame["orderId"],
                            }
                        )
                    )

    async def client_fn(trading: WsTrading) -> None:
        orders = [
            OpenOrderInfo(order_id=101, session=7, instrument=1),
            OpenOrderInfo(order_id=102, session=7, instrument=1),
            OpenOrderInfo(order_id=201, session=9, instrument=1),
            OpenOrderInfo(order_id=202, session=9, instrument=1),
            OpenOrderInfo(order_id=301, session=9, instrument=2),
        ]
        res = await trading.cancel_all_orders(orders, own_session_id=7, instrument=1)
        assert res.mass_cancelled_count == 2
        assert res.own_session_orders == (101, 102)
        assert res.individual_cancelled == (201,)
        assert len(res.failures) == 1
        assert res.failures[0].order_id == 202
        assert res.failures[0].reason == "UnknownOrder"

    await _run_ws_test(server_handler, client_fn)
    assert [f["type"] for f in received] == ["massCancel", "cancelOrder", "cancelOrder"]
    assert received[0]["instrument"] == 1
    assert received[1]["by"] == "orderId"
    assert received[1]["orderId"] == "201"
    assert received[2]["orderId"] == "202"


async def test_ws_place_tp_sl_replace_and_place_again() -> None:
    received: list[dict[str, Any]] = []
    reject_cids: set[str] = {"104", "108", "113"}

    async def server_handler(websocket: websockets.ServerConnection) -> None:
        await websocket.recv()
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for raw in websocket:
            frame: dict[str, Any] = json.loads(raw)
            received.append(frame)
            if frame["type"] == "placeTrigger":
                # WS market child trigger MUST send price="0" and tif=""
                assert frame["ordType"] == "market"
                assert frame["price"] == "0"
                assert frame["tif"] == ""
                if frame["clOrdId"] in reject_cids:
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "triggerRejected",
                                "reqRef": frame["reqId"],
                                "clOrdId": frame["clOrdId"],
                                "reason": "invalid",
                            }
                        )
                    )
                else:
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "triggerAccepted",
                                "reqRef": frame["reqId"],
                                "clOrdId": frame["clOrdId"],
                                "oco": frame["oco"],
                            }
                        )
                    )
            elif frame["type"] == "cancelTrigger":
                await websocket.send(
                    json.dumps(
                        {
                            "type": "triggerCancelled",
                            "reqRef": frame["reqId"],
                            "clOrdId": frame["clOrdId"],
                            "reason": "requested",
                        }
                    )
                )

    async def client_fn(trading: WsTrading) -> None:
        # 1. Single leg (cid 100, oco "0")
        single = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, sl_level=9_000)
        )
        assert single.oco_group == 0
        assert len(single.placed) == 1
        assert single.placed[0].cl_ord_id == 100

        # 2. 2-leg OCO happy path (101, 102 with oco "101")
        pair_res = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, tp_level=11_000, sl_level=9_000)
        )
        assert pair_res.oco_group == 101
        assert [p.cl_ord_id for p in pair_res.placed] == [101, 102]
        assert pair_res.rejected_leg is None

        # 3. 2-leg OCO rollback (103 accepted, 104 rejected -> cancelTrigger 103)
        rolled = await trading.place_tp_sl(
            TpSlRequest(instrument=1, position_lots=10, tp_level=11_000, sl_level=9_000)
        )
        assert rolled.placed == ()
        assert rolled.rolled_back == (103,)
        assert rolled.rejected_leg is not None
        assert rolled.rejected_leg.cl_ord_id == 104

        # 4. replace_triggers happy path (105, 106 accepted -> cancel old 101, 102)
        new_pair = build_tp_sl_tickets(
            TpSlRequest(instrument=1, position_lots=10, tp_level=12_000, sl_level=8_500)
        )
        replaced = await trading.replace_triggers(old_cl_ord_ids=[101, 102], new_tickets=new_pair)
        assert replaced.old_kept is False
        assert [p.cl_ord_id for p in replaced.placed_new] == [105, 106]
        assert replaced.cancelled_old == (101, 102)

        # 5. replace_triggers rejection (107 ok, 108 rejected -> rollback 107, keep 105 & 106)
        kept = await trading.replace_triggers(old_cl_ord_ids=[105, 106], new_tickets=new_pair)
        assert kept.old_kept is True
        assert kept.cancelled_old == ()
        assert kept.placed_new == ()
        assert kept.rejected_reason == "invalid"

        # 6. place_triggers_again (109 lone, 110+111 pair, invalid empty, 112+113 fail+rollback)
        lone = build_tp_sl_tickets(TpSlRequest(instrument=1, position_lots=5, tp_level=11_000))
        again = await trading.place_triggers_again([lone, new_pair, (), new_pair])
        assert again[0].placed_cl_ord_ids == (109,)
        assert again[1].placed_cl_ord_ids == (110, 111)
        assert again[1].oco_group == 110
        assert again[2].reason == "not a single trigger or a pair"
        assert again[3].placed_cl_ord_ids == ()
        assert again[3].rolled_back == (112,)
        assert again[3].reason == "invalid"

    await _run_ws_test(server_handler, client_fn, start_cl_ord_id=100)

    # Verify old 105, 106 were NEVER sent in cancelTrigger when replace_triggers failed
    cancelled_cids = [f["clOrdId"] for f in received if f["type"] == "cancelTrigger"]
    assert cancelled_cids == ["103", "101", "102", "107", "112"]


async def test_ws_reply_timeout_raises_protocol_error() -> None:
    async def silent_server(websocket: websockets.ServerConnection) -> None:
        await websocket.recv()
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for _ in websocket:
            pass

    async def client_fn(trading: WsTrading) -> None:
        perp = InstrumentMeta(instrument=1, symbol="XYZ-PERP", kind="Perpetual")
        with pytest.raises(ProtocolError, match="timed out"):
            await trading.close_position(PositionInfo(instrument=1, lots=5), perp)

    await _run_ws_test(silent_server, client_fn, reply_timeout=0.1)


async def test_ws_cancel_all_orders_other_session_order_done_without_req_ref() -> None:
    received: list[dict[str, Any]] = []

    async def server_handler(websocket: websockets.ServerConnection) -> None:
        await websocket.recv()
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for raw in websocket:
            frame: dict[str, Any] = json.loads(raw)
            received.append(frame)
            if frame["type"] == "cancelOrder":
                if frame["orderId"] == "201":
                    # Emit an unrelated orderDone first to verify orderId matching.
                    await websocket.send(
                        json.dumps({"type": "orderDone", "orderId": "999", "status": "cancelled"})
                    )
                # Orders belonging to another session produce orderDone without reqRef.
                await websocket.send(
                    json.dumps(
                        {
                            "type": "orderDone",
                            "orderId": frame["orderId"],
                            "status": "cancelled",
                        }
                    )
                )

    async def client_fn(trading: WsTrading) -> None:
        orders = [
            OpenOrderInfo(order_id=201, session=9, instrument=1),
            OpenOrderInfo(order_id=202, session=9, instrument=1),
        ]
        res = await trading.cancel_all_orders(orders, own_session_id=7)
        assert res.mass_cancelled_count == 0
        assert res.own_session_orders == ()
        assert res.individual_cancelled == (201, 202)
        assert res.failures == ()
        unmatched = trading.drain_unmatched_frames()
        assert len(unmatched) == 1
        assert unmatched[0]["orderId"] == "999"

    await _run_ws_test(server_handler, client_fn, reply_timeout=1.0)
    assert [f["orderId"] for f in received] == ["201", "202"]


async def test_ws_cancel_all_orders_timeout_records_failure_and_continues() -> None:
    received: list[dict[str, Any]] = []

    async def server_handler(websocket: websockets.ServerConnection) -> None:
        await websocket.recv()
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        async for raw in websocket:
            frame: dict[str, Any] = json.loads(raw)
            received.append(frame)
            if frame["type"] == "cancelOrder" and frame["orderId"] == "202":
                await websocket.send(
                    json.dumps(
                        {
                            "type": "orderDone",
                            "orderId": "202",
                            "status": "cancelled",
                        }
                    )
                )

    async def client_fn(trading: WsTrading) -> None:
        orders = [
            OpenOrderInfo(order_id=201, session=9, instrument=1),
            OpenOrderInfo(order_id=202, session=9, instrument=1),
        ]
        res = await trading.cancel_all_orders(orders, own_session_id=7)
        assert res.individual_cancelled == (202,)
        assert len(res.failures) == 1
        assert res.failures[0].order_id == 201
        assert "timed out" in res.failures[0].reason

    await _run_ws_test(server_handler, client_fn, reply_timeout=0.1)
    assert [f["orderId"] for f in received] == ["201", "202"]


def test_hedge_mode_plan_close_both_legs_and_tp_sl_propagation() -> None:
    from xynthex.types import PositionSide

    perp = InstrumentMeta(instrument=1, symbol="XYZ-PERP", kind="Perpetual", max_qty=100)
    long_leg = PositionInfo(
        instrument=1, lots=5, position_side=PositionSide.LONG, position_id="1:long"
    )
    short_leg = PositionInfo(
        instrument=1, lots=-3, position_side=PositionSide.SHORT, position_id="1:short"
    )
    assert long_leg.key == (1, PositionSide.LONG)
    assert short_leg.key == (1, PositionSide.SHORT)
    assert long_leg.key != short_leg.key

    plan = plan_close_all([long_leg, short_leg], [perp])
    assert len(plan.tickets) == 2
    assert plan.skipped == ()
    assert plan.tickets[0].side == "sell"
    assert plan.tickets[0].qty == 5
    assert plan.tickets[0].position_side is PositionSide.LONG
    assert plan.tickets[1].side == "buy"
    assert plan.tickets[1].qty == 3
    assert plan.tickets[1].position_side is PositionSide.SHORT

    # Filter to short leg only.
    short_only = plan_close_all([long_leg, short_leg], [perp], position_side_filter="short")
    assert len(short_only.tickets) == 1
    assert short_only.tickets[0].position_side is PositionSide.SHORT

    # TP/SL tickets propagate position_side on both legs.
    long_tpsl = build_tp_sl_tickets(
        TpSlRequest(
            instrument=1,
            position_lots=5,
            tp_level=11_000,
            sl_level=9_000,
            position_side=PositionSide.LONG,
        )
    )
    assert all(t.position_side is PositionSide.LONG for t in long_tpsl)
    short_tpsl = build_tp_sl_tickets(
        TpSlRequest(
            instrument=1,
            position_lots=-3,
            tp_level=9_000,
            sl_level=11_000,
            position_side=PositionSide.SHORT,
        )
    )
    assert all(t.position_side is PositionSide.SHORT for t in short_tpsl)


async def test_rest_trading_hedge_mode_close_specific_leg_and_tp_sl() -> None:
    from xynthex.types import PositionSide

    posted_orders: list[dict[str, Any]] = []
    posted_triggers: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/positions":
            return httpx.Response(
                200,
                json={
                    "positions": [
                        {
                            "positionId": "1:long",
                            "instrument": 1,
                            "positionSide": "long",
                            "lots": "5",
                        },
                        {
                            "positionId": "1:short",
                            "instrument": 1,
                            "positionSide": "short",
                            "lots": "-3",
                        },
                    ],
                    "next": None,
                },
            )
        if request.url.path == "/api/v1/instruments/1":
            return httpx.Response(
                200,
                json={
                    "instrument": {
                        "instrument": 1,
                        "symbol": "XYZ-PERP",
                        "kind": "Perpetual",
                        "minQty": "1",
                        "maxQty": "100",
                    }
                },
            )
        if request.url.path == "/api/v1/orders" and request.method == "POST":
            posted_orders.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        if request.url.path == "/api/v1/triggers" and request.method == "POST":
            posted_triggers.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"outcome": "accepted", "reports": []})
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as rest:
        trading = RestTrading(rest, start_cl_ord_id=10)
        # Ambiguous close without position_side raises CodecError when both legs are open.
        with pytest.raises(CodecError, match="multiple hedge legs"):
            await trading.close_position(1)

        # Closing specifically the short leg sends buy + positionSide="short".
        res = await trading.close_position(1, position_side=PositionSide.SHORT)
        assert len(res.sent) == 1
        assert posted_orders[0]["side"] == "buy"
        assert posted_orders[0]["qty"] == "3"
        assert posted_orders[0]["positionSide"] == "short"

        # TP/SL propagates positionSide="long".
        tpsl = await trading.place_tp_sl(
            TpSlRequest(
                instrument=1,
                position_lots=5,
                tp_level=12_000,
                sl_level=8_000,
                position_side=PositionSide.LONG,
            )
        )
        assert len(tpsl.placed) == 2
        assert all(t["positionSide"] == "long" for t in posted_triggers)
