# SPDX-License-Identifier: MIT
"""Tests for WebSocket wire frame builders and decoder."""

from __future__ import annotations

import asyncio
import json

import pytest
import websockets
from websockets.exceptions import ConnectionClosed

from xynthex.errors import CodecError, SessionError, XynthexError
from xynthex.ws import (
    WS_MAX_CLIENT_FRAME_BYTES,
    WsClient,
    build_cancel_order,
    build_cancel_trigger,
    build_close_session,
    build_hello,
    build_mass_cancel,
    build_new_order,
    build_open_session,
    build_place_trigger,
    build_replace_order,
    build_report_replay_request,
    build_subscribe,
    build_unsubscribe,
    decode_ws_frame,
    encode_ws_frame,
)


def test_ws_client_frame_schemas_and_string_encoded_ints() -> None:
    assert build_hello(token="abc.sig") == {"type": "hello", "protocol": 1, "token": "abc.sig"}

    assert build_subscribe(req_id=1, scope="instruments", instruments=[1, 2]) == {
        "type": "subscribe",
        "id": 1,
        "scope": "instruments",
        "instruments": [1, 2],
    }
    # Non-instrument scopes must omit 'instruments' (deny_unknown_fields on server).
    assert build_subscribe(req_id=2, scope="account") == {
        "type": "subscribe",
        "id": 2,
        "scope": "account",
    }
    assert build_unsubscribe(req_id=3, scope="reference") == {
        "type": "unsubscribe",
        "id": 3,
        "scope": "reference",
    }

    assert build_open_session(req_id=4, cod="on") == {
        "type": "openSession",
        "id": 4,
        "cod": "on",
    }
    assert build_close_session() == {"type": "closeSession"}

    new_ord = build_new_order(
        req_id=10,
        cl_ord_id=1001,
        instrument=1,
        side="buy",
        qty=25,
        ord_type="limit",
        price=10_000,
        tif="gtc",
    )
    assert new_ord == {
        "type": "newOrder",
        "reqId": "10",
        "clOrdId": "1001",
        "instrument": 1,
        "side": "buy",
        "qty": "25",
        "ordType": "limit",
        "price": "10000",
        "tif": "gtc",
    }

    assert build_cancel_order(req_id=11, by="clOrdId", cl_ord_id=1001) == {
        "type": "cancelOrder",
        "reqId": "11",
        "by": "clOrdId",
        "orderId": "0",
        "clOrdId": "1001",
    }

    assert build_replace_order(req_id=12, by="orderId", order_id=55, price=10_050, qty=30) == {
        "type": "replaceOrder",
        "reqId": "12",
        "by": "orderId",
        "orderId": "55",
        "clOrdId": "0",
        "price": "10050",
        "qty": "30",
    }

    assert build_report_replay_request(req_id=13, from_seq=42) == {
        "type": "reportReplayRequest",
        "reqId": "13",
        "from": "42",
    }

    trig = build_place_trigger(
        req_id=14,
        cl_ord_id=2001,
        instrument=2,
        side="sell",
        qty=10,
        source="mark",
        op="atOrBelow",
        level=9_500,
        ord_type="market",
        price=0,
        tif="",
        reduce_only=True,
        oco=2002,
    )
    assert trig == {
        "type": "placeTrigger",
        "reqId": "14",
        "clOrdId": "2001",
        "instrument": 2,
        "side": "sell",
        "qty": "10",
        "source": "mark",
        "op": "atOrBelow",
        "level": "9500",
        "ordType": "market",
        "price": "0",
        "tif": "",
        "reduceOnly": True,
        "oco": "2002",
    }

    assert build_cancel_trigger(req_id=15, cl_ord_id=2001) == {
        "type": "cancelTrigger",
        "reqId": "15",
        "clOrdId": "2001",
    }


def test_ws_frame_encode_decode_and_validation() -> None:
    encoded = encode_ws_frame(build_close_session())
    assert encoded == '{"type":"closeSession"}'

    decoded = decode_ws_frame(json.dumps({"type": "welcome", "protocol": 1}))
    assert decoded["type"] == "welcome"

    with pytest.raises(CodecError):
        build_subscribe(req_id=1, scope="instruments")

    with pytest.raises(CodecError):
        encode_ws_frame({"type": "hello", "token": "x" * WS_MAX_CLIENT_FRAME_BYTES})

    with pytest.raises(CodecError):
        decode_ws_frame('{"missingType": 1}')


def test_ws_v114_post_only_reduce_only_and_mass_cancel() -> None:
    # Default False omits postOnly and reduceOnly.
    plain = build_new_order(
        req_id=20,
        cl_ord_id=1002,
        instrument=1,
        side="buy",
        qty=5,
        ord_type="limit",
        price=10_000,
        tif="gtc",
    )
    assert "postOnly" not in plain
    assert "reduceOnly" not in plain

    flagged = build_new_order(
        req_id=21,
        cl_ord_id=1003,
        instrument=1,
        side="sell",
        qty=5,
        ord_type="limit",
        price=10_100,
        tif="gtc",
        post_only=True,
        reduce_only=True,
    )
    assert flagged["postOnly"] is True
    assert flagged["reduceOnly"] is True

    assert build_mass_cancel(req_id=22) == {"type": "massCancel", "reqId": "22"}
    assert build_mass_cancel(req_id=23, instrument=1, side="buy", triggers=True) == {
        "type": "massCancel",
        "reqId": "23",
        "instrument": 1,
        "side": "buy",
        "triggers": True,
    }

    report = decode_ws_frame(
        json.dumps(
            {
                "type": "massCancelReport",
                "acctSeq": "10",
                "seq": "20",
                "index": 0,
                "t": "123456",
                "session": 5,
                "replayed": False,
                "reqRef": "23",
                "reqSession": 5,
                "instrument": 1,
                "side": "buy",
                "triggers": True,
                "orders": 3,
                "triggersCancelled": 1,
            }
        )
    )
    assert report["type"] == "massCancelReport"
    assert report["orders"] == 3
    assert report["triggersCancelled"] == 1

    rejected = decode_ws_frame(
        json.dumps(
            {
                "type": "massCancelRejected",
                "acctSeq": "11",
                "seq": "21",
                "index": 0,
                "t": "123457",
                "session": 5,
                "replayed": False,
                "reqRef": "24",
                "reqSession": 5,
                "instrument": 999,
                "side": None,
                "triggers": False,
                "reason": "UnknownInstrument",
            }
        )
    )
    assert rejected["type"] == "massCancelRejected"
    assert rejected["reason"] == "UnknownInstrument"


def test_ws_v1220_session_takeover() -> None:
    plain = build_open_session(req_id=30, cod="accountDefault", takeover=False)
    assert plain == {"type": "openSession", "id": 30, "cod": "accountDefault"}
    assert "takeover" not in plain

    taken = build_open_session(req_id=31, cod="on", takeover=True)
    assert taken == {"type": "openSession", "id": 31, "cod": "on", "takeover": True}

    closed = decode_ws_frame(
        json.dumps(
            {
                "type": "sessionClosed",
                "session": 7,
                "closeReason": "takenOver",
            }
        )
    )
    assert closed["type"] == "sessionClosed"
    assert closed["session"] == 7
    assert closed["closeReason"] == "takenOver"


def test_ws_v1237_collateral_and_account_snapshot_closed() -> None:
    collateral = decode_ws_frame(
        json.dumps(
            {
                "type": "collateral",
                "seq": "42",
                "t": "1700000000",
                "cash": "1000000",
                "xyz": "0",
                "equity": "1005000",
                "collateral": "1005000",
                "im": "0",
                "mm": "0",
                "closed": {
                    "realised": "12500",
                    "fees": "-150",
                    "funding": "75",
                },
            }
        )
    )
    assert collateral["type"] == "collateral"
    assert collateral["closed"] == {
        "realised": "12500",
        "fees": "-150",
        "funding": "75",
    }

    snapshot = decode_ws_frame(
        json.dumps(
            {
                "type": "accountSnapshot",
                "seq": "42",
                "t": "1700000000",
                "collateral": {
                    "seq": "42",
                    "t": "1700000000",
                    "cash": "1000000",
                    "xyz": "0",
                    "equity": "1005000",
                    "collateral": "1005000",
                    "im": "0",
                    "mm": "0",
                    "closed": {
                        "realised": "12500",
                        "fees": "-150",
                        "funding": "75",
                    },
                },
            }
        )
    )
    assert snapshot["type"] == "accountSnapshot"
    assert snapshot["collateral"]["closed"] == {
        "realised": "12500",
        "fees": "-150",
        "funding": "75",
    }


async def test_ws_send_on_server_closed_connection_raises_session_error() -> None:
    server_closed = asyncio.Event()

    async def handle_client(websocket: websockets.ServerConnection) -> None:
        raw = await websocket.recv()
        hello = json.loads(raw)
        assert hello["type"] == "hello"
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        await websocket.close()
        server_closed.set()

    async with websockets.serve(handle_client, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(token="ws-tok", url=f"ws://127.0.0.1:{port}") as ws:
            welcome = await ws.connect()
            assert welcome["type"] == "welcome"
            await server_closed.wait()
            # Yield briefly so the client's reader processes the server Close frame.
            await asyncio.sleep(0.05)
            with pytest.raises(SessionError) as exc_info:
                await ws.subscribe(req_id=1, scope="account")
    assert isinstance(exc_info.value, XynthexError)
    assert isinstance(exc_info.value.__cause__, ConnectionClosed)


def test_ws_hedge_mode_builders_and_decoders() -> None:
    from xynthex.types import PositionMode, PositionSide
    from xynthex.ws import build_set_position_mode

    mode_frame = build_set_position_mode(req_id=77, mode=PositionMode.HEDGE)
    assert mode_frame == {"type": "setPositionMode", "reqId": "77", "mode": "hedge"}

    order_long = build_new_order(
        req_id=78,
        cl_ord_id=1001,
        instrument=1,
        side="buy",
        qty=3,
        ord_type="limit",
        price=10_000,
        tif="gtc",
        position_side=PositionSide.LONG,
    )
    assert order_long["positionSide"] == "long"

    order_one_way = build_new_order(
        req_id=79,
        cl_ord_id=1002,
        instrument=1,
        side="buy",
        qty=3,
        ord_type="limit",
        price=10_000,
        tif="gtc",
    )
    assert "positionSide" not in order_one_way

    trig_short = build_place_trigger(
        req_id=80,
        cl_ord_id=1003,
        instrument=1,
        side="buy",
        qty=3,
        source="mark",
        op="atOrAbove",
        level=10_500,
        ord_type="market",
        price=0,
        tif="",
        reduce_only=True,
        oco=0,
        position_side=PositionSide.SHORT,
    )
    assert trig_short["positionSide"] == "short"

    changed = decode_ws_frame(
        json.dumps(
            {
                "type": "positionModeChanged",
                "reqRef": "77",
                "reqSession": 5,
                "mode": "hedge",
                "session": 0,
            }
        )
    )
    assert changed["type"] == "positionModeChanged"
    assert changed["mode"] == "hedge"

    rejected = decode_ws_frame(
        json.dumps(
            {
                "type": "positionModeRejected",
                "reqRef": "77",
                "reqSession": 5,
                "reason": "OpenPosition",
            }
        )
    )
    assert rejected["type"] == "positionModeRejected"
    assert rejected["reason"] == "OpenPosition"

    snapshot = decode_ws_frame(
        json.dumps(
            {
                "type": "accountSnapshot",
                "seq": "50",
                "t": "1700000000",
                "positionMode": "hedge",
                "positions": [
                    {"positionId": "1:long", "instrument": 1, "positionSide": "long", "lots": "5"},
                    {
                        "positionId": "1:short",
                        "instrument": 1,
                        "positionSide": "short",
                        "lots": "-3",
                    },
                ],
            }
        )
    )
    assert snapshot["positionMode"] == "hedge"
    assert snapshot["positions"][0]["positionSide"] == "long"
    assert snapshot["positions"][1]["positionSide"] == "short"


def test_ws_v1280_subscribe_greeks_and_golden_frames() -> None:
    from decimal import Decimal

    from xynthex.types import (
        Greeks,
        MarkGreeks,
        PositionGreeks,
        UnderlyingGreeks,
        parse_mark_greeks,
        parse_position_greeks,
        parse_underlying_greeks,
    )

    # Default greeks=False omits "greeks" key for pre-1.2.80 server compatibility.
    acct_default = build_subscribe(req_id=2, scope="account")
    assert acct_default == {"type": "subscribe", "id": 2, "scope": "account"}
    assert "greeks" not in acct_default

    acct_false = build_subscribe(req_id=2, scope="account", greeks=False)
    assert acct_false == {"type": "subscribe", "id": 2, "scope": "account"}
    assert "greeks" not in acct_false

    # Golden request vector: subscribe_account_greeks.
    acct_greeks = build_subscribe(req_id=2, scope="account", greeks=True)
    assert acct_greeks == {"type": "subscribe", "id": 2, "scope": "account", "greeks": True}

    inst_greeks = build_subscribe(req_id=3, scope="instruments", instruments=[42], greeks=True)
    assert inst_greeks == {
        "type": "subscribe",
        "id": 3,
        "scope": "instruments",
        "instruments": [42],
        "greeks": True,
    }

    all_greeks = build_subscribe(req_id=4, scope="all", greeks=True)
    assert all_greeks == {"type": "subscribe", "id": 4, "scope": "all", "greeks": True}

    # Golden vector: mark without greeks.
    mark_plain = decode_ws_frame(
        json.dumps(
            {
                "feedSeq": "10",
                "releaseT": "10000",
                "type": "mark",
                "instrument": 42,
                "instSeq": "10",
                "eventT": "8",
                "value": "1500.123400",
            }
        )
    )
    assert parse_mark_greeks(mark_plain) is None

    # Golden vector: mark_with_greeks.
    mark_with_greeks = decode_ws_frame(
        json.dumps(
            {
                "feedSeq": "10",
                "releaseT": "10000",
                "type": "mark",
                "instrument": 42,
                "instSeq": "10",
                "eventT": "8",
                "value": "15.96",
                "openInterest": "7",
                "greeks": {
                    "forward": "100",
                    "iv": "0.80000000001",
                    "delta": "0.579259709439",
                    "gamma": "0.009776067349",
                    "vega": "0.195521346988",
                    "theta": "-0.085707987721",
                },
            }
        )
    )
    assert parse_mark_greeks(mark_with_greeks) == MarkGreeks(
        forward=Decimal("100"),
        iv=Decimal("0.80000000001"),
        delta=Decimal("0.579259709439"),
        gamma=Decimal("0.009776067349"),
        vega=Decimal("0.195521346988"),
        theta=Decimal("-0.085707987721"),
    )

    # Golden vector: mark_with_intrinsic_greeks (iv absent).
    mark_intrinsic = decode_ws_frame(
        json.dumps(
            {
                "feedSeq": "10",
                "releaseT": "10000",
                "type": "mark",
                "instrument": 42,
                "instSeq": "10",
                "eventT": "8",
                "value": "0",
                "openInterest": "7",
                "greeks": {
                    "forward": "100",
                    "delta": "0",
                    "gamma": "0",
                    "vega": "0",
                    "theta": "0",
                },
            }
        )
    )
    assert parse_mark_greeks(mark_intrinsic) == MarkGreeks(
        forward=Decimal("100"),
        iv=None,
        delta=Decimal("0"),
        gamma=Decimal("0"),
        vega=Decimal("0"),
        theta=Decimal("0"),
    )

    # Golden vector: collateral_with_greeks.
    collateral_payload = {
        "type": "collateral",
        "seq": "130",
        "t": "1806048000000000000",
        "cash": "1000000",
        "xyz": "0",
        "equity": "1000500",
        "collateral": "1000500",
        "im": "0",
        "mm": "0",
        "positions": [
            {
                "positionId": "9",
                "instrument": 9,
                "lots": "30",
                "basis": "45000000",
                "entryPrice": "15",
                "mark": "15.96",
                "upnl": "2880000",
                "realised": "0",
                "fees": "3000",
                "funding": "0",
                "greeks": {
                    "forward": "100",
                    "iv": "0.8",
                    "unit": {
                        "delta": "0.579259709439",
                        "gamma": "0.009776067349",
                        "vega": "0.195521346988",
                        "theta": "-0.085707987721",
                    },
                    "position": {
                        "delta": "1.737779128317",
                        "gamma": "0.029328202047",
                        "vega": "0.586564040964",
                        "theta": "-0.257123963163",
                    },
                },
            }
        ],
        "closed": {
            "realised": "0",
            "fees": "0",
            "funding": "0",
        },
        "greeks": [
            {
                "underlying": "XYZ",
                "delta": "1.737779128317",
                "gamma": "0.029328202047",
                "vega": "0.586564040964",
                "theta": "-0.257123963163",
            }
        ],
    }
    collateral = decode_ws_frame(json.dumps(collateral_payload))
    expected_pos_greeks = PositionGreeks(
        forward=Decimal("100"),
        iv=Decimal("0.8"),
        unit=Greeks(
            delta=Decimal("0.579259709439"),
            gamma=Decimal("0.009776067349"),
            vega=Decimal("0.195521346988"),
            theta=Decimal("-0.085707987721"),
        ),
        position=Greeks(
            delta=Decimal("1.737779128317"),
            gamma=Decimal("0.029328202047"),
            vega=Decimal("0.586564040964"),
            theta=Decimal("-0.257123963163"),
        ),
    )
    expected_underlying_greeks = (
        UnderlyingGreeks(
            underlying="XYZ",
            delta=Decimal("1.737779128317"),
            gamma=Decimal("0.029328202047"),
            vega=Decimal("0.586564040964"),
            theta=Decimal("-0.257123963163"),
        ),
    )
    assert parse_position_greeks(collateral["positions"][0]) == expected_pos_greeks
    assert parse_underlying_greeks(collateral) == expected_underlying_greeks

    # Also verify nested inside accountSnapshot.collateral.
    snap = decode_ws_frame(
        json.dumps(
            {
                "type": "accountSnapshot",
                "seq": "130",
                "t": "1806048000000000000",
                "collateral": collateral_payload,
            }
        )
    )
    assert parse_position_greeks(snap["collateral"]["positions"][0]) == expected_pos_greeks
    assert parse_underlying_greeks(snap["collateral"]) == expected_underlying_greeks


async def test_ws_client_subscribe_sends_greeks_only_when_true() -> None:
    received: list[dict[str, object]] = []

    async def handle_client(websocket: websockets.ServerConnection) -> None:
        hello = json.loads(await websocket.recv())
        assert hello["type"] == "hello"
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        for _ in range(2):
            received.append(json.loads(await websocket.recv()))

    async with websockets.serve(handle_client, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(token="ws-tok", url=f"ws://127.0.0.1:{port}") as ws:
            await ws.connect()
            await ws.subscribe(req_id=1, scope="account")
            await ws.subscribe(req_id=2, scope="account", greeks=True)
            await asyncio.sleep(0.05)

    assert received == [
        {"type": "subscribe", "id": 1, "scope": "account"},
        {"type": "subscribe", "id": 2, "scope": "account", "greeks": True},
    ]


def test_ws_v1283_iceberg_golden_vectors_and_subscribe_orders() -> None:
    # Golden vector: new_order_iceberg from xynthex/frontend/test/vectors/ws-orders.json
    iceberg_req = build_new_order(
        req_id=13,
        cl_ord_id=13,
        instrument=42,
        side="buy",
        qty=10,
        ord_type="limit",
        price=3001,
        tif="gtc",
        display_qty=2,
    )
    assert iceberg_req == {
        "type": "newOrder",
        "reqId": "13",
        "clOrdId": "13",
        "instrument": 42,
        "side": "buy",
        "qty": "10",
        "ordType": "limit",
        "price": "3001",
        "tif": "gtc",
        "displayQty": "2",
    }

    # Accepts decimal digit string as well and omits displayQty when None.
    iceberg_str = build_new_order(
        req_id=14,
        cl_ord_id=14,
        instrument=42,
        side="buy",
        qty=10,
        ord_type="limit",
        price=3001,
        tif="gtc",
        display_qty="2",
    )
    assert iceberg_str["displayQty"] == "2"

    plain = build_new_order(
        req_id=15,
        cl_ord_id=15,
        instrument=42,
        side="buy",
        qty=10,
        ord_type="limit",
        price=3001,
        tif="gtc",
    )
    assert "displayQty" not in plain

    with pytest.raises(CodecError):
        build_new_order(
            req_id=16,
            cl_ord_id=16,
            instrument=42,
            side="buy",
            qty=10,
            ord_type="limit",
            price=3001,
            tif="gtc",
            display_qty=-1,
        )
    with pytest.raises(CodecError):
        build_new_order(
            req_id=17,
            cl_ord_id=17,
            instrument=42,
            side="buy",
            qty=10,
            ord_type="limit",
            price=3001,
            tif="gtc",
            display_qty="bad",
        )

    # Golden vector: open_order_iceberg from xynthex/frontend/test/vectors/ws-orders.json
    open_order_raw = {
        "type": "openOrder",
        "seq": "121",
        "t": "1806048000000000000",
        "orderId": "5001",
        "clOrdId": "12",
        "session": 2,
        "instrument": 42,
        "side": "buy",
        "displayQty": "2",
        "price": "3001",
        "leaves": "6",
        "cumQty": "4",
        "status": "partiallyFilled",
    }
    decoded_open = decode_ws_frame(json.dumps(open_order_raw))
    assert decoded_open == open_order_raw

    # Subscribe orders flag omitted unless True.
    sub_plain = build_subscribe(req_id=1, scope="instruments", instruments=[42])
    assert "orders" not in sub_plain
    sub_false = build_subscribe(req_id=2, scope="instruments", instruments=[42], orders=False)
    assert "orders" not in sub_false
    sub_true = build_subscribe(req_id=3, scope="instruments", instruments=[42], orders=True)
    assert sub_true == {
        "type": "subscribe",
        "id": 3,
        "scope": "instruments",
        "instruments": [42],
        "orders": True,
    }


async def test_ws_client_subscribe_orders_and_new_order_iceberg() -> None:
    received: list[dict[str, object]] = []

    async def handle_client(websocket: websockets.ServerConnection) -> None:
        hello = json.loads(await websocket.recv())
        assert hello["type"] == "hello"
        await websocket.send(json.dumps({"type": "welcome", "protocol": 1}))
        for _ in range(3):
            received.append(json.loads(await websocket.recv()))

    async with websockets.serve(handle_client, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(token="ws-tok", url=f"ws://127.0.0.1:{port}") as ws:
            await ws.connect()
            await ws.subscribe(req_id=1, scope="all")
            await ws.subscribe(req_id=2, scope="all", orders=True)
            await ws.new_order(
                req_id=13,
                cl_ord_id=13,
                instrument=42,
                side="buy",
                qty=10,
                ord_type="limit",
                price=3001,
                tif="gtc",
                display_qty=2,
            )
            await asyncio.sleep(0.05)

    assert received[0] == {"type": "subscribe", "id": 1, "scope": "all"}
    assert received[1] == {"type": "subscribe", "id": 2, "scope": "all", "orders": True}
    assert received[2]["displayQty"] == "2"
