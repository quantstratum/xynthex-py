# SPDX-License-Identifier: MIT
"""Tests for async RestClient using httpx.MockTransport."""

from __future__ import annotations

import json

import httpx
import pytest

from xynthex.errors import ApiError, CodecError, XynthexError
from xynthex.rest import RestClient


async def test_rest_client_all_endpoints_and_auth_headers() -> None:
    seen: list[tuple[str, str, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(
            (
                request.url.path,
                request.url.query.decode("ascii"),
                request.headers.get("authorization"),
            )
        )
        if request.url.path == "/auth/config":
            return httpx.Response(
                200,
                json={
                    "apiOrigin": "",
                    "fixEndpoint": "xynthex.quantstratum.com:9878",
                    "googleEnabled": True,
                    "guestEnabled": True,
                    "sbeMdEndpoint": "xynthex.quantstratum.com:9880",
                    "sbeOeEndpoint": "xynthex.quantstratum.com:9879",
                },
            )
        return httpx.Response(200, content=json.dumps({"ok": True, "path": request.url.path}))

    transport = httpx.MockTransport(handler)
    async with RestClient(token="secret-token", transport=transport) as client:
        cfg = await client.auth_config()
        assert cfg.fix_endpoint == "xynthex.quantstratum.com:9878"
        assert cfg.sbe_oe_endpoint == "xynthex.quantstratum.com:9879"
        assert cfg.sbe_md_endpoint == "xynthex.quantstratum.com:9880"

        await client.status()
        await client.openapi()
        await client.run()
        await client.instruments(status="active")
        await client.instrument(7)
        await client.reference()
        await client.marks()
        await client.funding(3)
        await client.book(1)
        await client.trades(1, limit=50)
        await client.candles("XYZ-USDC", tf="1m", from_t=100, to_t=200, limit=10, segment="cur")
        await client.index(tf="5m", limit=20)
        await client.triggers()
        await client.equity()

    # Public endpoints must not send Authorization header.
    assert seen[0] == ("/auth/config", "", None)
    assert seen[1] == ("/api/v1/status", "", None)
    assert seen[2] == ("/api/v1/openapi.json", "", None)

    # Authenticated endpoints send Bearer token.
    assert seen[3] == ("/api/v1/run", "", "Bearer secret-token")
    assert seen[4] == ("/api/v1/instruments", "status=active", "Bearer secret-token")
    assert seen[5] == ("/api/v1/instruments/7", "", "Bearer secret-token")
    assert seen[6] == ("/api/v1/reference", "", "Bearer secret-token")
    assert seen[7] == ("/api/v1/marks", "", "Bearer secret-token")
    assert seen[8] == ("/api/v1/funding/3", "", "Bearer secret-token")
    assert seen[9] == ("/api/v1/book/1", "", "Bearer secret-token")
    assert seen[10] == ("/api/v1/trades/1", "limit=50", "Bearer secret-token")
    assert seen[11][0] == "/api/v1/candles/XYZ-USDC"
    assert "tf=1m" in seen[11][1]
    assert "from=100" in seen[11][1]
    assert "to=200" in seen[11][1]
    assert seen[12] == ("/api/v1/index", "tf=5m&limit=20", "Bearer secret-token")
    assert seen[13] == ("/api/v1/triggers", "", "Bearer secret-token")
    assert seen[14] == ("/api/v1/equity", "", "Bearer secret-token")


async def test_rest_client_raises_api_error_with_reason() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"reason": "UnknownInstrument:999"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.instrument(999)
    assert exc_info.value.status_code == 404
    assert exc_info.value.reason == "UnknownInstrument:999"
    assert exc_info.value.path == "/api/v1/instruments/999"


async def test_rest_client_v114_order_entry_triggers_fills_and_session() -> None:
    seen: list[tuple[str, str, str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append(
            (
                request.method,
                request.url.path,
                request.url.query.decode("ascii"),
                body,
            )
        )
        assert request.headers.get("authorization") == "Bearer trade-token"
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            return httpx.Response(
                202, json={"outcome": "pending", "clOrdId": "1001", "reports": []}
            )
        return httpx.Response(200, json={"outcome": "accepted", "reports": []})

    async with RestClient(token="trade-token", transport=httpx.MockTransport(handler)) as client:
        await client.orders()
        placed = await client.place_order(
            cl_ord_id=1001,
            instrument=1,
            side="buy",
            qty=25,
            ord_type="limit",
            price=10_000,
            tif="gtc",
            post_only=True,
            reduce_only=True,
        )
        assert placed["outcome"] == "pending"
        await client.mass_cancel_orders(instrument=1, side="buy", triggers=True)
        await client.order_by_id(9001)
        await client.replace_order_by_id(9001, price=10_050, qty=30)
        await client.cancel_order_by_id(9001)
        await client.order_by_client_id(1001)
        await client.replace_order_by_client_id(1001, price=10_060, qty=20)
        await client.cancel_order_by_client_id(1001)
        await client.place_trigger(
            cl_ord_id=2001,
            instrument=2,
            side="sell",
            qty=10,
            source="mark",
            op="atOrBelow",
            level=9_500,
            ord_type="limit",
            price=9_450,
            tif="gtc",
            reduce_only=True,
            oco=2002,
        )
        await client.cancel_trigger(2001)
        await client.fills(from_seq=10, limit=50)
        await client.session()
        await client.close_session()

    assert seen[0] == ("GET", "/api/v1/orders", "", None)
    assert seen[1] == (
        "POST",
        "/api/v1/orders",
        "",
        {
            "clOrdId": "1001",
            "instrument": 1,
            "side": "buy",
            "qty": "25",
            "ordType": "limit",
            "price": "10000",
            "tif": "gtc",
            "postOnly": True,
            "reduceOnly": True,
        },
    )
    assert seen[2] == ("DELETE", "/api/v1/orders", "instrument=1&side=buy&triggers=true", None)
    assert seen[3] == ("GET", "/api/v1/orders/9001", "", None)
    assert seen[4] == ("PUT", "/api/v1/orders/9001", "", {"price": "10050", "qty": "30"})
    assert seen[5] == ("DELETE", "/api/v1/orders/9001", "", None)
    assert seen[6] == ("GET", "/api/v1/client-orders/1001", "", None)
    assert seen[7] == ("PUT", "/api/v1/client-orders/1001", "", {"price": "10060", "qty": "20"})
    assert seen[8] == ("DELETE", "/api/v1/client-orders/1001", "", None)
    assert seen[9] == (
        "POST",
        "/api/v1/triggers",
        "",
        {
            "clOrdId": "2001",
            "instrument": 2,
            "side": "sell",
            "qty": "10",
            "source": "mark",
            "op": "atOrBelow",
            "level": "9500",
            "ordType": "limit",
            "price": "9450",
            "tif": "gtc",
            "reduceOnly": True,
            "oco": "2002",
        },
    )
    assert seen[10] == ("DELETE", "/api/v1/triggers/2001", "", None)
    assert seen[11] == ("GET", "/api/v1/fills", "from=10&limit=50", None)
    assert seen[12] == ("GET", "/api/v1/session", "", None)
    assert seen[13] == ("DELETE", "/api/v1/session", "", None)


async def test_rest_client_order_reject_and_negative_id_validation() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            422,
            json={"outcome": "rejected", "reason": "PostOnlyWouldCross", "reports": []},
        )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.place_order(
                cl_ord_id=1,
                instrument=1,
                side="buy",
                qty=1,
                ord_type="limit",
                price=100,
                tif="gtc",
                post_only=True,
            )
        assert exc_info.value.status_code == 422
        assert exc_info.value.reason == "PostOnlyWouldCross"

        with pytest.raises(CodecError):
            await client.order_by_id(-1)


async def test_rest_client_api_error_param_and_detail() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/positions/missing":
            return httpx.Response(
                404,
                json={
                    "reason": "UnknownPosition",
                    "param": "positionId",
                    "detail": "position missing not found",
                },
            )
        return httpx.Response(400, json={"reason": "InvalidQuantity"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.position("missing")
        assert exc_info.value.status_code == 404
        assert exc_info.value.reason == "UnknownPosition"
        assert exc_info.value.param == "positionId"
        assert exc_info.value.detail == "position missing not found"
        assert exc_info.value.path == "/api/v1/positions/missing"
        assert "positionId" in str(exc_info.value)
        assert "position missing not found" in str(exc_info.value)

        with pytest.raises(ApiError) as plain_exc:
            await client.account()
        assert plain_exc.value.status_code == 400
        assert plain_exc.value.reason == "InvalidQuantity"
        assert plain_exc.value.param is None
        assert plain_exc.value.detail is None


async def test_rest_client_v121_account_positions_and_fills_adl() -> None:
    seen: list[tuple[str, str, str, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(
            (
                request.method,
                request.url.raw_path.decode("ascii").split("?", 1)[0],
                request.url.query.decode("ascii"),
                request.headers.get("authorization"),
            )
        )
        return httpx.Response(200, json={"seq": "10", "t": "1700000000"})

    async with RestClient(token="v121-tok", transport=httpx.MockTransport(handler)) as client:
        await client.account()
        await client.positions()
        await client.positions(
            instrument=1,
            underlying="XYZ",
            kind="option",
            position_ids=["pos-1", "pos-2"],
            ids=["pos-3", "pos-4"],
            limit=100,
            cursor="cur-abc",
            include_greeks=True,
        )
        await client.positions(ids="pos-5,pos-6", include_greeks=False)
        await client.position("pos-1")
        await client.position("pos/special", include_greeks=True)
        await client.position("pos-2", include_greeks=False)
        await client.fills(from_seq=5, limit=25, adl=True)
        await client.fills(adl=False)

    assert seen == [
        ("GET", "/api/v1/account", "", "Bearer v121-tok"),
        ("GET", "/api/v1/positions", "", "Bearer v121-tok"),
        (
            "GET",
            "/api/v1/positions",
            "instrument=1&underlying=XYZ&kind=option&positionId=pos-1&positionId=pos-2"
            "&ids=pos-3%2Cpos-4&limit=100&cursor=cur-abc&includeGreeks=true",
            "Bearer v121-tok",
        ),
        (
            "GET",
            "/api/v1/positions",
            "ids=pos-5%2Cpos-6&includeGreeks=false",
            "Bearer v121-tok",
        ),
        ("GET", "/api/v1/positions/pos-1", "", "Bearer v121-tok"),
        ("GET", "/api/v1/positions/pos%2Fspecial", "includeGreeks=true", "Bearer v121-tok"),
        ("GET", "/api/v1/positions/pos-2", "includeGreeks=false", "Bearer v121-tok"),
        ("GET", "/api/v1/fills", "from=5&limit=25&adl=true", "Bearer v121-tok"),
        ("GET", "/api/v1/fills", "adl=false", "Bearer v121-tok"),
    ]


async def test_rest_client_v1212_runs_symbol_order_and_fills_run_id() -> None:
    seen: list[tuple[str, str, str, object, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append(
            (
                request.method,
                request.url.path,
                request.url.query.decode("ascii"),
                body,
                request.headers.get("authorization"),
            )
        )
        if request.url.path == "/api/v1/runs":
            return httpx.Response(
                200,
                json={
                    "runs": [
                        {
                            "runId": "run-2026-01",
                            "status": "running",
                            "startWall": "1700000000",
                            "endWall": None,
                            "startT": "0",
                            "endT": None,
                        }
                    ],
                    "next": "1699999999",
                },
            )
        if request.url.path == "/api/v1/fills" and "runId=missing-run" in request.url.query.decode(
            "ascii"
        ):
            return httpx.Response(404, json={"reason": "UnknownRun"})
        if request.url.path == "/api/v1/account":
            return httpx.Response(
                200,
                json={
                    "seq": "10",
                    "t": "1700000000",
                    "previousRun": {
                        "runId": "run-prev",
                        "realised": "12500",
                        "fees": "-100",
                        "funding": "50",
                    },
                    "settled": [
                        {
                            "instrument": 1,
                            "atRunStart": "XYZ-PERP",
                        }
                    ],
                },
            )
        return httpx.Response(200, json={"outcome": "accepted", "reports": []})

    async with RestClient(token="v1212-tok", transport=httpx.MockTransport(handler)) as client:
        runs_default = await client.runs()
        assert runs_default["runs"][0]["runId"] == "run-2026-01"
        assert runs_default["next"] == "1699999999"

        await client.runs(before=1700000000)
        await client.runs(limit=25)
        await client.runs(before=1700000000, limit=50)

        with pytest.raises(CodecError):
            await client.runs(before=-1)

        await client.place_order(
            cl_ord_id=3001,
            symbol="XYZ-PERP",
            side="buy",
            qty=10,
            ord_type="limit",
            price=10_000,
            tif="gtc",
        )
        await client.place_order(
            cl_ord_id=3002,
            instrument=1,
            side="sell",
            qty=5,
            ord_type="market",
        )
        await client.place_order(
            cl_ord_id=3003,
            instrument=1,
            symbol="XYZ-PERP",
            side="buy",
            qty=2,
            ord_type="limit",
            price=9_900,
        )

        with pytest.raises(CodecError):
            await client.place_order(
                cl_ord_id=3004,
                side="buy",
                qty=1,
                ord_type="market",
            )

        await client.fills(run_id="run-2026-01")
        await client.fills(from_seq=10, limit=20, adl=True, run_id="run-2026-01")

        with pytest.raises(ApiError) as exc_info:
            await client.fills(run_id="missing-run")
        assert exc_info.value.status_code == 404
        assert exc_info.value.reason == "UnknownRun"

        acct = await client.account()
        assert acct["previousRun"]["runId"] == "run-prev"
        assert acct["settled"][0]["atRunStart"] == "XYZ-PERP"

    assert seen == [
        ("GET", "/api/v1/runs", "", None, "Bearer v1212-tok"),
        ("GET", "/api/v1/runs", "before=1700000000", None, "Bearer v1212-tok"),
        ("GET", "/api/v1/runs", "limit=25", None, "Bearer v1212-tok"),
        ("GET", "/api/v1/runs", "before=1700000000&limit=50", None, "Bearer v1212-tok"),
        (
            "POST",
            "/api/v1/orders",
            "",
            {
                "clOrdId": "3001",
                "side": "buy",
                "qty": "10",
                "ordType": "limit",
                "symbol": "XYZ-PERP",
                "price": "10000",
                "tif": "gtc",
            },
            "Bearer v1212-tok",
        ),
        (
            "POST",
            "/api/v1/orders",
            "",
            {
                "clOrdId": "3002",
                "side": "sell",
                "qty": "5",
                "ordType": "market",
                "instrument": 1,
            },
            "Bearer v1212-tok",
        ),
        (
            "POST",
            "/api/v1/orders",
            "",
            {
                "clOrdId": "3003",
                "side": "buy",
                "qty": "2",
                "ordType": "limit",
                "instrument": 1,
                "symbol": "XYZ-PERP",
                "price": "9900",
            },
            "Bearer v1212-tok",
        ),
        ("GET", "/api/v1/fills", "runId=run-2026-01", None, "Bearer v1212-tok"),
        (
            "GET",
            "/api/v1/fills",
            "from=10&limit=20&adl=true&runId=run-2026-01",
            None,
            "Bearer v1212-tok",
        ),
        ("GET", "/api/v1/fills", "runId=missing-run", None, "Bearer v1212-tok"),
        ("GET", "/api/v1/account", "", None, "Bearer v1212-tok"),
    ]


async def test_rest_client_v1237_account_collateral_closed() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/api/v1/account"
        return httpx.Response(
            200,
            json={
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
            },
        )

    async with RestClient(token="v1237-tok", transport=httpx.MockTransport(handler)) as client:
        acct = await client.account()
        closed = acct["collateral"]["closed"]
        assert closed == {
            "realised": "12500",
            "fees": "-150",
            "funding": "75",
        }


async def test_rest_client_429_sets_retry_after() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            headers={"Retry-After": "1"},
            json={"reason": "RateLimited"},
        )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.orders()
    err = exc_info.value
    assert isinstance(err, XynthexError)
    assert err.status_code == 429
    assert err.reason == "RateLimited"
    assert err.retry_after == 1
    assert "retry_after=1s" in str(err)


async def test_rest_client_error_without_retry_after_sets_none() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "soon"}, json={"reason": "RateLimited"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.orders()
    assert exc_info.value.retry_after is None


async def test_rest_client_book_refused_exposes_report_text_and_sub_code() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            422,
            json={
                "outcome": "rejected",
                "reason": "BookRefused",
                "reports": [
                    {
                        "type": "orderRejected",
                        "reason": "BookRefused",
                        "subCode": 13,
                        "text": "InsufficientLiquidity",
                    }
                ],
            },
        )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.place_order(
                cl_ord_id=101,
                instrument=1,
                side="buy",
                qty=10,
                ord_type="market",
            )
    err = exc_info.value
    assert err.status_code == 422
    assert err.reason == "BookRefused"
    assert err.text == "InsufficientLiquidity"
    assert err.sub_code == 13
    assert "InsufficientLiquidity" in str(err)
    assert str(err) == "rest api error 422 on /api/v1/orders: BookRefused (InsufficientLiquidity)"


async def test_rest_client_book_refused_self_trade_prevention() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            422,
            json={
                "outcome": "rejected",
                "reason": "BookRefused",
                "reports": [
                    {
                        "type": "orderRejected",
                        "reason": "BookRefused",
                        "subCode": 7,
                        "text": "SelfTradePrevention",
                    }
                ],
            },
        )

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as exc_info:
            await client.place_order(
                cl_ord_id=102,
                instrument=1,
                side="sell",
                qty=5,
                ord_type="limit",
                price=10_000,
                tif="gtc",
            )
    err = exc_info.value
    assert err.status_code == 422
    assert err.reason == "BookRefused"
    assert err.text == "SelfTradePrevention"
    assert err.sub_code == 7
    assert "SelfTradePrevention" in str(err)


async def test_rest_client_error_without_reports_sets_text_and_sub_code_none() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/orders":
            return httpx.Response(
                422,
                json={
                    "outcome": "rejected",
                    "reason": "BookRefused",
                    "reports": [
                        {
                            "type": "orderRejected",
                            "reason": "BookRefused",
                            "subCode": True,
                        }
                    ],
                },
            )
        return httpx.Response(404, json={"reason": "UnknownInstrument:999"})

    async with RestClient(token="tok", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ApiError) as plain_exc:
            await client.instrument(999)
        plain_err = plain_exc.value
        assert plain_err.text is None
        assert plain_err.sub_code is None
        assert (
            str(plain_err) == "rest api error 404 on /api/v1/instruments/999: UnknownInstrument:999"
        )

        with pytest.raises(ApiError) as bool_exc:
            await client.place_order(
                cl_ord_id=103,
                instrument=1,
                side="buy",
                qty=1,
                ord_type="market",
            )
        bool_err = bool_exc.value
        assert bool_err.text is None
        assert bool_err.sub_code is None
        assert str(bool_err) == "rest api error 422 on /api/v1/orders: BookRefused"


async def test_rest_hedge_mode_position_mode_409_and_position_side() -> None:
    from xynthex.types import PositionMode, PositionModeRejectReason, PositionSide

    seen: list[tuple[str, str, dict[str, object] | None]] = []
    mode_state: dict[str, str] = {"mode": "oneWay"}
    reject_reason: dict[str, str | None] = {"value": None}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append((request.method, request.url.path, body))
        if request.url.path == "/api/v1/account/position-mode":
            if request.method == "GET":
                return httpx.Response(200, json={"mode": mode_state["mode"]})
            if reject_reason["value"] is not None:
                return httpx.Response(409, json={"reason": reject_reason["value"]})
            assert isinstance(body, dict)
            mode_state["mode"] = str(body["mode"])
            return httpx.Response(200, json={"mode": mode_state["mode"]})
        if request.url.path == "/api/v1/account":
            return httpx.Response(
                200,
                json={
                    "seq": "10",
                    "positionMode": mode_state["mode"],
                    "settled": [
                        {
                            "seq": "9",
                            "t": "1700000000",
                            "instrument": 1,
                            "positionSide": "long",
                            "lots": "5",
                            "price": "100.0",
                            "cash": "250000",
                        }
                    ],
                },
            )
        return httpx.Response(200, json={"outcome": "accepted", "reports": []})

    async with RestClient(token="hedge-tok", transport=httpx.MockTransport(handler)) as client:
        assert await client.get_position_mode() == {"mode": "oneWay"}
        assert await client.set_position_mode(PositionMode.HEDGE) == {"mode": "hedge"}
        assert await client.get_position_mode() == {"mode": "hedge"}

        for raw_reason, expected_enum in (
            ("OpenPosition", PositionModeRejectReason.OPEN_POSITION),
            ("LiveOrder", PositionModeRejectReason.LIVE_ORDER),
            ("OpenTrigger", PositionModeRejectReason.OPEN_TRIGGER),
            ("UnknownAccount", PositionModeRejectReason.UNKNOWN_ACCOUNT),
        ):
            reject_reason["value"] = raw_reason
            with pytest.raises(ApiError) as exc_info:
                await client.set_position_mode("oneWay")
            assert exc_info.value.status_code == 409
            assert exc_info.value.reason == raw_reason
            assert exc_info.value.position_mode_reject_reason is expected_enum

        reject_reason["value"] = None
        await client.place_order(
            cl_ord_id=501,
            instrument=1,
            side="buy",
            qty=2,
            ord_type="market",
            position_side=PositionSide.LONG,
        )
        await client.place_order(
            cl_ord_id=502,
            instrument=1,
            side="sell",
            qty=2,
            ord_type="market",
        )
        await client.place_trigger(
            cl_ord_id=503,
            instrument=1,
            side="sell",
            qty=2,
            source="mark",
            op="atOrBelow",
            level=9_500,
            ord_type="market",
            reduce_only=True,
            position_side=PositionSide.LONG,
        )
        acct = await client.account()
        assert acct["positionMode"] == "hedge"
        assert acct["settled"][0]["positionSide"] == "long"

    order_long_body = seen[-4][2]
    order_none_body = seen[-3][2]
    trig_long_body = seen[-2][2]
    assert order_long_body is not None
    assert order_long_body["positionSide"] == "long"
    assert order_none_body is not None
    assert "positionSide" not in order_none_body
    assert trig_long_body is not None
    assert trig_long_body["positionSide"] == "long"


async def test_rest_client_v1280_marks_include_greeks_and_status_arbitrage() -> None:
    from decimal import Decimal

    from xynthex.types import (
        ArbitragePackages,
        MarkGreeks,
        parse_arbitrage_packages,
        parse_mark_greeks,
    )

    seen: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        query = request.url.query.decode("ascii")
        seen.append((request.method, request.url.path, query))
        if request.url.path == "/api/v1/marks":
            if query == "includeGreeks=true":
                return httpx.Response(
                    200,
                    json={
                        "feedSeq": "10",
                        "releaseT": "10000",
                        "marks": [
                            {
                                "instrument": 2,
                                "instSeq": "5",
                                "value": "1500.00",
                                "openInterest": "12",
                                "status": "Active",
                            },
                            {
                                "instrument": 42,
                                "instSeq": "10",
                                "value": "15.96",
                                "openInterest": "7",
                                "status": "Active",
                                "greeks": {
                                    "forward": "100",
                                    "iv": "0.80000000001",
                                    "delta": "0.579259709439",
                                    "gamma": "0.009776067349",
                                    "vega": "0.195521346988",
                                    "theta": "-0.085707987721",
                                },
                            },
                            {
                                "instrument": 43,
                                "instSeq": "10",
                                "value": "0",
                                "openInterest": "0",
                                "status": "Active",
                                "greeks": {
                                    "forward": "100",
                                    "delta": "0",
                                    "gamma": "0",
                                    "vega": "0",
                                    "theta": "0",
                                },
                            },
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "feedSeq": "10",
                    "releaseT": "10000",
                    "marks": [
                        {
                            "instrument": 42,
                            "instSeq": "10",
                            "value": "15.96",
                            "openInterest": "7",
                            "status": "Active",
                        }
                    ],
                },
            )
        if request.url.path == "/api/v1/status":
            return httpx.Response(
                200,
                json={
                    "runId": "run-1280",
                    "phase": "live",
                    "sealed": False,
                    "arbitrage": {"started": "42", "executed": "37"},
                },
            )
        return httpx.Response(404, json={"reason": "NotFound"})

    async with RestClient(token="v1280-tok", transport=httpx.MockTransport(handler)) as client:
        plain_marks = await client.marks()
        assert parse_mark_greeks(plain_marks["marks"][0]) is None

        explicit_false = await client.marks(include_greeks=False)
        assert parse_mark_greeks(explicit_false["marks"][0]) is None

        with_greeks = await client.marks(include_greeks=True)
        assert parse_mark_greeks(with_greeks["marks"][0]) is None
        assert parse_mark_greeks(with_greeks["marks"][1]) == MarkGreeks(
            forward=Decimal("100"),
            iv=Decimal("0.80000000001"),
            delta=Decimal("0.579259709439"),
            gamma=Decimal("0.009776067349"),
            vega=Decimal("0.195521346988"),
            theta=Decimal("-0.085707987721"),
        )
        assert parse_mark_greeks(with_greeks["marks"][2]) == MarkGreeks(
            forward=Decimal("100"),
            iv=None,
            delta=Decimal("0"),
            gamma=Decimal("0"),
            vega=Decimal("0"),
            theta=Decimal("0"),
        )

        status = await client.status()
        assert parse_arbitrage_packages(status) == ArbitragePackages(started=42, executed=37)

    assert seen == [
        ("GET", "/api/v1/marks", ""),
        ("GET", "/api/v1/marks", ""),
        ("GET", "/api/v1/marks", "includeGreeks=true"),
        ("GET", "/api/v1/status", ""),
    ]


async def test_rest_client_v1283_iceberg_and_book_orders() -> None:
    seen: list[tuple[str, str, str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append(
            (
                request.method,
                request.url.path,
                request.url.query.decode("ascii"),
                body,
            )
        )
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            if isinstance(body, dict) and body.get("displayQty") == "0":
                return httpx.Response(
                    422,
                    json={"outcome": "rejected", "reason": "InvalidDisplayQty", "reports": []},
                )
            return httpx.Response(
                200,
                json={
                    "outcome": "accepted",
                    "reports": [{"type": "orderAccepted", "displayQty": "2"}],
                },
            )
        return httpx.Response(
            200,
            json={
                "feedSeq": "10",
                "releaseT": "1000",
                "book": {
                    "type": "bookSnapshot",
                    "feedSeq": "10",
                    "releaseT": "1000",
                    "instrument": 42,
                    "instSeq": "5",
                    "part": 0,
                    "lastPart": True,
                    "levels": [
                        {
                            "side": "bid",
                            "price": "3001",
                            "qty": "10",
                            "orders": [{"orderId": "5001", "qty": "10"}],
                        }
                    ],
                },
            },
        )

    async with RestClient(token="v1283-tok", transport=httpx.MockTransport(handler)) as client:
        await client.book(42)
        await client.book(42, orders=False)
        resp_orders = await client.book(42, orders=True)
        assert resp_orders["book"]["levels"][0]["orders"] == [{"orderId": "5001", "qty": "10"}]

        await client.place_order(
            cl_ord_id=101,
            instrument=42,
            side="buy",
            qty=10,
            ord_type="limit",
            price=3001,
            tif="gtc",
            display_qty=2,
        )
        await client.place_order(
            cl_ord_id=102,
            instrument=42,
            side="buy",
            qty=10,
            ord_type="limit",
            price=3001,
            tif="gtc",
            display_qty="2",
        )
        await client.place_order(
            cl_ord_id=103,
            instrument=42,
            side="buy",
            qty=10,
            ord_type="limit",
            price=3001,
            tif="gtc",
        )
        with pytest.raises(ApiError) as exc_info:
            await client.place_order(
                cl_ord_id=104,
                instrument=42,
                side="buy",
                qty=10,
                ord_type="limit",
                price=3001,
                tif="gtc",
                display_qty=0,
            )
        assert exc_info.value.status_code == 422
        assert exc_info.value.reason == "InvalidDisplayQty"

        with pytest.raises(CodecError):
            await client.place_order(
                cl_ord_id=105,
                instrument=42,
                side="buy",
                qty=10,
                ord_type="limit",
                price=3001,
                tif="gtc",
                display_qty=-5,
            )

    assert seen[0] == ("GET", "/api/v1/book/42", "", None)
    assert seen[1] == ("GET", "/api/v1/book/42", "", None)
    assert seen[2] == ("GET", "/api/v1/book/42", "orders=true", None)
    assert isinstance(seen[3][3], dict)
    assert seen[3][3]["displayQty"] == "2"
    assert isinstance(seen[4][3], dict)
    assert seen[4][3]["displayQty"] == "2"
    assert isinstance(seen[5][3], dict)
    assert "displayQty" not in seen[5][3]
