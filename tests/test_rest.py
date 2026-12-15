# SPDX-License-Identifier: MIT
"""Tests for async RestClient using httpx.MockTransport."""

from __future__ import annotations

import json

import httpx
import pytest

from xynthex.errors import ApiError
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
