# SPDX-License-Identifier: MIT
"""Async REST client for the Xynthex ``/api/v1/*`` and ``/auth/config`` endpoints."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Literal, Self

import httpx

from xynthex.errors import ApiError, CodecError
from xynthex.types import DEFAULT_REST_BASE_URL, AuthConfig

type JsonDict = dict[str, Any]


def _decode_json_object(content: bytes, path: str) -> JsonDict:
    try:
        parsed = json.loads(content.decode("utf-8"), parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CodecError(f"invalid json response from {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise CodecError(f"expected json object from {path}, got {type(parsed).__name__}")
    return parsed


def _extract_error_reason(response: httpx.Response) -> str:
    try:
        payload = json.loads(response.content.decode("utf-8"))
        if isinstance(payload, dict) and isinstance(payload.get("reason"), str):
            return str(payload["reason"])
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    text = response.text.strip()
    return text if text else f"http {response.status_code}"


class RestClient:
    """Async client for the read-only Xynthex REST API."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_REST_BASE_URL,
        token: str | None = None,
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._owns_client = client is None
        if client is not None:
            self._client = client
        else:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=timeout,
                transport=transport,
            )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying ``httpx.AsyncClient`` if owned by this instance."""
        if self._owns_client:
            await self._client.aclose()

    def _headers(self, *, authenticated: bool) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if authenticated and self._token is not None:
            headers["Authorization"] = f"Bearer {self._token}"
        return headers

    async def _get(
        self,
        path: str,
        *,
        authenticated: bool = True,
        params: dict[str, str] | None = None,
    ) -> JsonDict:
        response = await self._client.get(
            path,
            params=params,
            headers=self._headers(authenticated=authenticated),
        )
        if response.status_code >= 400:
            raise ApiError(
                status_code=response.status_code,
                reason=_extract_error_reason(response),
                path=path,
            )
        return _decode_json_object(response.content, path)

    async def auth_config(self) -> AuthConfig:
        """Fetch public gateway endpoint discovery from ``GET /auth/config``."""
        data = await self._get("/auth/config", authenticated=False)
        try:
            return AuthConfig(
                api_origin=str(data["apiOrigin"]),
                fix_endpoint=str(data["fixEndpoint"]),
                google_enabled=bool(data["googleEnabled"]),
                guest_enabled=bool(data["guestEnabled"]),
                sbe_md_endpoint=str(data["sbeMdEndpoint"]),
                sbe_oe_endpoint=str(data["sbeOeEndpoint"]),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in /auth/config response: {exc}") from exc

    async def status(self) -> JsonDict:
        """``GET /api/v1/status`` (public)."""
        return await self._get("/api/v1/status", authenticated=False)

    async def openapi(self) -> JsonDict:
        """``GET /api/v1/openapi.json`` (public)."""
        return await self._get("/api/v1/openapi.json", authenticated=False)

    async def run(self) -> JsonDict:
        """``GET /api/v1/run``."""
        return await self._get("/api/v1/run")

    async def instruments(self, *, status: Literal["active", "all"] | None = None) -> JsonDict:
        """``GET /api/v1/instruments``."""
        params: dict[str, str] | None = {"status": status} if status is not None else None
        return await self._get("/api/v1/instruments", params=params)

    async def instrument(self, instrument_id: int) -> JsonDict:
        """``GET /api/v1/instruments/{id}``."""
        return await self._get(f"/api/v1/instruments/{instrument_id}")

    async def reference(self) -> JsonDict:
        """``GET /api/v1/reference``."""
        return await self._get("/api/v1/reference")

    async def marks(self) -> JsonDict:
        """``GET /api/v1/marks``."""
        return await self._get("/api/v1/marks")

    async def funding(self, instrument_id: int) -> JsonDict:
        """``GET /api/v1/funding/{id}``."""
        return await self._get(f"/api/v1/funding/{instrument_id}")

    async def book(self, instrument_id: int) -> JsonDict:
        """``GET /api/v1/book/{id}``."""
        return await self._get(f"/api/v1/book/{instrument_id}")

    async def trades(self, instrument_id: int, *, limit: int | None = None) -> JsonDict:
        """``GET /api/v1/trades/{id}``."""
        params = {"limit": str(limit)} if limit is not None else None
        return await self._get(f"/api/v1/trades/{instrument_id}", params=params)

    async def candles(
        self,
        key: str | int,
        *,
        tf: str | None = None,
        from_t: int | str | None = None,
        to_t: int | str | None = None,
        limit: int | None = None,
        segment: str | None = None,
    ) -> JsonDict:
        """``GET /api/v1/candles/{key}``."""
        params = _candle_params(tf=tf, from_t=from_t, to_t=to_t, limit=limit, segment=segment)
        return await self._get(f"/api/v1/candles/{key}", params=params or None)

    async def index(
        self,
        *,
        tf: str | None = None,
        from_t: int | str | None = None,
        to_t: int | str | None = None,
        limit: int | None = None,
        segment: str | None = None,
    ) -> JsonDict:
        """``GET /api/v1/index``."""
        params = _candle_params(tf=tf, from_t=from_t, to_t=to_t, limit=limit, segment=segment)
        return await self._get("/api/v1/index", params=params or None)

    async def triggers(self) -> JsonDict:
        """``GET /api/v1/triggers``."""
        return await self._get("/api/v1/triggers")

    async def equity(self) -> JsonDict:
        """``GET /api/v1/equity``."""
        return await self._get("/api/v1/equity")


def _candle_params(
    *,
    tf: str | None,
    from_t: int | str | None,
    to_t: int | str | None,
    limit: int | None,
    segment: str | None,
) -> dict[str, str]:
    params: dict[str, str] = {}
    if tf is not None:
        params["tf"] = tf
    if from_t is not None:
        params["from"] = str(from_t)
    if to_t is not None:
        params["to"] = str(to_t)
    if limit is not None:
        params["limit"] = str(limit)
    if segment is not None:
        params["segment"] = segment
    return params
