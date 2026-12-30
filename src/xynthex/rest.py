# SPDX-License-Identifier: MIT
"""Async REST client for the Xynthex ``/api/v1/*`` and ``/auth/config`` endpoints."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, Self
from urllib.parse import quote

import httpx

from xynthex.errors import ApiError, CodecError, SessionError
from xynthex.types import DEFAULT_REST_BASE_URL, U64_MAX, AuthConfig, PositionMode, PositionSide

if TYPE_CHECKING:
    from collections.abc import Sequence

type JsonDict = dict[str, Any]
type QueryParams = dict[str, str] | tuple[tuple[str, str], ...]
type RestSide = Literal["buy", "sell"]
type RestOrdType = Literal["limit", "market"]
type RestTif = Literal["gtc", "ioc", "fok"]
type RestTriggerSource = Literal["last", "mark", "index"]
type RestTriggerOp = Literal["atOrAbove", "atOrBelow"]
type RestPositionMode = Literal["oneWay", "hedge"]
type RestPositionSide = Literal["long", "short"]


def _position_mode_str(mode: PositionMode | RestPositionMode) -> str:
    if isinstance(mode, PositionMode):
        return mode.value
    if mode in ("oneWay", "hedge"):
        return mode
    raise CodecError(f"invalid position mode: {mode!r} (expected 'oneWay' or 'hedge')")


def _position_side_str(position_side: PositionSide | RestPositionSide) -> str:
    if isinstance(position_side, PositionSide):
        return position_side.value
    if position_side in ("long", "short"):
        return position_side
    raise CodecError(f"invalid positionSide: {position_side!r} (expected 'long' or 'short')")


def _u64_str(value: int, field: str) -> str:
    if value < 0:
        raise CodecError(f"rest field {field} must be non-negative, got {value}")
    return str(value)


def _u64_int_or_str(value: int | str, field: str) -> str:
    if isinstance(value, bool):
        raise CodecError(f"rest field {field} must be a non-negative u64, got bool")
    if isinstance(value, int):
        if not (0 <= value <= U64_MAX):
            raise CodecError(f"rest field {field} out of u64 range: {value}")
        return str(value)
    if isinstance(value, str) and value.isdigit():
        parsed = int(value)
        if not (0 <= parsed <= U64_MAX):
            raise CodecError(f"rest field {field} out of u64 range: {value!r}")
        return str(parsed)
    raise CodecError(
        f"rest field {field} must be a non-negative u64 or digit string, got {value!r}"
    )


def _u128_str(value: int, field: str) -> str:
    if value < 0:
        raise CodecError(f"rest field {field} must be non-negative, got {value}")
    return str(value)


def _decode_json_object(content: bytes, path: str) -> JsonDict:
    try:
        parsed = json.loads(content.decode("utf-8"), parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CodecError(f"invalid json response from {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise CodecError(f"expected json object from {path}, got {type(parsed).__name__}")
    return parsed


def _parse_retry_after(response: httpx.Response) -> int | None:
    raw = response.headers.get("retry-after")
    if raw is None:
        return None
    stripped = raw.strip()
    if stripped.isdigit():
        return int(stripped)
    return None


def _extract_error_info(
    response: httpx.Response,
) -> tuple[str, str | None, str | None, str | None, int | None]:
    try:
        payload = json.loads(response.content.decode("utf-8"))
        if isinstance(payload, dict) and isinstance(payload.get("reason"), str):
            raw_param = payload.get("param")
            raw_detail = payload.get("detail")
            param = raw_param if isinstance(raw_param, str) else None
            detail = raw_detail if isinstance(raw_detail, str) else None
            report_text: str | None = None
            sub_code: int | None = None
            raw_reports = payload.get("reports")
            if isinstance(raw_reports, list) and raw_reports and isinstance(raw_reports[0], dict):
                first_report = raw_reports[0]
                raw_text = first_report.get("text")
                if isinstance(raw_text, str) and raw_text:
                    report_text = raw_text
                raw_sub_code = first_report.get("subCode")
                if isinstance(raw_sub_code, int) and not isinstance(raw_sub_code, bool):
                    sub_code = raw_sub_code
            return str(payload["reason"]), param, detail, report_text, sub_code
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    text = response.text.strip()
    return (text if text else f"http {response.status_code}"), None, None, None, None


class RestClient:
    """Async client for the Xynthex REST API."""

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

    async def _request(
        self,
        method: str,
        path: str,
        *,
        authenticated: bool = True,
        params: QueryParams | None = None,
        json_body: JsonDict | None = None,
    ) -> JsonDict:
        try:
            response = await self._client.request(
                method,
                path,
                params=params,
                json=json_body,
                headers=self._headers(authenticated=authenticated),
            )
        except (httpx.HTTPError, OSError, TimeoutError) as exc:
            raise SessionError(f"rest transport error on {method} {path}: {exc}") from exc
        if response.status_code >= 400:
            reason, param, detail, text, sub_code = _extract_error_info(response)
            raise ApiError(
                status_code=response.status_code,
                reason=reason,
                path=path,
                param=param,
                detail=detail,
                retry_after=_parse_retry_after(response),
                text=text,
                sub_code=sub_code,
            )
        return _decode_json_object(response.content, path)

    async def _get(
        self,
        path: str,
        *,
        authenticated: bool = True,
        params: QueryParams | None = None,
    ) -> JsonDict:
        return await self._request("GET", path, authenticated=authenticated, params=params)

    async def _post(
        self,
        path: str,
        *,
        json_body: JsonDict | None = None,
    ) -> JsonDict:
        return await self._request("POST", path, json_body=json_body)

    async def _put(
        self,
        path: str,
        *,
        json_body: JsonDict | None = None,
    ) -> JsonDict:
        return await self._request("PUT", path, json_body=json_body)

    async def _delete(
        self,
        path: str,
        *,
        params: dict[str, str] | None = None,
    ) -> JsonDict:
        return await self._request("DELETE", path, params=params)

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

    async def runs(
        self,
        *,
        before: int | None = None,
        limit: int | None = None,
    ) -> JsonDict:
        """``GET /api/v1/runs``."""
        params: dict[str, str] = {}
        if before is not None:
            params["before"] = _u64_str(before, "before")
        if limit is not None:
            params["limit"] = str(limit)
        return await self._get("/api/v1/runs", params=params or None)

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

    async def marks(self, *, include_greeks: bool = False) -> JsonDict:
        """``GET /api/v1/marks``."""
        params: dict[str, str] | None = {"includeGreeks": "true"} if include_greeks else None
        return await self._get("/api/v1/marks", params=params)

    async def funding(self, instrument_id: int) -> JsonDict:
        """``GET /api/v1/funding/{id}``."""
        return await self._get(f"/api/v1/funding/{instrument_id}")

    async def book(self, instrument_id: int, *, orders: bool = False) -> JsonDict:
        """``GET /api/v1/book/{id}``."""
        params: dict[str, str] | None = {"orders": "true"} if orders else None
        return await self._get(f"/api/v1/book/{instrument_id}", params=params)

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

    async def account(self) -> JsonDict:
        """``GET /api/v1/account``."""
        return await self._get("/api/v1/account")

    async def get_position_mode(self) -> JsonDict:
        """``GET /api/v1/account/position-mode``."""
        return await self._get("/api/v1/account/position-mode")

    async def set_position_mode(self, mode: PositionMode | RestPositionMode) -> JsonDict:
        """``PUT /api/v1/account/position-mode``."""
        return await self._put(
            "/api/v1/account/position-mode",
            json_body={"mode": _position_mode_str(mode)},
        )

    async def positions(
        self,
        *,
        instrument: int | None = None,
        underlying: str | None = None,
        kind: str | None = None,
        position_ids: Sequence[str] | None = None,
        ids: str | Sequence[str] | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        include_greeks: bool | None = None,
    ) -> JsonDict:
        """``GET /api/v1/positions``."""
        params: list[tuple[str, str]] = []
        if instrument is not None:
            params.append(("instrument", str(instrument)))
        if underlying is not None:
            params.append(("underlying", underlying))
        if kind is not None:
            params.append(("kind", kind))
        if position_ids is not None:
            for position_id in position_ids:
                params.append(("positionId", position_id))
        if ids is not None:
            ids_value = ids if isinstance(ids, str) else ",".join(ids)
            params.append(("ids", ids_value))
        if limit is not None:
            params.append(("limit", str(limit)))
        if cursor is not None:
            params.append(("cursor", cursor))
        if include_greeks is not None:
            params.append(("includeGreeks", "true" if include_greeks else "false"))
        return await self._get("/api/v1/positions", params=tuple(params) if params else None)

    async def position(
        self,
        position_id: str,
        *,
        include_greeks: bool | None = None,
    ) -> JsonDict:
        """``GET /api/v1/positions/{positionId}``."""
        params: dict[str, str] | None = None
        if include_greeks is not None:
            params = {"includeGreeks": "true" if include_greeks else "false"}
        encoded_id = quote(position_id, safe="")
        return await self._get(f"/api/v1/positions/{encoded_id}", params=params)

    async def orders(self) -> JsonDict:
        """``GET /api/v1/orders``."""
        return await self._get("/api/v1/orders")

    async def place_order(
        self,
        *,
        cl_ord_id: int,
        instrument: int | None = None,
        symbol: str | None = None,
        side: RestSide,
        qty: int,
        ord_type: RestOrdType,
        price: int | None = None,
        tif: RestTif | None = None,
        post_only: bool = False,
        reduce_only: bool = False,
        position_side: PositionSide | RestPositionSide | None = None,
        display_qty: int | str | None = None,
    ) -> JsonDict:
        """``POST /api/v1/orders`` (accepts HTTP 200 and 202)."""
        if instrument is None and symbol is None:
            raise CodecError("place_order requires either instrument or symbol")
        body: JsonDict = {
            "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
            "side": side,
            "qty": _u64_str(qty, "qty"),
            "ordType": ord_type,
        }
        if instrument is not None:
            body["instrument"] = instrument
        if symbol is not None:
            body["symbol"] = symbol
        if price is not None:
            body["price"] = _u128_str(price, "price")
        if tif is not None:
            body["tif"] = tif
        if post_only:
            body["postOnly"] = True
        if reduce_only:
            body["reduceOnly"] = True
        if position_side is not None:
            body["positionSide"] = _position_side_str(position_side)
        if display_qty is not None:
            body["displayQty"] = _u64_int_or_str(display_qty, "displayQty")
        return await self._post("/api/v1/orders", json_body=body)

    async def mass_cancel_orders(
        self,
        instrument: int | None = None,
        side: RestSide | None = None,
        triggers: bool = False,
    ) -> JsonDict:
        """``DELETE /api/v1/orders`` (accepts HTTP 200 and 202)."""
        params: dict[str, str] = {}
        if instrument is not None:
            params["instrument"] = str(instrument)
        if side is not None:
            params["side"] = side
        if triggers:
            params["triggers"] = "true"
        return await self._delete("/api/v1/orders", params=params or None)

    async def order_by_id(self, order_id: int) -> JsonDict:
        """``GET /api/v1/orders/{orderId}``."""
        return await self._get(f"/api/v1/orders/{_u64_str(order_id, 'orderId')}")

    async def replace_order_by_id(
        self,
        order_id: int,
        *,
        price: int,
        qty: int,
    ) -> JsonDict:
        """``PUT /api/v1/orders/{orderId}`` (accepts HTTP 200 and 202)."""
        body: JsonDict = {
            "price": _u128_str(price, "price"),
            "qty": _u64_str(qty, "qty"),
        }
        return await self._put(
            f"/api/v1/orders/{_u64_str(order_id, 'orderId')}",
            json_body=body,
        )

    async def cancel_order_by_id(self, order_id: int) -> JsonDict:
        """``DELETE /api/v1/orders/{orderId}`` (accepts HTTP 200 and 202)."""
        return await self._delete(f"/api/v1/orders/{_u64_str(order_id, 'orderId')}")

    async def order_by_client_id(self, cl_ord_id: int) -> JsonDict:
        """``GET /api/v1/client-orders/{clOrdId}``."""
        return await self._get(f"/api/v1/client-orders/{_u64_str(cl_ord_id, 'clOrdId')}")

    async def replace_order_by_client_id(
        self,
        cl_ord_id: int,
        *,
        price: int,
        qty: int,
    ) -> JsonDict:
        """``PUT /api/v1/client-orders/{clOrdId}`` (accepts HTTP 200 and 202)."""
        body: JsonDict = {
            "price": _u128_str(price, "price"),
            "qty": _u64_str(qty, "qty"),
        }
        return await self._put(
            f"/api/v1/client-orders/{_u64_str(cl_ord_id, 'clOrdId')}",
            json_body=body,
        )

    async def cancel_order_by_client_id(self, cl_ord_id: int) -> JsonDict:
        """``DELETE /api/v1/client-orders/{clOrdId}`` (accepts HTTP 200 and 202)."""
        return await self._delete(f"/api/v1/client-orders/{_u64_str(cl_ord_id, 'clOrdId')}")

    async def place_trigger(
        self,
        *,
        cl_ord_id: int,
        instrument: int,
        side: RestSide,
        qty: int,
        source: RestTriggerSource,
        op: RestTriggerOp,
        level: int,
        ord_type: RestOrdType,
        price: int | None = None,
        tif: RestTif | None = None,
        reduce_only: bool = False,
        oco: int | None = None,
        position_side: PositionSide | RestPositionSide | None = None,
    ) -> JsonDict:
        """``POST /api/v1/triggers`` (accepts HTTP 200 and 202).

        For market child triggers (``ord_type="market"``), omit ``price`` and ``tif``.
        ``oco`` is a shared OCO group identifier across linked legs (``None`` or ``0`` if none),
        not a partner ``clOrdId``. Manually cancelling one leg does not cancel the other leg;
        only a firing leg causes the venue to cancel the rest of the OCO group.
        """
        body: JsonDict = {
            "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
            "instrument": instrument,
            "side": side,
            "qty": _u64_str(qty, "qty"),
            "source": source,
            "op": op,
            "level": _u128_str(level, "level"),
            "ordType": ord_type,
        }
        if price is not None:
            body["price"] = _u128_str(price, "price")
        if tif is not None:
            body["tif"] = tif
        if reduce_only:
            body["reduceOnly"] = True
        if oco is not None:
            body["oco"] = _u64_str(oco, "oco")
        if position_side is not None:
            body["positionSide"] = _position_side_str(position_side)
        return await self._post("/api/v1/triggers", json_body=body)

    async def cancel_trigger(self, cl_ord_id: int) -> JsonDict:
        """``DELETE /api/v1/triggers/{clOrdId}`` (accepts HTTP 200 and 202).

        A trigger can only be cancelled from the same session that placed it. Manually
        cancelling one leg of an OCO group does not cancel sibling legs.
        """
        return await self._delete(f"/api/v1/triggers/{_u64_str(cl_ord_id, 'clOrdId')}")

    async def fills(
        self,
        from_seq: int | None = None,
        limit: int | None = None,
        *,
        adl: bool | None = None,
        run_id: str | None = None,
    ) -> JsonDict:
        """``GET /api/v1/fills``."""
        params: dict[str, str] = {}
        if from_seq is not None:
            params["from"] = _u64_str(from_seq, "from")
        if limit is not None:
            params["limit"] = str(limit)
        if adl is not None:
            params["adl"] = "true" if adl else "false"
        if run_id is not None:
            params["runId"] = run_id
        return await self._get("/api/v1/fills", params=params or None)

    async def session(self) -> JsonDict:
        """``GET /api/v1/session``."""
        return await self._get("/api/v1/session")

    async def close_session(self) -> JsonDict:
        """``DELETE /api/v1/session``."""
        return await self._delete("/api/v1/session")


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
