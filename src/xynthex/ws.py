# SPDX-License-Identifier: MIT
"""Async WebSocket client and wire frame builders for ``wss://xynthex.quantstratum.com/ws``."""

from __future__ import annotations

import asyncio
import contextlib
import json
import ssl
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, Self

import websockets
from websockets.exceptions import InvalidHandshake, InvalidStatus, WebSocketException

from xynthex.errors import CodecError, ProtocolError, SessionError
from xynthex.types import DEFAULT_WS_URL, U64_MAX, PositionMode, PositionSide

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from websockets.asyncio.client import ClientConnection

type WsFrame = dict[str, Any]
type WsSubscribeScope = Literal["instruments", "all", "reference", "definitions", "account"]
type WsUnsubscribeScope = Literal["instruments", "all", "reference", "definitions"]
type WsCodMode = Literal["accountDefault", "on", "off"]
type WsSide = Literal["buy", "sell"]
type WsOrdType = Literal["limit", "market"]
type WsTif = Literal["gtc", "ioc", "fok"]
type WsTriggerTif = Literal["gtc", "ioc", "fok", ""]
type WsOrderBy = Literal["orderId", "clOrdId"]
type WsTriggerSource = Literal["last", "mark", "index"]
type WsTriggerOp = Literal["atOrAbove", "atOrBelow"]
type WsPositionMode = Literal["oneWay", "hedge"]
type WsPositionSide = Literal["long", "short"]

WS_PROTOCOL_VERSION: int = 1
WS_MAX_CLIENT_FRAME_BYTES: int = 65_536


def _u64_str(value: int, field: str) -> str:
    if value < 0:
        raise CodecError(f"ws field {field} must be non-negative, got {value}")
    return str(value)


def _u64_int_or_str(value: int | str, field: str) -> str:
    if isinstance(value, bool):
        raise CodecError(f"ws field {field} must be a non-negative u64, got bool")
    if isinstance(value, int):
        if not (0 <= value <= U64_MAX):
            raise CodecError(f"ws field {field} out of u64 range: {value}")
        return str(value)
    if isinstance(value, str) and value.isdigit():
        parsed = int(value)
        if not (0 <= parsed <= U64_MAX):
            raise CodecError(f"ws field {field} out of u64 range: {value!r}")
        return str(parsed)
    raise CodecError(f"ws field {field} must be a non-negative u64 or digit string, got {value!r}")


def _u128_str(value: int, field: str) -> str:
    if value < 0:
        raise CodecError(f"ws field {field} must be non-negative, got {value}")
    return str(value)


def _position_mode_str(mode: PositionMode | WsPositionMode) -> str:
    if isinstance(mode, PositionMode):
        return mode.value
    if mode in ("oneWay", "hedge"):
        return mode
    raise CodecError(f"invalid ws position mode: {mode!r} (expected 'oneWay' or 'hedge')")


def _position_side_str(position_side: PositionSide | WsPositionSide) -> str:
    if isinstance(position_side, PositionSide):
        return position_side.value
    if position_side in ("long", "short"):
        return position_side
    raise CodecError(f"invalid ws positionSide: {position_side!r} (expected 'long' or 'short')")


def build_hello(*, token: str, protocol: int = WS_PROTOCOL_VERSION) -> WsFrame:
    """Build a ``hello`` client frame."""
    return {"type": "hello", "protocol": protocol, "token": token}


def build_subscribe(
    *,
    req_id: int,
    scope: WsSubscribeScope,
    instruments: Sequence[int] | None = None,
    greeks: bool = False,
    orders: bool = False,
) -> WsFrame:
    """Build a ``subscribe`` client frame (omitting ``instruments`` for non-instrument scopes).

    ``greeks`` and ``orders`` are omitted from the wire frame unless ``True`` so older servers
    and callers with those options disabled receive the exact legacy payload.
    """
    frame: WsFrame = {"type": "subscribe", "id": req_id, "scope": scope}
    if scope == "instruments":
        if instruments is None:
            raise CodecError("subscribe with scope='instruments' requires instruments list")
        frame["instruments"] = list(instruments)
    if greeks:
        frame["greeks"] = True
    if orders:
        frame["orders"] = True
    return frame


def build_unsubscribe(
    *,
    req_id: int,
    scope: WsUnsubscribeScope,
    instruments: Sequence[int] | None = None,
) -> WsFrame:
    """Build an ``unsubscribe`` client frame."""
    frame: WsFrame = {"type": "unsubscribe", "id": req_id, "scope": scope}
    if scope == "instruments":
        if instruments is None:
            raise CodecError("unsubscribe with scope='instruments' requires instruments list")
        frame["instruments"] = list(instruments)
    return frame


def build_open_session(
    *,
    req_id: int,
    cod: WsCodMode = "accountDefault",
    takeover: bool = False,
) -> WsFrame:
    """Build an ``openSession`` client frame."""
    frame: WsFrame = {"type": "openSession", "id": req_id, "cod": cod}
    if takeover:
        frame["takeover"] = True
    return frame


def build_close_session() -> WsFrame:
    """Build a ``closeSession`` client frame."""
    return {"type": "closeSession"}


def build_set_position_mode(
    *,
    req_id: int,
    mode: PositionMode | WsPositionMode,
) -> WsFrame:
    """Build a ``setPositionMode`` client frame."""
    return {
        "type": "setPositionMode",
        "reqId": _u64_str(req_id, "reqId"),
        "mode": _position_mode_str(mode),
    }


def build_new_order(
    *,
    req_id: int,
    cl_ord_id: int,
    instrument: int,
    side: WsSide,
    qty: int,
    ord_type: WsOrdType,
    price: int,
    tif: WsTif,
    post_only: bool = False,
    reduce_only: bool = False,
    position_side: PositionSide | WsPositionSide | None = None,
    display_qty: int | str | None = None,
) -> WsFrame:
    """Build a ``newOrder`` client frame."""
    frame: WsFrame = {
        "type": "newOrder",
        "reqId": _u64_str(req_id, "reqId"),
        "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
        "instrument": instrument,
        "side": side,
        "qty": _u64_str(qty, "qty"),
        "ordType": ord_type,
        "price": _u128_str(price, "price"),
        "tif": tif,
    }
    if post_only:
        frame["postOnly"] = True
    if reduce_only:
        frame["reduceOnly"] = True
    if position_side is not None:
        frame["positionSide"] = _position_side_str(position_side)
    if display_qty is not None:
        frame["displayQty"] = _u64_int_or_str(display_qty, "displayQty")
    return frame


def build_mass_cancel(
    *,
    req_id: int,
    instrument: int | None = None,
    side: WsSide | None = None,
    triggers: bool = False,
) -> WsFrame:
    """Build a ``massCancel`` client frame."""
    frame: WsFrame = {
        "type": "massCancel",
        "reqId": _u64_str(req_id, "reqId"),
    }
    if instrument is not None:
        frame["instrument"] = instrument
    if side is not None:
        frame["side"] = side
    if triggers:
        frame["triggers"] = True
    return frame


def build_cancel_order(
    *,
    req_id: int,
    by: WsOrderBy,
    order_id: int = 0,
    cl_ord_id: int = 0,
) -> WsFrame:
    """Build a ``cancelOrder`` client frame."""
    return {
        "type": "cancelOrder",
        "reqId": _u64_str(req_id, "reqId"),
        "by": by,
        "orderId": _u64_str(order_id, "orderId"),
        "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
    }


def build_replace_order(
    *,
    req_id: int,
    by: WsOrderBy,
    price: int,
    qty: int,
    order_id: int = 0,
    cl_ord_id: int = 0,
) -> WsFrame:
    """Build a ``replaceOrder`` client frame."""
    return {
        "type": "replaceOrder",
        "reqId": _u64_str(req_id, "reqId"),
        "by": by,
        "orderId": _u64_str(order_id, "orderId"),
        "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
        "price": _u128_str(price, "price"),
        "qty": _u64_str(qty, "qty"),
    }


def build_report_replay_request(*, req_id: int, from_seq: int) -> WsFrame:
    """Build a ``reportReplayRequest`` client frame."""
    return {
        "type": "reportReplayRequest",
        "reqId": _u64_str(req_id, "reqId"),
        "from": _u64_str(from_seq, "from"),
    }


def build_place_trigger(
    *,
    req_id: int,
    cl_ord_id: int,
    instrument: int,
    side: WsSide,
    qty: int,
    source: WsTriggerSource,
    op: WsTriggerOp,
    level: int,
    ord_type: WsOrdType,
    price: int,
    tif: WsTriggerTif,
    reduce_only: bool = False,
    oco: int = 0,
    position_side: PositionSide | WsPositionSide | None = None,
) -> WsFrame:
    """Build a ``placeTrigger`` client frame.

    For market child triggers (``ord_type="market"``), set ``price=0`` and ``tif=""``.
    ``oco`` is a shared OCO group identifier across linked legs (``0`` if none), not a
    partner ``clOrdId``. Manually cancelling one leg does not cancel sibling legs.
    """
    frame: WsFrame = {
        "type": "placeTrigger",
        "reqId": _u64_str(req_id, "reqId"),
        "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
        "instrument": instrument,
        "side": side,
        "qty": _u64_str(qty, "qty"),
        "source": source,
        "op": op,
        "level": _u128_str(level, "level"),
        "ordType": ord_type,
        "price": _u128_str(price, "price"),
        "tif": tif,
        "reduceOnly": reduce_only,
        "oco": _u64_str(oco, "oco"),
    }
    if position_side is not None:
        frame["positionSide"] = _position_side_str(position_side)
    return frame


def build_cancel_trigger(*, req_id: int, cl_ord_id: int) -> WsFrame:
    """Build a ``cancelTrigger`` client frame.

    A trigger can only be cancelled from the same session that placed it.
    """
    return {
        "type": "cancelTrigger",
        "reqId": _u64_str(req_id, "reqId"),
        "clOrdId": _u64_str(cl_ord_id, "clOrdId"),
    }


def encode_ws_frame(frame: WsFrame) -> str:
    """Serialize a client frame to compact UTF-8 JSON and validate frame size."""
    encoded = json.dumps(frame, separators=(",", ":"))
    raw_len = len(encoded.encode("utf-8"))
    if raw_len > WS_MAX_CLIENT_FRAME_BYTES:
        raise CodecError(f"ws frame size {raw_len} exceeds limit {WS_MAX_CLIENT_FRAME_BYTES}")
    return encoded


def decode_ws_frame(raw: str | bytes) -> WsFrame:
    """Decode a server WebSocket JSON text frame."""
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    try:
        parsed = json.loads(text, parse_float=Decimal)
    except json.JSONDecodeError as exc:
        raise CodecError(f"invalid ws json frame: {exc}") from exc
    if not isinstance(parsed, dict) or not isinstance(parsed.get("type"), str):
        raise CodecError("ws server frame must be a json object with string 'type'")
    return parsed


class WsClient:
    """Async WebSocket client for Xynthex market data and order entry."""

    def __init__(
        self,
        *,
        token: str,
        url: str = DEFAULT_WS_URL,
        ssl_context: ssl.SSLContext | None = None,
        handshake_timeout: float = 5.0,
    ) -> None:
        self._token = token
        self._url = url
        self._ssl_context = ssl_context
        self._handshake_timeout = handshake_timeout
        self._conn: ClientConnection | None = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def connect(self) -> WsFrame:
        """Open the WebSocket, send ``hello``, and return the ``welcome`` frame."""
        ssl_arg: ssl.SSLContext | None = (
            self._ssl_context
            if self._ssl_context is not None
            else (ssl.create_default_context() if self._url.startswith("wss://") else None)
        )
        try:
            self._conn = await websockets.connect(
                self._url,
                ssl=ssl_arg,
                open_timeout=self._handshake_timeout,
            )
        except TimeoutError as exc:
            raise SessionError(
                f"ws connect timed out after {self._handshake_timeout:.3g}s"
            ) from exc
        except InvalidStatus as exc:
            status = exc.response.status_code
            raise SessionError(
                f"ws upgrade rejected with http {status}: {exc}",
                code=status,
            ) from exc
        except InvalidHandshake as exc:
            raise SessionError(f"ws handshake failed: {exc}") from exc
        except WebSocketException as exc:
            raise SessionError(f"ws connect failed: {exc}") from exc
        except ssl.SSLError as exc:
            raise SessionError(f"ws tls handshake failed: {exc}") from exc
        except OSError as exc:
            raise SessionError(f"ws connect failed: {exc}") from exc

        try:
            await self.send_frame(build_hello(token=self._token))
            reply = await asyncio.wait_for(self.recv(), timeout=self._handshake_timeout)
        except asyncio.CancelledError:
            await self._abort_connection()
            raise
        except TimeoutError as exc:
            await self._abort_connection()
            raise SessionError(f"ws hello timed out after {self._handshake_timeout:.3g}s") from exc
        except WebSocketException as exc:
            await self._abort_connection()
            raise SessionError(f"ws hello failed: {exc}") from exc
        except OSError as exc:
            await self._abort_connection()
            raise SessionError(f"ws hello failed: {exc}") from exc
        except Exception:
            await self._abort_connection()
            raise

        msg_type = reply.get("type")
        if msg_type == "welcome":
            return reply
        if msg_type == "error":
            await self.close()
            reason = str(reply.get("reason", "unknown error"))
            raise SessionError(f"ws hello rejected: {reason}", reason=reason)
        await self.close()
        raise ProtocolError(f"expected 'welcome' after hello, got '{msg_type}'")

    async def _abort_connection(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is None:
            return
        transport = getattr(conn, "transport", None)
        if transport is not None:
            with contextlib.suppress(Exception):
                transport.abort()
        else:
            with contextlib.suppress(Exception):
                await conn.close()

    async def close(self) -> None:
        """Close the WebSocket connection."""
        conn = self._conn
        self._conn = None
        if conn is not None:
            await conn.close()

    async def send_frame(self, frame: WsFrame) -> None:
        """Encode and send a JSON client frame."""
        if self._conn is None:
            raise SessionError("ws client is not connected")
        encoded = encode_ws_frame(frame)
        try:
            await self._conn.send(encoded)
        except (WebSocketException, OSError) as exc:
            raise SessionError(f"ws connection closed: {exc}") from exc

    async def subscribe(
        self,
        *,
        req_id: int,
        scope: WsSubscribeScope,
        instruments: Sequence[int] | None = None,
        greeks: bool = False,
        orders: bool = False,
    ) -> None:
        """Send a ``subscribe`` frame."""
        await self.send_frame(
            build_subscribe(
                req_id=req_id,
                scope=scope,
                instruments=instruments,
                greeks=greeks,
                orders=orders,
            )
        )

    async def unsubscribe(
        self,
        *,
        req_id: int,
        scope: WsUnsubscribeScope,
        instruments: Sequence[int] | None = None,
    ) -> None:
        """Send an ``unsubscribe`` frame."""
        await self.send_frame(
            build_unsubscribe(req_id=req_id, scope=scope, instruments=instruments)
        )

    async def open_session(
        self,
        *,
        req_id: int,
        cod: WsCodMode = "accountDefault",
        takeover: bool = False,
    ) -> None:
        """Send an ``openSession`` frame."""
        await self.send_frame(build_open_session(req_id=req_id, cod=cod, takeover=takeover))

    async def close_session(self) -> None:
        """Send a ``closeSession`` frame."""
        await self.send_frame(build_close_session())

    async def set_position_mode(
        self,
        *,
        req_id: int,
        mode: PositionMode | WsPositionMode,
    ) -> None:
        """Send a ``setPositionMode`` frame."""
        await self.send_frame(build_set_position_mode(req_id=req_id, mode=mode))

    async def new_order(
        self,
        *,
        req_id: int,
        cl_ord_id: int,
        instrument: int,
        side: WsSide,
        qty: int,
        ord_type: WsOrdType,
        price: int,
        tif: WsTif,
        post_only: bool = False,
        reduce_only: bool = False,
        position_side: PositionSide | WsPositionSide | None = None,
        display_qty: int | str | None = None,
    ) -> None:
        """Send a ``newOrder`` frame."""
        await self.send_frame(
            build_new_order(
                req_id=req_id,
                cl_ord_id=cl_ord_id,
                instrument=instrument,
                side=side,
                qty=qty,
                ord_type=ord_type,
                price=price,
                tif=tif,
                post_only=post_only,
                reduce_only=reduce_only,
                position_side=position_side,
                display_qty=display_qty,
            )
        )

    async def mass_cancel(
        self,
        *,
        req_id: int,
        instrument: int | None = None,
        side: WsSide | None = None,
        triggers: bool = False,
    ) -> None:
        """Send a ``massCancel`` frame."""
        await self.send_frame(
            build_mass_cancel(
                req_id=req_id,
                instrument=instrument,
                side=side,
                triggers=triggers,
            )
        )

    async def cancel_order(
        self,
        *,
        req_id: int,
        by: WsOrderBy,
        order_id: int = 0,
        cl_ord_id: int = 0,
    ) -> None:
        """Send a ``cancelOrder`` frame."""
        await self.send_frame(
            build_cancel_order(req_id=req_id, by=by, order_id=order_id, cl_ord_id=cl_ord_id)
        )

    async def replace_order(
        self,
        *,
        req_id: int,
        by: WsOrderBy,
        price: int,
        qty: int,
        order_id: int = 0,
        cl_ord_id: int = 0,
    ) -> None:
        """Send a ``replaceOrder`` frame."""
        await self.send_frame(
            build_replace_order(
                req_id=req_id,
                by=by,
                price=price,
                qty=qty,
                order_id=order_id,
                cl_ord_id=cl_ord_id,
            )
        )

    async def report_replay_request(self, *, req_id: int, from_seq: int) -> None:
        """Send a ``reportReplayRequest`` frame."""
        await self.send_frame(build_report_replay_request(req_id=req_id, from_seq=from_seq))

    async def place_trigger(
        self,
        *,
        req_id: int,
        cl_ord_id: int,
        instrument: int,
        side: WsSide,
        qty: int,
        source: WsTriggerSource,
        op: WsTriggerOp,
        level: int,
        ord_type: WsOrdType,
        price: int,
        tif: WsTriggerTif,
        reduce_only: bool = False,
        oco: int = 0,
        position_side: PositionSide | WsPositionSide | None = None,
    ) -> None:
        """Send a ``placeTrigger`` frame.

        ``oco`` is a shared OCO group identifier across linked legs (``0`` if none), not a
        partner ``clOrdId``. Manually cancelling one leg does not cancel sibling legs.
        """
        await self.send_frame(
            build_place_trigger(
                req_id=req_id,
                cl_ord_id=cl_ord_id,
                instrument=instrument,
                side=side,
                qty=qty,
                source=source,
                op=op,
                level=level,
                ord_type=ord_type,
                price=price,
                tif=tif,
                reduce_only=reduce_only,
                oco=oco,
                position_side=position_side,
            )
        )

    async def cancel_trigger(self, *, req_id: int, cl_ord_id: int) -> None:
        """Send a ``cancelTrigger`` frame.

        A trigger can only be cancelled from the same session that placed it.
        """
        await self.send_frame(build_cancel_trigger(req_id=req_id, cl_ord_id=cl_ord_id))

    async def recv(self) -> WsFrame:
        """Receive and decode the next server frame."""
        if self._conn is None:
            raise SessionError("ws client is not connected")
        try:
            raw = await self._conn.recv()
        except (WebSocketException, OSError) as exc:
            raise SessionError(f"ws connection closed: {exc}") from exc
        return decode_ws_frame(raw)

    def __aiter__(self) -> AsyncIterator[WsFrame]:
        return self._iter_messages()

    async def _iter_messages(self) -> AsyncIterator[WsFrame]:
        while self._conn is not None:
            try:
                yield await self.recv()
            except SessionError:
                break
