# SPDX-License-Identifier: MIT
"""Composite trading actions and pure order planners for Xynthex (REST and WebSocket).

All monetary and discrete wire quantities use exact Python ``int`` (ticks and lots) with
zero floating-point arithmetic.

Important venue rules documented here and enforced across both REST and WebSocket helpers:

- A trigger can only be cancelled from the same session that placed it.
- ``oco`` is a shared OCO group identifier across linked legs (``0`` or omitted if none),
  not a partner ``clOrdId``. Manually cancelling one leg of an OCO pair does not cancel
  the other leg; only a firing leg causes the venue to cancel the rest of the OCO group.
- ``place_triggers_again`` is strictly opt-in and never runs automatically.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import partial
from typing import TYPE_CHECKING, Any

from xynthex.errors import ApiError, CodecError, ProtocolError
from xynthex.types import InstrumentKind, PositionMode, PositionSide

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from xynthex.rest import (
        JsonDict,
        RestClient,
        RestOrdType,
        RestPositionSide,
        RestSide,
        RestTif,
        RestTriggerOp,
        RestTriggerSource,
    )
    from xynthex.ws import WsClient, WsFrame, WsPositionMode, WsTriggerTif

_OVERSIZE_DETAIL: str = (
    "position exceeds max order size; close from ticket or enable split_oversize"
)

_INGRESS_FULL_STATUS_CODE: int = 503
_INGRESS_FULL_REASON_PREFIX: str = "IngressFull"
DEFAULT_READ_RETRY_TIMEOUT: float = 5.0
DEFAULT_READ_RETRY_INITIAL_DELAY: float = 0.2
DEFAULT_READ_RETRY_MAX_DELAY: float = 1.0

_WS_ORDER_REPLY_TYPES: frozenset[str] = frozenset({"orderAccepted", "orderRejected", "edgeReject"})
_WS_MASS_CANCEL_REPLY_TYPES: frozenset[str] = frozenset(
    {"massCancelReport", "massCancelRejected", "edgeReject"}
)
_WS_CANCEL_ORDER_REPLY_TYPES: frozenset[str] = frozenset(
    {"orderDone", "cancelRejected", "edgeReject"}
)
_WS_PLACE_TRIGGER_REPLY_TYPES: frozenset[str] = frozenset(
    {"triggerAccepted", "triggerRejected", "edgeReject"}
)
_WS_CANCEL_TRIGGER_REPLY_TYPES: frozenset[str] = frozenset(
    {"triggerCancelled", "triggerRejected", "triggerCancelRejected", "edgeReject"}
)
_WS_POSITION_MODE_REPLY_TYPES: frozenset[str] = frozenset(
    {"positionModeChanged", "positionModeRejected", "edgeReject"}
)


class CloseSkipReason(StrEnum):
    """Reason why a position was skipped during close planning."""

    FLAT_POSITION = "flat_position"
    UNKNOWN_INSTRUMENT = "unknown_instrument"
    SPOT_INSTRUMENT = "spot_instrument"
    EXCEEDS_MAX_QTY = "exceeds_max_qty"


@dataclass(frozen=True, slots=True)
class PositionInfo:
    """Minimal position snapshot required for close planning."""

    instrument: int
    lots: int
    position_side: PositionSide | None = None
    position_id: str | None = None

    @property
    def key(self) -> tuple[int, PositionSide | None]:
        """Return the hedge-safe position key ``(instrument, position_side)``."""
        return (self.instrument, self.position_side)


@dataclass(frozen=True, slots=True)
class InstrumentMeta:
    """Minimal instrument metadata required for close planning."""

    instrument: int
    symbol: str
    kind: InstrumentKind | str
    min_qty: int = 0
    max_qty: int = 0


@dataclass(frozen=True, slots=True)
class OpenOrderInfo:
    """Minimal open order record required for multi-session cancel-all planning."""

    order_id: int
    session: int
    instrument: int
    cl_ord_id: int = 0
    position_side: PositionSide | None = None
    display_qty: int | None = None


@dataclass(frozen=True, slots=True)
class CloseOrderTicket:
    """A single reduce-only market order ticket produced by close planning."""

    instrument: int
    side: RestSide
    qty: int
    reduce_only: bool = True
    position_side: PositionSide | None = None


@dataclass(frozen=True, slots=True)
class SkippedPosition:
    """A position that could not or should not be closed automatically."""

    instrument: int
    symbol: str | None
    lots: int
    reason: CloseSkipReason
    detail: str
    position_side: PositionSide | None = None


@dataclass(frozen=True, slots=True)
class CloseAllPlan:
    """Deterministic output of :func:`plan_close_all`."""

    tickets: tuple[CloseOrderTicket, ...]
    skipped: tuple[SkippedPosition, ...]


@dataclass(frozen=True, slots=True)
class TriggerTicket:
    """A protocol-agnostic conditional trigger specification."""

    instrument: int
    side: RestSide
    qty: int
    source: RestTriggerSource
    op: RestTriggerOp
    level: int
    ord_type: RestOrdType = "market"
    price: int = 0
    tif: RestTif | None = None
    reduce_only: bool = True
    position_side: PositionSide | None = None


@dataclass(frozen=True, slots=True)
class TpSlRequest:
    """Input parameters for :func:`build_tp_sl_tickets` and ``place_tp_sl``."""

    instrument: int
    position_lots: int
    tp_level: int | None = None
    sl_level: int | None = None
    source: RestTriggerSource = "mark"
    qty: int | None = None
    max_qty: int | None = None
    position_side: PositionSide | None = None


@dataclass(frozen=True, slots=True)
class OrderSubmission:
    """Record of an accepted or pending order submission."""

    cl_ord_id: int
    ticket: CloseOrderTicket
    response: dict[str, Any]


@dataclass(frozen=True, slots=True)
class OrderFailure:
    """Record of a rejected or failed order submission."""

    cl_ord_id: int
    ticket: CloseOrderTicket
    reason: str


@dataclass(frozen=True, slots=True)
class ClosePositionResult:
    """Outcome of ``close_position``."""

    sent: tuple[OrderSubmission, ...]
    skipped: SkippedPosition | None
    failures: tuple[OrderFailure, ...]


@dataclass(frozen=True, slots=True)
class CloseAllResult:
    """Outcome of ``close_all_positions``."""

    sent: tuple[OrderSubmission, ...]
    skipped: tuple[SkippedPosition, ...]
    failures: tuple[OrderFailure, ...]


@dataclass(frozen=True, slots=True)
class CancelFailure:
    """Record of a failed cancel request during ``cancel_all_orders``."""

    order_id: int | None
    reason: str


@dataclass(frozen=True, slots=True)
class CancelAllResult:
    """Outcome of ``cancel_all_orders`` across own and other sessions."""

    mass_cancelled_count: int
    own_session_orders: tuple[int, ...]
    individual_cancelled: tuple[int, ...]
    failures: tuple[CancelFailure, ...]


@dataclass(frozen=True, slots=True)
class PlacedTrigger:
    """Record of an accepted trigger placement."""

    cl_ord_id: int
    oco: int
    ticket: TriggerTicket
    response: dict[str, Any]


@dataclass(frozen=True, slots=True)
class RejectedTrigger:
    """Record of a rejected trigger placement."""

    cl_ord_id: int
    ticket: TriggerTicket
    reason: str


@dataclass(frozen=True, slots=True)
class TpSlResult:
    """Outcome of ``place_tp_sl`` including any automatic OCO rollback."""

    oco_group: int
    placed: tuple[PlacedTrigger, ...]
    rolled_back: tuple[int, ...]
    rejected_leg: RejectedTrigger | None
    rollback_errors: tuple[tuple[int, str], ...]


@dataclass(frozen=True, slots=True)
class ReplaceTriggersResult:
    """Outcome of ``replace_triggers`` (place-new-first, cancel-old-on-success)."""

    oco_group: int
    placed_new: tuple[PlacedTrigger, ...]
    cancelled_old: tuple[int, ...]
    old_kept: bool
    rejected_reason: str | None
    rollback_errors: tuple[tuple[int, str], ...]
    cancel_old_errors: tuple[tuple[int, str], ...]


@dataclass(frozen=True, slots=True)
class PlaceAgainGroupResult:
    """Per-group outcome of ``place_triggers_again``."""

    group_index: int
    oco_group: int
    placed_cl_ord_ids: tuple[int, ...]
    rolled_back: tuple[int, ...]
    reason: str | None
    rollback_errors: tuple[tuple[int, str], ...]


def _parse_int(value: object, field: str) -> int:
    if isinstance(value, bool):
        raise CodecError(f"field {field} must be an integer, got bool")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if stripped and (
            stripped.isdigit() or (stripped.startswith("-") and stripped[1:].isdigit())
        ):
            return int(stripped)
    raise CodecError(f"field {field} must be an integer or decimal string, got {value!r}")


def _coerce_position_side(value: object) -> PositionSide | None:
    if value is None:
        return None
    if isinstance(value, PositionSide):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered == "long":
            return PositionSide.LONG
        if lowered == "short":
            return PositionSide.SHORT
    raise CodecError(f"invalid positionSide: {value!r} (expected 'long' or 'short')")


def _coerce_position(raw: PositionInfo | Mapping[str, Any]) -> PositionInfo:
    if isinstance(raw, PositionInfo):
        return raw
    if "instrument" not in raw or "lots" not in raw:
        raise CodecError("position mapping requires 'instrument' and 'lots'")
    pos_side_raw = raw.get("position_side", raw.get("positionSide"))
    pos_id_raw = raw.get("position_id", raw.get("positionId"))
    return PositionInfo(
        instrument=_parse_int(raw["instrument"], "instrument"),
        lots=_parse_int(raw["lots"], "lots"),
        position_side=_coerce_position_side(pos_side_raw),
        position_id=str(pos_id_raw) if pos_id_raw is not None else None,
    )


def _coerce_instrument(raw: InstrumentMeta | Mapping[str, Any]) -> InstrumentMeta:
    if isinstance(raw, InstrumentMeta):
        return raw
    if "instrument" not in raw or "kind" not in raw:
        raise CodecError("instrument mapping requires 'instrument' and 'kind'")
    min_raw = raw.get("min_qty", raw.get("minQty", 0))
    max_raw = raw.get("max_qty", raw.get("maxQty", 0))
    raw_kind = raw["kind"]
    if isinstance(raw_kind, InstrumentKind):
        kind: InstrumentKind | str = raw_kind
    elif isinstance(raw_kind, str):
        kind = raw_kind
    else:
        raise CodecError(f"invalid instrument kind: {raw_kind!r}")
    return InstrumentMeta(
        instrument=_parse_int(raw["instrument"], "instrument"),
        symbol=str(raw.get("symbol", "")),
        kind=kind,
        min_qty=_parse_int(min_raw, "minQty") if min_raw is not None else 0,
        max_qty=_parse_int(max_raw, "maxQty") if max_raw is not None else 0,
    )


def _coerce_open_order(raw: OpenOrderInfo | Mapping[str, Any]) -> OpenOrderInfo:
    if isinstance(raw, OpenOrderInfo):
        return raw
    order_id_raw = raw.get("order_id", raw.get("orderId"))
    if order_id_raw is None or "session" not in raw or "instrument" not in raw:
        raise CodecError("open order mapping requires 'orderId', 'session', and 'instrument'")
    cl_raw = raw.get("cl_ord_id", raw.get("clOrdId", 0))
    pos_side_raw = raw.get("position_side", raw.get("positionSide"))
    disp_raw = raw.get("display_qty", raw.get("displayQty"))
    return OpenOrderInfo(
        order_id=_parse_int(order_id_raw, "orderId"),
        session=_parse_int(raw["session"], "session"),
        instrument=_parse_int(raw["instrument"], "instrument"),
        cl_ord_id=_parse_int(cl_raw, "clOrdId") if cl_raw is not None else 0,
        position_side=_coerce_position_side(pos_side_raw),
        display_qty=_parse_int(disp_raw, "displayQty") if disp_raw is not None else None,
    )


def _is_spot_kind(kind: InstrumentKind | str) -> bool:
    if isinstance(kind, InstrumentKind):
        return kind == InstrumentKind.SPOT
    return kind.strip().lower() == "spot"


def _build_instrument_map(
    instruments: Mapping[int, InstrumentMeta | Mapping[str, Any]]
    | Sequence[InstrumentMeta | Mapping[str, Any]],
) -> dict[int, InstrumentMeta]:
    result: dict[int, InstrumentMeta] = {}
    if isinstance(instruments, dict) or hasattr(instruments, "items"):
        mapping_obj: Mapping[int, InstrumentMeta | Mapping[str, Any]] = instruments  # type: ignore[assignment]
        for key, value in mapping_obj.items():
            meta = _coerce_instrument(value)
            result[int(key)] = meta
    else:
        for item in instruments:
            meta = _coerce_instrument(item)
            result[meta.instrument] = meta
    return result


def plan_close_position(
    position: PositionInfo | Mapping[str, Any],
    instrument_meta: InstrumentMeta | Mapping[str, Any] | None,
    *,
    split_oversize: bool = False,
) -> tuple[tuple[CloseOrderTicket, ...], SkippedPosition | None]:
    """Plan reduce-only market order ticket(s) to close a single position.

    Pure, deterministic, exact-integer planner shared by REST and WebSocket actions:

    - Flat positions (``lots == 0``) are skipped with :attr:`CloseSkipReason.FLAT_POSITION`.
    - Missing instrument metadata is skipped with :attr:`CloseSkipReason.UNKNOWN_INSTRUMENT`.
    - Spot instruments are skipped with :attr:`CloseSkipReason.SPOT_INSTRUMENT`.
    - Dust positions (``abs(lots) < min_qty``) are allowed because the venue admits
      market reduce-only dust closes.
    - Oversize positions (``max_qty > 0`` and ``abs(lots) > max_qty``) are skipped with
      :attr:`CloseSkipReason.EXCEEDS_MAX_QTY` unless ``split_oversize=True``, in which case
      the close is split into ``max_qty`` chunks plus any positive remainder.
    """
    pos = _coerce_position(position)
    meta = _coerce_instrument(instrument_meta) if instrument_meta is not None else None
    symbol = meta.symbol if meta is not None else None

    if pos.lots == 0:
        return (), SkippedPosition(
            instrument=pos.instrument,
            symbol=symbol,
            lots=0,
            reason=CloseSkipReason.FLAT_POSITION,
            detail="position is flat",
            position_side=pos.position_side,
        )

    if meta is None:
        return (), SkippedPosition(
            instrument=pos.instrument,
            symbol=None,
            lots=pos.lots,
            reason=CloseSkipReason.UNKNOWN_INSTRUMENT,
            detail="instrument metadata not found",
            position_side=pos.position_side,
        )

    if _is_spot_kind(meta.kind):
        return (), SkippedPosition(
            instrument=pos.instrument,
            symbol=meta.symbol,
            lots=pos.lots,
            reason=CloseSkipReason.SPOT_INSTRUMENT,
            detail="spot instruments are excluded from derivative position closes",
            position_side=pos.position_side,
        )

    side: RestSide = "sell" if pos.lots > 0 else "buy"
    size = abs(pos.lots)

    if meta.max_qty > 0 and size > meta.max_qty:
        if not split_oversize:
            return (), SkippedPosition(
                instrument=pos.instrument,
                symbol=meta.symbol,
                lots=pos.lots,
                reason=CloseSkipReason.EXCEEDS_MAX_QTY,
                detail=_OVERSIZE_DETAIL,
                position_side=pos.position_side,
            )
        full_chunks, remainder = divmod(size, meta.max_qty)
        tickets = [
            CloseOrderTicket(
                instrument=pos.instrument,
                side=side,
                qty=meta.max_qty,
                reduce_only=True,
                position_side=pos.position_side,
            )
            for _ in range(full_chunks)
        ]
        if remainder > 0:
            tickets.append(
                CloseOrderTicket(
                    instrument=pos.instrument,
                    side=side,
                    qty=remainder,
                    reduce_only=True,
                    position_side=pos.position_side,
                )
            )
        return tuple(tickets), None

    return (
        CloseOrderTicket(
            instrument=pos.instrument,
            side=side,
            qty=size,
            reduce_only=True,
            position_side=pos.position_side,
        ),
    ), None


def plan_close_all(
    positions: Sequence[PositionInfo | Mapping[str, Any]],
    instruments: Mapping[int, InstrumentMeta | Mapping[str, Any]]
    | Sequence[InstrumentMeta | Mapping[str, Any]],
    *,
    instrument_filter: int | None = None,
    position_side_filter: PositionSide | RestPositionSide | None = None,
    split_oversize: bool = False,
) -> CloseAllPlan:
    """Plan reduce-only market order tickets across a list of positions."""
    inst_map = _build_instrument_map(instruments)
    target_side = _coerce_position_side(position_side_filter)
    tickets: list[CloseOrderTicket] = []
    skipped: list[SkippedPosition] = []

    for raw_pos in positions:
        pos = _coerce_position(raw_pos)
        if instrument_filter is not None and pos.instrument != instrument_filter:
            continue
        if target_side is not None and pos.position_side != target_side:
            continue
        pos_tickets, pos_skip = plan_close_position(
            pos,
            inst_map.get(pos.instrument),
            split_oversize=split_oversize,
        )
        tickets.extend(pos_tickets)
        if pos_skip is not None:
            skipped.append(pos_skip)

    return CloseAllPlan(tickets=tuple(tickets), skipped=tuple(skipped))


def build_tp_sl_tickets(request: TpSlRequest) -> tuple[TriggerTicket, ...]:
    """Build 1 or 2 reduce-only market :class:`TriggerTicket` legs for TP/SL protection.

    Long positions (``position_lots > 0``) close with ``side="sell"``, TP ``atOrAbove``,
    SL ``atOrBelow``. Short positions (``position_lots < 0``) close with ``side="buy"``,
    TP ``atOrBelow``, SL ``atOrAbove``. TP is returned first when both legs are requested.
    """
    if request.position_lots == 0:
        raise CodecError("no position to protect")
    if request.tp_level is None and request.sl_level is None:
        raise CodecError("at least one of tp_level or sl_level is required")
    if request.tp_level is not None and request.tp_level <= 0:
        raise CodecError(f"tp_level must be positive, got {request.tp_level}")
    if request.sl_level is not None and request.sl_level <= 0:
        raise CodecError(f"sl_level must be positive, got {request.sl_level}")

    pos_size = abs(request.position_lots)
    qty = pos_size if request.qty is None else request.qty
    if qty <= 0 or qty > pos_size:
        raise CodecError(f"trigger qty {qty} must be in 1..={pos_size}")
    if request.max_qty is not None and request.max_qty > 0 and qty > request.max_qty:
        raise CodecError(f"trigger qty {qty} exceeds max_qty {request.max_qty}")

    if request.position_lots > 0:
        side: RestSide = "sell"
        tp_op: RestTriggerOp = "atOrAbove"
        sl_op: RestTriggerOp = "atOrBelow"
    else:
        side = "buy"
        tp_op = "atOrBelow"
        sl_op = "atOrAbove"

    tickets: list[TriggerTicket] = []
    if request.tp_level is not None:
        tickets.append(
            TriggerTicket(
                instrument=request.instrument,
                side=side,
                qty=qty,
                source=request.source,
                op=tp_op,
                level=request.tp_level,
                ord_type="market",
                price=0,
                tif=None,
                reduce_only=True,
                position_side=request.position_side,
            )
        )
    if request.sl_level is not None:
        tickets.append(
            TriggerTicket(
                instrument=request.instrument,
                side=side,
                qty=qty,
                source=request.source,
                op=sl_op,
                level=request.sl_level,
                ord_type="market",
                price=0,
                tif=None,
                reduce_only=True,
                position_side=request.position_side,
            )
        )
    return tuple(tickets)


def _validate_replace_tickets(new_tickets: Sequence[TriggerTicket]) -> tuple[TriggerTicket, ...]:
    tickets = tuple(new_tickets)
    if len(tickets) not in (1, 2):
        raise CodecError(f"replace_triggers requires 1 or 2 new triggers, got {len(tickets)}")
    for idx, ticket in enumerate(tickets):
        if not ticket.reduce_only:
            raise CodecError(
                f"replace_triggers requires reduce_only=True on every new trigger (index {idx})"
            )
    return tickets


def _extract_rest_rejection(resp: JsonDict) -> str | None:
    if resp.get("outcome") == "rejected":
        return str(resp.get("reason", "rejected"))
    return None


class RestTrading:
    """Composite trading actions built on top of :class:`~xynthex.rest.RestClient`.

    Notes:
    - Market orders over REST omit ``price`` and ``tif`` (per OpenAPI).
    - Market child triggers over REST omit ``price`` and ``tif``.
    - A trigger can only be cancelled from the same session that placed it.
    - Manually cancelling one leg of an OCO pair does not cancel the other leg.
    - :meth:`place_triggers_again` is strictly opt-in and never runs automatically.
    """

    def __init__(
        self,
        rest: RestClient,
        *,
        start_cl_ord_id: int = 1,
        read_retry_timeout: float = DEFAULT_READ_RETRY_TIMEOUT,
        read_retry_initial_delay: float = DEFAULT_READ_RETRY_INITIAL_DELAY,
        read_retry_max_delay: float = DEFAULT_READ_RETRY_MAX_DELAY,
    ) -> None:
        if start_cl_ord_id < 1:
            raise CodecError(f"start_cl_ord_id must be positive, got {start_cl_ord_id}")
        if read_retry_timeout < 0:
            raise CodecError(f"read_retry_timeout must be non-negative, got {read_retry_timeout}")
        if read_retry_initial_delay <= 0:
            raise CodecError(
                f"read_retry_initial_delay must be positive, got {read_retry_initial_delay}"
            )
        if read_retry_max_delay <= 0:
            raise CodecError(f"read_retry_max_delay must be positive, got {read_retry_max_delay}")
        self._rest = rest
        self._next_cl_ord_id = start_cl_ord_id
        self._read_retry_timeout = read_retry_timeout
        self._read_retry_initial_delay = read_retry_initial_delay
        self._read_retry_max_delay = read_retry_max_delay

    @staticmethod
    def _is_retryable_ingress_full(exc: ApiError) -> bool:
        return exc.status_code == _INGRESS_FULL_STATUS_CODE and exc.reason.startswith(
            _INGRESS_FULL_REASON_PREFIX
        )

    async def _retry_read[T](self, call: Callable[[], Awaitable[T]]) -> T:
        deadline = time.monotonic() + self._read_retry_timeout
        delay = min(self._read_retry_initial_delay, self._read_retry_max_delay)
        while True:
            try:
                return await call()
            except ApiError as exc:
                if not self._is_retryable_ingress_full(exc):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                await asyncio.sleep(min(delay, remaining))
                delay = min(delay * 2, self._read_retry_max_delay)

    @property
    def rest(self) -> RestClient:
        """Return the underlying :class:`~xynthex.rest.RestClient`."""
        return self._rest

    def next_cl_ord_id(self) -> int:
        """Allocate and return the next monotonic positive ``clOrdId``."""
        cid = self._next_cl_ord_id
        self._next_cl_ord_id += 1
        return cid

    async def _fetch_all_positions(self, *, instrument: int | None = None) -> list[JsonDict]:
        rows: list[JsonDict] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        while True:
            resp = await self._retry_read(
                partial(self._rest.positions, instrument=instrument, cursor=cursor)
            )
            page = resp.get("positions", [])
            if isinstance(page, list):
                rows.extend(item for item in page if isinstance(item, dict))
            next_cursor = resp.get("next")
            if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return rows

    async def _submit_close_tickets(
        self,
        tickets: Sequence[CloseOrderTicket],
    ) -> tuple[tuple[OrderSubmission, ...], tuple[OrderFailure, ...]]:
        sent: list[OrderSubmission] = []
        failures: list[OrderFailure] = []
        for ticket in tickets:
            cid = self.next_cl_ord_id()
            try:
                resp = await self._rest.place_order(
                    cl_ord_id=cid,
                    instrument=ticket.instrument,
                    side=ticket.side,
                    qty=ticket.qty,
                    ord_type="market",
                    price=None,
                    tif=None,
                    reduce_only=ticket.reduce_only,
                    position_side=ticket.position_side,
                )
            except ApiError as exc:
                failures.append(OrderFailure(cl_ord_id=cid, ticket=ticket, reason=exc.reason))
                continue
            rejected = _extract_rest_rejection(resp)
            if rejected is not None:
                failures.append(OrderFailure(cl_ord_id=cid, ticket=ticket, reason=rejected))
            else:
                sent.append(OrderSubmission(cl_ord_id=cid, ticket=ticket, response=resp))
        return tuple(sent), tuple(failures)

    async def close_position(
        self,
        instrument: int,
        *,
        position_side: PositionSide | RestPositionSide | None = None,
        position: PositionInfo | Mapping[str, Any] | None = None,
        instrument_meta: InstrumentMeta | Mapping[str, Any] | None = None,
        split_oversize: bool = False,
    ) -> ClosePositionResult:
        """Close a single instrument position (or hedge leg) with reduce-only market order(s).

        If ``position`` or ``instrument_meta`` is omitted, it is fetched via REST.
        Market orders omit ``price`` and ``tif`` per the Xynthex REST OpenAPI contract.
        In hedge mode, pass ``position_side`` (or a ``position`` carrying ``positionSide``)
        when both legs of ``instrument`` are open.
        """
        target_side = _coerce_position_side(position_side)
        pos_input: PositionInfo | Mapping[str, Any]
        if position is not None:
            coerced = _coerce_position(position)
            if target_side is not None and coerced.position_side is None:
                pos_input = PositionInfo(
                    instrument=coerced.instrument,
                    lots=coerced.lots,
                    position_side=target_side,
                    position_id=coerced.position_id,
                )
            else:
                pos_input = coerced
        else:
            rows = await self._fetch_all_positions(instrument=instrument)
            coerced_rows = [
                _coerce_position(r)
                for r in rows
                if _parse_int(r.get("instrument", -1), "instrument") == instrument
            ]
            by_key: dict[tuple[int, PositionSide | None], PositionInfo] = {
                p.key: p for p in coerced_rows
            }
            if target_side is not None:
                matched = by_key.get((instrument, target_side))
                pos_input = (
                    matched
                    if matched is not None
                    else PositionInfo(instrument=instrument, lots=0, position_side=target_side)
                )
            elif len(by_key) == 0:
                pos_input = PositionInfo(instrument=instrument, lots=0)
            elif len(by_key) == 1:
                pos_input = next(iter(by_key.values()))
            elif (instrument, None) in by_key:
                pos_input = by_key[(instrument, None)]
            else:
                raise CodecError(
                    f"multiple hedge legs open for instrument {instrument}; specify position_side"
                )

        meta_input: InstrumentMeta | Mapping[str, Any] | None
        if instrument_meta is not None:
            meta_input = instrument_meta
        else:
            try:
                inst_resp = await self._retry_read(partial(self._rest.instrument, instrument))
            except ApiError as exc:
                if exc.status_code == 404:
                    meta_input = None
                else:
                    raise
            else:
                inner = inst_resp.get("instrument")
                meta_input = inner if isinstance(inner, Mapping) else inst_resp

        tickets, skipped = plan_close_position(
            pos_input,
            meta_input,
            split_oversize=split_oversize,
        )
        if skipped is not None:
            return ClosePositionResult(sent=(), skipped=skipped, failures=())

        sent, failures = await self._submit_close_tickets(tickets)
        return ClosePositionResult(sent=sent, skipped=None, failures=failures)

    async def close_all_positions(
        self,
        *,
        instrument_filter: int | None = None,
        split_oversize: bool = False,
        positions: Sequence[PositionInfo | Mapping[str, Any]] | None = None,
        instruments: Mapping[int, InstrumentMeta | Mapping[str, Any]]
        | Sequence[InstrumentMeta | Mapping[str, Any]]
        | None = None,
    ) -> CloseAllResult:
        """Close all open derivative positions (optionally filtered by instrument)."""
        pos_list: Sequence[PositionInfo | Mapping[str, Any]]
        if positions is not None:
            pos_list = positions
        else:
            pos_list = await self._fetch_all_positions(instrument=instrument_filter)

        inst_source: (
            Mapping[int, InstrumentMeta | Mapping[str, Any]]
            | Sequence[InstrumentMeta | Mapping[str, Any]]
        )
        if instruments is not None:
            inst_source = instruments
        else:
            inst_resp = await self._retry_read(self._rest.instruments)
            raw_insts = inst_resp.get("instruments", [])
            inst_source = (
                [i for i in raw_insts if isinstance(i, dict)] if isinstance(raw_insts, list) else []
            )

        plan = plan_close_all(
            pos_list,
            inst_source,
            instrument_filter=instrument_filter,
            split_oversize=split_oversize,
        )
        sent, failures = await self._submit_close_tickets(plan.tickets)
        return CloseAllResult(sent=sent, skipped=plan.skipped, failures=failures)

    async def cancel_all_orders(
        self,
        *,
        instrument: int | None = None,
        triggers: bool = False,
    ) -> CancelAllResult:
        """Cancel all open account orders across own and other sessions.

        Orders belonging to the current REST session are cancelled with a single
        ``DELETE /api/v1/orders`` mass cancel. Orders belonging to other sessions are
        cancelled individually via ``DELETE /api/v1/orders/{orderId}``.
        """
        orders_resp = await self._retry_read(self._rest.orders)
        session_resp = await self._retry_read(self._rest.session)
        raw_session = session_resp.get("session")
        my_session: int | None = (
            _parse_int(raw_session, "session") if raw_session is not None else None
        )

        raw_orders = orders_resp.get("orders", [])
        open_orders = [
            _coerce_open_order(item)
            for item in (raw_orders if isinstance(raw_orders, list) else [])
            if isinstance(item, dict)
        ]
        if instrument is not None:
            open_orders = [o for o in open_orders if o.instrument == instrument]

        own_orders = [o for o in open_orders if my_session is not None and o.session == my_session]
        other_orders = [o for o in open_orders if my_session is None or o.session != my_session]

        mass_cancelled_count = 0
        individual_cancelled: list[int] = []
        failures: list[CancelFailure] = []

        if own_orders:
            try:
                mc_resp = await self._rest.mass_cancel_orders(
                    instrument=instrument,
                    triggers=triggers,
                )
            except ApiError as exc:
                failures.append(CancelFailure(order_id=None, reason=exc.reason))
            else:
                rejected = _extract_rest_rejection(mc_resp)
                if rejected is not None:
                    failures.append(CancelFailure(order_id=None, reason=rejected))
                else:
                    raw_count = mc_resp.get("orders", 0)
                    mass_cancelled_count = (
                        _parse_int(raw_count, "orders") if raw_count is not None else 0
                    )

        for order in other_orders:
            try:
                resp = await self._rest.cancel_order_by_id(order.order_id)
            except ApiError as exc:
                failures.append(CancelFailure(order_id=order.order_id, reason=exc.reason))
                continue
            rejected = _extract_rest_rejection(resp)
            if rejected is not None:
                failures.append(CancelFailure(order_id=order.order_id, reason=rejected))
            else:
                individual_cancelled.append(order.order_id)

        return CancelAllResult(
            mass_cancelled_count=mass_cancelled_count,
            own_session_orders=tuple(o.order_id for o in own_orders),
            individual_cancelled=tuple(individual_cancelled),
            failures=tuple(failures),
        )

    async def _place_one_trigger(
        self,
        *,
        cl_ord_id: int,
        ticket: TriggerTicket,
        oco: int | None,
    ) -> tuple[PlacedTrigger | None, RejectedTrigger | None]:
        price = None if ticket.ord_type == "market" else ticket.price
        tif = None if ticket.ord_type == "market" else ticket.tif
        oco_arg = oco if oco is not None and oco > 0 else None
        try:
            resp = await self._rest.place_trigger(
                cl_ord_id=cl_ord_id,
                instrument=ticket.instrument,
                side=ticket.side,
                qty=ticket.qty,
                source=ticket.source,
                op=ticket.op,
                level=ticket.level,
                ord_type=ticket.ord_type,
                price=price,
                tif=tif,
                reduce_only=ticket.reduce_only,
                oco=oco_arg,
                position_side=ticket.position_side,
            )
        except ApiError as exc:
            return None, RejectedTrigger(cl_ord_id=cl_ord_id, ticket=ticket, reason=exc.reason)
        rejected = _extract_rest_rejection(resp)
        if rejected is not None:
            return None, RejectedTrigger(cl_ord_id=cl_ord_id, ticket=ticket, reason=rejected)
        return (
            PlacedTrigger(
                cl_ord_id=cl_ord_id,
                oco=oco_arg or 0,
                ticket=ticket,
                response=resp,
            ),
            None,
        )

    async def _cancel_one_trigger(self, cl_ord_id: int) -> str | None:
        try:
            resp = await self._rest.cancel_trigger(cl_ord_id)
        except ApiError as exc:
            return exc.reason
        return _extract_rest_rejection(resp)

    async def _place_trigger_group(self, tickets: tuple[TriggerTicket, ...]) -> TpSlResult:
        if len(tickets) == 1:
            cid1 = self.next_cl_ord_id()
            placed1, rejected1 = await self._place_one_trigger(
                cl_ord_id=cid1,
                ticket=tickets[0],
                oco=None,
            )
            if rejected1 is not None or placed1 is None:
                return TpSlResult(
                    oco_group=0,
                    placed=(),
                    rolled_back=(),
                    rejected_leg=rejected1,
                    rollback_errors=(),
                )
            return TpSlResult(
                oco_group=0,
                placed=(placed1,),
                rolled_back=(),
                rejected_leg=None,
                rollback_errors=(),
            )

        cid1 = self.next_cl_ord_id()
        cid2 = self.next_cl_ord_id()
        oco_group = cid1

        placed1, rejected1 = await self._place_one_trigger(
            cl_ord_id=cid1,
            ticket=tickets[0],
            oco=oco_group,
        )
        if rejected1 is not None or placed1 is None:
            return TpSlResult(
                oco_group=oco_group,
                placed=(),
                rolled_back=(),
                rejected_leg=rejected1,
                rollback_errors=(),
            )

        placed2, rejected2 = await self._place_one_trigger(
            cl_ord_id=cid2,
            ticket=tickets[1],
            oco=oco_group,
        )
        if rejected2 is not None or placed2 is None:
            cancel_err = await self._cancel_one_trigger(cid1)
            if cancel_err is None:
                return TpSlResult(
                    oco_group=oco_group,
                    placed=(),
                    rolled_back=(cid1,),
                    rejected_leg=rejected2,
                    rollback_errors=(),
                )
            return TpSlResult(
                oco_group=oco_group,
                placed=(placed1,),
                rolled_back=(),
                rejected_leg=rejected2,
                rollback_errors=((cid1, cancel_err),),
            )

        return TpSlResult(
            oco_group=oco_group,
            placed=(placed1, placed2),
            rolled_back=(),
            rejected_leg=None,
            rollback_errors=(),
        )

    async def place_tp_sl(self, request: TpSlRequest) -> TpSlResult:
        """Place 1 or 2 TP/SL conditional triggers over REST.

        For a 2-leg TP+SL pair, both legs share ``oco = first_cl_ord_id``. If leg 2 is
        rejected after leg 1 is accepted, leg 1 is automatically cancelled via
        ``cancel_trigger``. Note that manually cancelling one leg later does not cancel
        the other leg, and a trigger can only be cancelled from the session that placed it.
        """
        tickets = build_tp_sl_tickets(request)
        return await self._place_trigger_group(tickets)

    async def replace_triggers(
        self,
        *,
        old_cl_ord_ids: Sequence[int],
        new_tickets: Sequence[TriggerTicket],
    ) -> ReplaceTriggersResult:
        """Safely replace existing triggers by placing new reduce-only triggers first.

        Old triggers are cancelled via ``cancel_trigger`` only if all new triggers are
        accepted. If any new trigger is rejected, any accepted sibling new leg is rolled
        back and all old triggers are left untouched. Only triggers placed by this session
        can be cancelled.
        """
        validated = _validate_replace_tickets(new_tickets)
        placed_res = await self._place_trigger_group(validated)
        if placed_res.rejected_leg is not None:
            return ReplaceTriggersResult(
                oco_group=placed_res.oco_group,
                placed_new=placed_res.placed,
                cancelled_old=(),
                old_kept=True,
                rejected_reason=placed_res.rejected_leg.reason,
                rollback_errors=placed_res.rollback_errors,
                cancel_old_errors=(),
            )

        cancelled_old: list[int] = []
        cancel_old_errors: list[tuple[int, str]] = []
        for old_id in old_cl_ord_ids:
            err = await self._cancel_one_trigger(old_id)
            if err is None:
                cancelled_old.append(old_id)
            else:
                cancel_old_errors.append((old_id, err))

        return ReplaceTriggersResult(
            oco_group=placed_res.oco_group,
            placed_new=placed_res.placed,
            cancelled_old=tuple(cancelled_old),
            old_kept=False,
            rejected_reason=None,
            rollback_errors=(),
            cancel_old_errors=tuple(cancel_old_errors),
        )

    async def place_triggers_again(
        self,
        groups: Sequence[Sequence[TriggerTicket]],
    ) -> tuple[PlaceAgainGroupResult, ...]:
        """Explicitly re-place one or more trigger groups with fresh ``clOrdId`` values.

        This action is strictly opt-in and must only be invoked by an explicit user call.
        Each group must contain 1 trigger (lone) or 2 triggers (OCO pair). Invalid group
        sizes and per-group rejections are recorded without stopping remaining groups.
        """
        results: list[PlaceAgainGroupResult] = []
        for idx, group in enumerate(groups):
            tickets = tuple(group)
            if len(tickets) not in (1, 2):
                results.append(
                    PlaceAgainGroupResult(
                        group_index=idx,
                        oco_group=0,
                        placed_cl_ord_ids=(),
                        rolled_back=(),
                        reason="not a single trigger or a pair",
                        rollback_errors=(),
                    )
                )
                continue
            res = await self._place_trigger_group(tickets)
            results.append(
                PlaceAgainGroupResult(
                    group_index=idx,
                    oco_group=res.oco_group,
                    placed_cl_ord_ids=tuple(p.cl_ord_id for p in res.placed),
                    rolled_back=res.rolled_back,
                    reason=res.rejected_leg.reason if res.rejected_leg is not None else None,
                    rollback_errors=res.rollback_errors,
                )
            )
        return tuple(results)


class WsTrading:
    """Composite trading actions built on top of :class:`~xynthex.ws.WsClient`.

    Notes:
    - Market orders over WebSocket send ``price="0"`` and ``tif="ioc"``.
    - Market child triggers over WebSocket send ``price="0"`` and ``tif=""``.
    - A trigger can only be cancelled from the same session that placed it.
    - Manually cancelling one leg of an OCO pair does not cancel the other leg.
    - :meth:`place_triggers_again` is strictly opt-in and never runs automatically.
    """

    def __init__(
        self,
        ws: WsClient,
        *,
        start_req_id: int = 1,
        start_cl_ord_id: int = 1,
        reply_timeout: float = 5.0,
        on_unmatched_frame: Callable[[WsFrame], None] | None = None,
    ) -> None:
        if start_req_id < 1:
            raise CodecError(f"start_req_id must be positive, got {start_req_id}")
        if start_cl_ord_id < 1:
            raise CodecError(f"start_cl_ord_id must be positive, got {start_cl_ord_id}")
        self._ws = ws
        self._next_req_id = start_req_id
        self._next_cl_ord_id = start_cl_ord_id
        self._reply_timeout = reply_timeout
        self._on_unmatched_frame = on_unmatched_frame
        self._unmatched_frames: deque[WsFrame] = deque()

    @property
    def ws(self) -> WsClient:
        """Return the underlying :class:`~xynthex.ws.WsClient`."""
        return self._ws

    def next_req_id(self) -> int:
        """Allocate and return the next monotonic positive ``reqId``."""
        rid = self._next_req_id
        self._next_req_id += 1
        return rid

    def next_cl_ord_id(self) -> int:
        """Allocate and return the next monotonic positive ``clOrdId``."""
        cid = self._next_cl_ord_id
        self._next_cl_ord_id += 1
        return cid

    def drain_unmatched_frames(self) -> tuple[WsFrame, ...]:
        """Return and clear non-matching stream frames received while awaiting replies."""
        items = tuple(self._unmatched_frames)
        self._unmatched_frames.clear()
        return items

    async def _await_reply(
        self,
        *,
        req_id: int,
        expected_types: frozenset[str],
    ) -> WsFrame:
        target_ref = str(req_id)

        async def _loop() -> WsFrame:
            while True:
                frame = await self._ws.recv()
                frame_type = frame.get("type")
                req_ref = frame.get("reqRef")
                if (
                    isinstance(frame_type, str)
                    and frame_type in expected_types
                    and req_ref is not None
                    and str(req_ref) == target_ref
                ):
                    return frame
                if self._on_unmatched_frame is not None:
                    self._on_unmatched_frame(frame)
                else:
                    self._unmatched_frames.append(frame)

        try:
            return await asyncio.wait_for(_loop(), timeout=self._reply_timeout)
        except TimeoutError as exc:
            raise ProtocolError(f"ws timed out waiting for reply to req_id {req_id}") from exc

    async def _await_cancel_ack(
        self,
        *,
        req_id: int,
        order_id: int,
    ) -> WsFrame:
        target_ref = str(req_id)
        target_order_id = str(order_id)

        async def _loop() -> WsFrame:
            while True:
                frame = await self._ws.recv()
                frame_type = frame.get("type")
                req_ref = frame.get("reqRef")
                req_matches = req_ref is not None and str(req_ref) == target_ref
                if frame_type == "orderDone":
                    frame_order_id = frame.get("orderId")
                    order_matches = (
                        frame_order_id is not None and str(frame_order_id) == target_order_id
                    )
                    if req_matches or order_matches:
                        return frame
                elif (
                    isinstance(frame_type, str)
                    and frame_type in _WS_CANCEL_ORDER_REPLY_TYPES
                    and req_matches
                ):
                    return frame
                if self._on_unmatched_frame is not None:
                    self._on_unmatched_frame(frame)
                else:
                    self._unmatched_frames.append(frame)

        try:
            return await asyncio.wait_for(_loop(), timeout=self._reply_timeout)
        except TimeoutError as exc:
            raise ProtocolError(
                f"ws timed out waiting for cancel reply to order_id {order_id} (req_id {req_id})"
            ) from exc

    async def _submit_close_tickets(
        self,
        tickets: Sequence[CloseOrderTicket],
    ) -> tuple[tuple[OrderSubmission, ...], tuple[OrderFailure, ...]]:
        sent: list[OrderSubmission] = []
        failures: list[OrderFailure] = []
        for ticket in tickets:
            req_id = self.next_req_id()
            cid = self.next_cl_ord_id()
            await self._ws.new_order(
                req_id=req_id,
                cl_ord_id=cid,
                instrument=ticket.instrument,
                side=ticket.side,
                qty=ticket.qty,
                ord_type="market",
                price=0,
                tif="ioc",
                reduce_only=ticket.reduce_only,
                position_side=ticket.position_side,
            )
            reply = await self._await_reply(
                req_id=req_id,
                expected_types=_WS_ORDER_REPLY_TYPES,
            )
            if reply.get("type") == "orderAccepted":
                sent.append(OrderSubmission(cl_ord_id=cid, ticket=ticket, response=reply))
            else:
                reason = str(reply.get("reason", reply.get("type", "rejected")))
                failures.append(OrderFailure(cl_ord_id=cid, ticket=ticket, reason=reason))
        return tuple(sent), tuple(failures)

    async def set_position_mode(self, mode: PositionMode | WsPositionMode) -> WsFrame:
        """Send ``setPositionMode`` over WebSocket and await its correlated reply."""
        req_id = self.next_req_id()
        await self._ws.set_position_mode(req_id=req_id, mode=mode)
        return await self._await_reply(
            req_id=req_id,
            expected_types=_WS_POSITION_MODE_REPLY_TYPES,
        )

    async def close_position(
        self,
        position: PositionInfo | Mapping[str, Any],
        instrument_meta: InstrumentMeta | Mapping[str, Any] | None,
        *,
        split_oversize: bool = False,
    ) -> ClosePositionResult:
        """Close a single position over WebSocket using reduce-only market ``ioc`` order(s)."""
        tickets, skipped = plan_close_position(
            position,
            instrument_meta,
            split_oversize=split_oversize,
        )
        if skipped is not None:
            return ClosePositionResult(sent=(), skipped=skipped, failures=())
        sent, failures = await self._submit_close_tickets(tickets)
        return ClosePositionResult(sent=sent, skipped=None, failures=failures)

    async def close_all_positions(
        self,
        positions: Sequence[PositionInfo | Mapping[str, Any]],
        instruments: Mapping[int, InstrumentMeta | Mapping[str, Any]]
        | Sequence[InstrumentMeta | Mapping[str, Any]],
        *,
        instrument_filter: int | None = None,
        split_oversize: bool = False,
    ) -> CloseAllResult:
        """Close all open derivative positions over WebSocket."""
        plan = plan_close_all(
            positions,
            instruments,
            instrument_filter=instrument_filter,
            split_oversize=split_oversize,
        )
        sent, failures = await self._submit_close_tickets(plan.tickets)
        return CloseAllResult(sent=sent, skipped=plan.skipped, failures=failures)

    async def cancel_all_orders(
        self,
        open_orders: Sequence[OpenOrderInfo | Mapping[str, Any]],
        *,
        own_session_id: int | None,
        instrument: int | None = None,
        triggers: bool = False,
    ) -> CancelAllResult:
        """Cancel all open account orders over WebSocket across own and other sessions.

        Orders belonging to ``own_session_id`` are cancelled with a single ``massCancel``
        frame. Orders belonging to other sessions are cancelled individually with
        ``cancelOrder`` by ``orderId``.
        """
        parsed = [_coerce_open_order(item) for item in open_orders]
        if instrument is not None:
            parsed = [o for o in parsed if o.instrument == instrument]

        own_orders = [
            o for o in parsed if own_session_id is not None and o.session == own_session_id
        ]
        other_orders = [o for o in parsed if own_session_id is None or o.session != own_session_id]

        mass_cancelled_count = 0
        individual_cancelled: list[int] = []
        failures: list[CancelFailure] = []

        if own_orders:
            req_id = self.next_req_id()
            await self._ws.mass_cancel(
                req_id=req_id,
                instrument=instrument,
                triggers=triggers,
            )
            mc_reply = await self._await_reply(
                req_id=req_id,
                expected_types=_WS_MASS_CANCEL_REPLY_TYPES,
            )
            if mc_reply.get("type") == "massCancelReport":
                raw_count = mc_reply.get("orders", 0)
                mass_cancelled_count = (
                    _parse_int(raw_count, "orders") if raw_count is not None else 0
                )
            else:
                reason = str(mc_reply.get("reason", mc_reply.get("type", "rejected")))
                failures.append(CancelFailure(order_id=None, reason=reason))

        for order in other_orders:
            req_id = self.next_req_id()
            await self._ws.cancel_order(
                req_id=req_id,
                by="orderId",
                order_id=order.order_id,
            )
            try:
                reply = await self._await_cancel_ack(
                    req_id=req_id,
                    order_id=order.order_id,
                )
            except (ProtocolError, TimeoutError) as exc:
                failures.append(CancelFailure(order_id=order.order_id, reason=str(exc)))
                continue
            if reply.get("type") == "orderDone":
                individual_cancelled.append(order.order_id)
            else:
                reason = str(reply.get("reason", reply.get("type", "rejected")))
                failures.append(CancelFailure(order_id=order.order_id, reason=reason))

        return CancelAllResult(
            mass_cancelled_count=mass_cancelled_count,
            own_session_orders=tuple(o.order_id for o in own_orders),
            individual_cancelled=tuple(individual_cancelled),
            failures=tuple(failures),
        )

    async def _place_one_trigger(
        self,
        *,
        cl_ord_id: int,
        ticket: TriggerTicket,
        oco: int,
    ) -> tuple[PlacedTrigger | None, RejectedTrigger | None]:
        req_id = self.next_req_id()
        if ticket.ord_type == "market":
            price = 0
            tif: WsTriggerTif = ""
        else:
            price = ticket.price
            tif = ticket.tif if ticket.tif is not None else "gtc"

        await self._ws.place_trigger(
            req_id=req_id,
            cl_ord_id=cl_ord_id,
            instrument=ticket.instrument,
            side=ticket.side,
            qty=ticket.qty,
            source=ticket.source,
            op=ticket.op,
            level=ticket.level,
            ord_type=ticket.ord_type,
            price=price,
            tif=tif,
            reduce_only=ticket.reduce_only,
            oco=oco,
            position_side=ticket.position_side,
        )
        reply = await self._await_reply(
            req_id=req_id,
            expected_types=_WS_PLACE_TRIGGER_REPLY_TYPES,
        )
        if reply.get("type") == "triggerAccepted":
            return (
                PlacedTrigger(
                    cl_ord_id=cl_ord_id,
                    oco=oco,
                    ticket=ticket,
                    response=reply,
                ),
                None,
            )
        reason = str(reply.get("reason", reply.get("type", "rejected")))
        return None, RejectedTrigger(cl_ord_id=cl_ord_id, ticket=ticket, reason=reason)

    async def _cancel_one_trigger(self, cl_ord_id: int) -> str | None:
        req_id = self.next_req_id()
        await self._ws.cancel_trigger(req_id=req_id, cl_ord_id=cl_ord_id)
        reply = await self._await_reply(
            req_id=req_id,
            expected_types=_WS_CANCEL_TRIGGER_REPLY_TYPES,
        )
        if reply.get("type") == "triggerCancelled":
            return None
        return str(reply.get("reason", reply.get("type", "rejected")))

    async def _place_trigger_group(self, tickets: tuple[TriggerTicket, ...]) -> TpSlResult:
        if len(tickets) == 1:
            cid1 = self.next_cl_ord_id()
            placed1, rejected1 = await self._place_one_trigger(
                cl_ord_id=cid1,
                ticket=tickets[0],
                oco=0,
            )
            if rejected1 is not None or placed1 is None:
                return TpSlResult(
                    oco_group=0,
                    placed=(),
                    rolled_back=(),
                    rejected_leg=rejected1,
                    rollback_errors=(),
                )
            return TpSlResult(
                oco_group=0,
                placed=(placed1,),
                rolled_back=(),
                rejected_leg=None,
                rollback_errors=(),
            )

        cid1 = self.next_cl_ord_id()
        cid2 = self.next_cl_ord_id()
        oco_group = cid1

        placed1, rejected1 = await self._place_one_trigger(
            cl_ord_id=cid1,
            ticket=tickets[0],
            oco=oco_group,
        )
        if rejected1 is not None or placed1 is None:
            return TpSlResult(
                oco_group=oco_group,
                placed=(),
                rolled_back=(),
                rejected_leg=rejected1,
                rollback_errors=(),
            )

        placed2, rejected2 = await self._place_one_trigger(
            cl_ord_id=cid2,
            ticket=tickets[1],
            oco=oco_group,
        )
        if rejected2 is not None or placed2 is None:
            cancel_err = await self._cancel_one_trigger(cid1)
            if cancel_err is None:
                return TpSlResult(
                    oco_group=oco_group,
                    placed=(),
                    rolled_back=(cid1,),
                    rejected_leg=rejected2,
                    rollback_errors=(),
                )
            return TpSlResult(
                oco_group=oco_group,
                placed=(placed1,),
                rolled_back=(),
                rejected_leg=rejected2,
                rollback_errors=((cid1, cancel_err),),
            )

        return TpSlResult(
            oco_group=oco_group,
            placed=(placed1, placed2),
            rolled_back=(),
            rejected_leg=None,
            rollback_errors=(),
        )

    async def place_tp_sl(self, request: TpSlRequest) -> TpSlResult:
        """Place 1 or 2 TP/SL conditional triggers over WebSocket.

        For a 2-leg TP+SL pair, both legs share ``oco = first_cl_ord_id``. If leg 2 is
        rejected after leg 1 is accepted, leg 1 is automatically cancelled via
        ``cancelTrigger``. Manually cancelling one leg later does not cancel the other
        leg, and a trigger can only be cancelled from the session that placed it.
        """
        tickets = build_tp_sl_tickets(request)
        return await self._place_trigger_group(tickets)

    async def replace_triggers(
        self,
        *,
        old_cl_ord_ids: Sequence[int],
        new_tickets: Sequence[TriggerTicket],
    ) -> ReplaceTriggersResult:
        """Safely replace existing triggers over WebSocket (place new first, cancel old on success).

        If any new trigger is rejected, any accepted sibling new leg is rolled back and
        all old triggers are left untouched. Only triggers placed by this session can be
        cancelled.
        """
        validated = _validate_replace_tickets(new_tickets)
        placed_res = await self._place_trigger_group(validated)
        if placed_res.rejected_leg is not None:
            return ReplaceTriggersResult(
                oco_group=placed_res.oco_group,
                placed_new=placed_res.placed,
                cancelled_old=(),
                old_kept=True,
                rejected_reason=placed_res.rejected_leg.reason,
                rollback_errors=placed_res.rollback_errors,
                cancel_old_errors=(),
            )

        cancelled_old: list[int] = []
        cancel_old_errors: list[tuple[int, str]] = []
        for old_id in old_cl_ord_ids:
            err = await self._cancel_one_trigger(old_id)
            if err is None:
                cancelled_old.append(old_id)
            else:
                cancel_old_errors.append((old_id, err))

        return ReplaceTriggersResult(
            oco_group=placed_res.oco_group,
            placed_new=placed_res.placed,
            cancelled_old=tuple(cancelled_old),
            old_kept=False,
            rejected_reason=None,
            rollback_errors=(),
            cancel_old_errors=tuple(cancel_old_errors),
        )

    async def place_triggers_again(
        self,
        groups: Sequence[Sequence[TriggerTicket]],
    ) -> tuple[PlaceAgainGroupResult, ...]:
        """Explicitly re-place one or more trigger groups over WebSocket with fresh ``clOrdId``s.

        This action is strictly opt-in and must only be invoked by an explicit user call.
        Each group must contain 1 trigger (lone) or 2 triggers (OCO pair). Invalid group
        sizes and per-group rejections are recorded without stopping remaining groups.
        """
        results: list[PlaceAgainGroupResult] = []
        for idx, group in enumerate(groups):
            tickets = tuple(group)
            if len(tickets) not in (1, 2):
                results.append(
                    PlaceAgainGroupResult(
                        group_index=idx,
                        oco_group=0,
                        placed_cl_ord_ids=(),
                        rolled_back=(),
                        reason="not a single trigger or a pair",
                        rollback_errors=(),
                    )
                )
                continue
            res = await self._place_trigger_group(tickets)
            results.append(
                PlaceAgainGroupResult(
                    group_index=idx,
                    oco_group=res.oco_group,
                    placed_cl_ord_ids=tuple(p.cl_ord_id for p in res.placed),
                    rolled_back=res.rolled_back,
                    reason=res.rejected_leg.reason if res.rejected_leg is not None else None,
                    rollback_errors=res.rollback_errors,
                )
            )
        return tuple(results)
