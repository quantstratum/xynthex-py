# SPDX-License-Identifier: MIT
"""Local order book with level-3 order queue tracking for WebSocket, REST, and SBE feeds."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from xynthex.errors import CodecError, ProtocolError
from xynthex.sbe.md import BookDelta, BookLevel, BookOrder, BookOrders, BookSnapshot
from xynthex.types import U64_MAX, U128_MAX, Side

_U32_MAX: int = 0xFFFF_FFFF


@dataclass(frozen=True, slots=True)
class BookQueueOrder:
    """Single visible order inside a book price level's FIFO queue."""

    order_id: int
    qty: int


@dataclass(frozen=True, slots=True)
class BookPriceLevel:
    """Aggregated price level with optional FIFO order queue (ADR 0032)."""

    side: Side
    price: int
    qty: int
    orders: tuple[BookQueueOrder, ...] = ()


@dataclass(frozen=True, slots=True)
class OrderQueuePosition:
    """Queue location of a resting order in a :class:`LocalBook`."""

    order_id: int
    side: Side
    price: int
    qty: int
    position: int
    lots_ahead: int


def _parse_uint(value: object, field: str, max_val: int) -> int:
    if isinstance(value, bool):
        raise CodecError(f"book field {field} must be an integer, got bool")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isdigit():
        parsed = int(value)
    else:
        raise CodecError(f"book field {field} must be a non-negative integer, got {value!r}")
    if not (0 <= parsed <= max_val):
        raise CodecError(f"book field {field} out of range: {parsed}")
    return parsed


def _parse_ws_side(value: object) -> Side:
    if isinstance(value, Side):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("bid", "buy"):
            return Side.BUY
        if lowered in ("ask", "sell"):
            return Side.SELL
    raise CodecError(f"invalid book side: {value!r}")


def _parse_sbe_side(value: int) -> Side:
    if value == int(Side.BUY):
        return Side.BUY
    if value == int(Side.SELL):
        return Side.SELL
    raise CodecError(f"invalid sbe book side: {value}")


def _parse_ws_level(raw: object) -> tuple[Side, int, int, tuple[BookQueueOrder, ...] | None]:
    if not isinstance(raw, Mapping):
        raise CodecError(f"expected book level object, got {type(raw).__name__}")
    if "side" not in raw or "price" not in raw or "qty" not in raw:
        raise CodecError("book level requires 'side', 'price', and 'qty'")
    side = _parse_ws_side(raw["side"])
    price = _parse_uint(raw["price"], "price", U128_MAX)
    qty = _parse_uint(raw["qty"], "qty", U64_MAX)
    raw_orders = raw.get("orders")
    orders: tuple[BookQueueOrder, ...] | None
    if raw_orders is None:
        orders = None
    elif isinstance(raw_orders, list):
        parsed_orders: list[BookQueueOrder] = []
        for entry in raw_orders:
            if not isinstance(entry, Mapping):
                raise CodecError(f"expected level order object, got {type(entry).__name__}")
            if "orderId" not in entry or "qty" not in entry:
                raise CodecError("level order requires 'orderId' and 'qty'")
            parsed_orders.append(
                BookQueueOrder(
                    order_id=_parse_uint(entry["orderId"], "orderId", U64_MAX),
                    qty=_parse_uint(entry["qty"], "qty", U64_MAX),
                )
            )
        orders = tuple(parsed_orders)
    else:
        raise CodecError(f"expected list for level orders, got {type(raw_orders).__name__}")
    return side, price, qty, orders


class LocalBook:
    """In-memory order book for a single instrument with exact FIFO queue tracking.

    Supports WebSocket ``bookSnapshot`` / ``bookDelta``, REST ``GET /api/v1/book/{id}``,
    and SBE ``BookSnapshot (10)`` / ``BookDelta (11)`` / ``BookOrders (25)``, including
    multi-part snapshots/deltas/orders and ``instSeq`` deduplication.
    """

    def __init__(self, instrument: int) -> None:
        if isinstance(instrument, bool) or not (0 <= instrument <= _U32_MAX):
            raise CodecError(f"invalid instrument id: {instrument!r}")
        self._instrument: int = instrument
        self._inst_seq: int | None = None
        self._feed_seq: int | None = None
        self._release_t: int | None = None
        self._bids: dict[int, BookPriceLevel] = {}
        self._asks: dict[int, BookPriceLevel] = {}
        self._order_index: dict[int, tuple[Side, int]] = {}

        # Multi-part assembly buffers keyed by inst_seq.
        self._pending_ws_snap_seq: int | None = None
        self._pending_ws_snap_levels: list[
            tuple[Side, int, int, tuple[BookQueueOrder, ...] | None]
        ] = []
        self._pending_ws_delta_seq: int | None = None
        self._pending_ws_delta_levels: list[
            tuple[Side, int, int, tuple[BookQueueOrder, ...] | None]
        ] = []

        self._pending_sbe_snap_seq: int | None = None
        self._pending_sbe_snap_levels: list[BookLevel] = []
        self._pending_sbe_delta_seq: int | None = None
        self._pending_sbe_delta_levels: list[BookLevel] = []
        self._pending_sbe_orders_seq: int | None = None
        self._pending_sbe_orders: list[BookOrder] = []

    @property
    def instrument(self) -> int:
        """Return the instrument id tracked by this book."""
        return self._instrument

    @property
    def inst_seq(self) -> int | None:
        """Return the last committed ``instSeq``, or ``None`` if no snapshot applied."""
        return self._inst_seq

    @property
    def feed_seq(self) -> int | None:
        """Return the last committed ``feedSeq``, or ``None``."""
        return self._feed_seq

    @property
    def release_t(self) -> int | None:
        """Return the last committed ``releaseT`` in nanoseconds, or ``None``."""
        return self._release_t

    @property
    def bids(self) -> tuple[BookPriceLevel, ...]:
        """Return all bid levels sorted best (highest) price first."""
        return tuple(self._bids[p] for p in sorted(self._bids, reverse=True))

    @property
    def asks(self) -> tuple[BookPriceLevel, ...]:
        """Return all ask levels sorted best (lowest) price first."""
        return tuple(self._asks[p] for p in sorted(self._asks))

    @property
    def best_bid(self) -> BookPriceLevel | None:
        """Return the highest bid level, or ``None`` if the bid side is empty."""
        if not self._bids:
            return None
        return self._bids[max(self._bids)]

    @property
    def best_ask(self) -> BookPriceLevel | None:
        """Return the lowest ask level, or ``None`` if the ask side is empty."""
        if not self._asks:
            return None
        return self._asks[min(self._asks)]

    def clear(self) -> None:
        """Reset all book levels, order queues, sequence numbers, and pending buffers."""
        self._inst_seq = None
        self._feed_seq = None
        self._release_t = None
        self._bids.clear()
        self._asks.clear()
        self._order_index.clear()
        self._clear_pending()

    def _clear_pending(self) -> None:
        self._pending_ws_snap_seq = None
        self._pending_ws_snap_levels.clear()
        self._pending_ws_delta_seq = None
        self._pending_ws_delta_levels.clear()
        self._pending_sbe_snap_seq = None
        self._pending_sbe_snap_levels.clear()
        self._pending_sbe_delta_seq = None
        self._pending_sbe_delta_levels.clear()
        self._pending_sbe_orders_seq = None
        self._pending_sbe_orders.clear()

    def level(self, side: Side | str, price: int) -> BookPriceLevel | None:
        """Return the :class:`BookPriceLevel` for ``(side, price)``, or ``None``."""
        parsed_side = _parse_ws_side(side)
        book_side = self._bids if parsed_side is Side.BUY else self._asks
        return book_side.get(price)

    def find_order(self, order_id: int) -> OrderQueuePosition | None:
        """Find ``order_id`` in the book and return its queue position and lots ahead."""
        loc = self._order_index.get(order_id)
        if loc is None:
            return None
        side, price = loc
        book_side = self._bids if side is Side.BUY else self._asks
        lvl = book_side.get(price)
        if lvl is None:
            return None
        lots_ahead = 0
        for idx, entry in enumerate(lvl.orders):
            if entry.order_id == order_id:
                return OrderQueuePosition(
                    order_id=order_id,
                    side=side,
                    price=price,
                    qty=entry.qty,
                    position=idx,
                    lots_ahead=lots_ahead,
                )
            lots_ahead += entry.qty
        return None

    def _remove_level(self, side: Side, price: int) -> None:
        book_side = self._bids if side is Side.BUY else self._asks
        old = book_side.pop(price, None)
        if old is not None:
            for entry in old.orders:
                if self._order_index.get(entry.order_id) == (side, price):
                    del self._order_index[entry.order_id]

    def _set_level(
        self,
        side: Side,
        price: int,
        qty: int,
        orders: tuple[BookQueueOrder, ...],
    ) -> None:
        book_side = self._bids if side is Side.BUY else self._asks
        old = book_side.get(price)
        if old is not None:
            for entry in old.orders:
                if self._order_index.get(entry.order_id) == (side, price):
                    del self._order_index[entry.order_id]
        book_side[price] = BookPriceLevel(side=side, price=price, qty=qty, orders=orders)
        for entry in orders:
            self._order_index[entry.order_id] = (side, price)

    def apply_rest(self, book_answer: Mapping[str, Any]) -> bool:
        """Apply a REST ``GET /api/v1/book/{id}`` response (or inner ``book`` object)."""
        inner = book_answer.get("book")
        if isinstance(inner, Mapping):
            return self.apply_ws(inner)
        return self.apply_ws(book_answer)

    def apply_ws(self, frame: Mapping[str, Any]) -> bool:
        """Apply a WebSocket ``bookSnapshot`` or ``bookDelta`` frame.

        Returns ``True`` when a complete snapshot or delta was committed, or ``False``
        when waiting for additional parts or when a stale delta was ignored.
        """
        msg_type = frame.get("type")
        if msg_type not in ("bookSnapshot", "bookDelta"):
            raise ProtocolError(f"unsupported ws book frame type: {msg_type!r}")
        if "instrument" not in frame or "instSeq" not in frame or "levels" not in frame:
            raise CodecError(f"ws {msg_type} requires 'instrument', 'instSeq', and 'levels'")
        inst = _parse_uint(frame["instrument"], "instrument", _U32_MAX)
        if inst != self._instrument:
            raise ProtocolError(
                f"book instrument mismatch: expected {self._instrument}, got {inst}"
            )
        inst_seq = _parse_uint(frame["instSeq"], "instSeq", U64_MAX)
        raw_feed_seq = frame.get("feedSeq")
        feed_seq = (
            _parse_uint(raw_feed_seq, "feedSeq", U64_MAX) if raw_feed_seq is not None else None
        )
        raw_release_t = frame.get("releaseT")
        release_t = (
            _parse_uint(raw_release_t, "releaseT", U64_MAX) if raw_release_t is not None else None
        )
        part = _parse_uint(frame.get("part", 0), "part", _U32_MAX)
        raw_last_part = frame.get("lastPart", True)
        if not isinstance(raw_last_part, bool):
            raise CodecError(f"book field lastPart must be a bool, got {raw_last_part!r}")
        last_part = raw_last_part

        raw_levels = frame["levels"]
        if not isinstance(raw_levels, list):
            raise CodecError(f"book field levels must be a list, got {type(raw_levels).__name__}")
        parsed_levels = [_parse_ws_level(item) for item in raw_levels]

        if msg_type == "bookSnapshot":
            if part == 0 or self._pending_ws_snap_seq != inst_seq:
                self._pending_ws_snap_seq = inst_seq
                self._pending_ws_snap_levels = []
            self._pending_ws_snap_levels.extend(parsed_levels)
            if not last_part:
                return False

            self._bids.clear()
            self._asks.clear()
            self._order_index.clear()
            for side, price, qty, orders in self._pending_ws_snap_levels:
                if qty > 0:
                    self._set_level(side, price, qty, orders if orders is not None else ())
            self._inst_seq = inst_seq
            self._feed_seq = feed_seq
            self._release_t = release_t
            self._clear_pending()
            return True

        # bookDelta
        if self._inst_seq is not None and inst_seq <= self._inst_seq:
            return False
        if part == 0 or self._pending_ws_delta_seq != inst_seq:
            self._pending_ws_delta_seq = inst_seq
            self._pending_ws_delta_levels = []
        self._pending_ws_delta_levels.extend(parsed_levels)
        if not last_part:
            return False

        for side, price, qty, orders in self._pending_ws_delta_levels:
            if qty == 0:
                self._remove_level(side, price)
            else:
                self._set_level(side, price, qty, orders if orders is not None else ())
        self._inst_seq = inst_seq
        self._feed_seq = feed_seq
        self._release_t = release_t
        self._pending_ws_delta_seq = None
        self._pending_ws_delta_levels.clear()
        return True

    def apply_sbe(self, msg: BookSnapshot | BookDelta | BookOrders) -> bool:
        """Apply an SBE ``BookSnapshot (10)``, ``BookDelta (11)``, or ``BookOrders (25)``.

        Returns ``True`` when a complete snapshot, delta, or order queue update was
        committed, or ``False`` when waiting for additional parts or ignoring stale messages.
        """
        if msg.instrument != self._instrument:
            raise ProtocolError(
                f"book instrument mismatch: expected {self._instrument}, got {msg.instrument}"
            )

        if isinstance(msg, BookSnapshot):
            if msg.part == 0 or self._pending_sbe_snap_seq != msg.inst_seq:
                self._pending_sbe_snap_seq = msg.inst_seq
                self._pending_sbe_snap_levels = []
            self._pending_sbe_snap_levels.extend(msg.levels)
            if not msg.last_part:
                return False

            self._bids.clear()
            self._asks.clear()
            self._order_index.clear()
            for lvl in self._pending_sbe_snap_levels:
                side = _parse_sbe_side(lvl.side)
                if lvl.qty > 0:
                    self._set_level(side, lvl.price, lvl.qty, ())
            self._inst_seq = msg.inst_seq
            self._feed_seq = msg.feed_seq
            self._release_t = msg.release_t
            self._clear_pending()
            return True

        if isinstance(msg, BookDelta):
            if self._inst_seq is not None and msg.inst_seq <= self._inst_seq:
                return False
            if msg.part == 0 or self._pending_sbe_delta_seq != msg.inst_seq:
                self._pending_sbe_delta_seq = msg.inst_seq
                self._pending_sbe_delta_levels = []
            self._pending_sbe_delta_levels.extend(msg.levels)
            if not msg.last_part:
                return False

            for lvl in self._pending_sbe_delta_levels:
                side = _parse_sbe_side(lvl.side)
                if lvl.qty == 0:
                    self._remove_level(side, lvl.price)
                else:
                    existing = self.level(side, lvl.price)
                    existing_orders = existing.orders if existing is not None else ()
                    self._set_level(side, lvl.price, lvl.qty, existing_orders)
            self._inst_seq = msg.inst_seq
            self._feed_seq = msg.feed_seq
            self._release_t = msg.release_t
            self._pending_sbe_delta_seq = None
            self._pending_sbe_delta_levels.clear()
            return True

        # BookOrders (25)
        if self._inst_seq is not None and msg.inst_seq < self._inst_seq:
            return False
        if msg.part == 0 or self._pending_sbe_orders_seq != msg.inst_seq:
            self._pending_sbe_orders_seq = msg.inst_seq
            self._pending_sbe_orders = []
        self._pending_sbe_orders.extend(msg.orders)
        if not msg.last_part:
            return False

        grouped: dict[tuple[Side, int], list[BookQueueOrder]] = {}
        for entry in self._pending_sbe_orders:
            side = _parse_sbe_side(entry.side)
            key = (side, entry.price)
            grouped.setdefault(key, []).append(
                BookQueueOrder(order_id=entry.order_id, qty=entry.qty)
            )
        for (side, price), queue in grouped.items():
            existing = self.level(side, price)
            qty = existing.qty if existing is not None else sum(o.qty for o in queue)
            self._set_level(side, price, qty, tuple(queue))
        self._feed_seq = msg.feed_seq
        self._release_t = msg.release_t
        self._pending_sbe_orders_seq = None
        self._pending_sbe_orders.clear()
        return True
