# SPDX-License-Identifier: MIT
"""SBE Market Data codecs (Schema 22617, Version 6, Templates 1..25) and async TLS client."""

from __future__ import annotations

import asyncio
import ssl
import struct
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, NoReturn, Self

from xynthex._stream import (
    abort_writer,
    close_writer,
    compute_read_timeout,
    open_stream_connection,
    write_and_drain,
)
from xynthex.errors import CodecError, HeartbeatTimeoutError, ProtocolError, SessionError
from xynthex.sbe.codec import (
    MD_LENGTH_PREFIX_LEN,
    SBE_HEADER_LEN,
    SbeHeader,
    check_u64,
    decode_dec128,
    decode_fixed_ascii,
    decode_group_header,
    decode_md_length,
    decode_sbe_header,
    decode_ticks128,
    decode_var_str,
    encode_dec128,
    encode_fixed_ascii,
    encode_group_header,
    encode_md_frame,
    encode_sbe_header,
    encode_ticks128,
    encode_var_str,
    require_bytes,
)
from xynthex.types import (
    DEFAULT_SBE_MD_HOST,
    DEFAULT_SBE_MD_PORT,
    Dec128,
    MdScope,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

APP_SCHEMA_ID: int = 22617
APP_SCHEMA_VERSION: int = 6
_LIVENESS_MULTIPLIER: int = 3
_DEFAULT_MD_HEARTBEAT_S: float = 5.0

TEMPLATE_MD_LOGON: int = 1
TEMPLATE_MD_LOGON_ACK: int = 2
TEMPLATE_MD_LOGON_REJECT: int = 3
TEMPLATE_SUBSCRIBE: int = 4
TEMPLATE_UNSUBSCRIBE: int = 5
TEMPLATE_SUBSCRIBE_ACK: int = 6
TEMPLATE_SUBSCRIBE_REJECT: int = 7
TEMPLATE_INSTRUMENT_DEFINITION: int = 8
TEMPLATE_INSTRUMENT_STATUS: int = 9
TEMPLATE_BOOK_SNAPSHOT: int = 10
TEMPLATE_BOOK_DELTA: int = 11
TEMPLATE_TRADE: int = 12
TEMPLATE_MARK: int = 13
TEMPLATE_FUNDING_RATE: int = 14
TEMPLATE_INDEX_VALUE: int = 15
TEMPLATE_OPTION_FORWARD: int = 16
TEMPLATE_FIXING: int = 17
TEMPLATE_SETTLEMENT: int = 18
TEMPLATE_REF_SNAPSHOT: int = 19
TEMPLATE_RELEASE_END: int = 20
TEMPLATE_HEARTBEAT: int = 21
TEMPLATE_RUN_STATUS: int = 22
TEMPLATE_RUN_ENDED: int = 23
TEMPLATE_DEFINITIONS_END: int = 24
TEMPLATE_BOOK_ORDERS: int = 25


@dataclass(frozen=True, slots=True)
class MdLogon:
    """MdLogon (template 1, block 0)."""

    token: str


@dataclass(frozen=True, slots=True)
class MdLogonAck:
    """MdLogonAck (template 2, block 37)."""

    feed: int
    protocol_version: int
    heartbeat_ms: int
    snapshot_part_levels: int
    cash_decimals: int
    xyz_quantum: Dec128


@dataclass(frozen=True, slots=True)
class MdLogonReject:
    """MdLogonReject (template 3, block 2)."""

    reason: int


@dataclass(frozen=True, slots=True)
class Subscribe:
    """Subscribe (template 4, block 6 + instruments group)."""

    request_id: int
    scope: int
    instruments: tuple[int, ...] = ()
    orders: bool = False


@dataclass(frozen=True, slots=True)
class Unsubscribe:
    """Unsubscribe (template 5, block 5 + instruments group)."""

    request_id: int
    scope: int
    instruments: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class SubscribeAck:
    """SubscribeAck (template 6, block 4)."""

    request_id: int


@dataclass(frozen=True, slots=True)
class SubscribeReject:
    """SubscribeReject (template 7, block 10)."""

    request_id: int
    reason: int
    instrument: int


@dataclass(frozen=True, slots=True)
class InstrumentDefinition:
    """InstrumentDefinition (template 8, block 199)."""

    feed_seq: int
    release_t: int
    def_seq: int
    event_t: int
    instrument: int
    symbol: str
    kind: int
    underlying: str
    quote: str
    settlement: str
    contract_size: Dec128
    tick: Dec128
    lot: Dec128
    min_qty: int
    max_qty: int
    fee_schedule: int
    expiry: int
    listing_time: int
    strike: Dec128
    put_call: int
    status: int


@dataclass(frozen=True, slots=True)
class InstrumentStatusMsg:
    """InstrumentStatus (template 9, block 37)."""

    feed_seq: int
    release_t: int
    def_seq: int
    event_t: int
    instrument: int
    status: int


@dataclass(frozen=True, slots=True)
class BookLevel:
    """BookSnapshot / BookDelta repeating level (25 bytes)."""

    side: int
    price: int
    qty: int


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    """BookSnapshot (template 10, block 33 + levels group)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    part: int
    last_part: bool
    levels: tuple[BookLevel, ...]


@dataclass(frozen=True, slots=True)
class BookDelta:
    """BookDelta (template 11, block 33 + levels group)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    part: int
    last_part: bool
    levels: tuple[BookLevel, ...]


@dataclass(frozen=True, slots=True)
class Trade:
    """Trade (template 12, block 69)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    event_t: int
    trade_id: int
    price: int
    qty: int
    taker_side: int


@dataclass(frozen=True, slots=True)
class Mark:
    """Mark (template 13, block 62)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    event_t: int
    value: Dec128
    has_open_interest: bool
    open_interest: int


@dataclass(frozen=True, slots=True)
class FundingRate:
    """FundingRate (template 14, block 104)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    event_t: int
    rate: Dec128
    premium: Dec128
    interest: Dec128
    mark: Dec128


@dataclass(frozen=True, slots=True)
class IndexValue:
    """IndexValue (template 15, block 50)."""

    feed_seq: int
    release_t: int
    ref_seq: int
    event_t: int
    value: Dec128
    stale: bool


@dataclass(frozen=True, slots=True)
class OptionForward:
    """OptionForward (template 16, block 57)."""

    feed_seq: int
    release_t: int
    ref_seq: int
    event_t: int
    expiry: int
    value: Dec128


@dataclass(frozen=True, slots=True)
class Fixing:
    """Fixing (template 17, block 65)."""

    feed_seq: int
    release_t: int
    ref_seq: int
    event_t: int
    expiry: int
    k: int
    value: Dec128


@dataclass(frozen=True, slots=True)
class Settlement:
    """Settlement (template 18, block 57)."""

    feed_seq: int
    release_t: int
    ref_seq: int
    event_t: int
    expiry: int
    price: Dec128


@dataclass(frozen=True, slots=True)
class RefForwardEntry:
    """RefSnapshot forwards repeating entry (33 bytes)."""

    expiry: int
    event_t: int
    value: Dec128


@dataclass(frozen=True, slots=True)
class RefFixingEntry:
    """RefSnapshot fixings repeating entry (33 bytes)."""

    expiry: int
    k: int
    value: Dec128


@dataclass(frozen=True, slots=True)
class RefSnapshot:
    """RefSnapshot (template 19, block 51 + forwards & fixings groups)."""

    feed_seq: int
    release_t: int
    ref_seq: int
    index_event_t: int
    index_value: Dec128
    index_stale: bool
    has_index: bool
    forwards: tuple[RefForwardEntry, ...]
    fixings: tuple[RefFixingEntry, ...]


@dataclass(frozen=True, slots=True)
class ReleaseEnd:
    """ReleaseEnd (template 20, block 16)."""

    feed_seq: int
    release_t: int


@dataclass(frozen=True, slots=True)
class Heartbeat:
    """Heartbeat (template 21, block 16)."""

    feed_seq: int
    release_t: int


@dataclass(frozen=True, slots=True)
class RunStatus:
    """RunStatus (template 22, block 34)."""

    k: Dec128
    lag_ns: int
    late_count: int
    sealed: bool


@dataclass(frozen=True, slots=True)
class RunEnded:
    """RunEnded (template 23, block 8)."""

    feed_seq: int


@dataclass(frozen=True, slots=True)
class DefinitionsEnd:
    """DefinitionsEnd (template 24, block 12)."""

    request_id: int
    def_seq: int


@dataclass(frozen=True, slots=True)
class BookOrder:
    """BookOrders repeating order entry (33 bytes)."""

    side: int
    price: int
    order_id: int
    qty: int


@dataclass(frozen=True, slots=True)
class BookOrders:
    """BookOrders (template 25, block 33 + orders group, sinceVersion 6)."""

    feed_seq: int
    release_t: int
    instrument: int
    inst_seq: int
    part: int
    last_part: bool
    orders: tuple[BookOrder, ...]


type SbeMdMessage = (
    MdLogon
    | MdLogonAck
    | MdLogonReject
    | Subscribe
    | Unsubscribe
    | SubscribeAck
    | SubscribeReject
    | InstrumentDefinition
    | InstrumentStatusMsg
    | BookSnapshot
    | BookDelta
    | Trade
    | Mark
    | FundingRate
    | IndexValue
    | OptionForward
    | Fixing
    | Settlement
    | RefSnapshot
    | ReleaseEnd
    | Heartbeat
    | RunStatus
    | RunEnded
    | DefinitionsEnd
    | BookOrders
)


def _header(block_length: int, template_id: int) -> bytes:
    return encode_sbe_header(
        SbeHeader(
            block_length=block_length,
            template_id=template_id,
            schema_id=APP_SCHEMA_ID,
            version=APP_SCHEMA_VERSION,
        )
    )


def _encode_subscribe(msg: Subscribe) -> bytes:
    parts = [
        _header(6, TEMPLATE_SUBSCRIBE),
        struct.pack("<IBB", msg.request_id, msg.scope, 1 if msg.orders else 0),
        encode_group_header(4, len(msg.instruments)),
    ]
    for inst in msg.instruments:
        parts.append(struct.pack("<I", inst))
    return b"".join(parts)


def _encode_unsubscribe(msg: Unsubscribe) -> bytes:
    parts = [
        _header(5, TEMPLATE_UNSUBSCRIBE),
        struct.pack("<IB", msg.request_id, msg.scope),
        encode_group_header(4, len(msg.instruments)),
    ]
    for inst in msg.instruments:
        parts.append(struct.pack("<I", inst))
    return b"".join(parts)


def _encode_book(template_id: int, msg: BookSnapshot | BookDelta) -> bytes:
    parts = [
        _header(33, template_id),
        struct.pack(
            "<QQIQIB",
            msg.feed_seq,
            msg.release_t,
            msg.instrument,
            msg.inst_seq,
            msg.part,
            1 if msg.last_part else 0,
        ),
        encode_group_header(25, len(msg.levels)),
    ]
    for lvl in msg.levels:
        parts.append(
            struct.pack("<B", lvl.side) + encode_ticks128(lvl.price) + struct.pack("<Q", lvl.qty)
        )
    return b"".join(parts)


def encode_md(msg: SbeMdMessage) -> bytes:
    """Encode an SBE-MD message (without 4-byte length prefix)."""
    if isinstance(msg, MdLogon):
        return _header(0, TEMPLATE_MD_LOGON) + encode_var_str(msg.token)
    if isinstance(msg, MdLogonAck):
        return (
            _header(37, TEMPLATE_MD_LOGON_ACK)
            + struct.pack(
                "<IIIII",
                msg.feed,
                msg.protocol_version,
                msg.heartbeat_ms,
                msg.snapshot_part_levels,
                msg.cash_decimals,
            )
            + encode_dec128(msg.xyz_quantum)
        )
    if isinstance(msg, MdLogonReject):
        return _header(2, TEMPLATE_MD_LOGON_REJECT) + struct.pack("<H", msg.reason)
    if isinstance(msg, Subscribe):
        return _encode_subscribe(msg)
    if isinstance(msg, Unsubscribe):
        return _encode_unsubscribe(msg)
    if isinstance(msg, SubscribeAck):
        return _header(4, TEMPLATE_SUBSCRIBE_ACK) + struct.pack("<I", msg.request_id)
    if isinstance(msg, SubscribeReject):
        return _header(10, TEMPLATE_SUBSCRIBE_REJECT) + struct.pack(
            "<IHI", msg.request_id, msg.reason, msg.instrument
        )
    if isinstance(msg, InstrumentDefinition):
        return (
            _header(199, TEMPLATE_INSTRUMENT_DEFINITION)
            + struct.pack(
                "<QQQQI",
                msg.feed_seq,
                msg.release_t,
                msg.def_seq,
                msg.event_t,
                msg.instrument,
            )
            + encode_fixed_ascii(msg.symbol, 32)
            + struct.pack("<B", msg.kind)
            + encode_fixed_ascii(msg.underlying, 8)
            + encode_fixed_ascii(msg.quote, 8)
            + encode_fixed_ascii(msg.settlement, 8)
            + encode_dec128(msg.contract_size)
            + encode_dec128(msg.tick)
            + encode_dec128(msg.lot)
            + struct.pack(
                "<QQIQQ",
                msg.min_qty,
                msg.max_qty,
                msg.fee_schedule,
                msg.expiry,
                msg.listing_time,
            )
            + encode_dec128(msg.strike)
            + struct.pack("<BB", msg.put_call, msg.status)
        )
    if isinstance(msg, InstrumentStatusMsg):
        return _header(37, TEMPLATE_INSTRUMENT_STATUS) + struct.pack(
            "<QQQQIB",
            msg.feed_seq,
            msg.release_t,
            msg.def_seq,
            msg.event_t,
            msg.instrument,
            msg.status,
        )
    if isinstance(msg, BookSnapshot):
        return _encode_book(TEMPLATE_BOOK_SNAPSHOT, msg)
    if isinstance(msg, BookDelta):
        return _encode_book(TEMPLATE_BOOK_DELTA, msg)
    if isinstance(msg, Trade):
        return (
            _header(69, TEMPLATE_TRADE)
            + struct.pack(
                "<QQIQQQ",
                msg.feed_seq,
                msg.release_t,
                msg.instrument,
                msg.inst_seq,
                msg.event_t,
                msg.trade_id,
            )
            + encode_ticks128(msg.price)
            + struct.pack("<QB", msg.qty, msg.taker_side)
        )
    if isinstance(msg, Mark):
        return (
            _header(62, TEMPLATE_MARK)
            + struct.pack(
                "<QQIQQ",
                msg.feed_seq,
                msg.release_t,
                msg.instrument,
                msg.inst_seq,
                msg.event_t,
            )
            + encode_dec128(msg.value)
            + struct.pack("<BQ", 1 if msg.has_open_interest else 0, msg.open_interest)
        )
    if isinstance(msg, FundingRate):
        return (
            _header(104, TEMPLATE_FUNDING_RATE)
            + struct.pack(
                "<QQIQQ",
                msg.feed_seq,
                msg.release_t,
                msg.instrument,
                msg.inst_seq,
                msg.event_t,
            )
            + encode_dec128(msg.rate)
            + encode_dec128(msg.premium)
            + encode_dec128(msg.interest)
            + encode_dec128(msg.mark)
        )
    if isinstance(msg, IndexValue):
        return (
            _header(50, TEMPLATE_INDEX_VALUE)
            + struct.pack("<QQQQ", msg.feed_seq, msg.release_t, msg.ref_seq, msg.event_t)
            + encode_dec128(msg.value)
            + struct.pack("<B", 1 if msg.stale else 0)
        )
    if isinstance(msg, OptionForward):
        return (
            _header(57, TEMPLATE_OPTION_FORWARD)
            + struct.pack(
                "<QQQQQ", msg.feed_seq, msg.release_t, msg.ref_seq, msg.event_t, msg.expiry
            )
            + encode_dec128(msg.value)
        )
    if isinstance(msg, Fixing):
        return (
            _header(65, TEMPLATE_FIXING)
            + struct.pack(
                "<QQQQQQ",
                msg.feed_seq,
                msg.release_t,
                msg.ref_seq,
                msg.event_t,
                msg.expiry,
                msg.k,
            )
            + encode_dec128(msg.value)
        )
    if isinstance(msg, Settlement):
        return (
            _header(57, TEMPLATE_SETTLEMENT)
            + struct.pack(
                "<QQQQQ", msg.feed_seq, msg.release_t, msg.ref_seq, msg.event_t, msg.expiry
            )
            + encode_dec128(msg.price)
        )
    if isinstance(msg, RefSnapshot):
        parts = [
            _header(51, TEMPLATE_REF_SNAPSHOT),
            struct.pack("<QQQQ", msg.feed_seq, msg.release_t, msg.ref_seq, msg.index_event_t),
            encode_dec128(msg.index_value),
            struct.pack("<BB", 1 if msg.index_stale else 0, 1 if msg.has_index else 0),
            encode_group_header(33, len(msg.forwards)),
        ]
        for fwd in msg.forwards:
            parts.append(struct.pack("<QQ", fwd.expiry, fwd.event_t) + encode_dec128(fwd.value))
        parts.append(encode_group_header(33, len(msg.fixings)))
        for fix in msg.fixings:
            parts.append(struct.pack("<QQ", fix.expiry, fix.k) + encode_dec128(fix.value))
        return b"".join(parts)
    if isinstance(msg, ReleaseEnd):
        return _header(16, TEMPLATE_RELEASE_END) + struct.pack("<QQ", msg.feed_seq, msg.release_t)
    if isinstance(msg, Heartbeat):
        return _header(16, TEMPLATE_HEARTBEAT) + struct.pack("<QQ", msg.feed_seq, msg.release_t)
    if isinstance(msg, RunStatus):
        return (
            _header(34, TEMPLATE_RUN_STATUS)
            + encode_dec128(msg.k)
            + struct.pack("<QQB", msg.lag_ns, msg.late_count, 1 if msg.sealed else 0)
        )
    if isinstance(msg, RunEnded):
        return _header(8, TEMPLATE_RUN_ENDED) + struct.pack("<Q", msg.feed_seq)
    if isinstance(msg, DefinitionsEnd):
        return _header(12, TEMPLATE_DEFINITIONS_END) + struct.pack(
            "<IQ", msg.request_id, msg.def_seq
        )
    if isinstance(msg, BookOrders):
        parts = [
            _header(33, TEMPLATE_BOOK_ORDERS),
            struct.pack(
                "<QQIQIB",
                msg.feed_seq,
                msg.release_t,
                msg.instrument,
                msg.inst_seq,
                msg.part,
                1 if msg.last_part else 0,
            ),
            encode_group_header(33, len(msg.orders)),
        ]
        for entry in msg.orders:
            parts.append(
                struct.pack("<B", entry.side)
                + encode_ticks128(entry.price)
                + struct.pack(
                    "<QQ",
                    check_u64(entry.order_id, "order_id"),
                    check_u64(entry.qty, "qty"),
                )
            )
        return b"".join(parts)
    raise CodecError(f"unsupported sbe-md message type: {type(msg).__name__}")


def _decode_instruments_group(buf: bytes, pos: int) -> tuple[tuple[int, ...], int]:
    blk, count, pos = decode_group_header(buf, pos)
    if blk < 4:
        raise CodecError(f"instruments group block_length too small: {blk}")
    items: list[int] = []
    for _ in range(count):
        require_bytes(buf, pos, blk, "instruments group entry")
        (inst_id,) = struct.unpack_from("<I", buf, pos)
        items.append(int(inst_id))
        pos += blk
    return tuple(items), pos


def _decode_book_levels(buf: bytes, pos: int) -> tuple[tuple[BookLevel, ...], int]:
    blk, count, pos = decode_group_header(buf, pos)
    if blk < 25:
        raise CodecError(f"book levels group block_length too small: {blk}")
    levels: list[BookLevel] = []
    for _ in range(count):
        require_bytes(buf, pos, blk, "book level entry")
        (side,) = struct.unpack_from("<B", buf, pos)
        price = decode_ticks128(buf, pos + 1)
        (qty,) = struct.unpack_from("<Q", buf, pos + 17)
        levels.append(BookLevel(side=side, price=price, qty=qty))
        pos += blk
    return tuple(levels), pos


def _decode_book_orders(buf: bytes, pos: int) -> tuple[tuple[BookOrder, ...], int]:
    blk, count, pos = decode_group_header(buf, pos)
    if blk < 33:
        raise CodecError(f"book orders group block_length too small: {blk}")
    orders: list[BookOrder] = []
    for _ in range(count):
        require_bytes(buf, pos, blk, "book order entry")
        (side,) = struct.unpack_from("<B", buf, pos)
        price = decode_ticks128(buf, pos + 1)
        order_id, qty = struct.unpack_from("<QQ", buf, pos + 17)
        orders.append(BookOrder(side=side, price=price, order_id=order_id, qty=qty))
        pos += blk
    return tuple(orders), pos


def decode_md(buf: bytes) -> SbeMdMessage:
    """Decode an SBE-MD message (schema 22617, templates 1..25)."""
    hdr = decode_sbe_header(buf, 0)
    if hdr.schema_id != APP_SCHEMA_ID:
        raise CodecError(f"unexpected sbe-md schema id: {hdr.schema_id} (expected {APP_SCHEMA_ID})")
    body = SBE_HEADER_LEN
    require_bytes(buf, body, hdr.block_length, f"sbe-md template {hdr.template_id} root block")
    after_root = body + hdr.block_length
    tid = hdr.template_id

    if tid == TEMPLATE_MD_LOGON:
        token, _ = decode_var_str(buf, after_root)
        return MdLogon(token=token)
    if tid == TEMPLATE_MD_LOGON_ACK:
        require_bytes(buf, body, 37, "MdLogonAck")
        feed, proto, hb, snap_lvls, cash_dec = struct.unpack_from("<IIIII", buf, body)
        xyz_q = decode_dec128(buf, body + 20)
        return MdLogonAck(
            feed=feed,
            protocol_version=proto,
            heartbeat_ms=hb,
            snapshot_part_levels=snap_lvls,
            cash_decimals=cash_dec,
            xyz_quantum=xyz_q,
        )
    if tid == TEMPLATE_MD_LOGON_REJECT:
        require_bytes(buf, body, 2, "MdLogonReject")
        (reason,) = struct.unpack_from("<H", buf, body)
        return MdLogonReject(reason=reason)
    if tid == TEMPLATE_SUBSCRIBE:
        require_bytes(buf, body, 5, "Subscribe")
        req_id, scope = struct.unpack_from("<IB", buf, body)
        if hdr.version >= 6 and hdr.block_length >= 6:
            (orders_flag,) = struct.unpack_from("<B", buf, body + 5)
            orders = bool(orders_flag)
        else:
            orders = False
        insts, _ = _decode_instruments_group(buf, after_root)
        return Subscribe(request_id=req_id, scope=scope, instruments=insts, orders=orders)
    if tid == TEMPLATE_UNSUBSCRIBE:
        require_bytes(buf, body, 5, "Unsubscribe")
        req_id, scope = struct.unpack_from("<IB", buf, body)
        insts, _ = _decode_instruments_group(buf, after_root)
        return Unsubscribe(request_id=req_id, scope=scope, instruments=insts)
    if tid == TEMPLATE_SUBSCRIBE_ACK:
        require_bytes(buf, body, 4, "SubscribeAck")
        (req_id,) = struct.unpack_from("<I", buf, body)
        return SubscribeAck(request_id=req_id)
    if tid == TEMPLATE_SUBSCRIBE_REJECT:
        require_bytes(buf, body, 10, "SubscribeReject")
        req_id, reason, inst = struct.unpack_from("<IHI", buf, body)
        return SubscribeReject(request_id=req_id, reason=reason, instrument=inst)
    if tid == TEMPLATE_INSTRUMENT_DEFINITION:
        require_bytes(buf, body, 199, "InstrumentDefinition")
        feed_seq, rel_t, def_seq, ev_t, inst = struct.unpack_from("<QQQQI", buf, body)
        symbol = decode_fixed_ascii(buf, body + 36, 32)
        (kind,) = struct.unpack_from("<B", buf, body + 68)
        underlying = decode_fixed_ascii(buf, body + 69, 8)
        quote = decode_fixed_ascii(buf, body + 77, 8)
        settlement = decode_fixed_ascii(buf, body + 85, 8)
        contract_size = decode_dec128(buf, body + 93)
        tick = decode_dec128(buf, body + 110)
        lot = decode_dec128(buf, body + 127)
        min_qty, max_qty, fee_sched, expiry, listing_t = struct.unpack_from(
            "<QQIQQ", buf, body + 144
        )
        strike = decode_dec128(buf, body + 180)
        put_call, status = struct.unpack_from("<BB", buf, body + 197)
        return InstrumentDefinition(
            feed_seq=feed_seq,
            release_t=rel_t,
            def_seq=def_seq,
            event_t=ev_t,
            instrument=inst,
            symbol=symbol,
            kind=kind,
            underlying=underlying,
            quote=quote,
            settlement=settlement,
            contract_size=contract_size,
            tick=tick,
            lot=lot,
            min_qty=min_qty,
            max_qty=max_qty,
            fee_schedule=fee_sched,
            expiry=expiry,
            listing_time=listing_t,
            strike=strike,
            put_call=put_call,
            status=status,
        )
    if tid == TEMPLATE_INSTRUMENT_STATUS:
        require_bytes(buf, body, 37, "InstrumentStatus")
        feed_seq, rel_t, def_seq, ev_t, inst, status = struct.unpack_from("<QQQQIB", buf, body)
        return InstrumentStatusMsg(
            feed_seq=feed_seq,
            release_t=rel_t,
            def_seq=def_seq,
            event_t=ev_t,
            instrument=inst,
            status=status,
        )
    if tid in (TEMPLATE_BOOK_SNAPSHOT, TEMPLATE_BOOK_DELTA):
        require_bytes(buf, body, 33, "BookSnapshot/BookDelta")
        feed_seq, rel_t, inst, inst_seq, part, last_part = struct.unpack_from("<QQIQIB", buf, body)
        levels, _ = _decode_book_levels(buf, after_root)
        if tid == TEMPLATE_BOOK_SNAPSHOT:
            return BookSnapshot(
                feed_seq=feed_seq,
                release_t=rel_t,
                instrument=inst,
                inst_seq=inst_seq,
                part=part,
                last_part=bool(last_part),
                levels=levels,
            )
        return BookDelta(
            feed_seq=feed_seq,
            release_t=rel_t,
            instrument=inst,
            inst_seq=inst_seq,
            part=part,
            last_part=bool(last_part),
            levels=levels,
        )
    if tid == TEMPLATE_TRADE:
        require_bytes(buf, body, 69, "Trade")
        feed_seq, rel_t, inst, inst_seq, ev_t, trade_id = struct.unpack_from("<QQIQQQ", buf, body)
        price = decode_ticks128(buf, body + 44)
        qty, taker_side = struct.unpack_from("<QB", buf, body + 60)
        return Trade(
            feed_seq=feed_seq,
            release_t=rel_t,
            instrument=inst,
            inst_seq=inst_seq,
            event_t=ev_t,
            trade_id=trade_id,
            price=price,
            qty=qty,
            taker_side=taker_side,
        )
    if tid == TEMPLATE_MARK:
        require_bytes(buf, body, 53, "Mark")
        feed_seq, rel_t, inst, inst_seq, ev_t = struct.unpack_from("<QQIQQ", buf, body)
        value = decode_dec128(buf, body + 36)
        if hdr.block_length >= 62:
            has_oi, oi = struct.unpack_from("<BQ", buf, body + 53)
        else:
            has_oi, oi = 0, 0
        return Mark(
            feed_seq=feed_seq,
            release_t=rel_t,
            instrument=inst,
            inst_seq=inst_seq,
            event_t=ev_t,
            value=value,
            has_open_interest=bool(has_oi),
            open_interest=oi,
        )
    if tid == TEMPLATE_FUNDING_RATE:
        require_bytes(buf, body, 104, "FundingRate")
        feed_seq, rel_t, inst, inst_seq, ev_t = struct.unpack_from("<QQIQQ", buf, body)
        rate = decode_dec128(buf, body + 36)
        premium = decode_dec128(buf, body + 53)
        interest = decode_dec128(buf, body + 70)
        mark = decode_dec128(buf, body + 87)
        return FundingRate(
            feed_seq=feed_seq,
            release_t=rel_t,
            instrument=inst,
            inst_seq=inst_seq,
            event_t=ev_t,
            rate=rate,
            premium=premium,
            interest=interest,
            mark=mark,
        )
    if tid == TEMPLATE_INDEX_VALUE:
        require_bytes(buf, body, 50, "IndexValue")
        feed_seq, rel_t, ref_seq, ev_t = struct.unpack_from("<QQQQ", buf, body)
        value = decode_dec128(buf, body + 32)
        (stale,) = struct.unpack_from("<B", buf, body + 49)
        return IndexValue(
            feed_seq=feed_seq,
            release_t=rel_t,
            ref_seq=ref_seq,
            event_t=ev_t,
            value=value,
            stale=bool(stale),
        )
    if tid == TEMPLATE_OPTION_FORWARD:
        require_bytes(buf, body, 57, "OptionForward")
        feed_seq, rel_t, ref_seq, ev_t, expiry = struct.unpack_from("<QQQQQ", buf, body)
        value = decode_dec128(buf, body + 40)
        return OptionForward(
            feed_seq=feed_seq,
            release_t=rel_t,
            ref_seq=ref_seq,
            event_t=ev_t,
            expiry=expiry,
            value=value,
        )
    if tid == TEMPLATE_FIXING:
        require_bytes(buf, body, 65, "Fixing")
        feed_seq, rel_t, ref_seq, ev_t, expiry, k = struct.unpack_from("<QQQQQQ", buf, body)
        value = decode_dec128(buf, body + 48)
        return Fixing(
            feed_seq=feed_seq,
            release_t=rel_t,
            ref_seq=ref_seq,
            event_t=ev_t,
            expiry=expiry,
            k=k,
            value=value,
        )
    if tid == TEMPLATE_SETTLEMENT:
        require_bytes(buf, body, 57, "Settlement")
        feed_seq, rel_t, ref_seq, ev_t, expiry = struct.unpack_from("<QQQQQ", buf, body)
        settlement_price = decode_dec128(buf, body + 40)
        return Settlement(
            feed_seq=feed_seq,
            release_t=rel_t,
            ref_seq=ref_seq,
            event_t=ev_t,
            expiry=expiry,
            price=settlement_price,
        )
    if tid == TEMPLATE_REF_SNAPSHOT:
        require_bytes(buf, body, 51, "RefSnapshot")
        feed_seq, rel_t, ref_seq, idx_ev_t = struct.unpack_from("<QQQQ", buf, body)
        idx_val = decode_dec128(buf, body + 32)
        idx_stale, has_idx = struct.unpack_from("<BB", buf, body + 49)

        pos = after_root
        fwd_blk, fwd_cnt, pos = decode_group_header(buf, pos)
        if fwd_blk < 33:
            raise CodecError(f"ref snapshot forwards block_length too small: {fwd_blk}")
        forwards: list[RefForwardEntry] = []
        for _ in range(fwd_cnt):
            require_bytes(buf, pos, fwd_blk, "RefSnapshot forward entry")
            expiry, ev_t = struct.unpack_from("<QQ", buf, pos)
            val = decode_dec128(buf, pos + 16)
            forwards.append(RefForwardEntry(expiry=expiry, event_t=ev_t, value=val))
            pos += fwd_blk

        fix_blk, fix_cnt, pos = decode_group_header(buf, pos)
        if fix_blk < 33:
            raise CodecError(f"ref snapshot fixings block_length too small: {fix_blk}")
        fixings: list[RefFixingEntry] = []
        for _ in range(fix_cnt):
            require_bytes(buf, pos, fix_blk, "RefSnapshot fixing entry")
            expiry, k = struct.unpack_from("<QQ", buf, pos)
            val = decode_dec128(buf, pos + 16)
            fixings.append(RefFixingEntry(expiry=expiry, k=k, value=val))
            pos += fix_blk

        return RefSnapshot(
            feed_seq=feed_seq,
            release_t=rel_t,
            ref_seq=ref_seq,
            index_event_t=idx_ev_t,
            index_value=idx_val,
            index_stale=bool(idx_stale),
            has_index=bool(has_idx),
            forwards=tuple(forwards),
            fixings=tuple(fixings),
        )
    if tid == TEMPLATE_RELEASE_END:
        require_bytes(buf, body, 16, "ReleaseEnd")
        feed_seq, rel_t = struct.unpack_from("<QQ", buf, body)
        return ReleaseEnd(feed_seq=feed_seq, release_t=rel_t)
    if tid == TEMPLATE_HEARTBEAT:
        require_bytes(buf, body, 16, "Heartbeat")
        feed_seq, rel_t = struct.unpack_from("<QQ", buf, body)
        return Heartbeat(feed_seq=feed_seq, release_t=rel_t)
    if tid == TEMPLATE_RUN_STATUS:
        require_bytes(buf, body, 34, "RunStatus")
        k = decode_dec128(buf, body)
        lag_ns, late_count, sealed = struct.unpack_from("<QQB", buf, body + 17)
        return RunStatus(k=k, lag_ns=lag_ns, late_count=late_count, sealed=bool(sealed))
    if tid == TEMPLATE_RUN_ENDED:
        require_bytes(buf, body, 8, "RunEnded")
        (feed_seq,) = struct.unpack_from("<Q", buf, body)
        return RunEnded(feed_seq=feed_seq)
    if tid == TEMPLATE_DEFINITIONS_END:
        require_bytes(buf, body, 12, "DefinitionsEnd")
        req_id, def_seq = struct.unpack_from("<IQ", buf, body)
        return DefinitionsEnd(request_id=req_id, def_seq=def_seq)
    if tid == TEMPLATE_BOOK_ORDERS:
        require_bytes(buf, body, 33, "BookOrders")
        feed_seq, rel_t, inst, inst_seq, part, last_part = struct.unpack_from("<QQIQIB", buf, body)
        book_orders, _ = _decode_book_orders(buf, after_root)
        return BookOrders(
            feed_seq=feed_seq,
            release_t=rel_t,
            instrument=inst,
            inst_seq=inst_seq,
            part=part,
            last_part=bool(last_part),
            orders=book_orders,
        )

    raise CodecError(f"unknown sbe-md template id: {tid}")


class SbeMdClient:
    """Async SBE Market Data client over TLS (4-byte LE framing)."""

    def __init__(
        self,
        *,
        token: str,
        host: str = DEFAULT_SBE_MD_HOST,
        port: int = DEFAULT_SBE_MD_PORT,
        ssl_context: ssl.SSLContext | bool | None = None,
        connect_timeout: float = 10.0,
        liveness_timeout_s: float | None = None,
    ) -> None:
        if liveness_timeout_s is not None and liveness_timeout_s <= 0:
            raise ValueError("liveness_timeout_s must be positive")
        self._token = token
        self._host = host
        self._port = port
        self._ssl_context: ssl.SSLContext | bool = (
            ssl.create_default_context() if ssl_context is None else ssl_context
        )
        self._connect_timeout = connect_timeout
        self._liveness_timeout_override: float | None = liveness_timeout_s
        self._liveness_timeout_s: float = (
            _LIVENESS_MULTIPLIER * _DEFAULT_MD_HEARTBEAT_S
            if liveness_timeout_s is None
            else liveness_timeout_s
        )
        self._terminal_error: SessionError | None = None
        self._last_rx_monotonic: float = time.monotonic()
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._rx_buf: bytearray = bytearray()

    @property
    def liveness_timeout_s(self) -> float:
        """Return the active silent-network-cut liveness timeout in seconds."""
        return self._liveness_timeout_s

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def connect(self) -> MdLogonAck:
        """Open TLS connection, send ``MdLogon (1)``, and await ``MdLogonAck (2)``."""
        self._terminal_error = None
        self._rx_buf.clear()
        self._reader, self._writer = await open_stream_connection(
            self._host,
            self._port,
            ssl_context=self._ssl_context,
            timeout=self._connect_timeout,
            protocol="sbe-md",
        )
        self._last_rx_monotonic = time.monotonic()
        try:
            await self.send_message(MdLogon(token=self._token))
            reply = await asyncio.wait_for(
                self._read_message(enforce_liveness=False),
                timeout=self._connect_timeout,
            )
        except asyncio.CancelledError:
            self._abort_connection()
            raise
        except TimeoutError as exc:
            self._abort_connection()
            raise SessionError(
                f"sbe-md logon timed out after {self._connect_timeout:.3g}s"
            ) from exc
        except OSError as exc:
            self._abort_connection()
            raise SessionError(f"sbe-md logon failed: {exc}") from exc
        except Exception:
            self._abort_connection()
            raise
        if isinstance(reply, MdLogonAck):
            hb_s = (
                reply.heartbeat_ms / 1000.0 if reply.heartbeat_ms > 0 else _DEFAULT_MD_HEARTBEAT_S
            )
            self._liveness_timeout_s = (
                self._liveness_timeout_override
                if self._liveness_timeout_override is not None
                else _LIVENESS_MULTIPLIER * hb_s
            )
            return reply
        if isinstance(reply, MdLogonReject):
            await self.close()
            raise SessionError(
                f"sbe-md logon rejected with reason code {reply.reason}",
                code=reply.reason,
            )
        await self.close()
        raise ProtocolError(f"unexpected sbe-md logon response: {type(reply).__name__}")

    def _abort_connection(self) -> None:
        self._terminal_error = None
        writer = self._writer
        self._reader = None
        self._writer = None
        self._rx_buf.clear()
        if writer is not None:
            abort_writer(writer)

    async def close(self) -> None:
        """Close the underlying TLS stream."""
        writer = self._writer
        self._reader = None
        self._writer = None
        self._rx_buf.clear()
        if writer is not None:
            await close_writer(writer)

    def _fail_terminal(
        self,
        err: SessionError,
        *,
        cause: BaseException | None = None,
    ) -> NoReturn:
        self._terminal_error = err
        writer = self._writer
        self._reader = None
        self._writer = None
        self._rx_buf.clear()
        if writer is not None:
            abort_writer(writer)
        if cause is not None:
            raise err from cause
        raise err

    def _fail_heartbeat_timeout(self) -> NoReturn:
        self._fail_terminal(
            HeartbeatTimeoutError(
                f"sbe-md liveness timeout: no data received for {self._liveness_timeout_s:.3g}s"
            )
        )

    async def send_message(self, msg: SbeMdMessage) -> None:
        """Encode and transmit a length-prefixed SBE-MD message."""
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._writer is None:
            raise SessionError("sbe-md client is not connected")
        await write_and_drain(self._writer, encode_md_frame(encode_md(msg)), protocol="sbe-md")

    async def subscribe(
        self,
        *,
        request_id: int,
        scope: MdScope | int,
        instruments: Sequence[int] = (),
        orders: bool = False,
    ) -> None:
        """Send ``Subscribe (4)``."""
        await self.send_message(
            Subscribe(
                request_id=request_id,
                scope=int(scope),
                instruments=tuple(instruments),
                orders=orders,
            )
        )

    async def unsubscribe(
        self,
        *,
        request_id: int,
        scope: MdScope | int,
        instruments: Sequence[int] = (),
    ) -> None:
        """Send ``Unsubscribe (5)``."""
        await self.send_message(
            Unsubscribe(request_id=request_id, scope=int(scope), instruments=tuple(instruments))
        )

    async def _fill_rx_buf(self, needed: int, *, enforce_liveness: bool) -> None:
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._reader is None:
            raise SessionError("sbe-md client is not connected")
        while len(self._rx_buf) < needed:
            if enforce_liveness:
                try:
                    timeout = await compute_read_timeout(
                        self._last_rx_monotonic + self._liveness_timeout_s
                    )
                    async with asyncio.timeout(timeout):
                        chunk = await self._reader.read(needed - len(self._rx_buf))
                except TimeoutError:
                    self._fail_heartbeat_timeout()
                except OSError as exc:
                    self._fail_terminal(
                        SessionError(f"sbe-md connection closed: {exc}"),
                        cause=exc,
                    )
            else:
                try:
                    chunk = await self._reader.read(needed - len(self._rx_buf))
                except OSError as exc:
                    self._fail_terminal(
                        SessionError(f"sbe-md connection closed: {exc}"),
                        cause=exc,
                    )
            if not chunk:
                self._fail_terminal(SessionError("sbe-md connection closed by peer"))
            self._last_rx_monotonic = time.monotonic()
            self._rx_buf.extend(chunk)

    async def _read_message(self, *, enforce_liveness: bool) -> SbeMdMessage:
        await self._fill_rx_buf(MD_LENGTH_PREFIX_LEN, enforce_liveness=enforce_liveness)
        length = decode_md_length(bytes(self._rx_buf[:MD_LENGTH_PREFIX_LEN]))
        frame_len = MD_LENGTH_PREFIX_LEN + length
        await self._fill_rx_buf(frame_len, enforce_liveness=enforce_liveness)
        payload = bytes(self._rx_buf[MD_LENGTH_PREFIX_LEN:frame_len])
        del self._rx_buf[:frame_len]
        return decode_md(payload)

    async def read_message(self) -> SbeMdMessage:
        """Read and decode the next length-prefixed SBE-MD message."""
        return await self._read_message(enforce_liveness=True)

    def __aiter__(self) -> AsyncIterator[SbeMdMessage]:
        return self._iter_messages()

    async def _iter_messages(self) -> AsyncIterator[SbeMdMessage]:
        if self._terminal_error is not None:
            raise self._terminal_error
        while self._reader is not None:
            try:
                yield await self.read_message()
            except HeartbeatTimeoutError:
                raise
            except SessionError:
                break
