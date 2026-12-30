# SPDX-License-Identifier: MIT
"""SBE Order Entry codecs (Schema 22617 v6, Templates 100..130) and async FIXP/TLS client."""

from __future__ import annotations

import asyncio
import ssl
import struct
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, NoReturn, Self

from xynthex._stream import (
    abort_writer,
    close_writer,
    compute_read_timeout,
    drain_writer,
    open_stream_connection,
    write_frame,
)
from xynthex.errors import CodecError, HeartbeatTimeoutError, ProtocolError, SessionError
from xynthex.sbe.codec import (
    SBE_HEADER_LEN,
    SOFH_HEADER_LEN,
    SbeHeader,
    check_u64,
    decode_dec128,
    decode_quanta128,
    decode_sbe_header,
    decode_sofh_header,
    decode_ticks128,
    decode_var_str,
    encode_dec128,
    encode_quanta128,
    encode_sbe_header,
    encode_sofh,
    encode_ticks128,
    encode_var_str,
    require_bytes,
)
from xynthex.sbe.fixp import (
    FIXP_SCHEMA_ID,
    Establish,
    EstablishmentAck,
    EstablishmentReject,
    FixpMessage,
    Negotiate,
    NegotiationReject,
    NegotiationResponse,
    Sequence,
    Terminate,
    UnsequencedHeartbeat,
    decode_fixp,
    encode_fixp,
)
from xynthex.sbe.md import APP_SCHEMA_ID, APP_SCHEMA_VERSION
from xynthex.types import (
    DEFAULT_SBE_OE_HOST,
    DEFAULT_SBE_OE_PORT,
    EXEC_INST_LONG_LEG,
    EXEC_INST_SHORT_LEG,
    CodMode,
    Dec128,
    FixpFlow,
    MassCancelScope,
    MassCancelSide,
    OrderRefBy,
    OrdType,
    PositionSide,
    Side,
    Tif,
    TriggerOp,
    TriggerSource,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

TEMPLATE_CREDENTIALS: int = 100
TEMPLATE_NEW_ORDER: int = 101
TEMPLATE_CANCEL_ORDER: int = 102
TEMPLATE_REPLACE_ORDER: int = 103
TEMPLATE_REPORT_REPLAY_REQUEST: int = 104
TEMPLATE_PLACE_TRIGGER: int = 105
TEMPLATE_CANCEL_TRIGGER: int = 106
TEMPLATE_MASS_CANCEL: int = 107

TEMPLATE_SESSION_INFO: int = 110
TEMPLATE_ORDER_ACCEPTED: int = 111
TEMPLATE_ORDER_REJECTED: int = 112
TEMPLATE_FILL: int = 113
TEMPLATE_ORDER_DONE: int = 114
TEMPLATE_ORDER_REPLACED: int = 115
TEMPLATE_REPLACE_REJECTED: int = 116
TEMPLATE_CANCEL_REJECTED: int = 117
TEMPLATE_EDGE_REJECT: int = 118
TEMPLATE_REPLAY_GAP: int = 119
TEMPLATE_REPLAY_COMPLETE: int = 120
TEMPLATE_SESSION_CLOSED: int = 121
TEMPLATE_ADL_CLOSE: int = 122
TEMPLATE_LIQUIDATION_STATUS: int = 123
TEMPLATE_ORDER_RUN_ENDED: int = 124
TEMPLATE_TRIGGER_ACCEPTED: int = 125
TEMPLATE_TRIGGER_REJECTED: int = 126
TEMPLATE_TRIGGER_FIRED: int = 127
TEMPLATE_TRIGGER_CANCELLED: int = 128
TEMPLATE_TRIGGER_DEFERRED: int = 129
TEMPLATE_MASS_CANCEL_REPORT: int = 130

_S_RPT_HDR = struct.Struct("<QQIQIB")  # 33 bytes
_S_ORD_PART = struct.Struct("<QQIBQ")  # 29 bytes (offsets 33..61)
_LIVENESS_MULTIPLIER: int = 3
_DEFAULT_OE_KEEPALIVE_S: float = 5.0

_NEGOTIATION_REJECT_CODES: dict[int, str] = {
    0: "Credentials",
    1: "FlowTypeNotSupported",
    2: "DuplicateId",
    3: "Unspecified",
}

_ESTABLISHMENT_REJECT_CODES: dict[int, str] = {
    0: "Unnegotiated",
    1: "AlreadyEstablished",
    2: "SessionBlocked",
    3: "KeepaliveInterval",
    4: "Credentials",
    5: "Unspecified",
}


def _format_fixp_reject(step: str, codes: dict[int, str], code: int, reason: str) -> str:
    name = codes.get(code)
    code_desc = f"{name}, code {code}" if name is not None else f"code {code}"
    if reason:
        return f"fixp {step} rejected ({code_desc}): {reason}"
    return f"fixp {step} rejected ({code_desc})"


@dataclass(frozen=True, slots=True)
class ReportHeader:
    """Common 33-byte report header (``RPT_HDR``)."""

    acct_seq: int
    seq: int
    index: int
    t: int
    session: int
    replayed: bool


@dataclass(frozen=True, slots=True)
class OrderReportHeader:
    """Common 87-byte order report header (``ORD_HDR``)."""

    report: ReportHeader
    order_id: int
    cl_ord_id: int
    instrument: int
    side: int
    cum_qty: int
    cum_cash: int
    leaves: int
    status: int


@dataclass(frozen=True, slots=True)
class Credentials:
    """Credentials (template 100, block 5 + varString secret)."""

    account: int
    cod: int
    secret: str


@dataclass(frozen=True, slots=True)
class NewOrder:
    """NewOrder (template 101, block 48)."""

    cl_ord_id: int
    instrument: int
    side: int
    qty: int
    ord_type: int
    price: int
    tif: int
    exec_inst: int = 0
    display_qty: int = 0


@dataclass(frozen=True, slots=True)
class CancelOrder:
    """CancelOrder (template 102, block 17)."""

    by: int
    order_id: int
    cl_ord_id: int


@dataclass(frozen=True, slots=True)
class ReplaceOrder:
    """ReplaceOrder (template 103, block 41)."""

    by: int
    order_id: int
    cl_ord_id: int
    price: int
    qty: int


@dataclass(frozen=True, slots=True)
class ReportReplayRequest:
    """ReportReplayRequest (template 104, block 8)."""

    from_seq: int


@dataclass(frozen=True, slots=True)
class PlaceTrigger:
    """PlaceTrigger (template 105, block 67).

    ``oco`` is a shared OCO group identifier across linked legs (``0`` if none),
    not a partner ``cl_ord_id``.
    ``position_side`` is 0=none, 1=long, 2=short (schema v5).
    """

    cl_ord_id: int
    instrument: int
    side: int
    qty: int
    source: int
    op: int
    level: int
    ord_type: int
    price: int
    tif: int
    reduce_only: bool
    oco: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class CancelTrigger:
    """CancelTrigger (template 106, block 8)."""

    cl_ord_id: int


@dataclass(frozen=True, slots=True)
class MassCancel:
    """MassCancel (template 107, block 7)."""

    scope: int
    instrument: int
    side: int
    triggers: bool = False


@dataclass(frozen=True, slots=True)
class SessionInfo:
    """SessionInfo (template 110, block 30)."""

    session: int
    account: int
    cod: int
    cash_decimals: int
    xyz_quantum: Dec128


@dataclass(frozen=True, slots=True)
class OrderAccepted:
    """OrderAccepted (template 111, block 124)."""

    order: OrderReportHeader
    req_ref: int
    req_session: int
    limit: int
    position_side: int = 0
    display_qty: int = 0


@dataclass(frozen=True, slots=True)
class OrderRejected:
    """OrderRejected (template 112, block 104 + varString text)."""

    order: OrderReportHeader
    req_ref: int
    req_session: int
    reason: int
    sub_code: int
    text: str
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class Fill:
    """Fill (template 113, block 137)."""

    order: OrderReportHeader
    trade_id: int
    liquidity: int
    price: int
    qty: int
    fee: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class OrderDone:
    """OrderDone (template 114, block 102)."""

    order: OrderReportHeader
    terminal: int
    cancel_reason: int
    req_ref: int = 0
    req_session: int = 0
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class OrderReplaced:
    """OrderReplaced (template 115, block 124)."""

    order: OrderReportHeader
    req_ref: int
    req_session: int
    price: int
    qty: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class ReplaceRejected:
    """ReplaceRejected (template 116, block 104)."""

    order: OrderReportHeader
    req_ref: int
    req_session: int
    reason: int
    sub_code: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class CancelRejected:
    """CancelRejected (template 117, block 102)."""

    order: OrderReportHeader
    req_ref: int
    req_session: int
    reason: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class EdgeReject:
    """EdgeReject (template 118, block 28 + varString text)."""

    ref_template: int
    req_ref: int
    cl_ord_id: int
    order_id: int
    reason: int
    text: str


@dataclass(frozen=True, slots=True)
class ReplayGap:
    """ReplayGap (template 119, block 8)."""

    oldest: int


@dataclass(frozen=True, slots=True)
class ReplayComplete:
    """ReplayComplete (template 120, block 16)."""

    through: int
    latest: int


@dataclass(frozen=True, slots=True)
class SessionClosed:
    """SessionClosed (template 121, block 38)."""

    report: ReportHeader
    close_reason: int
    cancelled: int


@dataclass(frozen=True, slots=True)
class AdlClose:
    """AdlClose (template 122, block 72)."""

    report: ReportHeader
    instrument: int
    side: int
    lots: int
    position: int
    cash: int
    at_mark: bool
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class LiquidationStatus:
    """LiquidationStatus (template 123, block 35)."""

    report: ReportHeader
    state: int
    outcome: int


@dataclass(frozen=True, slots=True)
class OrderRunEnded:
    """OrderRunEnded (template 124, block 8)."""

    feed_seq: int


@dataclass(frozen=True, slots=True)
class TriggerAccepted:
    """TriggerAccepted (template 125, block 120)."""

    report: ReportHeader
    req_ref: int
    req_session: int
    trigger_id: int
    cl_ord_id: int
    instrument: int
    side: int
    qty: int
    source: int
    op: int
    level: int
    ord_type: int
    price: int
    tif: int
    reduce_only: bool
    oco: int
    position_side: int = 0


@dataclass(frozen=True, slots=True)
class TriggerRejected:
    """TriggerRejected (template 126, block 54)."""

    report: ReportHeader
    req_ref: int
    req_session: int
    cl_ord_id: int
    reason: int


@dataclass(frozen=True, slots=True)
class TriggerFired:
    """TriggerFired (template 127, block 57)."""

    report: ReportHeader
    trigger_id: int
    cl_ord_id: int
    qty: int


@dataclass(frozen=True, slots=True)
class TriggerCancelled:
    """TriggerCancelled (template 128, block 54)."""

    report: ReportHeader
    req_ref: int
    req_session: int
    trigger_id: int
    reason: int


@dataclass(frozen=True, slots=True)
class TriggerDeferred:
    """TriggerDeferred (template 129, block 41)."""

    report: ReportHeader
    trigger_id: int


@dataclass(frozen=True, slots=True)
class MassCancelReport:
    """MassCancelReport (template 130, block 63)."""

    report: ReportHeader
    req_ref: int
    req_session: int
    scope: int
    instrument: int
    side: int
    triggers: bool
    outcome: int
    orders: int
    triggers_cancelled: int
    reason: int


type SbeOeMessage = (
    Credentials
    | NewOrder
    | CancelOrder
    | ReplaceOrder
    | ReportReplayRequest
    | PlaceTrigger
    | CancelTrigger
    | MassCancel
    | SessionInfo
    | OrderAccepted
    | OrderRejected
    | Fill
    | OrderDone
    | OrderReplaced
    | ReplaceRejected
    | CancelRejected
    | EdgeReject
    | ReplayGap
    | ReplayComplete
    | SessionClosed
    | AdlClose
    | LiquidationStatus
    | OrderRunEnded
    | TriggerAccepted
    | TriggerRejected
    | TriggerFired
    | TriggerCancelled
    | TriggerDeferred
    | MassCancelReport
)

type SbeOeWireMessage = FixpMessage | SbeOeMessage


def _header(block_length: int, template_id: int) -> bytes:
    return encode_sbe_header(
        SbeHeader(
            block_length=block_length,
            template_id=template_id,
            schema_id=APP_SCHEMA_ID,
            version=APP_SCHEMA_VERSION,
        )
    )


def _encode_rpt_hdr(hdr: ReportHeader) -> bytes:
    return _S_RPT_HDR.pack(
        hdr.acct_seq,
        hdr.seq,
        hdr.index,
        hdr.t,
        hdr.session,
        1 if hdr.replayed else 0,
    )


def _decode_rpt_hdr(buf: bytes, offset: int) -> ReportHeader:
    require_bytes(buf, offset, 33, "ReportHeader")
    acct_seq, seq, index, t, session, replayed = _S_RPT_HDR.unpack_from(buf, offset)
    return ReportHeader(
        acct_seq=acct_seq,
        seq=seq,
        index=index,
        t=t,
        session=session,
        replayed=bool(replayed),
    )


def _encode_ord_hdr(hdr: OrderReportHeader) -> bytes:
    return (
        _encode_rpt_hdr(hdr.report)
        + _S_ORD_PART.pack(hdr.order_id, hdr.cl_ord_id, hdr.instrument, hdr.side, hdr.cum_qty)
        + encode_quanta128(hdr.cum_cash)
        + struct.pack("<QB", hdr.leaves, hdr.status)
    )


def _decode_ord_hdr(buf: bytes, offset: int) -> OrderReportHeader:
    require_bytes(buf, offset, 87, "OrderReportHeader")
    rpt = _decode_rpt_hdr(buf, offset)
    order_id, cl_ord_id, instrument, side, cum_qty = _S_ORD_PART.unpack_from(buf, offset + 33)
    cum_cash = decode_quanta128(buf, offset + 62)
    leaves, status = struct.unpack_from("<QB", buf, offset + 78)
    return OrderReportHeader(
        report=rpt,
        order_id=order_id,
        cl_ord_id=cl_ord_id,
        instrument=instrument,
        side=side,
        cum_qty=cum_qty,
        cum_cash=cum_cash,
        leaves=leaves,
        status=status,
    )


def encode_oe(msg: SbeOeMessage) -> bytes:
    """Encode an SBE-OE message (without SOFH wrapper)."""
    if isinstance(msg, Credentials):
        return (
            _header(5, TEMPLATE_CREDENTIALS)
            + struct.pack("<IB", msg.account, msg.cod)
            + encode_var_str(msg.secret)
        )
    if isinstance(msg, NewOrder):
        return (
            _header(48, TEMPLATE_NEW_ORDER)
            + struct.pack("<QIBQB", msg.cl_ord_id, msg.instrument, msg.side, msg.qty, msg.ord_type)
            + encode_ticks128(msg.price)
            + struct.pack(
                "<BBQ",
                msg.tif,
                msg.exec_inst,
                check_u64(msg.display_qty, "display_qty"),
            )
        )
    if isinstance(msg, CancelOrder):
        return _header(17, TEMPLATE_CANCEL_ORDER) + struct.pack(
            "<BQQ", msg.by, msg.order_id, msg.cl_ord_id
        )
    if isinstance(msg, ReplaceOrder):
        return (
            _header(41, TEMPLATE_REPLACE_ORDER)
            + struct.pack("<BQQ", msg.by, msg.order_id, msg.cl_ord_id)
            + encode_ticks128(msg.price)
            + struct.pack("<Q", msg.qty)
        )
    if isinstance(msg, ReportReplayRequest):
        return _header(8, TEMPLATE_REPORT_REPLAY_REQUEST) + struct.pack("<Q", msg.from_seq)
    if isinstance(msg, PlaceTrigger):
        return (
            _header(67, TEMPLATE_PLACE_TRIGGER)
            + struct.pack(
                "<QIBQBB",
                msg.cl_ord_id,
                msg.instrument,
                msg.side,
                msg.qty,
                msg.source,
                msg.op,
            )
            + encode_ticks128(msg.level)
            + struct.pack("<B", msg.ord_type)
            + encode_ticks128(msg.price)
            + struct.pack("<BBQB", msg.tif, 1 if msg.reduce_only else 0, msg.oco, msg.position_side)
        )
    if isinstance(msg, CancelTrigger):
        return _header(8, TEMPLATE_CANCEL_TRIGGER) + struct.pack("<Q", msg.cl_ord_id)
    if isinstance(msg, MassCancel):
        return _header(7, TEMPLATE_MASS_CANCEL) + struct.pack(
            "<BIBB", msg.scope, msg.instrument, msg.side, 1 if msg.triggers else 0
        )
    if isinstance(msg, SessionInfo):
        return (
            _header(30, TEMPLATE_SESSION_INFO)
            + struct.pack("<IIBI", msg.session, msg.account, msg.cod, msg.cash_decimals)
            + encode_dec128(msg.xyz_quantum)
        )
    if isinstance(msg, OrderAccepted):
        return (
            _header(124, TEMPLATE_ORDER_ACCEPTED)
            + _encode_ord_hdr(msg.order)
            + struct.pack("<QI", msg.req_ref, msg.req_session)
            + encode_ticks128(msg.limit)
            + struct.pack(
                "<BQ",
                msg.position_side,
                check_u64(msg.display_qty, "display_qty"),
            )
        )
    if isinstance(msg, OrderRejected):
        return (
            _header(104, TEMPLATE_ORDER_REJECTED)
            + _encode_ord_hdr(msg.order)
            + struct.pack(
                "<QIHHB",
                msg.req_ref,
                msg.req_session,
                msg.reason,
                msg.sub_code,
                msg.position_side,
            )
            + encode_var_str(msg.text)
        )
    if isinstance(msg, Fill):
        return (
            _header(137, TEMPLATE_FILL)
            + _encode_ord_hdr(msg.order)
            + struct.pack("<QB", msg.trade_id, msg.liquidity)
            + encode_ticks128(msg.price)
            + struct.pack("<Q", msg.qty)
            + encode_quanta128(msg.fee)
            + struct.pack("<B", msg.position_side)
        )
    if isinstance(msg, OrderDone):
        return (
            _header(102, TEMPLATE_ORDER_DONE)
            + _encode_ord_hdr(msg.order)
            + struct.pack(
                "<BBQIB",
                msg.terminal,
                msg.cancel_reason,
                msg.req_ref,
                msg.req_session,
                msg.position_side,
            )
        )
    if isinstance(msg, OrderReplaced):
        return (
            _header(124, TEMPLATE_ORDER_REPLACED)
            + _encode_ord_hdr(msg.order)
            + struct.pack("<QI", msg.req_ref, msg.req_session)
            + encode_ticks128(msg.price)
            + struct.pack("<QB", msg.qty, msg.position_side)
        )
    if isinstance(msg, ReplaceRejected):
        return (
            _header(104, TEMPLATE_REPLACE_REJECTED)
            + _encode_ord_hdr(msg.order)
            + struct.pack(
                "<QIHHB",
                msg.req_ref,
                msg.req_session,
                msg.reason,
                msg.sub_code,
                msg.position_side,
            )
        )
    if isinstance(msg, CancelRejected):
        return (
            _header(102, TEMPLATE_CANCEL_REJECTED)
            + _encode_ord_hdr(msg.order)
            + struct.pack("<QIHB", msg.req_ref, msg.req_session, msg.reason, msg.position_side)
        )
    if isinstance(msg, EdgeReject):
        return (
            _header(28, TEMPLATE_EDGE_REJECT)
            + struct.pack(
                "<HQQQH",
                msg.ref_template,
                msg.req_ref,
                msg.cl_ord_id,
                msg.order_id,
                msg.reason,
            )
            + encode_var_str(msg.text)
        )
    if isinstance(msg, ReplayGap):
        return _header(8, TEMPLATE_REPLAY_GAP) + struct.pack("<Q", msg.oldest)
    if isinstance(msg, ReplayComplete):
        return _header(16, TEMPLATE_REPLAY_COMPLETE) + struct.pack("<QQ", msg.through, msg.latest)
    if isinstance(msg, SessionClosed):
        return (
            _header(38, TEMPLATE_SESSION_CLOSED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<BI", msg.close_reason, msg.cancelled)
        )
    if isinstance(msg, AdlClose):
        return (
            _header(72, TEMPLATE_ADL_CLOSE)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<IBQq", msg.instrument, msg.side, msg.lots, msg.position)
            + encode_quanta128(msg.cash)
            + struct.pack("<BB", 1 if msg.at_mark else 0, msg.position_side)
        )
    if isinstance(msg, LiquidationStatus):
        return (
            _header(35, TEMPLATE_LIQUIDATION_STATUS)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<BB", msg.state, msg.outcome)
        )
    if isinstance(msg, OrderRunEnded):
        return _header(8, TEMPLATE_ORDER_RUN_ENDED) + struct.pack("<Q", msg.feed_seq)
    if isinstance(msg, TriggerAccepted):
        return (
            _header(120, TEMPLATE_TRIGGER_ACCEPTED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack(
                "<QIQQIBQBB",
                msg.req_ref,
                msg.req_session,
                msg.trigger_id,
                msg.cl_ord_id,
                msg.instrument,
                msg.side,
                msg.qty,
                msg.source,
                msg.op,
            )
            + encode_ticks128(msg.level)
            + struct.pack("<B", msg.ord_type)
            + encode_ticks128(msg.price)
            + struct.pack("<BBQB", msg.tif, 1 if msg.reduce_only else 0, msg.oco, msg.position_side)
        )
    if isinstance(msg, TriggerRejected):
        return (
            _header(54, TEMPLATE_TRIGGER_REJECTED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<QIQB", msg.req_ref, msg.req_session, msg.cl_ord_id, msg.reason)
        )
    if isinstance(msg, TriggerFired):
        return (
            _header(57, TEMPLATE_TRIGGER_FIRED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<QQQ", msg.trigger_id, msg.cl_ord_id, msg.qty)
        )
    if isinstance(msg, TriggerCancelled):
        return (
            _header(54, TEMPLATE_TRIGGER_CANCELLED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<QIQB", msg.req_ref, msg.req_session, msg.trigger_id, msg.reason)
        )
    if isinstance(msg, TriggerDeferred):
        return (
            _header(41, TEMPLATE_TRIGGER_DEFERRED)
            + _encode_rpt_hdr(msg.report)
            + struct.pack("<Q", msg.trigger_id)
        )
    if isinstance(msg, MassCancelReport):
        return (
            _header(63, TEMPLATE_MASS_CANCEL_REPORT)
            + _encode_rpt_hdr(msg.report)
            + struct.pack(
                "<QIBIBBBIIH",
                msg.req_ref,
                msg.req_session,
                msg.scope,
                msg.instrument,
                msg.side,
                1 if msg.triggers else 0,
                msg.outcome,
                msg.orders,
                msg.triggers_cancelled,
                msg.reason,
            )
        )
    raise CodecError(f"unsupported sbe-oe message type: {type(msg).__name__}")


def decode_oe(buf: bytes) -> SbeOeMessage:
    """Decode an SBE-OE message (schema 22617, templates 100..130)."""
    hdr = decode_sbe_header(buf, 0)
    if hdr.schema_id != APP_SCHEMA_ID:
        raise CodecError(f"unexpected sbe-oe schema id: {hdr.schema_id} (expected {APP_SCHEMA_ID})")
    body = SBE_HEADER_LEN
    require_bytes(buf, body, hdr.block_length, f"sbe-oe template {hdr.template_id} root block")
    after_root = body + hdr.block_length
    tid = hdr.template_id

    if tid == TEMPLATE_CREDENTIALS:
        require_bytes(buf, body, 5, "Credentials")
        account, cod = struct.unpack_from("<IB", buf, body)
        secret, _ = decode_var_str(buf, after_root)
        return Credentials(account=account, cod=cod, secret=secret)
    if tid == TEMPLATE_NEW_ORDER:
        require_bytes(buf, body, 39, "NewOrder")
        cl_ord_id, inst, side, qty, ord_type = struct.unpack_from("<QIBQB", buf, body)
        price = decode_ticks128(buf, body + 22)
        (tif,) = struct.unpack_from("<B", buf, body + 38)
        if hdr.version >= 4 and hdr.block_length >= 40:
            (exec_inst,) = struct.unpack_from("<B", buf, body + 39)
        else:
            exec_inst = 0
        if hdr.version >= 6 and hdr.block_length >= 48:
            (display_qty,) = struct.unpack_from("<Q", buf, body + 40)
        else:
            display_qty = 0
        return NewOrder(
            cl_ord_id=cl_ord_id,
            instrument=inst,
            side=side,
            qty=qty,
            ord_type=ord_type,
            price=price,
            tif=tif,
            exec_inst=exec_inst,
            display_qty=display_qty,
        )
    if tid == TEMPLATE_CANCEL_ORDER:
        require_bytes(buf, body, 17, "CancelOrder")
        by, order_id, cl_ord_id = struct.unpack_from("<BQQ", buf, body)
        return CancelOrder(by=by, order_id=order_id, cl_ord_id=cl_ord_id)
    if tid == TEMPLATE_REPLACE_ORDER:
        require_bytes(buf, body, 41, "ReplaceOrder")
        by, order_id, cl_ord_id = struct.unpack_from("<BQQ", buf, body)
        price = decode_ticks128(buf, body + 17)
        (qty,) = struct.unpack_from("<Q", buf, body + 33)
        return ReplaceOrder(by=by, order_id=order_id, cl_ord_id=cl_ord_id, price=price, qty=qty)
    if tid == TEMPLATE_REPORT_REPLAY_REQUEST:
        require_bytes(buf, body, 8, "ReportReplayRequest")
        (from_seq,) = struct.unpack_from("<Q", buf, body)
        return ReportReplayRequest(from_seq=from_seq)
    if tid == TEMPLATE_PLACE_TRIGGER:
        require_bytes(buf, body, 66, "PlaceTrigger")
        cl_ord_id, inst, side, qty, source, op = struct.unpack_from("<QIBQBB", buf, body)
        level = decode_ticks128(buf, body + 23)
        (ord_type,) = struct.unpack_from("<B", buf, body + 39)
        price = decode_ticks128(buf, body + 40)
        tif, reduce_only, oco = struct.unpack_from("<BBQ", buf, body + 56)
        if hdr.version >= 5 and hdr.block_length >= 67:
            (position_side,) = struct.unpack_from("<B", buf, body + 66)
        else:
            position_side = 0
        return PlaceTrigger(
            cl_ord_id=cl_ord_id,
            instrument=inst,
            side=side,
            qty=qty,
            source=source,
            op=op,
            level=level,
            ord_type=ord_type,
            price=price,
            tif=tif,
            reduce_only=bool(reduce_only),
            oco=oco,
            position_side=position_side,
        )
    if tid == TEMPLATE_CANCEL_TRIGGER:
        require_bytes(buf, body, 8, "CancelTrigger")
        (cl_ord_id,) = struct.unpack_from("<Q", buf, body)
        return CancelTrigger(cl_ord_id=cl_ord_id)
    if tid == TEMPLATE_MASS_CANCEL:
        require_bytes(buf, body, 7, "MassCancel")
        scope, inst, side, triggers = struct.unpack_from("<BIBB", buf, body)
        return MassCancel(scope=scope, instrument=inst, side=side, triggers=bool(triggers))
    if tid == TEMPLATE_SESSION_INFO:
        require_bytes(buf, body, 30, "SessionInfo")
        session, account, cod, cash_dec = struct.unpack_from("<IIBI", buf, body)
        xyz_q = decode_dec128(buf, body + 13)
        return SessionInfo(
            session=session,
            account=account,
            cod=cod,
            cash_decimals=cash_dec,
            xyz_quantum=xyz_q,
        )
    if tid == TEMPLATE_ORDER_ACCEPTED:
        require_bytes(buf, body, 115, "OrderAccepted")
        order = _decode_ord_hdr(buf, body)
        req_ref, req_session = struct.unpack_from("<QI", buf, body + 87)
        limit = decode_ticks128(buf, body + 99)
        if hdr.version >= 5 and hdr.block_length >= 116:
            (position_side,) = struct.unpack_from("<B", buf, body + 115)
        else:
            position_side = 0
        if hdr.version >= 6 and hdr.block_length >= 124:
            (display_qty,) = struct.unpack_from("<Q", buf, body + 116)
        else:
            display_qty = 0
        return OrderAccepted(
            order=order,
            req_ref=req_ref,
            req_session=req_session,
            limit=limit,
            position_side=position_side,
            display_qty=display_qty,
        )
    if tid == TEMPLATE_ORDER_REJECTED:
        require_bytes(buf, body, 103, "OrderRejected")
        order = _decode_ord_hdr(buf, body)
        req_ref, req_session, reason, sub_code = struct.unpack_from("<QIHH", buf, body + 87)
        if hdr.version >= 5 and hdr.block_length >= 104:
            (position_side,) = struct.unpack_from("<B", buf, body + 103)
        else:
            position_side = 0
        text, _ = decode_var_str(buf, after_root)
        return OrderRejected(
            order=order,
            req_ref=req_ref,
            req_session=req_session,
            reason=reason,
            sub_code=sub_code,
            text=text,
            position_side=position_side,
        )
    if tid == TEMPLATE_FILL:
        require_bytes(buf, body, 136, "Fill")
        order = _decode_ord_hdr(buf, body)
        trade_id, liquidity = struct.unpack_from("<QB", buf, body + 87)
        price = decode_ticks128(buf, body + 96)
        (qty,) = struct.unpack_from("<Q", buf, body + 112)
        fee = decode_quanta128(buf, body + 120)
        if hdr.version >= 5 and hdr.block_length >= 137:
            (position_side,) = struct.unpack_from("<B", buf, body + 136)
        else:
            position_side = 0
        return Fill(
            order=order,
            trade_id=trade_id,
            liquidity=liquidity,
            price=price,
            qty=qty,
            fee=fee,
            position_side=position_side,
        )
    if tid == TEMPLATE_ORDER_DONE:
        require_bytes(buf, body, 89, "OrderDone")
        order = _decode_ord_hdr(buf, body)
        terminal, cancel_reason = struct.unpack_from("<BB", buf, body + 87)
        if hdr.version >= 5 and hdr.block_length >= 102:
            req_ref, req_session, position_side = struct.unpack_from("<QIB", buf, body + 89)
        else:
            req_ref, req_session, position_side = 0, 0, 0
        return OrderDone(
            order=order,
            terminal=terminal,
            cancel_reason=cancel_reason,
            req_ref=req_ref,
            req_session=req_session,
            position_side=position_side,
        )
    if tid == TEMPLATE_ORDER_REPLACED:
        require_bytes(buf, body, 123, "OrderReplaced")
        order = _decode_ord_hdr(buf, body)
        req_ref, req_session = struct.unpack_from("<QI", buf, body + 87)
        price = decode_ticks128(buf, body + 99)
        (qty,) = struct.unpack_from("<Q", buf, body + 115)
        if hdr.version >= 5 and hdr.block_length >= 124:
            (position_side,) = struct.unpack_from("<B", buf, body + 123)
        else:
            position_side = 0
        return OrderReplaced(
            order=order,
            req_ref=req_ref,
            req_session=req_session,
            price=price,
            qty=qty,
            position_side=position_side,
        )
    if tid == TEMPLATE_REPLACE_REJECTED:
        require_bytes(buf, body, 103, "ReplaceRejected")
        order = _decode_ord_hdr(buf, body)
        req_ref, req_session, reason, sub_code = struct.unpack_from("<QIHH", buf, body + 87)
        if hdr.version >= 5 and hdr.block_length >= 104:
            (position_side,) = struct.unpack_from("<B", buf, body + 103)
        else:
            position_side = 0
        return ReplaceRejected(
            order=order,
            req_ref=req_ref,
            req_session=req_session,
            reason=reason,
            sub_code=sub_code,
            position_side=position_side,
        )
    if tid == TEMPLATE_CANCEL_REJECTED:
        require_bytes(buf, body, 101, "CancelRejected")
        order = _decode_ord_hdr(buf, body)
        req_ref, req_session, reason = struct.unpack_from("<QIH", buf, body + 87)
        if hdr.version >= 5 and hdr.block_length >= 102:
            (position_side,) = struct.unpack_from("<B", buf, body + 101)
        else:
            position_side = 0
        return CancelRejected(
            order=order,
            req_ref=req_ref,
            req_session=req_session,
            reason=reason,
            position_side=position_side,
        )
    if tid == TEMPLATE_EDGE_REJECT:
        require_bytes(buf, body, 28, "EdgeReject")
        ref_t, req_ref, cl_ord_id, order_id, reason = struct.unpack_from("<HQQQH", buf, body)
        text, _ = decode_var_str(buf, after_root)
        return EdgeReject(
            ref_template=ref_t,
            req_ref=req_ref,
            cl_ord_id=cl_ord_id,
            order_id=order_id,
            reason=reason,
            text=text,
        )
    if tid == TEMPLATE_REPLAY_GAP:
        require_bytes(buf, body, 8, "ReplayGap")
        (oldest,) = struct.unpack_from("<Q", buf, body)
        return ReplayGap(oldest=oldest)
    if tid == TEMPLATE_REPLAY_COMPLETE:
        require_bytes(buf, body, 16, "ReplayComplete")
        through, latest = struct.unpack_from("<QQ", buf, body)
        return ReplayComplete(through=through, latest=latest)
    if tid == TEMPLATE_SESSION_CLOSED:
        require_bytes(buf, body, 38, "SessionClosed")
        rpt = _decode_rpt_hdr(buf, body)
        close_reason, cancelled = struct.unpack_from("<BI", buf, body + 33)
        return SessionClosed(report=rpt, close_reason=close_reason, cancelled=cancelled)
    if tid == TEMPLATE_ADL_CLOSE:
        require_bytes(buf, body, 71, "AdlClose")
        rpt = _decode_rpt_hdr(buf, body)
        inst, side, lots, pos = struct.unpack_from("<IBQq", buf, body + 33)
        cash = decode_quanta128(buf, body + 54)
        (at_mark,) = struct.unpack_from("<B", buf, body + 70)
        if hdr.version >= 5 and hdr.block_length >= 72:
            (position_side,) = struct.unpack_from("<B", buf, body + 71)
        else:
            position_side = 0
        return AdlClose(
            report=rpt,
            instrument=inst,
            side=side,
            lots=lots,
            position=pos,
            cash=cash,
            at_mark=bool(at_mark),
            position_side=position_side,
        )
    if tid == TEMPLATE_LIQUIDATION_STATUS:
        require_bytes(buf, body, 35, "LiquidationStatus")
        rpt = _decode_rpt_hdr(buf, body)
        state, outcome = struct.unpack_from("<BB", buf, body + 33)
        return LiquidationStatus(report=rpt, state=state, outcome=outcome)
    if tid == TEMPLATE_ORDER_RUN_ENDED:
        require_bytes(buf, body, 8, "OrderRunEnded")
        (feed_seq,) = struct.unpack_from("<Q", buf, body)
        return OrderRunEnded(feed_seq=feed_seq)
    if tid == TEMPLATE_TRIGGER_ACCEPTED:
        require_bytes(buf, body, 119, "TriggerAccepted")
        rpt = _decode_rpt_hdr(buf, body)
        req_ref, req_session, trig_id, cl_ord_id, inst, side, qty, src, op = struct.unpack_from(
            "<QIQQIBQBB", buf, body + 33
        )
        level = decode_ticks128(buf, body + 76)
        (ord_type,) = struct.unpack_from("<B", buf, body + 92)
        price = decode_ticks128(buf, body + 93)
        tif, reduce_only, oco = struct.unpack_from("<BBQ", buf, body + 109)
        if hdr.version >= 5 and hdr.block_length >= 120:
            (position_side,) = struct.unpack_from("<B", buf, body + 119)
        else:
            position_side = 0
        return TriggerAccepted(
            report=rpt,
            req_ref=req_ref,
            req_session=req_session,
            trigger_id=trig_id,
            cl_ord_id=cl_ord_id,
            instrument=inst,
            side=side,
            qty=qty,
            source=src,
            op=op,
            level=level,
            ord_type=ord_type,
            price=price,
            tif=tif,
            reduce_only=bool(reduce_only),
            oco=oco,
            position_side=position_side,
        )
    if tid == TEMPLATE_TRIGGER_REJECTED:
        require_bytes(buf, body, 54, "TriggerRejected")
        rpt = _decode_rpt_hdr(buf, body)
        req_ref, req_session, cl_ord_id, reason = struct.unpack_from("<QIQB", buf, body + 33)
        return TriggerRejected(
            report=rpt,
            req_ref=req_ref,
            req_session=req_session,
            cl_ord_id=cl_ord_id,
            reason=reason,
        )
    if tid == TEMPLATE_TRIGGER_FIRED:
        require_bytes(buf, body, 57, "TriggerFired")
        rpt = _decode_rpt_hdr(buf, body)
        trig_id, cl_ord_id, qty = struct.unpack_from("<QQQ", buf, body + 33)
        return TriggerFired(report=rpt, trigger_id=trig_id, cl_ord_id=cl_ord_id, qty=qty)
    if tid == TEMPLATE_TRIGGER_CANCELLED:
        require_bytes(buf, body, 54, "TriggerCancelled")
        rpt = _decode_rpt_hdr(buf, body)
        req_ref, req_session, trig_id, reason = struct.unpack_from("<QIQB", buf, body + 33)
        return TriggerCancelled(
            report=rpt,
            req_ref=req_ref,
            req_session=req_session,
            trigger_id=trig_id,
            reason=reason,
        )
    if tid == TEMPLATE_TRIGGER_DEFERRED:
        require_bytes(buf, body, 41, "TriggerDeferred")
        rpt = _decode_rpt_hdr(buf, body)
        (trig_id,) = struct.unpack_from("<Q", buf, body + 33)
        return TriggerDeferred(report=rpt, trigger_id=trig_id)
    if tid == TEMPLATE_MASS_CANCEL_REPORT:
        require_bytes(buf, body, 63, "MassCancelReport")
        rpt = _decode_rpt_hdr(buf, body)
        (
            req_ref,
            req_session,
            scope,
            inst,
            side,
            triggers,
            outcome,
            orders,
            triggers_cancelled,
            reason,
        ) = struct.unpack_from("<QIBIBBBIIH", buf, body + 33)
        return MassCancelReport(
            report=rpt,
            req_ref=req_ref,
            req_session=req_session,
            scope=scope,
            instrument=inst,
            side=side,
            triggers=bool(triggers),
            outcome=outcome,
            orders=orders,
            triggers_cancelled=triggers_cancelled,
            reason=reason,
        )

    raise CodecError(f"unknown sbe-oe template id: {tid}")


def decode_oe_wire(buf: bytes) -> SbeOeWireMessage:
    """Decode either a FIXP session message (schema 2748) or an SBE-OE message (schema 22617)."""
    hdr = decode_sbe_header(buf, 0)
    if hdr.schema_id == FIXP_SCHEMA_ID:
        return decode_fixp(buf)
    if hdr.schema_id == APP_SCHEMA_ID:
        return decode_oe(buf)
    raise CodecError(f"unexpected sbe-oe wire schema id: {hdr.schema_id}")


class SbeOeClient:
    """Async SBE Order Entry client over FIXP + SOFH + TLS."""

    def __init__(
        self,
        *,
        account_id: int,
        token: str,
        host: str = DEFAULT_SBE_OE_HOST,
        port: int = DEFAULT_SBE_OE_PORT,
        cod: CodMode = CodMode.ACCOUNT_DEFAULT,
        client_flow: FixpFlow = FixpFlow.IDEMPOTENT,
        keepalive_interval_ms: int = 30_000,
        session_id: bytes | None = None,
        ssl_context: ssl.SSLContext | bool | None = None,
        connect_timeout: float = 10.0,
        liveness_timeout_s: float | None = None,
    ) -> None:
        if liveness_timeout_s is not None and liveness_timeout_s <= 0:
            raise ValueError("liveness_timeout_s must be positive")
        self._account_id = account_id
        self._token = token
        self._host = host
        self._port = port
        self._cod = cod
        self._client_flow = client_flow
        self._keepalive_interval_ms = keepalive_interval_ms
        self._session_id = session_id if session_id is not None else uuid.uuid4().bytes
        self._ssl_context: ssl.SSLContext | bool = (
            ssl.create_default_context() if ssl_context is None else ssl_context
        )
        self._connect_timeout = connect_timeout
        self._liveness_timeout_override: float | None = liveness_timeout_s
        fallback_s = (
            keepalive_interval_ms / 1000.0 if keepalive_interval_ms > 0 else _DEFAULT_OE_KEEPALIVE_S
        )
        self._liveness_timeout_s: float = (
            _LIVENESS_MULTIPLIER * fallback_s if liveness_timeout_s is None else liveness_timeout_s
        )
        self._terminal_error: SessionError | None = None
        self._last_rx_monotonic: float = time.monotonic()
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._rx_buf: bytearray = bytearray()
        self._next_seq_no: int = 1

    @property
    def session_id(self) -> bytes:
        """Return the 16-byte FIXP session UUID."""
        return self._session_id

    @property
    def next_seq_no(self) -> int:
        """Return the next outbound FIXP sequence number."""
        return self._next_seq_no

    @property
    def liveness_timeout_s(self) -> float:
        """Return the active silent-network-cut liveness timeout in seconds."""
        return self._liveness_timeout_s

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def connect(self) -> EstablishmentAck:
        """Open TLS connection and perform FIXP Negotiate + Establish handshake."""
        self._terminal_error = None
        self._rx_buf.clear()
        self._reader, self._writer = await open_stream_connection(
            self._host,
            self._port,
            ssl_context=self._ssl_context,
            timeout=self._connect_timeout,
            protocol="sbe-oe",
        )
        self._last_rx_monotonic = time.monotonic()
        creds_bytes = encode_oe(
            Credentials(account=self._account_id, cod=int(self._cod), secret=self._token)
        )
        now_ns = time.time_ns()
        try:
            await self._send_raw(
                encode_fixp(
                    Negotiate(
                        session_id=self._session_id,
                        timestamp=now_ns,
                        client_flow=int(self._client_flow),
                        credentials=creds_bytes,
                    )
                )
            )
            neg_reply = await asyncio.wait_for(
                self._read_message(enforce_liveness=False),
                timeout=self._connect_timeout,
            )
        except asyncio.CancelledError:
            self._abort_connection()
            raise
        except TimeoutError as exc:
            self._abort_connection()
            raise SessionError(
                f"sbe-oe handshake timed out after {self._connect_timeout:.3g}s"
            ) from exc
        except OSError as exc:
            self._abort_connection()
            raise SessionError(f"sbe-oe handshake failed: {exc}") from exc
        except Exception:
            self._abort_connection()
            raise
        if isinstance(neg_reply, NegotiationReject):
            await self.close()
            raise SessionError(
                _format_fixp_reject(
                    "Negotiate",
                    _NEGOTIATION_REJECT_CODES,
                    neg_reply.code,
                    neg_reply.reason,
                ),
                code=neg_reply.code,
                reason=neg_reply.reason,
            )
        if not isinstance(neg_reply, NegotiationResponse):
            await self.close()
            raise ProtocolError(f"unexpected fixp negotiation response: {type(neg_reply).__name__}")

        try:
            await self._send_raw(
                encode_fixp(
                    Establish(
                        session_id=self._session_id,
                        timestamp=time.time_ns(),
                        keepalive_interval=self._keepalive_interval_ms,
                        next_seq_no=self._next_seq_no,
                        credentials=creds_bytes,
                    )
                )
            )
            est_reply = await asyncio.wait_for(
                self._read_message(enforce_liveness=False),
                timeout=self._connect_timeout,
            )
        except asyncio.CancelledError:
            self._abort_connection()
            raise
        except TimeoutError as exc:
            self._abort_connection()
            raise SessionError(
                f"sbe-oe handshake timed out after {self._connect_timeout:.3g}s"
            ) from exc
        except OSError as exc:
            self._abort_connection()
            raise SessionError(f"sbe-oe handshake failed: {exc}") from exc
        except Exception:
            self._abort_connection()
            raise
        if isinstance(est_reply, EstablishmentReject):
            await self.close()
            raise SessionError(
                _format_fixp_reject(
                    "Establish",
                    _ESTABLISHMENT_REJECT_CODES,
                    est_reply.code,
                    est_reply.reason,
                ),
                code=est_reply.code,
                reason=est_reply.reason,
            )
        if not isinstance(est_reply, EstablishmentAck):
            await self.close()
            raise ProtocolError(
                f"unexpected fixp establishment response: {type(est_reply).__name__}"
            )
        if est_reply.keepalive_interval > 0:
            keepalive_s = est_reply.keepalive_interval / 1000.0
        elif self._keepalive_interval_ms > 0:
            keepalive_s = self._keepalive_interval_ms / 1000.0
        else:
            keepalive_s = _DEFAULT_OE_KEEPALIVE_S
        self._liveness_timeout_s = (
            self._liveness_timeout_override
            if self._liveness_timeout_override is not None
            else _LIVENESS_MULTIPLIER * keepalive_s
        )
        return est_reply

    async def terminate(self, *, code: int = 0, reason: str = "") -> None:
        """Send FIXP ``Terminate (14)`` and close the connection."""
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._writer is not None:
            await self._send_raw(
                encode_fixp(Terminate(session_id=self._session_id, code=code, reason=reason))
            )
        await self.close()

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
                f"sbe-oe liveness timeout: no data received for {self._liveness_timeout_s:.3g}s"
            )
        )

    async def _send_raw(self, payload: bytes) -> None:
        writer = self._write_raw(payload)
        await drain_writer(writer, protocol="sbe-oe")

    def _write_raw(self, payload: bytes) -> asyncio.StreamWriter:
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._writer is None:
            raise SessionError("sbe-oe client is not connected")
        write_frame(self._writer, encode_sofh(payload), protocol="sbe-oe")
        return self._writer

    async def send_heartbeat(self) -> None:
        """Keep the session alive while it sends nothing else.

        Sends FIXP ``Sequence (8)`` with the next sequence number on an idempotent
        flow (the default), and ``UnsequencedHeartbeat (10)`` on an unsequenced one.
        The venue ends a sequenced session that sends the unsequenced heartbeat.
        """
        if self._client_flow == FixpFlow.UNSEQUENCED:
            await self._send_raw(encode_fixp(UnsequencedHeartbeat()))
        else:
            await self._send_raw(encode_fixp(Sequence(next_seq_no=self._next_seq_no)))

    async def send_app_message(self, msg: SbeOeMessage) -> int:
        """Encode and send an SBE-OE application message, returning its FIXP sequence number."""
        seq = self._next_seq_no
        writer = self._write_raw(encode_oe(msg))
        # Counted before the wait: a heartbeat sent meanwhile names the next number.
        self._next_seq_no += 1
        await drain_writer(writer, protocol="sbe-oe")
        return seq

    async def new_order(
        self,
        *,
        cl_ord_id: int,
        instrument: int,
        side: Side | int,
        qty: int,
        ord_type: OrdType | int,
        price: int,
        tif: Tif | int,
        exec_inst: int = 0,
        position_side: PositionSide | int | None = None,
        display_qty: int = 0,
    ) -> int:
        """Send ``NewOrder (101)``."""
        combined_exec_inst = exec_inst
        if position_side is not None:
            if isinstance(position_side, PositionSide):
                combined_exec_inst |= position_side.to_exec_inst_bit()
            else:
                parsed_side = PositionSide.from_sbe(int(position_side))
                if parsed_side is not None:
                    combined_exec_inst |= parsed_side.to_exec_inst_bit()
        if (combined_exec_inst & EXEC_INST_LONG_LEG) and (combined_exec_inst & EXEC_INST_SHORT_LEG):
            raise CodecError("sbe NewOrder execInst cannot set both long and short leg bits")
        return await self.send_app_message(
            NewOrder(
                cl_ord_id=cl_ord_id,
                instrument=instrument,
                side=int(side),
                qty=qty,
                ord_type=int(ord_type),
                price=price,
                tif=int(tif),
                exec_inst=combined_exec_inst,
                display_qty=check_u64(display_qty, "display_qty"),
            )
        )

    async def cancel_order(
        self,
        *,
        by: OrderRefBy | int,
        order_id: int = 0,
        cl_ord_id: int = 0,
    ) -> int:
        """Send ``CancelOrder (102)``."""
        return await self.send_app_message(
            CancelOrder(by=int(by), order_id=order_id, cl_ord_id=cl_ord_id)
        )

    async def replace_order(
        self,
        *,
        by: OrderRefBy | int,
        price: int,
        qty: int,
        order_id: int = 0,
        cl_ord_id: int = 0,
    ) -> int:
        """Send ``ReplaceOrder (103)``."""
        return await self.send_app_message(
            ReplaceOrder(
                by=int(by),
                order_id=order_id,
                cl_ord_id=cl_ord_id,
                price=price,
                qty=qty,
            )
        )

    async def report_replay_request(self, *, from_seq: int) -> int:
        """Send ``ReportReplayRequest (104)``."""
        return await self.send_app_message(ReportReplayRequest(from_seq=from_seq))

    async def place_trigger(
        self,
        *,
        cl_ord_id: int,
        instrument: int,
        side: Side | int,
        qty: int,
        source: TriggerSource | int,
        op: TriggerOp | int,
        level: int,
        ord_type: OrdType | int,
        price: int,
        tif: Tif | int,
        reduce_only: bool = False,
        oco: int = 0,
        position_side: PositionSide | int | None = None,
    ) -> int:
        """Send ``PlaceTrigger (105)``.

        ``oco`` is a shared OCO group identifier across linked legs (``0`` if none),
        not a partner ``cl_ord_id``. Manually cancelling one leg does not cancel sibling legs.
        """
        if position_side is None:
            sbe_pos_side = 0
        elif isinstance(position_side, PositionSide):
            sbe_pos_side = position_side.to_sbe()
        else:
            PositionSide.from_sbe(int(position_side))
            sbe_pos_side = int(position_side)
        return await self.send_app_message(
            PlaceTrigger(
                cl_ord_id=cl_ord_id,
                instrument=instrument,
                side=int(side),
                qty=qty,
                source=int(source),
                op=int(op),
                level=level,
                ord_type=int(ord_type),
                price=price,
                tif=int(tif),
                reduce_only=reduce_only,
                oco=oco,
                position_side=sbe_pos_side,
            )
        )

    async def cancel_trigger(self, *, cl_ord_id: int) -> int:
        """Send ``CancelTrigger (106)``.

        A trigger can only be cancelled from the same session that placed it.
        """
        return await self.send_app_message(CancelTrigger(cl_ord_id=cl_ord_id))

    async def mass_cancel(
        self,
        *,
        scope: MassCancelScope | int = MassCancelScope.ALL,
        instrument: int = 0,
        side: MassCancelSide | int = MassCancelSide.BOTH,
        triggers: bool = False,
    ) -> int:
        """Send ``MassCancel (107)``."""
        return await self.send_app_message(
            MassCancel(
                scope=int(scope),
                instrument=instrument,
                side=int(side),
                triggers=triggers,
            )
        )

    async def _fill_rx_buf(self, needed: int, *, enforce_liveness: bool) -> None:
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._reader is None:
            raise SessionError("sbe-oe client is not connected")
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
                        SessionError(f"sbe-oe connection closed: {exc}"),
                        cause=exc,
                    )
            else:
                try:
                    chunk = await self._reader.read(needed - len(self._rx_buf))
                except OSError as exc:
                    self._fail_terminal(
                        SessionError(f"sbe-oe connection closed: {exc}"),
                        cause=exc,
                    )
            if not chunk:
                self._fail_terminal(SessionError("sbe-oe connection closed by peer"))
            self._last_rx_monotonic = time.monotonic()
            self._rx_buf.extend(chunk)

    async def _read_message(self, *, enforce_liveness: bool) -> SbeOeWireMessage:
        await self._fill_rx_buf(SOFH_HEADER_LEN, enforce_liveness=enforce_liveness)
        total_len, _ = decode_sofh_header(bytes(self._rx_buf[:SOFH_HEADER_LEN]))
        await self._fill_rx_buf(total_len, enforce_liveness=enforce_liveness)
        payload = bytes(self._rx_buf[SOFH_HEADER_LEN:total_len])
        del self._rx_buf[:total_len]
        return decode_oe_wire(payload)

    async def read_message(self) -> SbeOeWireMessage:
        """Read and decode the next SOFH-framed FIXP or SBE-OE message."""
        return await self._read_message(enforce_liveness=True)

    def __aiter__(self) -> AsyncIterator[SbeOeWireMessage]:
        return self._iter_messages()

    async def _iter_messages(self) -> AsyncIterator[SbeOeWireMessage]:
        if self._terminal_error is not None:
            raise self._terminal_error
        while self._reader is not None:
            try:
                yield await self.read_message()
            except HeartbeatTimeoutError:
                raise
            except SessionError:
                break
