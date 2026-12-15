# SPDX-License-Identifier: MIT
"""FIXP session layer SBE codecs (Schema 2748, Version 0, Templates 1..18)."""

from __future__ import annotations

import struct
from dataclasses import dataclass

from xynthex.errors import CodecError
from xynthex.sbe.codec import (
    SBE_HEADER_LEN,
    SbeHeader,
    decode_sbe_header,
    decode_var_bytes,
    decode_var_str,
    encode_sbe_header,
    encode_var_bytes,
    encode_var_str,
    require_bytes,
)

FIXP_SCHEMA_ID: int = 2748
FIXP_SCHEMA_VERSION: int = 0

TEMPLATE_NEGOTIATE: int = 1
TEMPLATE_NEGOTIATION_RESPONSE: int = 2
TEMPLATE_NEGOTIATION_REJECT: int = 3
TEMPLATE_ESTABLISH: int = 5
TEMPLATE_ESTABLISHMENT_ACK: int = 6
TEMPLATE_ESTABLISHMENT_REJECT: int = 7
TEMPLATE_SEQUENCE: int = 8
TEMPLATE_CONTEXT: int = 9
TEMPLATE_UNSEQUENCED_HEARTBEAT: int = 10
TEMPLATE_RETRANSMIT_REQUEST: int = 11
TEMPLATE_RETRANSMISSION: int = 12
TEMPLATE_RETRANSMIT_REJECT: int = 13
TEMPLATE_TERMINATE: int = 14
TEMPLATE_FINISHED_SENDING: int = 15
TEMPLATE_FINISHED_RECEIVING: int = 16
TEMPLATE_APPLIED: int = 17
TEMPLATE_NOT_APPLIED: int = 18

SESSION_ID_LEN: int = 16

_S_NEGOTIATE = struct.Struct("<16sQB")  # 25
_S_ESTABLISH = struct.Struct("<16sQIQ")  # 36
_S_SEQUENCE = struct.Struct("<Q")  # 8
_S_CONTEXT = struct.Struct("<16sQ")  # 24
_S_RETRANSMIT = struct.Struct("<16sQQI")  # 36
_S_TERMINATE = struct.Struct("<16sB")  # 17
_S_FINISHED_SENDING = struct.Struct("<16sQ")  # 24
_S_FINISHED_RECEIVING = struct.Struct("<16s")  # 16
_S_APPLIED = struct.Struct("<QI")  # 12


def _check_session_id(session_id: bytes) -> bytes:
    if len(session_id) != SESSION_ID_LEN:
        raise CodecError(f"fixp session_id must be {SESSION_ID_LEN} bytes, got {len(session_id)}")
    return session_id


@dataclass(frozen=True, slots=True)
class Negotiate:
    """FIXP Negotiate (template 1, block 25)."""

    session_id: bytes
    timestamp: int
    client_flow: int
    credentials: bytes


@dataclass(frozen=True, slots=True)
class NegotiationResponse:
    """FIXP NegotiationResponse (template 2, block 25)."""

    session_id: bytes
    request_timestamp: int
    server_flow: int
    credentials: bytes


@dataclass(frozen=True, slots=True)
class NegotiationReject:
    """FIXP NegotiationReject (template 3, block 25)."""

    session_id: bytes
    request_timestamp: int
    code: int
    reason: str


@dataclass(frozen=True, slots=True)
class Establish:
    """FIXP Establish (template 5, block 36)."""

    session_id: bytes
    timestamp: int
    keepalive_interval: int
    next_seq_no: int
    credentials: bytes


@dataclass(frozen=True, slots=True)
class EstablishmentAck:
    """FIXP EstablishmentAck (template 6, block 36)."""

    session_id: bytes
    request_timestamp: int
    keepalive_interval: int
    next_seq_no: int


@dataclass(frozen=True, slots=True)
class EstablishmentReject:
    """FIXP EstablishmentReject (template 7, block 25)."""

    session_id: bytes
    request_timestamp: int
    code: int
    reason: str


@dataclass(frozen=True, slots=True)
class Sequence:
    """FIXP Sequence (template 8, block 8)."""

    next_seq_no: int


@dataclass(frozen=True, slots=True)
class Context:
    """FIXP Context (template 9, block 24)."""

    session_id: bytes
    next_seq_no: int


@dataclass(frozen=True, slots=True)
class UnsequencedHeartbeat:
    """FIXP UnsequencedHeartbeat (template 10, block 0)."""


@dataclass(frozen=True, slots=True)
class RetransmitRequest:
    """FIXP RetransmitRequest (template 11, block 36)."""

    session_id: bytes
    timestamp: int
    from_seq_no: int
    count: int


@dataclass(frozen=True, slots=True)
class Retransmission:
    """FIXP Retransmission (template 12, block 36)."""

    session_id: bytes
    request_timestamp: int
    next_seq_no: int
    count: int


@dataclass(frozen=True, slots=True)
class RetransmitReject:
    """FIXP RetransmitReject (template 13, block 25)."""

    session_id: bytes
    request_timestamp: int
    code: int
    reason: str


@dataclass(frozen=True, slots=True)
class Terminate:
    """FIXP Terminate (template 14, block 17)."""

    session_id: bytes
    code: int
    reason: str


@dataclass(frozen=True, slots=True)
class FinishedSending:
    """FIXP FinishedSending (template 15, block 24)."""

    session_id: bytes
    last_seq_no: int


@dataclass(frozen=True, slots=True)
class FinishedReceiving:
    """FIXP FinishedReceiving (template 16, block 16)."""

    session_id: bytes


@dataclass(frozen=True, slots=True)
class Applied:
    """FIXP Applied (template 17, block 12)."""

    from_seq_no: int
    count: int


@dataclass(frozen=True, slots=True)
class NotApplied:
    """FIXP NotApplied (template 18, block 12)."""

    from_seq_no: int
    count: int


type FixpMessage = (
    Negotiate
    | NegotiationResponse
    | NegotiationReject
    | Establish
    | EstablishmentAck
    | EstablishmentReject
    | Sequence
    | Context
    | UnsequencedHeartbeat
    | RetransmitRequest
    | Retransmission
    | RetransmitReject
    | Terminate
    | FinishedSending
    | FinishedReceiving
    | Applied
    | NotApplied
)


def _header(block_length: int, template_id: int) -> bytes:
    return encode_sbe_header(
        SbeHeader(
            block_length=block_length,
            template_id=template_id,
            schema_id=FIXP_SCHEMA_ID,
            version=FIXP_SCHEMA_VERSION,
        )
    )


def encode_fixp(msg: FixpMessage) -> bytes:
    """Encode any FIXP session message into an SBE message (without SOFH wrapper)."""
    if isinstance(msg, Negotiate):
        sid = _check_session_id(msg.session_id)
        return (
            _header(25, TEMPLATE_NEGOTIATE)
            + _S_NEGOTIATE.pack(sid, msg.timestamp, msg.client_flow)
            + encode_var_bytes(msg.credentials)
        )
    if isinstance(msg, NegotiationResponse):
        sid = _check_session_id(msg.session_id)
        return (
            _header(25, TEMPLATE_NEGOTIATION_RESPONSE)
            + _S_NEGOTIATE.pack(sid, msg.request_timestamp, msg.server_flow)
            + encode_var_bytes(msg.credentials)
        )
    if isinstance(msg, NegotiationReject):
        sid = _check_session_id(msg.session_id)
        return (
            _header(25, TEMPLATE_NEGOTIATION_REJECT)
            + _S_NEGOTIATE.pack(sid, msg.request_timestamp, msg.code)
            + encode_var_str(msg.reason)
        )
    if isinstance(msg, Establish):
        sid = _check_session_id(msg.session_id)
        return (
            _header(36, TEMPLATE_ESTABLISH)
            + _S_ESTABLISH.pack(sid, msg.timestamp, msg.keepalive_interval, msg.next_seq_no)
            + encode_var_bytes(msg.credentials)
        )
    if isinstance(msg, EstablishmentAck):
        sid = _check_session_id(msg.session_id)
        return _header(36, TEMPLATE_ESTABLISHMENT_ACK) + _S_ESTABLISH.pack(
            sid, msg.request_timestamp, msg.keepalive_interval, msg.next_seq_no
        )
    if isinstance(msg, EstablishmentReject):
        sid = _check_session_id(msg.session_id)
        return (
            _header(25, TEMPLATE_ESTABLISHMENT_REJECT)
            + _S_NEGOTIATE.pack(sid, msg.request_timestamp, msg.code)
            + encode_var_str(msg.reason)
        )
    if isinstance(msg, Sequence):
        return _header(8, TEMPLATE_SEQUENCE) + _S_SEQUENCE.pack(msg.next_seq_no)
    if isinstance(msg, Context):
        sid = _check_session_id(msg.session_id)
        return _header(24, TEMPLATE_CONTEXT) + _S_CONTEXT.pack(sid, msg.next_seq_no)
    if isinstance(msg, UnsequencedHeartbeat):
        return _header(0, TEMPLATE_UNSEQUENCED_HEARTBEAT)
    if isinstance(msg, RetransmitRequest):
        sid = _check_session_id(msg.session_id)
        return _header(36, TEMPLATE_RETRANSMIT_REQUEST) + _S_RETRANSMIT.pack(
            sid, msg.timestamp, msg.from_seq_no, msg.count
        )
    if isinstance(msg, Retransmission):
        sid = _check_session_id(msg.session_id)
        return _header(36, TEMPLATE_RETRANSMISSION) + _S_RETRANSMIT.pack(
            sid, msg.request_timestamp, msg.next_seq_no, msg.count
        )
    if isinstance(msg, RetransmitReject):
        sid = _check_session_id(msg.session_id)
        return (
            _header(25, TEMPLATE_RETRANSMIT_REJECT)
            + _S_NEGOTIATE.pack(sid, msg.request_timestamp, msg.code)
            + encode_var_str(msg.reason)
        )
    if isinstance(msg, Terminate):
        sid = _check_session_id(msg.session_id)
        return (
            _header(17, TEMPLATE_TERMINATE)
            + _S_TERMINATE.pack(sid, msg.code)
            + encode_var_str(msg.reason)
        )
    if isinstance(msg, FinishedSending):
        sid = _check_session_id(msg.session_id)
        return _header(24, TEMPLATE_FINISHED_SENDING) + _S_FINISHED_SENDING.pack(
            sid, msg.last_seq_no
        )
    if isinstance(msg, FinishedReceiving):
        sid = _check_session_id(msg.session_id)
        return _header(16, TEMPLATE_FINISHED_RECEIVING) + _S_FINISHED_RECEIVING.pack(sid)
    if isinstance(msg, Applied):
        return _header(12, TEMPLATE_APPLIED) + _S_APPLIED.pack(msg.from_seq_no, msg.count)
    if isinstance(msg, NotApplied):
        return _header(12, TEMPLATE_NOT_APPLIED) + _S_APPLIED.pack(msg.from_seq_no, msg.count)
    raise CodecError(f"unsupported fixp message type: {type(msg).__name__}")


def decode_fixp(buf: bytes) -> FixpMessage:
    """Decode a FIXP SBE message (schema 2748, version 0)."""
    hdr = decode_sbe_header(buf, 0)
    if hdr.schema_id != FIXP_SCHEMA_ID:
        raise CodecError(f"unexpected fixp schema id: {hdr.schema_id} (expected {FIXP_SCHEMA_ID})")
    body = SBE_HEADER_LEN
    require_bytes(buf, body, hdr.block_length, f"fixp template {hdr.template_id} root block")
    var_pos = body + hdr.block_length

    tid = hdr.template_id
    if tid == TEMPLATE_NEGOTIATE:
        require_bytes(buf, body, 25, "Negotiate")
        sid, ts, flow = _S_NEGOTIATE.unpack_from(buf, body)
        creds, _ = decode_var_bytes(buf, var_pos)
        return Negotiate(session_id=sid, timestamp=ts, client_flow=flow, credentials=creds)
    if tid == TEMPLATE_NEGOTIATION_RESPONSE:
        require_bytes(buf, body, 25, "NegotiationResponse")
        sid, req_ts, flow = _S_NEGOTIATE.unpack_from(buf, body)
        creds, _ = decode_var_bytes(buf, var_pos)
        return NegotiationResponse(
            session_id=sid, request_timestamp=req_ts, server_flow=flow, credentials=creds
        )
    if tid == TEMPLATE_NEGOTIATION_REJECT:
        require_bytes(buf, body, 25, "NegotiationReject")
        sid, req_ts, code = _S_NEGOTIATE.unpack_from(buf, body)
        reason, _ = decode_var_str(buf, var_pos)
        return NegotiationReject(session_id=sid, request_timestamp=req_ts, code=code, reason=reason)
    if tid == TEMPLATE_ESTABLISH:
        require_bytes(buf, body, 36, "Establish")
        sid, ts, ka, next_seq = _S_ESTABLISH.unpack_from(buf, body)
        creds, _ = decode_var_bytes(buf, var_pos)
        return Establish(
            session_id=sid,
            timestamp=ts,
            keepalive_interval=ka,
            next_seq_no=next_seq,
            credentials=creds,
        )
    if tid == TEMPLATE_ESTABLISHMENT_ACK:
        require_bytes(buf, body, 36, "EstablishmentAck")
        sid, req_ts, ka, next_seq = _S_ESTABLISH.unpack_from(buf, body)
        return EstablishmentAck(
            session_id=sid,
            request_timestamp=req_ts,
            keepalive_interval=ka,
            next_seq_no=next_seq,
        )
    if tid == TEMPLATE_ESTABLISHMENT_REJECT:
        require_bytes(buf, body, 25, "EstablishmentReject")
        sid, req_ts, code = _S_NEGOTIATE.unpack_from(buf, body)
        reason, _ = decode_var_str(buf, var_pos)
        return EstablishmentReject(
            session_id=sid, request_timestamp=req_ts, code=code, reason=reason
        )
    if tid == TEMPLATE_SEQUENCE:
        require_bytes(buf, body, 8, "Sequence")
        (next_seq,) = _S_SEQUENCE.unpack_from(buf, body)
        return Sequence(next_seq_no=next_seq)
    if tid == TEMPLATE_CONTEXT:
        require_bytes(buf, body, 24, "Context")
        sid, next_seq = _S_CONTEXT.unpack_from(buf, body)
        return Context(session_id=sid, next_seq_no=next_seq)
    if tid == TEMPLATE_UNSEQUENCED_HEARTBEAT:
        return UnsequencedHeartbeat()
    if tid == TEMPLATE_RETRANSMIT_REQUEST:
        require_bytes(buf, body, 36, "RetransmitRequest")
        sid, ts, from_seq, count = _S_RETRANSMIT.unpack_from(buf, body)
        return RetransmitRequest(session_id=sid, timestamp=ts, from_seq_no=from_seq, count=count)
    if tid == TEMPLATE_RETRANSMISSION:
        require_bytes(buf, body, 36, "Retransmission")
        sid, req_ts, next_seq, count = _S_RETRANSMIT.unpack_from(buf, body)
        return Retransmission(
            session_id=sid, request_timestamp=req_ts, next_seq_no=next_seq, count=count
        )
    if tid == TEMPLATE_RETRANSMIT_REJECT:
        require_bytes(buf, body, 25, "RetransmitReject")
        sid, req_ts, code = _S_NEGOTIATE.unpack_from(buf, body)
        reason, _ = decode_var_str(buf, var_pos)
        return RetransmitReject(session_id=sid, request_timestamp=req_ts, code=code, reason=reason)
    if tid == TEMPLATE_TERMINATE:
        require_bytes(buf, body, 17, "Terminate")
        sid, code = _S_TERMINATE.unpack_from(buf, body)
        reason, _ = decode_var_str(buf, var_pos)
        return Terminate(session_id=sid, code=code, reason=reason)
    if tid == TEMPLATE_FINISHED_SENDING:
        require_bytes(buf, body, 24, "FinishedSending")
        sid, last_seq = _S_FINISHED_SENDING.unpack_from(buf, body)
        return FinishedSending(session_id=sid, last_seq_no=last_seq)
    if tid == TEMPLATE_FINISHED_RECEIVING:
        require_bytes(buf, body, 16, "FinishedReceiving")
        (sid,) = _S_FINISHED_RECEIVING.unpack_from(buf, body)
        return FinishedReceiving(session_id=sid)
    if tid == TEMPLATE_APPLIED:
        require_bytes(buf, body, 12, "Applied")
        from_seq, count = _S_APPLIED.unpack_from(buf, body)
        return Applied(from_seq_no=from_seq, count=count)
    if tid == TEMPLATE_NOT_APPLIED:
        require_bytes(buf, body, 12, "NotApplied")
        from_seq, count = _S_APPLIED.unpack_from(buf, body)
        return NotApplied(from_seq_no=from_seq, count=count)
    raise CodecError(f"unknown fixp template id: {tid}")
