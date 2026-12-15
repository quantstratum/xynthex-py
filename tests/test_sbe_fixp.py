# SPDX-License-Identifier: MIT
"""Tests for all FIXP session layer templates (Schema 2748, Version 0)."""

from __future__ import annotations

import uuid

from xynthex.sbe.codec import decode_sbe_header
from xynthex.sbe.fixp import (
    FIXP_SCHEMA_ID,
    FIXP_SCHEMA_VERSION,
    Applied,
    Context,
    Establish,
    EstablishmentAck,
    EstablishmentReject,
    FinishedReceiving,
    FinishedSending,
    FixpMessage,
    Negotiate,
    NegotiationReject,
    NegotiationResponse,
    NotApplied,
    Retransmission,
    RetransmitReject,
    RetransmitRequest,
    Sequence,
    Terminate,
    UnsequencedHeartbeat,
    decode_fixp,
    encode_fixp,
)


def test_all_fixp_templates_round_trip_and_exact_block_lengths() -> None:
    sid = uuid.UUID("12345678-1234-5678-1234-567812345678").bytes
    cases: list[tuple[FixpMessage, int, int]] = [
        (Negotiate(sid, 1000, 1, b"creds"), 1, 25),
        (NegotiationResponse(sid, 1000, 1, b"srv"), 2, 25),
        (NegotiationReject(sid, 1000, 3, "bad auth"), 3, 25),
        (Establish(sid, 2000, 30_000, 1, b"creds"), 5, 36),
        (EstablishmentAck(sid, 2000, 30_000, 1), 6, 36),
        (EstablishmentReject(sid, 2000, 4, "rejected"), 7, 25),
        (Sequence(42), 8, 8),
        (Context(sid, 42), 9, 24),
        (UnsequencedHeartbeat(), 10, 0),
        (RetransmitRequest(sid, 3000, 10, 5), 11, 36),
        (Retransmission(sid, 3000, 10, 5), 12, 36),
        (RetransmitReject(sid, 3000, 2, "out of range"), 13, 25),
        (Terminate(sid, 0, "done"), 14, 17),
        (FinishedSending(sid, 99), 15, 24),
        (FinishedReceiving(sid), 16, 16),
        (Applied(1, 10), 17, 12),
        (NotApplied(11, 2), 18, 12),
    ]

    for msg, expected_tid, expected_blk in cases:
        raw = encode_fixp(msg)
        hdr = decode_sbe_header(raw)
        assert hdr.schema_id == FIXP_SCHEMA_ID
        assert hdr.version == FIXP_SCHEMA_VERSION
        assert hdr.template_id == expected_tid
        assert hdr.block_length == expected_blk
        assert decode_fixp(raw) == msg
