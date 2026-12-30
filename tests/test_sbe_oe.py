# SPDX-License-Identifier: MIT
"""Tests for all SBE-OE templates (Schema 22617, Version 6, IDs 100..130) and SbeOeClient."""

from __future__ import annotations

import asyncio
import socket
import struct
import time
from decimal import Decimal
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    import ssl

from xynthex import HeartbeatTimeoutError
from xynthex.errors import SessionError, XynthexError
from xynthex.sbe.codec import (
    SOFH_HEADER_LEN,
    SbeHeader,
    decode_sbe_header,
    decode_sofh_header,
    encode_sbe_header,
    encode_sofh,
    encode_ticks128,
)
from xynthex.sbe.fixp import (
    Establish,
    EstablishmentAck,
    EstablishmentReject,
    Negotiate,
    NegotiationReject,
    NegotiationResponse,
    Sequence,
    Terminate,
    encode_fixp,
)
from xynthex.sbe.md import APP_SCHEMA_ID, APP_SCHEMA_VERSION
from xynthex.sbe.oe import (
    AdlClose,
    CancelOrder,
    CancelRejected,
    CancelTrigger,
    Credentials,
    EdgeReject,
    Fill,
    LiquidationStatus,
    MassCancel,
    MassCancelReport,
    NewOrder,
    OrderAccepted,
    OrderDone,
    OrderRejected,
    OrderReplaced,
    OrderReportHeader,
    OrderRunEnded,
    PlaceTrigger,
    ReplaceOrder,
    ReplaceRejected,
    ReplayComplete,
    ReplayGap,
    ReportHeader,
    ReportReplayRequest,
    SbeOeClient,
    SbeOeMessage,
    SessionClosed,
    SessionInfo,
    TriggerAccepted,
    TriggerCancelled,
    TriggerDeferred,
    TriggerFired,
    TriggerRejected,
    decode_oe,
    decode_oe_wire,
    encode_oe,
)
from xynthex.types import (
    EXEC_INST_LONG_LEG,
    EXEC_INST_POST_ONLY,
    EXEC_INST_REDUCE_ONLY,
    EXEC_INST_SHORT_LEG,
    SBE_POSITION_SIDE_LONG,
    SBE_POSITION_SIDE_SHORT,
    CancelReason,
    Dec128,
    MassCancelOutcome,
    MassCancelScope,
    MassCancelSide,
    OrdType,
    PositionSide,
    Side,
    Tif,
    TriggerReject,
)


def test_all_sbe_oe_templates_round_trip_and_block_lengths() -> None:
    rpt = ReportHeader(acct_seq=10, seq=20, index=1, t=123456, session=5, replayed=False)
    ord_hdr = OrderReportHeader(
        report=rpt,
        order_id=9001,
        cl_ord_id=1001,
        instrument=1,
        side=0,
        cum_qty=5,
        cum_cash=-500_000,
        leaves=5,
        status=1,
    )
    d001 = Dec128.from_decimal(Decimal("0.001"))

    cases: list[tuple[SbeOeMessage, int, int]] = [
        (Credentials(account=42, cod=1, secret="tok.sig"), 100, 5),
        (
            NewOrder(
                1001,
                1,
                0,
                10,
                0,
                10_000,
                0,
                EXEC_INST_POST_ONLY | EXEC_INST_REDUCE_ONLY | EXEC_INST_LONG_LEG,
                2,
            ),
            101,
            48,
        ),
        (CancelOrder(0, 9001, 0), 102, 17),
        (ReplaceOrder(1, 0, 1001, 10_050, 12), 103, 41),
        (ReportReplayRequest(from_seq=1), 104, 8),
        (
            PlaceTrigger(
                2001, 1, 1, 10, 1, 1, 9_500, 0, 9_450, 0, True, 2002, SBE_POSITION_SIDE_LONG
            ),
            105,
            67,
        ),
        (CancelTrigger(2001), 106, 8),
        (MassCancel(int(MassCancelScope.INSTRUMENT), 1, int(MassCancelSide.BUY), True), 107, 7),
        (SessionInfo(5, 42, 1, 6, d001), 110, 30),
        (OrderAccepted(ord_hdr, 1, 5, 10_000, SBE_POSITION_SIDE_LONG, 2), 111, 124),
        (
            OrderRejected(ord_hdr, 2, 5, 7, 0, "insufficient margin", SBE_POSITION_SIDE_SHORT),
            112,
            104,
        ),
        (Fill(ord_hdr, 777, 0, 10_000, 5, -100, SBE_POSITION_SIDE_LONG), 113, 137),
        (
            OrderDone(ord_hdr, 2, int(CancelReason.REDUCE_ONLY), 42, 5, SBE_POSITION_SIDE_SHORT),
            114,
            102,
        ),
        (OrderReplaced(ord_hdr, 3, 5, 10_050, 12, SBE_POSITION_SIDE_LONG), 115, 124),
        (ReplaceRejected(ord_hdr, 4, 5, 13, 1, SBE_POSITION_SIDE_LONG), 116, 104),
        (CancelRejected(ord_hdr, 5, 5, 15, SBE_POSITION_SIDE_SHORT), 117, 102),
        (EdgeReject(101, 6, 1001, 0, 21, "bad clOrdId"), 118, 28),
        (ReplayGap(100), 119, 8),
        (ReplayComplete(100, 150), 120, 16),
        (SessionClosed(rpt, 0, 3), 121, 38),
        (AdlClose(rpt, 1, 1, 5, -10, 500_000, True, SBE_POSITION_SIDE_SHORT), 122, 72),
        (LiquidationStatus(rpt, 1, 0), 123, 35),
        (OrderRunEnded(999), 124, 8),
        (
            TriggerAccepted(
                rpt,
                7,
                5,
                5001,
                2001,
                1,
                1,
                10,
                1,
                1,
                9_500,
                0,
                9_450,
                0,
                True,
                2002,
                SBE_POSITION_SIDE_LONG,
            ),
            125,
            120,
        ),
        (TriggerRejected(rpt, 8, 5, 2001, int(TriggerReject.POSITION_SIDE)), 126, 54),
        (TriggerFired(rpt, 5001, 2001, 10), 127, 57),
        (TriggerCancelled(rpt, 9, 5, 5001, 0), 128, 54),
        (TriggerDeferred(rpt, 5001), 129, 41),
        (
            MassCancelReport(
                report=rpt,
                req_ref=10,
                req_session=5,
                scope=int(MassCancelScope.INSTRUMENT),
                instrument=1,
                side=int(MassCancelSide.BOTH),
                triggers=True,
                outcome=int(MassCancelOutcome.APPLIED),
                orders=4,
                triggers_cancelled=2,
                reason=0,
            ),
            130,
            63,
        ),
    ]

    assert APP_SCHEMA_VERSION == 6
    for msg, expected_tid, expected_blk in cases:
        raw = encode_oe(msg)
        hdr = decode_sbe_header(raw)
        assert hdr.schema_id == APP_SCHEMA_ID
        assert hdr.version == APP_SCHEMA_VERSION
        assert hdr.template_id == expected_tid
        assert hdr.block_length == expected_blk
        assert decode_oe(raw) == msg


def test_new_order_v3_backwards_compatible_decode() -> None:
    v3_frame = (
        encode_sbe_header(
            SbeHeader(block_length=39, template_id=101, schema_id=APP_SCHEMA_ID, version=3)
        )
        + struct.pack("<QIBQB", 1001, 1, 0, 10, 0)
        + encode_ticks128(10_000)
        + struct.pack("<B", 0)
    )
    decoded = decode_oe(v3_frame)
    assert decoded == NewOrder(1001, 1, 0, 10, 0, 10_000, 0, exec_inst=0)


def test_sbe_v4_backward_compatibility_including_order_rejected_text() -> None:
    from xynthex.sbe.codec import encode_quanta128, encode_var_str

    rpt = ReportHeader(acct_seq=10, seq=20, index=1, t=123456, session=5, replayed=False)
    ord_hdr = OrderReportHeader(
        report=rpt,
        order_id=9001,
        cl_ord_id=1001,
        instrument=1,
        side=0,
        cum_qty=5,
        cum_cash=-500_000,
        leaves=5,
        status=1,
    )
    rpt_bytes = struct.pack("<QQIQIB", 10, 20, 1, 123456, 5, 0)
    ord_bytes = (
        rpt_bytes
        + struct.pack("<QQIBQ", 9001, 1001, 1, 0, 5)
        + encode_quanta128(-500_000)
        + struct.pack("<QB", 5, 1)
    )

    # OrderRejected v4 (blockLength=103) must read text at offset 103, NOT 104!
    v4_rejected = (
        encode_sbe_header(
            SbeHeader(block_length=103, template_id=112, schema_id=APP_SCHEMA_ID, version=4)
        )
        + ord_bytes
        + struct.pack("<QIHH", 2, 5, 7, 0)
        + encode_var_str("v4 reject text")
    )
    dec_rej = decode_oe(v4_rejected)
    assert dec_rej == OrderRejected(ord_hdr, 2, 5, 7, 0, "v4 reject text", position_side=0)

    # OrderRejected v5 (blockLength=104) reads position_side at 103 and text at 104.
    v5_rejected = encode_oe(OrderRejected(ord_hdr, 2, 5, 35, 0, "v5 reject text", 2))
    dec_rej_v5 = decode_oe(v5_rejected)
    assert dec_rej_v5 == OrderRejected(ord_hdr, 2, 5, 35, 0, "v5 reject text", position_side=2)

    # OrderDone v4 (blockLength=89) defaults req_ref, req_session, position_side to 0.
    v4_done = (
        encode_sbe_header(
            SbeHeader(block_length=89, template_id=114, schema_id=APP_SCHEMA_ID, version=4)
        )
        + ord_bytes
        + struct.pack("<BB", 2, int(CancelReason.REQUESTED))
    )
    dec_done = decode_oe(v4_done)
    assert dec_done == OrderDone(
        ord_hdr, 2, int(CancelReason.REQUESTED), req_ref=0, req_session=0, position_side=0
    )

    # PlaceTrigger v4 (blockLength=66) defaults position_side to 0.
    v4_trigger = (
        encode_sbe_header(
            SbeHeader(block_length=66, template_id=105, schema_id=APP_SCHEMA_ID, version=4)
        )
        + struct.pack("<QIBQBB", 2001, 1, 1, 10, 1, 1)
        + encode_ticks128(9_500)
        + struct.pack("<B", 0)
        + encode_ticks128(9_450)
        + struct.pack("<BBQ", 0, 1, 2002)
    )
    dec_trig = decode_oe(v4_trigger)
    assert dec_trig == PlaceTrigger(
        2001, 1, 1, 10, 1, 1, 9_500, 0, 9_450, 0, True, 2002, position_side=0
    )

    # Fill v4 (blockLength=136) defaults position_side to 0.
    v4_fill = (
        encode_sbe_header(
            SbeHeader(block_length=136, template_id=113, schema_id=APP_SCHEMA_ID, version=4)
        )
        + ord_bytes
        + struct.pack("<QB", 777, 0)
        + encode_ticks128(10_000)
        + struct.pack("<Q", 5)
        + encode_quanta128(-100)
    )
    assert decode_oe(v4_fill) == Fill(ord_hdr, 777, 0, 10_000, 5, -100, position_side=0)

    # AdlClose v4 (blockLength=71) defaults position_side to 0.
    v4_adl = (
        encode_sbe_header(
            SbeHeader(block_length=71, template_id=122, schema_id=APP_SCHEMA_ID, version=4)
        )
        + rpt_bytes
        + struct.pack("<IBQq", 1, 1, 5, -10)
        + encode_quanta128(500_000)
        + struct.pack("<B", 1)
    )
    assert decode_oe(v4_adl) == AdlClose(rpt, 1, 1, 5, -10, 500_000, True, position_side=0)

    # Also verify NewOrder execInst leg bits round-trip.
    order_short = NewOrder(1002, 1, 1, 5, 0, 10_000, 0, EXEC_INST_SHORT_LEG | EXEC_INST_POST_ONLY)
    assert decode_oe(encode_oe(order_short)) == order_short
    assert PositionSide.from_sbe(SBE_POSITION_SIDE_LONG) is PositionSide.LONG
    assert PositionSide.from_sbe(SBE_POSITION_SIDE_SHORT) is PositionSide.SHORT


def test_order_done_v1212_cancel_reasons_round_trip() -> None:
    rpt = ReportHeader(acct_seq=10, seq=20, index=1, t=123456, session=5, replayed=False)
    ord_hdr = OrderReportHeader(
        report=rpt,
        order_id=9001,
        cl_ord_id=1001,
        instrument=1,
        side=0,
        cum_qty=0,
        cum_cash=0,
        leaves=0,
        status=3,
    )
    for reason in (CancelReason.EXPIRED, CancelReason.PRICE_BAND):
        msg = OrderDone(ord_hdr, 2, int(reason))
        assert decode_oe(encode_oe(msg)) == msg


async def test_sbe_oe_client_loopback_fixp_handshake_and_order() -> None:
    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            creds = decode_oe(neg.credentials)
            assert isinstance(creds, Credentials)
            assert creds.account == 42
            assert creds.secret == "oe-token"
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(
                            est.session_id, est.timestamp, est.keepalive_interval, est.next_seq_no
                        )
                    )
                )
            )
            await writer.drain()

            order = await read_sofh_msg(reader)
            assert isinstance(order, NewOrder)
            assert order.cl_ord_id == 1001
            assert order.price == 10_000
            assert order.exec_inst == EXEC_INST_POST_ONLY

            rpt = ReportHeader(1, 1, 0, 500, 1, False)
            ord_hdr = OrderReportHeader(rpt, 9001, 1001, 1, 0, 0, 0, 10, 0)
            writer.write(encode_sofh(encode_oe(OrderAccepted(ord_hdr, 1, 1, 10_000))))
            await writer.drain()

            mc = await read_sofh_msg(reader)
            assert isinstance(mc, MassCancel)
            assert mc.scope == int(MassCancelScope.INSTRUMENT)
            assert mc.instrument == 1
            assert mc.side == int(MassCancelSide.BUY)
            assert mc.triggers is True
            writer.write(
                encode_sofh(
                    encode_oe(
                        MassCancelReport(
                            report=rpt,
                            req_ref=2,
                            req_session=1,
                            scope=mc.scope,
                            instrument=mc.instrument,
                            side=mc.side,
                            triggers=mc.triggers,
                            outcome=int(MassCancelOutcome.APPLIED),
                            orders=1,
                            triggers_cancelled=0,
                            reason=0,
                        )
                    )
                )
            )
            await writer.drain()

            assert await read_sofh_msg(reader) == Sequence(next_seq_no=3)

            term = await read_sofh_msg(reader)
            assert isinstance(term, Terminate)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        ack = await oe.connect()
        assert isinstance(ack, EstablishmentAck)
        seq = await oe.new_order(
            cl_ord_id=1001,
            instrument=1,
            side=Side.BUY,
            qty=10,
            ord_type=OrdType.LIMIT,
            price=10_000,
            tif=Tif.GTC,
            exec_inst=EXEC_INST_POST_ONLY,
        )
        assert seq == 1
        msg = await oe.read_message()
        assert isinstance(msg, OrderAccepted)
        assert msg.order.order_id == 9001

        mc_seq = await oe.mass_cancel(
            scope=MassCancelScope.INSTRUMENT,
            instrument=1,
            side=MassCancelSide.BUY,
            triggers=True,
        )
        assert mc_seq == 2
        mc_rpt = await oe.read_message()
        assert isinstance(mc_rpt, MassCancelReport)
        assert mc_rpt.orders == 1
        # On the default idempotent flow the keepalive is Sequence (8), not template 10.
        await oe.send_heartbeat()
        assert oe.next_seq_no == 3
        await oe.terminate(code=0, reason="done")


@pytest.mark.parametrize(
    "split_at",
    [
        pytest.param(3, id="mid_header"),
        pytest.param(SOFH_HEADER_LEN + 16, id="mid_payload"),
    ],
)
async def test_sbe_oe_client_read_timeout_preserves_partial_frame(split_at: int) -> None:
    rpt1 = ReportHeader(acct_seq=10, seq=20, index=0, t=500_000, session=1, replayed=False)
    ord_hdr1 = OrderReportHeader(rpt1, 9001, 1001, 1, 0, 0, 0, 10, 0)
    first = OrderAccepted(ord_hdr1, req_ref=1, req_session=1, limit=10_000)

    rpt2 = ReportHeader(acct_seq=11, seq=21, index=0, t=500_100, session=1, replayed=False)
    ord_hdr2 = OrderReportHeader(rpt2, 9001, 1001, 1, 0, 10, -100_000, 0, 2)
    second = OrderDone(ord_hdr2, terminal=1, cancel_reason=0)

    frame1 = encode_sofh(encode_oe(first))
    frame2 = encode_sofh(encode_oe(second))
    send_rest = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(
                            est.session_id, est.timestamp, est.keepalive_interval, est.next_seq_no
                        )
                    )
                )
            )
            await writer.drain()

            writer.write(frame1[:split_at])
            await writer.drain()
            await send_rest.wait()
            writer.write(frame1[split_at:] + frame2)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        await oe.connect()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(oe.read_message(), timeout=0.05)
        send_rest.set()
        msg1 = await asyncio.wait_for(oe.read_message(), timeout=1.0)
        msg2 = await asyncio.wait_for(oe.read_message(), timeout=1.0)
        assert msg1 == first
        assert msg2 == second


async def test_sbe_oe_send_on_server_closed_connection_raises_session_error() -> None:
    handshake_done = asyncio.Event()
    server_closed = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        neg = await read_sofh_msg(reader)
        assert isinstance(neg, Negotiate)
        writer.write(
            encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
        )
        await writer.drain()

        est = await read_sofh_msg(reader)
        assert isinstance(est, Establish)
        writer.write(
            encode_sofh(
                encode_fixp(
                    EstablishmentAck(
                        est.session_id, est.timestamp, est.keepalive_interval, est.next_seq_no
                    )
                )
            )
        )
        await writer.drain()
        await handshake_done.wait()
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        writer.close()
        await writer.wait_closed()
        server_closed.set()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        await oe.connect()
        handshake_done.set()
        await server_closed.wait()
        await asyncio.sleep(0.05)
        with pytest.raises(SessionError) as exc_info:
            await oe.send_heartbeat()
    assert isinstance(exc_info.value, XynthexError)
    assert isinstance(exc_info.value.__cause__, OSError)


@pytest.mark.parametrize(
    ("step", "code", "reason", "expected_substrings"),
    [
        pytest.param(
            "negotiate",
            0,
            "",
            ("Negotiate", "Credentials", "code 0"),
            id="negotiate_credentials",
        ),
        pytest.param(
            "establish",
            0,
            "",
            ("Establish", "Unnegotiated", "code 0"),
            id="establish_unnegotiated",
        ),
        pytest.param(
            "negotiate",
            99,
            "custom detail",
            ("Negotiate", "code 99", "custom detail"),
            id="negotiate_unknown_code",
        ),
        pytest.param(
            "establish",
            77,
            "",
            ("Establish", "code 77"),
            id="establish_unknown_code",
        ),
    ],
)
async def test_sbe_oe_handshake_reject_errors_name_step_and_code(
    step: str,
    code: int,
    reason: str,
    expected_substrings: tuple[str, ...],
) -> None:
    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            if step == "negotiate":
                writer.write(
                    encode_sofh(
                        encode_fixp(NegotiationReject(neg.session_id, neg.timestamp, code, reason))
                    )
                )
                await writer.drain()
                return

            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(EstablishmentReject(est.session_id, est.timestamp, code, reason))
                )
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="bad-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        with pytest.raises(SessionError) as exc_info:
            await oe.connect()

    msg = str(exc_info.value)
    assert exc_info.value.code == code
    assert exc_info.value.reason == reason
    for expected in expected_substrings:
        assert expected in msg


async def test_sbe_oe_silent_network_cut_raises_heartbeat_timeout_and_closes_session() -> None:
    keep_open = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            # Negotiate 40 ms keepalive -> 3x = 120 ms liveness timeout.
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 40, est.next_seq_no)
                    )
                )
            )
            await writer.drain()
            await keep_open.wait()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with SbeOeClient(
                account_id=42,
                token="oe-token",
                host="127.0.0.1",
                port=port,
                ssl_context=False,
            ) as oe:
                await oe.connect()
                assert oe.liveness_timeout_s == pytest.approx(0.12)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await oe.read_message()
                elapsed = time.monotonic() - start
                assert elapsed < 1.0
                assert isinstance(read_exc.value, SessionError)
                assert isinstance(read_exc.value, XynthexError)

                with pytest.raises(HeartbeatTimeoutError):
                    await oe.send_heartbeat()
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.new_order(
                        cl_ord_id=1,
                        instrument=1,
                        side=Side.BUY,
                        qty=1,
                        ord_type=OrdType.LIMIT,
                        price=10_000,
                        tif=Tif.GTC,
                    )
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.terminate(reason="done")
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.read_message()
        finally:
            keep_open.set()


async def test_sbe_oe_quiet_healthy_session_with_heartbeats_stays_open() -> None:
    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 5000, est.next_seq_no)
                    )
                )
            )
            await writer.drain()

            for seq in range(1, 6):
                await asyncio.sleep(0.04)
                writer.write(encode_sofh(encode_fixp(Sequence(next_seq_no=seq))))
                await writer.drain()

            hb = await read_sofh_msg(reader)
            assert hb == Sequence(next_seq_no=1)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            liveness_timeout_s=0.12,
        ) as oe,
    ):
        await oe.connect()
        assert oe.liveness_timeout_s == pytest.approx(0.12)
        for seq in range(1, 6):
            msg = await oe.read_message()
            assert msg == Sequence(next_seq_no=seq)
        await oe.send_heartbeat()


async def test_sbe_oe_application_read_pause_longer_than_liveness_timeout_stays_alive(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    order_received = asyncio.Event()
    received_cl_ord_ids: list[int] = []

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 5000, est.next_seq_no)
                    )
                )
            )
            await writer.drain()

            for seq in range(1, 6):
                await asyncio.sleep(0.04)
                writer.write(encode_sofh(encode_fixp(Sequence(next_seq_no=seq))))
                await writer.drain()

            order = await read_sofh_msg(reader)
            assert isinstance(order, NewOrder)
            received_cl_ord_ids.append(order.cl_ord_id)
            order_received.set()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, ssl=server_ctx)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=client_ctx,
            liveness_timeout_s=0.10,
        ) as oe,
    ):
        await oe.connect()
        # Pause reading longer than liveness_timeout_s while server heartbeats arrive.
        await asyncio.sleep(0.22)
        for seq in range(1, 6):
            msg = await oe.read_message()
            assert msg == Sequence(next_seq_no=seq)
        await oe.new_order(
            cl_ord_id=77,
            instrument=1,
            side=Side.BUY,
            qty=5,
            ord_type=OrdType.LIMIT,
            price=10_000,
            tif=Tif.GTC,
        )
        await asyncio.wait_for(order_received.wait(), timeout=1.0)
    assert received_cl_ord_ids == [77]


async def test_sbe_oe_silent_server_after_pause_times_out_immediately() -> None:
    keep_open = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 40, est.next_seq_no)
                    )
                )
            )
            await writer.drain()
            await keep_open.wait()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with SbeOeClient(
                account_id=42,
                token="oe-token",
                host="127.0.0.1",
                port=port,
                ssl_context=False,
            ) as oe:
                await oe.connect()
                assert oe.liveness_timeout_s == pytest.approx(0.12)
                await asyncio.sleep(0.18)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.read_message()
                elapsed = time.monotonic() - start
                assert elapsed < 0.5

                with pytest.raises(HeartbeatTimeoutError):
                    await oe.new_order(
                        cl_ord_id=78,
                        instrument=1,
                        side=Side.BUY,
                        qty=1,
                        ord_type=OrdType.LIMIT,
                        price=10_000,
                        tif=Tif.GTC,
                    )
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.send_heartbeat()
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.read_message()
        finally:
            keep_open.set()


async def test_sbe_oe_tls_silent_cut_raises_heartbeat_timeout_immediately(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 5000, est.next_seq_no)
                    )
                )
            )
            await writer.drain()
            # Stop reading so TLS close_notify from the client is never answered.
            assert isinstance(writer.transport, asyncio.ReadTransport)
            writer.transport.pause_reading()
            await keep_open.wait()
        finally:
            writer.transport.abort()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, ssl=server_ctx)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with SbeOeClient(
                account_id=42,
                token="oe-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as oe:
                await oe.connect()

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await oe.read_message()
                elapsed = time.monotonic() - start
                assert type(read_exc.value) is HeartbeatTimeoutError
                assert elapsed < 1.0

                with pytest.raises(HeartbeatTimeoutError):
                    await oe.send_heartbeat()
                with pytest.raises(HeartbeatTimeoutError):
                    await oe.new_order(
                        cl_ord_id=1,
                        instrument=1,
                        side=Side.BUY,
                        qty=1,
                        ord_type=OrdType.LIMIT,
                        price=10_000,
                        tif=Tif.GTC,
                    )
        finally:
            keep_open.set()


async def test_sbe_oe_tls_repeated_cancelled_reads_detect_silent_cut(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(est.session_id, est.timestamp, 5000, est.next_seq_no)
                    )
                )
            )
            await writer.drain()
            assert isinstance(writer.transport, asyncio.ReadTransport)
            writer.transport.pause_reading()
            await keep_open.wait()
        finally:
            writer.transport.abort()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, ssl=server_ctx)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with SbeOeClient(
                account_id=42,
                token="oe-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as oe:
                await oe.connect()

                start = time.monotonic()
                caller_timeouts = 0
                caught: HeartbeatTimeoutError | None = None
                for _ in range(10):
                    try:
                        await asyncio.wait_for(oe.read_message(), timeout=0.04)
                    except HeartbeatTimeoutError as exc:
                        caught = exc
                        break
                    except TimeoutError:
                        caller_timeouts += 1
                elapsed = time.monotonic() - start
                assert caught is not None
                assert type(caught) is HeartbeatTimeoutError
                assert caller_timeouts >= 1
                assert elapsed < 1.0

                with pytest.raises(HeartbeatTimeoutError):
                    await oe.send_heartbeat()
        finally:
            keep_open.set()


def test_sbe_oe_v5_backward_compatibility_for_new_order_and_order_accepted() -> None:
    from xynthex.sbe.codec import encode_quanta128

    v5_new = (
        encode_sbe_header(
            SbeHeader(block_length=40, template_id=101, schema_id=APP_SCHEMA_ID, version=5)
        )
        + struct.pack("<QIBQB", 1001, 1, 0, 10, 0)
        + encode_ticks128(10_000)
        + struct.pack("<BB", 0, EXEC_INST_POST_ONLY)
    )
    decoded_new = decode_oe(v5_new)
    assert decoded_new == NewOrder(
        1001,
        1,
        0,
        10,
        0,
        10_000,
        0,
        exec_inst=EXEC_INST_POST_ONLY,
        display_qty=0,
    )

    rpt = ReportHeader(acct_seq=10, seq=20, index=1, t=123456, session=5, replayed=False)
    ord_hdr = OrderReportHeader(
        report=rpt,
        order_id=9001,
        cl_ord_id=1001,
        instrument=1,
        side=0,
        cum_qty=0,
        cum_cash=0,
        leaves=10,
        status=0,
    )
    v5_acc = (
        encode_sbe_header(
            SbeHeader(block_length=116, template_id=111, schema_id=APP_SCHEMA_ID, version=5)
        )
        + struct.pack("<QQIQIB", 10, 20, 1, 123456, 5, 0)
        + struct.pack("<QQIBQ", 9001, 1001, 1, 0, 0)
        + encode_quanta128(0)
        + struct.pack("<QB", 10, 0)
        + struct.pack("<QI", 1, 5)
        + encode_ticks128(10_000)
        + struct.pack("<B", SBE_POSITION_SIDE_LONG)
    )
    decoded_acc = decode_oe(v5_acc)
    assert decoded_acc == OrderAccepted(
        order=ord_hdr,
        req_ref=1,
        req_session=5,
        limit=10_000,
        position_side=SBE_POSITION_SIDE_LONG,
        display_qty=0,
    )


async def test_sbe_oe_client_new_order_iceberg_display_qty_loopback() -> None:
    seen_orders: list[NewOrder] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            for _ in range(2):
                hdr = await reader.readexactly(SOFH_HEADER_LEN)
                total_len, _ = decode_sofh_header(hdr)
                payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
                msg = decode_oe_wire(payload)
                if isinstance(msg, Negotiate):
                    writer.write(
                        encode_sofh(
                            encode_fixp(
                                NegotiationResponse(
                                    session_id=msg.session_id,
                                    request_timestamp=msg.timestamp,
                                    server_flow=msg.client_flow,
                                    credentials=b"",
                                )
                            )
                        )
                    )
                    await writer.drain()
                elif isinstance(msg, Establish):
                    writer.write(
                        encode_sofh(
                            encode_fixp(
                                EstablishmentAck(
                                    session_id=msg.session_id,
                                    request_timestamp=msg.timestamp,
                                    keepalive_interval=msg.keepalive_interval,
                                    next_seq_no=msg.next_seq_no,
                                )
                            )
                        )
                    )
                    await writer.drain()

            for _ in range(2):
                hdr = await reader.readexactly(SOFH_HEADER_LEN)
                total_len, _ = decode_sofh_header(hdr)
                payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
                app_msg = decode_oe_wire(payload)
                assert isinstance(app_msg, NewOrder)
                seen_orders.append(app_msg)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        await oe.connect()
        await oe.new_order(
            cl_ord_id=101,
            instrument=42,
            side=Side.BUY,
            qty=10,
            ord_type=OrdType.LIMIT,
            price=3001,
            tif=Tif.GTC,
            display_qty=2,
        )
        await oe.new_order(
            cl_ord_id=102,
            instrument=42,
            side=Side.BUY,
            qty=10,
            ord_type=OrdType.LIMIT,
            price=3001,
            tif=Tif.GTC,
        )
        await asyncio.sleep(0.05)

    assert len(seen_orders) == 2
    assert seen_orders[0].display_qty == 2
    assert seen_orders[1].display_qty == 0


@pytest.mark.parametrize("close_mode", ["clean", "mid_message", "terminate_then_close"])
async def test_sbe_oe_first_send_after_peer_close_raises_and_preserves_seq_no(
    close_mode: str,
) -> None:
    connection_count = 0

    async def read_sofh_msg(reader: asyncio.StreamReader) -> object:
        sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
        total_len, _ = decode_sofh_header(sofh_hdr)
        payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
        return decode_oe_wire(payload)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal connection_count
        connection_count += 1
        conn_num = connection_count
        try:
            neg = await read_sofh_msg(reader)
            assert isinstance(neg, Negotiate)
            writer.write(
                encode_sofh(encode_fixp(NegotiationResponse(neg.session_id, neg.timestamp, 1, b"")))
            )
            await writer.drain()

            est = await read_sofh_msg(reader)
            assert isinstance(est, Establish)
            writer.write(
                encode_sofh(
                    encode_fixp(
                        EstablishmentAck(
                            est.session_id, est.timestamp, est.keepalive_interval, est.next_seq_no
                        )
                    )
                )
            )
            await writer.drain()

            if conn_num == 1:
                if close_mode == "mid_message":
                    partial = encode_sofh(encode_fixp(Sequence(next_seq_no=1)))
                    writer.write(partial[: SOFH_HEADER_LEN + 2])
                    await writer.drain()
                elif close_mode == "terminate_then_close":
                    writer.write(
                        encode_sofh(
                            encode_fixp(
                                Terminate(
                                    session_id=est.session_id,
                                    code=0,
                                    reason="server shutdown",
                                )
                            )
                        )
                    )
                    await writer.drain()
                return

            # Second connection: accept an order and reply with a Sequence heartbeat.
            order = await read_sofh_msg(reader)
            assert isinstance(order, NewOrder)
            assert order.cl_ord_id == 9002
            writer.write(encode_sofh(encode_fixp(Sequence(next_seq_no=1))))
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as oe,
    ):
        await oe.connect()
        seq_before_close = oe.next_seq_no
        assert seq_before_close == 1

        if close_mode == "terminate_then_close":
            term_msg = await oe.read_message()
            assert isinstance(term_msg, Terminate)
            assert term_msg.reason == "server shutdown"

        with pytest.raises(SessionError):
            await oe.read_message()

        # First send after peer close must fail and must not advance next_seq_no.
        with pytest.raises(SessionError):
            await oe.new_order(
                cl_ord_id=9001,
                instrument=1,
                side=Side.BUY,
                qty=1,
                ord_type=OrdType.LIMIT,
                price=10_000,
                tif=Tif.GTC,
            )
        assert oe.next_seq_no == seq_before_close

        # Reconnecting on the same client instance must succeed.
        ack = await oe.connect()
        assert isinstance(ack, EstablishmentAck)
        sent_seq = await oe.new_order(
            cl_ord_id=9002,
            instrument=1,
            side=Side.BUY,
            qty=1,
            ord_type=OrdType.LIMIT,
            price=10_000,
            tif=Tif.GTC,
        )
        assert sent_seq == seq_before_close
        assert oe.next_seq_no == seq_before_close + 1
        hb = await oe.read_message()
        assert hb == Sequence(next_seq_no=1)
    assert connection_count == 2
