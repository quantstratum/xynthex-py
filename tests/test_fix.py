# SPDX-License-Identifier: MIT
"""Tests for FIX 4.4 codec, message parsing, and async FixClient."""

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
from xynthex.errors import CodecError, SessionError, XynthexError
from xynthex.fix import (
    FixAccountReportStatus,
    FixBusinessMessageReject,
    FixClient,
    FixExecutionReport,
    FixHeartbeat,
    FixLiquidationReport,
    FixLogonAck,
    FixLogout,
    FixMassCancelReport,
    FixOrderCancelReject,
    FixReject,
    FixSecurityList,
    FixSecurityStatus,
    FixTestRequest,
    compute_checksum,
    decode_fix_message,
    encode_fix_message,
    parse_fix_message,
    read_fix_frame,
)


def test_fix_encode_decode_body_length_and_checksum() -> None:
    raw = encode_fix_message(
        msg_type="A",
        seq_num=1,
        sender_comp_id="ACC42",
        sending_time="20261215-06:00:00.000",
        body_fields=[(98, "0"), (108, "30"), (141, "Y"), (553, "42"), (554, "tok")],
    )
    assert raw.startswith(b"8=FIX.4.4\x019=")
    assert raw.endswith(b"\x01")
    decoded = decode_fix_message(raw)
    assert decoded.msg_type == "A"
    assert decoded.seq_num == 1
    assert decoded.get(49) == "ACC42"
    assert decoded.get(56) == "XYNTHEX"
    assert decoded.get(553) == "42"
    assert decoded.get(554) == "tok"

    # Corrupt checksum must fail.
    bad_cs = raw[:-4] + b"999\x01"
    if compute_checksum(raw[:-7]) == "999":
        bad_cs = raw[:-4] + b"000\x01"
    with pytest.raises(CodecError):
        decode_fix_message(bad_cs)


def test_fix_parse_all_server_message_types() -> None:
    def mk(msg_type: str, fields: list[tuple[int, str]]) -> object:
        raw = encode_fix_message(
            msg_type=msg_type,
            seq_num=1,
            sender_comp_id="XYNTHEX",
            target_comp_id="ACC42",
            sending_time="20261215-06:00:00.000",
            body_fields=fields,
        )
        return parse_fix_message(decode_fix_message(raw))

    logon = mk("A", [(108, "30"), (20017, "6"), (20018, "0.001")])
    assert isinstance(logon, FixLogonAck)
    assert logon.cash_decimals == 6
    assert logon.xyz_quantum == Decimal("0.001")

    assert isinstance(mk("5", [(58, "bye")]), FixLogout)
    assert isinstance(mk("0", [(112, "ping")]), FixHeartbeat)
    assert isinstance(mk("1", [(112, "ping")]), FixTestRequest)
    assert isinstance(mk("3", [(45, "2"), (58, "bad")]), FixReject)

    er = mk(
        "8",
        [
            (37, "9001"),
            (11, "1001"),
            (17, "ex1"),
            (150, "0"),
            (39, "0"),
            (55, "XYZ-USDC"),
            (54, "1"),
            (151, "10"),
            (14, "0"),
            (44, "100.50"),
        ],
    )
    assert isinstance(er, FixExecutionReport)
    assert er.price == Decimal("100.50")
    assert er.leaves_qty == 10

    assert isinstance(
        mk("9", [(37, "9001"), (11, "1002"), (41, "1001"), (102, "1")]), FixOrderCancelReject
    )
    assert isinstance(
        mk("j", [(372, "D"), (380, "3"), (58, "unsupported")]), FixBusinessMessageReject
    )
    sec_list = mk("y", [(320, "r1"), (322, "resp1"), (55, "XYZ-USDC"), (55, "XYZ-PERP")])
    assert isinstance(sec_list, FixSecurityList)
    assert sec_list.symbols == ("XYZ-USDC", "XYZ-PERP")
    assert isinstance(mk("f", [(55, "XYZ-USDC"), (48, "1"), (326, "17")]), FixSecurityStatus)
    assert isinstance(mk("U2", [(20003, "ar1"), (58, "done")]), FixAccountReportStatus)
    assert isinstance(mk("U3", [(58, "liquidating")]), FixLiquidationReport)

    mcr = mk(
        "r",
        [
            (11, "200"),
            (37, "NONE"),
            (530, "1"),
            (531, "1"),
            (533, "4"),
            (55, "XYZ-USDC"),
            (48, "1"),
            (22, "8"),
            (54, "1"),
            (20002, "55"),
            (20006, "7"),
            (20003, "ar9"),
        ],
    )
    assert isinstance(mcr, FixMassCancelReport)
    assert mcr.cl_ord_id == "200"
    assert mcr.order_id == "NONE"
    assert mcr.mass_cancel_request_type == "1"
    assert mcr.mass_cancel_response == "1"
    assert mcr.total_affected_orders == 4
    assert mcr.symbol == "XYZ-USDC"
    assert mcr.security_id == "1"
    assert mcr.side == "1"
    assert mcr.account_seq == 55
    assert mcr.owner_session == 7
    assert mcr.req_id == "ar9"

    mcr_rej = mk(
        "r",
        [
            (11, "201"),
            (37, "NONE"),
            (530, "1"),
            (531, "0"),
            (532, "1"),
            (58, "UnknownInstrument"),
        ],
    )
    assert isinstance(mcr_rej, FixMassCancelReport)
    assert mcr_rej.mass_cancel_response == "0"
    assert mcr_rej.mass_cancel_reject_reason == 1
    assert mcr_rej.text == "UnknownInstrument"

    er_oco = mk("8", [(37, "9002"), (11, "1002"), (20021, "777")])
    assert isinstance(er_oco, FixExecutionReport)
    assert er_oco.oco_group == 777


async def test_fix_client_loopback_session() -> None:
    received: list[str] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            received.append(msg.msg_type)
            assert msg.get(49) == "ACC7"
            assert msg.get(553) == "7"
            assert msg.get(554) == "my-token"
            assert msg.get(20001) == "Y"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()

            for _ in range(7):
                f = await read_fix_frame(reader)
                m = decode_fix_message(f)
                received.append(m.msg_type)
                if m.msg_type == "D" and m.get(11) == "101":
                    assert m.get(18) == "6 E"
                    assert m.get(20021) == "500"
                if m.msg_type == "q" and m.get(11) == "104":
                    assert m.get(530) == "1"
                    assert m.get(55) == "XYZ-USDC"
                    assert m.get(48) == "1"
                    assert m.get(22) == "8"
                    assert m.get(54) == "1"
                if m.msg_type == "q" and m.get(11) == "105":
                    assert m.get(530) == "7"
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        ack = await client.logon(heartbeat_int=30, cancel_on_disconnect=True)
        assert ack.cash_decimals == 6
        assert ack.xyz_quantum == Decimal("0.001")
        await client.new_order_single(
            cl_ord_id=101,
            symbol="XYZ-USDC",
            side="1",
            order_qty=5,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
            exec_inst="6 E",
            oco_group=500,
        )
        await client.replace_order(
            cl_ord_id=102,
            orig_cl_ord_id=101,
            symbol="XYZ-USDC",
            side="1",
            order_qty=6,
            price=Decimal("100.10"),
        )
        await client.cancel_order(cl_ord_id=103, orig_cl_ord_id=102, side="1")
        await client.mass_cancel_request(
            cl_ord_id=104,
            mass_cancel_request_type="1",
            symbol="XYZ-USDC",
            security_id=1,
            side="1",
        )
        await client.mass_cancel_request(cl_ord_id=105, mass_cancel_request_type="7")
        await client.security_list_request(security_req_id="sl1")
        await client.account_report_request(req_id="ar1", from_account_seq=1)
    assert received == ["A", "D", "G", "F", "q", "q", "x", "U1"]


async def test_fix_mass_cancel_request_validation() -> None:
    client = FixClient(account_id=7, token="tok")
    with pytest.raises(CodecError):
        await client.mass_cancel_request(cl_ord_id=1, mass_cancel_request_type="9")
    with pytest.raises(CodecError):
        await client.mass_cancel_request(cl_ord_id=2, mass_cancel_request_type="1")


async def test_fix_send_on_server_closed_connection_raises_session_error() -> None:
    handshake_done = asyncio.Event()
    server_closed = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        frame = await read_fix_frame(reader)
        msg = decode_fix_message(frame)
        assert msg.msg_type == "A"
        ack = encode_fix_message(
            msg_type="A",
            seq_num=1,
            sender_comp_id="XYNTHEX",
            target_comp_id="ACC7",
            body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
        )
        writer.write(ack)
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
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        await client.logon(heartbeat_int=30)
        handshake_done.set()
        await server_closed.wait()
        await asyncio.sleep(0.05)
        with pytest.raises(SessionError) as exc_info:
            await client.heartbeat()
    assert isinstance(exc_info.value, XynthexError)
    assert isinstance(exc_info.value.__cause__, OSError)


async def test_fix_silent_network_cut_raises_heartbeat_timeout_and_closes_session() -> None:
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()
            await keep_open.wait()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with FixClient(
                account_id=7,
                token="my-token",
                host="127.0.0.1",
                port=port,
                ssl_context=False,
                liveness_timeout_s=0.12,
            ) as client:
                await client.logon(heartbeat_int=30)
                assert client.liveness_timeout_s == pytest.approx(0.12)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await client.read_parsed_message()
                elapsed = time.monotonic() - start
                assert elapsed < 1.0
                assert isinstance(read_exc.value, SessionError)
                assert isinstance(read_exc.value, XynthexError)

                with pytest.raises(HeartbeatTimeoutError):
                    await client.heartbeat()
                with pytest.raises(HeartbeatTimeoutError):
                    await client.new_order_single(
                        cl_ord_id=1,
                        symbol="XYZ-USDC",
                        side="1",
                        order_qty=1,
                        ord_type="2",
                        price=Decimal("100"),
                    )
                with pytest.raises(HeartbeatTimeoutError):
                    await client.read_message()
        finally:
            keep_open.set()


async def test_fix_quiet_healthy_session_with_heartbeats_stays_open() -> None:
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "12"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()

            for seq in range(2, 7):
                await asyncio.sleep(0.04)
                hb = encode_fix_message(
                    msg_type="0",
                    seq_num=seq,
                    sender_comp_id="XYNTHEX",
                    target_comp_id="ACC7",
                )
                writer.write(hb)
                await writer.drain()
            # Drain client's final heartbeat before closing.
            await read_fix_frame(reader)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            liveness_timeout_s=0.12,
        ) as client,
    ):
        await client.logon(heartbeat_int=12)
        for _ in range(5):
            msg = await client.read_parsed_message()
            assert isinstance(msg, FixHeartbeat)
        await client.heartbeat()


async def test_fix_negotiated_liveness_timeout_is_3x_heartbeat() -> None:
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await read_fix_frame(reader)
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "12")],
            )
            writer.write(ack)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        assert client.liveness_timeout_s == pytest.approx(90.0)
        await client.logon(heartbeat_int=30)
        assert client.liveness_timeout_s == pytest.approx(36.0)


async def test_fix_application_read_pause_longer_than_liveness_timeout_stays_alive(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    order_received = asyncio.Event()
    received_cl_ord_id: list[str | None] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "12"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()

            for seq in range(2, 7):
                await asyncio.sleep(0.04)
                hb = encode_fix_message(
                    msg_type="0",
                    seq_num=seq,
                    sender_comp_id="XYNTHEX",
                    target_comp_id="ACC7",
                )
                writer.write(hb)
                await writer.drain()

            order_frame = await read_fix_frame(reader)
            order_msg = decode_fix_message(order_frame)
            assert order_msg.msg_type == "D"
            received_cl_ord_id.append(order_msg.get(11))
            order_received.set()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, ssl=server_ctx)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=client_ctx,
            liveness_timeout_s=0.10,
        ) as client,
    ):
        await client.logon(heartbeat_int=12)
        # Pause reading longer than liveness_timeout_s while server heartbeats arrive.
        await asyncio.sleep(0.22)
        for _ in range(5):
            msg = await client.read_parsed_message()
            assert isinstance(msg, FixHeartbeat)
        await client.new_order_single(
            cl_ord_id=42,
            symbol="XYZ-USDC",
            side="1",
            order_qty=5,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
        )
        await asyncio.wait_for(order_received.wait(), timeout=1.0)
    assert received_cl_ord_id == ["42"]


async def test_fix_silent_server_after_pause_times_out_immediately() -> None:
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()
            await keep_open.wait()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        try:
            async with FixClient(
                account_id=7,
                token="my-token",
                host="127.0.0.1",
                port=port,
                ssl_context=False,
                liveness_timeout_s=0.12,
            ) as client:
                await client.logon(heartbeat_int=30)
                await asyncio.sleep(0.18)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError):
                    await client.read_parsed_message()
                elapsed = time.monotonic() - start
                assert elapsed < 0.5

                with pytest.raises(HeartbeatTimeoutError):
                    await client.new_order_single(
                        cl_ord_id=43,
                        symbol="XYZ-USDC",
                        side="1",
                        order_qty=1,
                        ord_type="2",
                        price=Decimal("100"),
                    )
                with pytest.raises(HeartbeatTimeoutError):
                    await client.heartbeat()
        finally:
            keep_open.set()


async def test_fix_tls_silent_cut_raises_heartbeat_timeout_immediately(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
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
            async with FixClient(
                account_id=7,
                token="my-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as client:
                await client.logon(heartbeat_int=30)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await client.read_parsed_message()
                elapsed = time.monotonic() - start
                assert type(read_exc.value) is HeartbeatTimeoutError
                assert elapsed < 1.0

                with pytest.raises(HeartbeatTimeoutError):
                    await client.heartbeat()
                with pytest.raises(HeartbeatTimeoutError):
                    await client.new_order_single(
                        cl_ord_id=1,
                        symbol="XYZ-USDC",
                        side="1",
                        order_qty=1,
                        ord_type="2",
                        price=Decimal("100"),
                    )
        finally:
            keep_open.set()


async def test_fix_tls_repeated_cancelled_reads_detect_silent_cut(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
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
            async with FixClient(
                account_id=7,
                token="my-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as client:
                await client.logon(heartbeat_int=30)

                start = time.monotonic()
                caller_timeouts = 0
                caught: HeartbeatTimeoutError | None = None
                for _ in range(10):
                    try:
                        await asyncio.wait_for(client.read_parsed_message(), timeout=0.04)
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
                    await client.heartbeat()
        finally:
            keep_open.set()


async def test_fix_position_effect_tag_77_encode_and_decode() -> None:
    from xynthex.types import PositionSide

    seen_orders: list[tuple[str | None, str | None, str | None]] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        frame = await read_fix_frame(reader)
        assert decode_fix_message(frame).msg_type == "A"
        writer.write(
            encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
        )
        await writer.drain()

        for seq in range(2, 7):
            order_raw = await read_fix_frame(reader)
            order = decode_fix_message(order_raw)
            assert order.msg_type == "D"
            seen_orders.append((order.get(11), order.get(54), order.get(77)))
            reply_fields: list[tuple[int, str]] = [
                (37, f"ORD{seq}"),
                (11, order.get(11) or ""),
                (17, f"EX{seq}"),
                (150, "0"),
                (39, "0"),
                (55, "XYZ-PERP"),
                (54, order.get(54) or "1"),
                (151, "1"),
                (14, "0"),
            ]
            if order.get(77) is not None:
                reply_fields.append((77, order.get(77) or ""))
            writer.write(
                encode_fix_message(
                    msg_type="8",
                    seq_num=seq,
                    sender_comp_id="XYNTHEX",
                    target_comp_id="ACC7",
                    body_fields=reply_fields,
                )
            )
            await writer.drain()

        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        await client.logon(heartbeat_int=30)

        cases: list[tuple[int, str, PositionSide | None, str | None]] = [
            (201, "1", PositionSide.LONG, "O"),
            (202, "1", PositionSide.SHORT, "C"),
            (203, "2", PositionSide.LONG, "C"),
            (204, "2", PositionSide.SHORT, "O"),
            (205, "1", None, None),
        ]
        for cl_ord_id, side, pos_side, expected_77 in cases:
            await client.new_order_single(
                cl_ord_id=cl_ord_id,
                symbol="XYZ-PERP",
                side=side,
                order_qty=1,
                ord_type="2",
                price=Decimal("100.0"),
                position_side=pos_side,
            )
            rpt = await client.read_parsed_message()
            assert isinstance(rpt, FixExecutionReport)
            assert rpt.position_effect == expected_77
            assert rpt.position_side is pos_side

    assert seen_orders == [
        ("201", "1", "O"),
        ("202", "1", "C"),
        ("203", "2", "C"),
        ("204", "2", "O"),
        ("205", "1", None),
    ]


async def test_fix_v1283_iceberg_max_floor_tag_111() -> None:
    seen: list[tuple[str, str | None, str | None]] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            logon_raw = await read_fix_frame(reader)
            decode_fix_message(logon_raw)
            writer.write(
                encode_fix_message(
                    msg_type="A",
                    seq_num=1,
                    sender_comp_id="XYNTHEX",
                    target_comp_id="ACC7",
                    body_fields=[(98, "0"), (108, "30")],
                )
            )
            await writer.drain()

            out_seq = 2
            for _ in range(4):
                frame = await read_fix_frame(reader)
                msg = decode_fix_message(frame)
                seen.append((msg.msg_type, msg.get(11), msg.get(111)))
                er_fields: list[tuple[int, str]] = [
                    (37, "5001"),
                    (11, msg.get(11) or "0"),
                    (17, f"ex-{out_seq}"),
                    (150, "0"),
                    (39, "0"),
                    (55, "XYZ-USDC"),
                    (54, "1"),
                    (151, "10"),
                    (14, "0"),
                ]
                max_floor = msg.get(111)
                if max_floor is not None:
                    er_fields.append((111, max_floor))
                writer.write(
                    encode_fix_message(
                        msg_type="8",
                        seq_num=out_seq,
                        sender_comp_id="XYNTHEX",
                        target_comp_id="ACC7",
                        body_fields=er_fields,
                    )
                )
                out_seq += 1
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        await client.logon(heartbeat_int=30)

        await client.new_order_single(
            cl_ord_id=301,
            symbol="XYZ-USDC",
            side="1",
            order_qty=10,
            ord_type="2",
            price=Decimal("30.01"),
            time_in_force="1",
            max_floor=2,
        )
        rpt1 = await client.read_parsed_message()
        assert isinstance(rpt1, FixExecutionReport)
        assert rpt1.max_floor == 2

        await client.new_order_single(
            cl_ord_id=302,
            symbol="XYZ-USDC",
            side="1",
            order_qty=10,
            ord_type="2",
            price=Decimal("30.01"),
            time_in_force="1",
        )
        rpt2 = await client.read_parsed_message()
        assert isinstance(rpt2, FixExecutionReport)
        assert rpt2.max_floor is None

        await client.replace_order(
            cl_ord_id=303,
            orig_cl_ord_id=301,
            symbol="XYZ-USDC",
            side="1",
            order_qty=12,
            price=Decimal("30.02"),
            max_floor=2,
        )
        rpt3 = await client.read_parsed_message()
        assert isinstance(rpt3, FixExecutionReport)
        assert rpt3.max_floor == 2

        await client.replace_order(
            cl_ord_id=304,
            orig_cl_ord_id=302,
            symbol="XYZ-USDC",
            side="1",
            order_qty=12,
            price=Decimal("30.02"),
        )
        rpt4 = await client.read_parsed_message()
        assert isinstance(rpt4, FixExecutionReport)
        assert rpt4.max_floor is None

        with pytest.raises(CodecError):
            await client.new_order_single(
                cl_ord_id=305,
                symbol="XYZ-USDC",
                side="1",
                order_qty=10,
                ord_type="2",
                price=Decimal("30.01"),
                max_floor=-1,
            )

    assert seen == [
        ("D", "301", "2"),
        ("D", "302", None),
        ("G", "303", "2"),
        ("G", "304", None),
    ]


@pytest.mark.parametrize("close_mode", ["clean", "mid_message", "logout_then_close"])
async def test_fix_first_send_after_peer_close_raises_and_preserves_seq_num(
    close_mode: str,
) -> None:
    connection_count = 0

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal connection_count
        connection_count += 1
        conn_num = connection_count
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            assert msg.msg_type == "A"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()

            if conn_num == 1:
                if close_mode == "mid_message":
                    hb = encode_fix_message(
                        msg_type="0",
                        seq_num=2,
                        sender_comp_id="XYNTHEX",
                        target_comp_id="ACC7",
                    )
                    writer.write(hb[: len(hb) // 2])
                    await writer.drain()
                elif close_mode == "logout_then_close":
                    logout = encode_fix_message(
                        msg_type="5",
                        seq_num=2,
                        sender_comp_id="XYNTHEX",
                        target_comp_id="ACC7",
                        body_fields=[(58, "server shutdown")],
                    )
                    writer.write(logout)
                    await writer.drain()
                return

            # Second connection: accept an order and reply with a heartbeat.
            order_frame = await read_fix_frame(reader)
            order_msg = decode_fix_message(order_frame)
            assert order_msg.msg_type == "D"
            assert order_msg.get(11) == "9002"
            hb = encode_fix_message(
                msg_type="0",
                seq_num=2,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
            )
            writer.write(hb)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        await client.logon(heartbeat_int=30)
        seq_before_close = client.next_seq_num
        assert seq_before_close == 2

        if close_mode == "logout_then_close":
            logout_msg = await client.read_parsed_message()
            assert isinstance(logout_msg, FixLogout)
            assert logout_msg.text == "server shutdown"

        with pytest.raises(SessionError):
            await client.read_message()

        # First send after peer close must fail and must not advance next_seq_num.
        with pytest.raises(SessionError):
            await client.new_order_single(
                cl_ord_id=9001,
                symbol="XYZ-USDC",
                side="1",
                order_qty=1,
                ord_type="2",
                price=Decimal("100.00"),
                time_in_force="1",
            )
        assert client.next_seq_num == seq_before_close

        # Reconnecting on the same client instance must succeed.
        await client.connect()
        await client.logon(heartbeat_int=30)
        sent_seq = await client.new_order_single(
            cl_ord_id=9002,
            symbol="XYZ-USDC",
            side="1",
            order_qty=1,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
        )
        assert sent_seq == 2
        hb_reply = await client.read_parsed_message()
        assert isinstance(hb_reply, FixHeartbeat)
    assert connection_count == 2


def _parse_server_fix(msg_type: str, fields: list[tuple[int, str]]) -> object:
    raw = encode_fix_message(
        msg_type=msg_type,
        seq_num=1,
        sender_comp_id="XYNTHEX",
        target_comp_id="ACC42",
        sending_time="20270102-07:00:00.000",
        body_fields=fields,
    )
    return parse_fix_message(decode_fix_message(raw))


def test_fix_parse_liquidation_report_fields() -> None:
    started = _parse_server_fix(
        "U3",
        [(1, "42"), (20002, "10"), (20008, "0"), (60, "20270102-07:00:00.000000000")],
    )
    assert isinstance(started, FixLiquidationReport)
    assert started.account_seq == 10
    assert started.status == 0
    assert started.outcome is None
    assert started.text is None
    assert started.raw.msg_type == "U3"
    assert started.raw.get(20008) == "0"

    going_on = _parse_server_fix(
        "U3",
        [(1, "42"), (20002, "11"), (20008, "0"), (20009, "Open")],
    )
    assert isinstance(going_on, FixLiquidationReport)
    assert going_on.account_seq == 11
    assert going_on.status == 0
    assert going_on.outcome == "Open"
    assert going_on.raw.get(20009) == "Open"

    ended = _parse_server_fix(
        "U3",
        [(1, "42"), (20002, "12"), (20008, "1"), (20009, "Uncovered"), (58, "done")],
    )
    assert isinstance(ended, FixLiquidationReport)
    assert ended.account_seq == 12
    assert ended.status == 1
    assert ended.outcome == "Uncovered"
    assert ended.text == "done"
    assert ended.raw.get(20008) == "1"
    assert ended.raw.get(20009) == "Uncovered"


def test_fix_parse_account_report_status_fields() -> None:
    gap = _parse_server_fix(
        "U2",
        [(20003, "req-1"), (20005, "0"), (20002, "5")],
    )
    assert isinstance(gap, FixAccountReportStatus)
    assert gap.req_id == "req-1"
    assert gap.status == 0
    assert gap.account_seq == 5
    assert gap.latest_account_seq is None
    assert gap.text is None
    assert gap.raw.msg_type == "U2"
    assert gap.raw.get(20005) == "0"

    end = _parse_server_fix(
        "U2",
        [(20003, "req-1"), (20005, "1"), (20002, "9"), (20007, "9")],
    )
    assert isinstance(end, FixAccountReportStatus)
    assert end.req_id == "req-1"
    assert end.status == 1
    assert end.account_seq == 9
    assert end.latest_account_seq == 9
    assert end.raw.get(20002) == "9"
    assert end.raw.get(20007) == "9"


def test_fix_parse_execution_report_adl_fields() -> None:
    ordinary = _parse_server_fix(
        "8",
        [
            (37, "9001"),
            (11, "1001"),
            (17, "ex1"),
            (150, "0"),
            (39, "0"),
            (55, "XYZ-PERP"),
            (54, "1"),
            (151, "10"),
            (14, "0"),
            (44, "100.50"),
        ],
    )
    assert isinstance(ordinary, FixExecutionReport)
    assert ordinary.adl_lots is None
    assert ordinary.adl_position is None
    assert ordinary.adl_cash is None
    assert ordinary.adl_at_mark is None

    adl_at_mark = _parse_server_fix(
        "8",
        [
            (37, "NONE"),
            (150, "F"),
            (39, "2"),
            (55, "XYZ-PERP"),
            (54, "2"),
            (32, "4"),
            (151, "0"),
            (14, "0"),
            (20010, "4"),
            (20011, "-6"),
            (20012, "-1234567890123456789012"),
            (20013, "Y"),
            (58, "AutoDeleverage"),
        ],
    )
    assert isinstance(adl_at_mark, FixExecutionReport)
    assert adl_at_mark.adl_lots == 4
    assert adl_at_mark.adl_position == -6
    assert adl_at_mark.adl_cash == "-1234567890123456789012"
    assert adl_at_mark.adl_at_mark is True
    assert adl_at_mark.text == "AutoDeleverage"
    assert adl_at_mark.raw.get(20010) == "4"

    adl_not_at_mark = _parse_server_fix(
        "8",
        [
            (37, "NONE"),
            (150, "F"),
            (39, "2"),
            (55, "XYZ-PERP"),
            (54, "1"),
            (32, "2"),
            (20010, "2"),
            (20011, "3"),
            (20012, "500000"),
            (20013, "N"),
        ],
    )
    assert isinstance(adl_not_at_mark, FixExecutionReport)
    assert adl_not_at_mark.adl_lots == 2
    assert adl_not_at_mark.adl_position == 3
    assert adl_not_at_mark.adl_cash == "500000"
    assert adl_not_at_mark.adl_at_mark is False

    with pytest.raises(CodecError, match="20013"):
        _parse_server_fix("8", [(37, "NONE"), (20013, "X")])
