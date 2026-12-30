# SPDX-License-Identifier: MIT
"""Tests for all SBE-MD templates (Schema 22617, Version 6, IDs 1..25) and SbeMdClient."""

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
    MD_LENGTH_PREFIX_LEN,
    SbeHeader,
    decode_md_length,
    decode_sbe_header,
    encode_group_header,
    encode_md_frame,
    encode_sbe_header,
)
from xynthex.sbe.md import (
    APP_SCHEMA_ID,
    APP_SCHEMA_VERSION,
    BookDelta,
    BookLevel,
    BookOrder,
    BookOrders,
    BookSnapshot,
    DefinitionsEnd,
    Fixing,
    FundingRate,
    Heartbeat,
    IndexValue,
    InstrumentDefinition,
    InstrumentStatusMsg,
    Mark,
    MdLogon,
    MdLogonAck,
    MdLogonReject,
    OptionForward,
    RefFixingEntry,
    RefForwardEntry,
    RefSnapshot,
    ReleaseEnd,
    RunEnded,
    RunStatus,
    SbeMdClient,
    SbeMdMessage,
    Settlement,
    Subscribe,
    SubscribeAck,
    SubscribeReject,
    Trade,
    Unsubscribe,
    decode_md,
    encode_md,
)
from xynthex.types import Dec128, MdScope


def test_all_sbe_md_templates_round_trip_and_block_lengths() -> None:
    d001 = Dec128.from_decimal(Decimal("0.001"))
    d01 = Dec128.from_decimal(Decimal("0.01"))
    d100 = Dec128.from_decimal(Decimal("100.00"))
    d1 = Dec128.from_decimal(Decimal("1"))

    cases: list[tuple[SbeMdMessage, int, int]] = [
        (MdLogon(token="tok.sig"), 1, 0),
        (MdLogonAck(1, 3, 5000, 64, 6, d001), 2, 37),
        (MdLogonReject(reason=28), 3, 2),
        (Subscribe(request_id=1, scope=0, instruments=(1, 2, 3)), 4, 6),
        (Subscribe(request_id=10, scope=0, instruments=(1, 2), orders=True), 4, 6),
        (Unsubscribe(request_id=2, scope=1, instruments=()), 5, 5),
        (SubscribeAck(request_id=1), 6, 4),
        (SubscribeReject(request_id=3, reason=0, instrument=999), 7, 10),
        (
            InstrumentDefinition(
                feed_seq=1,
                release_t=100,
                def_seq=1,
                event_t=100,
                instrument=1,
                symbol="XYZ-USDC",
                kind=0,
                underlying="XYZ",
                quote="USDC",
                settlement="USDC",
                contract_size=d1,
                tick=d01,
                lot=d001,
                min_qty=1,
                max_qty=1_000_000,
                fee_schedule=0,
                expiry=0,
                listing_time=100,
                strike=Dec128.zero(),
                put_call=0,
                status=0,
            ),
            8,
            199,
        ),
        (InstrumentStatusMsg(2, 200, 2, 200, 1, 1), 9, 37),
        (
            BookSnapshot(
                feed_seq=3,
                release_t=300,
                instrument=1,
                inst_seq=10,
                part=0,
                last_part=True,
                levels=(BookLevel(0, 10000, 50), BookLevel(1, 10005, 40)),
            ),
            10,
            33,
        ),
        (
            BookDelta(
                feed_seq=4,
                release_t=400,
                instrument=1,
                inst_seq=11,
                part=0,
                last_part=True,
                levels=(BookLevel(0, 10001, 25),),
            ),
            11,
            33,
        ),
        (Trade(5, 500, 1, 12, 500, 99, 10005, 10, 0), 12, 69),
        (Mark(6, 600, 1, 13, 600, d100, True, 5000), 13, 62),
        (FundingRate(7, 700, 2, 14, 700, d001, d001, d001, d100), 14, 104),
        (IndexValue(8, 800, 1, 800, d100, False), 15, 50),
        (OptionForward(9, 900, 2, 900, 1_700_000_000, d100), 16, 57),
        (Fixing(10, 1000, 3, 1000, 1_700_000_000, 5, d100), 17, 65),
        (Settlement(11, 1100, 4, 1100, 1_700_000_000, d100), 18, 57),
        (
            RefSnapshot(
                feed_seq=12,
                release_t=1200,
                ref_seq=5,
                index_event_t=1200,
                index_value=d100,
                index_stale=False,
                has_index=True,
                forwards=(RefForwardEntry(1_700_000_000, 1200, d100),),
                fixings=(RefFixingEntry(1_700_000_000, 5, d100),),
            ),
            19,
            51,
        ),
        (ReleaseEnd(13, 1300), 20, 16),
        (Heartbeat(14, 1400), 21, 16),
        (RunStatus(d1, 5000, 0, False), 22, 34),
        (RunEnded(15), 23, 8),
        (DefinitionsEnd(1, 5), 24, 12),
        (
            BookOrders(
                feed_seq=16,
                release_t=1600,
                instrument=1,
                inst_seq=11,
                part=0,
                last_part=True,
                orders=(
                    BookOrder(side=0, price=10_000, order_id=5001, qty=10),
                    BookOrder(side=1, price=10_005, order_id=5002, qty=20),
                ),
            ),
            25,
            33,
        ),
    ]

    assert APP_SCHEMA_VERSION == 6

    for msg, expected_tid, expected_blk in cases:
        raw = encode_md(msg)
        hdr = decode_sbe_header(raw)
        assert hdr.schema_id == APP_SCHEMA_ID
        assert hdr.version == APP_SCHEMA_VERSION
        assert hdr.template_id == expected_tid
        assert hdr.block_length == expected_blk
        assert decode_md(raw) == msg


async def test_sbe_md_client_loopback_handshake_and_subscribe() -> None:
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            assert logon.token == "md-token"
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
                )
            )
            await writer.drain()

            prefix2 = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            sub = decode_md(await reader.readexactly(decode_md_length(prefix2)))
            assert isinstance(sub, Subscribe)
            assert sub.instruments == (1, 2)
            writer.write(encode_md_frame(encode_md(SubscribeAck(request_id=sub.request_id))))
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(token="md-token", host="127.0.0.1", port=port, ssl_context=False) as md,
    ):
        ack = await md.connect()
        assert ack.feed == 1
        assert ack.xyz_quantum.to_decimal() == Decimal("0.001")
        await md.subscribe(request_id=9, scope=MdScope.INSTRUMENTS, instruments=[1, 2])
        reply = await md.read_message()
        assert reply == SubscribeAck(request_id=9)


@pytest.mark.parametrize(
    "split_at",
    [
        pytest.param(2, id="mid_header"),
        pytest.param(MD_LENGTH_PREFIX_LEN + 12, id="mid_payload"),
    ],
)
async def test_sbe_md_client_read_timeout_preserves_partial_frame(split_at: int) -> None:
    first = Trade(
        feed_seq=101,
        release_t=1_000_000,
        instrument=7,
        inst_seq=42,
        event_t=999_999,
        trade_id=5001,
        price=123_456,
        qty=25,
        taker_side=1,
    )
    second = Heartbeat(feed_seq=102, release_t=2_000_000)
    frame1 = encode_md_frame(encode_md(first))
    frame2 = encode_md_frame(encode_md(second))
    send_rest = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
        SbeMdClient(token="md-token", host="127.0.0.1", port=port, ssl_context=False) as md,
    ):
        await md.connect()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(md.read_message(), timeout=0.05)
        send_rest.set()
        msg1 = await asyncio.wait_for(md.read_message(), timeout=1.0)
        msg2 = await asyncio.wait_for(md.read_message(), timeout=1.0)
        assert msg1 == first
        assert msg2 == second


async def test_sbe_md_send_on_server_closed_connection_raises_session_error() -> None:
    handshake_done = asyncio.Event()
    server_closed = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
        logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
        assert isinstance(logon, MdLogon)
        writer.write(
            encode_md_frame(
                encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
        SbeMdClient(token="md-token", host="127.0.0.1", port=port, ssl_context=False) as md,
    ):
        await md.connect()
        handshake_done.set()
        await server_closed.wait()
        await asyncio.sleep(0.05)
        with pytest.raises(SessionError) as exc_info:
            await md.subscribe(request_id=1, scope=MdScope.ALL)
    assert isinstance(exc_info.value, XynthexError)
    assert isinstance(exc_info.value.__cause__, OSError)


async def test_sbe_md_silent_network_cut_raises_heartbeat_timeout_and_closes_session() -> None:
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            # Negotiate 40 ms heartbeat -> 3x = 120 ms liveness timeout.
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 40, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
            async with SbeMdClient(
                token="md-token", host="127.0.0.1", port=port, ssl_context=False
            ) as md:
                assert md.liveness_timeout_s == pytest.approx(15.0)
                await md.connect()
                assert md.liveness_timeout_s == pytest.approx(0.12)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await md.read_message()
                elapsed = time.monotonic() - start
                assert elapsed < 1.0
                assert isinstance(read_exc.value, SessionError)
                assert isinstance(read_exc.value, XynthexError)

                with pytest.raises(HeartbeatTimeoutError):
                    await md.subscribe(request_id=1, scope=MdScope.ALL)
                with pytest.raises(HeartbeatTimeoutError):
                    await md.read_message()
        finally:
            keep_open.set()


async def test_sbe_md_quiet_healthy_session_with_heartbeats_stays_open() -> None:
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
                )
            )
            await writer.drain()

            for seq in range(1, 6):
                await asyncio.sleep(0.04)
                writer.write(encode_md_frame(encode_md(Heartbeat(feed_seq=seq, release_t=seq))))
                await writer.drain()

            prefix2 = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            sub = decode_md(await reader.readexactly(decode_md_length(prefix2)))
            assert isinstance(sub, Subscribe)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(
            token="md-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            liveness_timeout_s=0.12,
        ) as md,
    ):
        await md.connect()
        assert md.liveness_timeout_s == pytest.approx(0.12)
        for seq in range(1, 6):
            msg = await md.read_message()
            assert msg == Heartbeat(feed_seq=seq, release_t=seq)
        await md.subscribe(request_id=1, scope=MdScope.ALL)


async def test_sbe_md_application_read_pause_longer_than_liveness_timeout_stays_alive(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    sub_received = asyncio.Event()
    received_req_ids: list[int] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
                )
            )
            await writer.drain()

            for seq in range(1, 6):
                await asyncio.sleep(0.04)
                writer.write(encode_md_frame(encode_md(Heartbeat(feed_seq=seq, release_t=seq))))
                await writer.drain()

            prefix2 = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            sub = decode_md(await reader.readexactly(decode_md_length(prefix2)))
            assert isinstance(sub, Subscribe)
            received_req_ids.append(sub.request_id)
            sub_received.set()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, ssl=server_ctx)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(
            token="md-token",
            host="127.0.0.1",
            port=port,
            ssl_context=client_ctx,
            liveness_timeout_s=0.10,
        ) as md,
    ):
        await md.connect()
        # Pause reading longer than liveness_timeout_s while server heartbeats arrive.
        await asyncio.sleep(0.22)
        for seq in range(1, 6):
            msg = await md.read_message()
            assert msg == Heartbeat(feed_seq=seq, release_t=seq)
        await md.subscribe(request_id=9, scope=MdScope.ALL)
        await asyncio.wait_for(sub_received.wait(), timeout=1.0)
    assert received_req_ids == [9]


async def test_sbe_md_silent_server_after_pause_times_out_immediately() -> None:
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 40, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
            async with SbeMdClient(
                token="md-token", host="127.0.0.1", port=port, ssl_context=False
            ) as md:
                await md.connect()
                assert md.liveness_timeout_s == pytest.approx(0.12)
                await asyncio.sleep(0.18)

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError):
                    await md.read_message()
                elapsed = time.monotonic() - start
                assert elapsed < 0.5

                with pytest.raises(HeartbeatTimeoutError):
                    await md.subscribe(request_id=1, scope=MdScope.ALL)
                with pytest.raises(HeartbeatTimeoutError):
                    await md.read_message()
        finally:
            keep_open.set()


async def test_sbe_md_tls_silent_cut_raises_heartbeat_timeout_immediately(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
            async with SbeMdClient(
                token="md-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as md:
                await md.connect()

                start = time.monotonic()
                with pytest.raises(HeartbeatTimeoutError) as read_exc:
                    await md.read_message()
                elapsed = time.monotonic() - start
                assert type(read_exc.value) is HeartbeatTimeoutError
                assert elapsed < 1.0

                with pytest.raises(HeartbeatTimeoutError):
                    await md.subscribe(request_id=1, scope=MdScope.ALL)
                with pytest.raises(HeartbeatTimeoutError):
                    await md.read_message()
        finally:
            keep_open.set()


async def test_sbe_md_tls_repeated_cancelled_reads_detect_silent_cut(
    tls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    server_ctx, client_ctx = tls_contexts
    keep_open = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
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
            async with SbeMdClient(
                token="md-token",
                host="127.0.0.1",
                port=port,
                ssl_context=client_ctx,
                liveness_timeout_s=0.15,
            ) as md:
                await md.connect()

                start = time.monotonic()
                caller_timeouts = 0
                caught: HeartbeatTimeoutError | None = None
                for _ in range(10):
                    try:
                        await asyncio.wait_for(md.read_message(), timeout=0.04)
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
                    await md.subscribe(request_id=1, scope=MdScope.ALL)
        finally:
            keep_open.set()


def test_sbe_md_subscribe_v5_backward_compatibility() -> None:
    v5_sub = (
        encode_sbe_header(
            SbeHeader(block_length=5, template_id=4, schema_id=APP_SCHEMA_ID, version=5)
        )
        + struct.pack("<IB", 77, 0)
        + encode_group_header(4, 2)
        + struct.pack("<II", 1, 42)
    )
    decoded = decode_md(v5_sub)
    assert decoded == Subscribe(request_id=77, scope=0, instruments=(1, 42), orders=False)


async def test_sbe_md_client_subscribe_orders_and_book_orders_loopback() -> None:
    expected_orders = BookOrders(
        feed_seq=20,
        release_t=2_000,
        instrument=1,
        inst_seq=5,
        part=0,
        last_part=True,
        orders=(BookOrder(side=0, price=10_000, order_id=9001, qty=15),),
    )

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
                )
            )
            await writer.drain()

            prefix2 = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            sub = decode_md(await reader.readexactly(decode_md_length(prefix2)))
            assert isinstance(sub, Subscribe)
            assert sub.orders is True
            assert sub.instruments == (1,)
            writer.write(encode_md_frame(encode_md(SubscribeAck(request_id=sub.request_id))))
            writer.write(encode_md_frame(encode_md(expected_orders)))
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(token="md-token", host="127.0.0.1", port=port, ssl_context=False) as md,
    ):
        await md.connect()
        await md.subscribe(request_id=12, scope=MdScope.INSTRUMENTS, instruments=[1], orders=True)
        ack = await md.read_message()
        assert ack == SubscribeAck(request_id=12)
        orders_msg = await md.read_message()
        assert orders_msg == expected_orders


@pytest.mark.parametrize("close_mode", ["clean", "mid_message"])
async def test_sbe_md_first_send_after_peer_close_raises_and_allows_reconnect(
    close_mode: str,
) -> None:
    connection_count = 0

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal connection_count
        connection_count += 1
        conn_num = connection_count
        try:
            prefix = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            logon = decode_md(await reader.readexactly(decode_md_length(prefix)))
            assert isinstance(logon, MdLogon)
            writer.write(
                encode_md_frame(
                    encode_md(MdLogonAck(1, 3, 5000, 64, 6, Dec128.from_decimal(Decimal("0.001"))))
                )
            )
            await writer.drain()

            if conn_num == 1:
                if close_mode == "mid_message":
                    partial = encode_md_frame(encode_md(Heartbeat(feed_seq=1, release_t=1)))
                    writer.write(partial[: MD_LENGTH_PREFIX_LEN + 4])
                    await writer.drain()
                return

            # Second connection: accept subscribe and reply with SubscribeAck.
            prefix2 = await reader.readexactly(MD_LENGTH_PREFIX_LEN)
            sub = decode_md(await reader.readexactly(decode_md_length(prefix2)))
            assert isinstance(sub, Subscribe)
            assert sub.request_id == 42
            writer.write(encode_md_frame(encode_md(SubscribeAck(request_id=sub.request_id))))
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(token="md-token", host="127.0.0.1", port=port, ssl_context=False) as md,
    ):
        await md.connect()

        with pytest.raises(SessionError):
            await md.read_message()

        # First send after peer close must fail immediately.
        with pytest.raises(SessionError):
            await md.subscribe(request_id=1, scope=MdScope.ALL)

        # Reconnecting on the same client instance must succeed.
        await md.connect()
        await md.subscribe(request_id=42, scope=MdScope.ALL)
        ack = await md.read_message()
        assert ack == SubscribeAck(request_id=42)
    assert connection_count == 2
