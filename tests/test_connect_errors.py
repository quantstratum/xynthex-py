# SPDX-License-Identifier: MIT
"""Real-socket regression tests for connect, logon, upgrade, and transport errors (issue #31)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from decimal import Decimal
from http import HTTPStatus
from typing import TYPE_CHECKING

import pytest
import websockets
from websockets.exceptions import InvalidStatus

from xynthex import (
    AuthClient,
    Dec128,
    FixClient,
    FixpFlow,
    RestClient,
    SbeMdClient,
    SbeOeClient,
    SessionError,
    WsClient,
    XynthexError,
)
from xynthex.fix import decode_fix_message, encode_fix_message, read_fix_frame
from xynthex.sbe.codec import (
    MD_LENGTH_PREFIX_LEN,
    SOFH_HEADER_LEN,
    decode_md_length,
    decode_sofh_header,
    encode_md_frame,
    encode_sofh,
)
from xynthex.sbe.fixp import (
    Establish,
    EstablishmentAck,
    Negotiate,
    NegotiationResponse,
    encode_fixp,
)
from xynthex.sbe.md import MdLogon, MdLogonAck, decode_md, encode_md
from xynthex.sbe.oe import decode_oe_wire

if TYPE_CHECKING:
    from websockets.asyncio.server import ServerConnection
    from websockets.http11 import Request, Response


def _unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def _serve_http_json(
    port: int,
    payload: dict[str, object],
) -> asyncio.Server:
    body = json.dumps(payload).encode("utf-8")

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            with contextlib.suppress(asyncio.IncompleteReadError, OSError):
                await reader.readuntil(b"\r\n\r\n")
            header = (
                f"HTTP/1.1 200 OK\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(header + body)
            await writer.drain()
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    return await asyncio.start_server(handle, "127.0.0.1", port, reuse_address=True)


async def _serve_ws_welcome(ws: ServerConnection) -> None:
    raw = await ws.recv()
    frame = json.loads(raw)
    assert frame["type"] == "hello"
    await ws.send(json.dumps({"type": "welcome", "protocol": 1, "heartbeatMs": 1000}))
    with contextlib.suppress(Exception):
        await ws.wait_closed()


async def _handle_fix_logon(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    try:
        raw = await read_fix_frame(reader)
        msg = decode_fix_message(raw)
        assert msg.msg_type == "A"
        ack = encode_fix_message(
            msg_type="A",
            seq_num=1,
            sender_comp_id="XYNTHEX",
            target_comp_id="ACC42",
            body_fields=[(98, "0"), (108, "30"), (141, "Y")],
        )
        writer.write(ack)
        await writer.drain()
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            await reader.read(1)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


async def _read_sofh_msg(reader: asyncio.StreamReader) -> object:
    sofh_hdr = await reader.readexactly(SOFH_HEADER_LEN)
    total_len, _ = decode_sofh_header(sofh_hdr)
    payload = await reader.readexactly(total_len - SOFH_HEADER_LEN)
    return decode_oe_wire(payload)


async def _handle_sbe_oe_handshake(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    try:
        neg = await _read_sofh_msg(reader)
        assert isinstance(neg, Negotiate)
        writer.write(
            encode_sofh(
                encode_fixp(
                    NegotiationResponse(
                        session_id=neg.session_id,
                        request_timestamp=neg.timestamp,
                        server_flow=int(FixpFlow.IDEMPOTENT),
                        credentials=b"",
                    )
                )
            )
        )
        await writer.drain()

        est = await _read_sofh_msg(reader)
        assert isinstance(est, Establish)
        writer.write(
            encode_sofh(
                encode_fixp(
                    EstablishmentAck(
                        session_id=est.session_id,
                        request_timestamp=est.timestamp,
                        keepalive_interval=5000,
                        next_seq_no=1,
                    )
                )
            )
        )
        await writer.drain()
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            await reader.read(1)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


async def _handle_sbe_md_logon(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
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
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            await reader.read(1)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()


# ---------------------------------------------------------------------------
# 1. Closed port -> SessionError (XynthexError) with __cause__, then reuse
# ---------------------------------------------------------------------------


async def test_rest_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with RestClient(base_url=f"http://127.0.0.1:{port}", timeout=1.0) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.status()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        server = await _serve_http_json(port, {"phase": "Open"})
        async with server:
            status = await client.status()
            assert status["phase"] == "Open"


async def test_auth_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with AuthClient(base_url=f"http://127.0.0.1:{port}", timeout=1.0) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.health()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        server = await _serve_http_json(port, {"ok": True})
        async with server:
            health = await client.health()
            assert health["ok"] is True


async def test_ws_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with WsClient(
        token="ws-token",
        url=f"ws://127.0.0.1:{port}/ws",
        handshake_timeout=1.0,
    ) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.connect()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        async with websockets.serve(_serve_ws_welcome, "127.0.0.1", port, reuse_address=True):
            try:
                welcome = await client.connect()
                assert welcome["type"] == "welcome"
            finally:
                await client.close()


async def test_fix_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with FixClient(
        account_id=42,
        token="fix-token",
        host="127.0.0.1",
        port=port,
        ssl_context=False,
        connect_timeout=1.0,
    ) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.logon()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        server = await asyncio.start_server(
            _handle_fix_logon, "127.0.0.1", port, reuse_address=True
        )
        async with server:
            try:
                ack = await client.logon()
                assert ack.heartbeat_int == 30
            finally:
                await client.close()


async def test_sbe_oe_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with SbeOeClient(
        account_id=42,
        token="oe-token",
        host="127.0.0.1",
        port=port,
        ssl_context=False,
        connect_timeout=1.0,
    ) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.connect()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        server = await asyncio.start_server(
            _handle_sbe_oe_handshake, "127.0.0.1", port, reuse_address=True
        )
        async with server:
            try:
                ack = await client.connect()
                assert ack.keepalive_interval == 5000
            finally:
                await client.close()


async def test_sbe_md_closed_port_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    async with SbeMdClient(
        token="md-token",
        host="127.0.0.1",
        port=port,
        ssl_context=False,
        connect_timeout=1.0,
    ) as client:
        with pytest.raises(SessionError) as exc_info:
            await client.connect()
        assert isinstance(exc_info.value, XynthexError)
        assert exc_info.value.__cause__ is not None

        server = await asyncio.start_server(
            _handle_sbe_md_logon, "127.0.0.1", port, reuse_address=True
        )
        async with server:
            try:
                ack = await client.connect()
                assert ack.feed == 1
            finally:
                await client.close()


# ---------------------------------------------------------------------------
# 2. WS HTTP 502 on upgrade -> SessionError showing 502, then reuse
# ---------------------------------------------------------------------------


async def test_ws_upgrade_http_502_raises_session_error_and_reuses_client() -> None:
    attempts = 0

    def process_request(
        connection: ServerConnection,
        request: Request,
    ) -> Response | None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return connection.respond(HTTPStatus.BAD_GATEWAY, "Bad Gateway\n")
        return None

    async with websockets.serve(
        _serve_ws_welcome,
        "127.0.0.1",
        0,
        process_request=process_request,
    ) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(
            token="ws-token",
            url=f"ws://127.0.0.1:{port}/ws",
            handshake_timeout=1.0,
        ) as client:
            with pytest.raises(SessionError) as exc_info:
                await client.connect()
            assert isinstance(exc_info.value, XynthexError)
            assert "502" in str(exc_info.value)
            assert exc_info.value.code == 502
            assert isinstance(exc_info.value.__cause__, InvalidStatus)

            welcome = await client.connect()
            assert welcome["type"] == "welcome"


# ---------------------------------------------------------------------------
# 3. Accept-and-stay-silent server -> SessionError on timeout, then reuse
# ---------------------------------------------------------------------------


async def test_ws_silent_upgrade_timeout_raises_session_error_and_reuses_client() -> None:
    port = _unused_local_port()
    release_silent = asyncio.Event()

    async def silent_handler(
        _reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            await release_silent.wait()
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    silent_server = await asyncio.start_server(
        silent_handler, "127.0.0.1", port, reuse_address=True
    )
    async with WsClient(
        token="ws-token",
        url=f"ws://127.0.0.1:{port}/ws",
        handshake_timeout=0.1,
    ) as client:
        try:
            with pytest.raises(SessionError) as exc_info:
                await client.connect()
            assert isinstance(exc_info.value, XynthexError)
            assert isinstance(exc_info.value.__cause__, TimeoutError)
        finally:
            release_silent.set()
            silent_server.close()
            await silent_server.wait_closed()

        async with websockets.serve(_serve_ws_welcome, "127.0.0.1", port, reuse_address=True):
            try:
                welcome = await client.connect()
                assert welcome["type"] == "welcome"
            finally:
                await client.close()


async def test_ws_silent_after_upgrade_timeout_raises_session_error_and_reuses_client() -> None:
    attempts = 0
    release_silent = asyncio.Event()

    async def handler(ws: ServerConnection) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            await ws.recv()
            await release_silent.wait()
            return
        await _serve_ws_welcome(ws)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with WsClient(
            token="ws-token",
            url=f"ws://127.0.0.1:{port}/ws",
            handshake_timeout=0.1,
        ) as client:
            try:
                with pytest.raises(SessionError) as exc_info:
                    await client.connect()
                assert isinstance(exc_info.value, XynthexError)
                assert isinstance(exc_info.value.__cause__, TimeoutError)

                welcome = await client.connect()
                assert welcome["type"] == "welcome"
            finally:
                release_silent.set()


async def test_fix_silent_server_timeout_raises_session_error_and_reuses_client() -> None:
    attempts = 0
    release_silent = asyncio.Event()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            try:
                await release_silent.wait()
            finally:
                writer.close()
                with contextlib.suppress(OSError):
                    await writer.wait_closed()
            return
        await _handle_fix_logon(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=42,
            token="fix-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=0.1,
        ) as client,
    ):
        try:
            with pytest.raises(SessionError) as exc_info:
                await client.logon()
            assert isinstance(exc_info.value, XynthexError)
            assert isinstance(exc_info.value.__cause__, TimeoutError)

            ack = await client.logon()
            assert ack.heartbeat_int == 30
        finally:
            release_silent.set()


async def test_sbe_oe_silent_server_timeout_raises_session_error_and_reuses_client() -> None:
    attempts = 0
    release_silent = asyncio.Event()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            try:
                await release_silent.wait()
            finally:
                writer.close()
                with contextlib.suppress(OSError):
                    await writer.wait_closed()
            return
        await _handle_sbe_oe_handshake(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=0.1,
        ) as client,
    ):
        try:
            with pytest.raises(SessionError) as exc_info:
                await client.connect()
            assert isinstance(exc_info.value, XynthexError)
            assert isinstance(exc_info.value.__cause__, TimeoutError)

            ack = await client.connect()
            assert ack.keepalive_interval == 5000
        finally:
            release_silent.set()


async def test_sbe_md_silent_server_timeout_raises_session_error_and_reuses_client() -> None:
    attempts = 0
    release_silent = asyncio.Event()

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            try:
                await release_silent.wait()
            finally:
                writer.close()
                with contextlib.suppress(OSError):
                    await writer.wait_closed()
            return
        await _handle_sbe_md_logon(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        SbeMdClient(
            token="md-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=0.1,
        ) as client,
    ):
        try:
            with pytest.raises(SessionError) as exc_info:
                await client.connect()
            assert isinstance(exc_info.value, XynthexError)
            assert isinstance(exc_info.value.__cause__, TimeoutError)

            ack = await client.connect()
            assert ack.feed == 1
        finally:
            release_silent.set()


# ---------------------------------------------------------------------------
# 4. asyncio.CancelledError is NOT wrapped and leaves client reusable
# ---------------------------------------------------------------------------


async def test_cancelled_error_is_not_wrapped_across_clients() -> None:
    accepted = asyncio.Event()
    release_silent = asyncio.Event()

    async def silent_then_release(
        _reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        accepted.set()
        try:
            await release_silent.wait()
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    server = await asyncio.start_server(silent_then_release, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def assert_cancel_unwrapped(coro_fn: object) -> None:
        assert callable(coro_fn)
        accepted.clear()
        task: asyncio.Task[object] = asyncio.create_task(coro_fn())
        await asyncio.wait_for(accepted.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async with (
        server,
        RestClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as rest,
        AuthClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as auth,
        WsClient(
            token="ws-token",
            url=f"ws://127.0.0.1:{port}/ws",
            handshake_timeout=5.0,
        ) as ws,
        FixClient(
            account_id=42,
            token="fix-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=5.0,
        ) as fix,
        SbeOeClient(
            account_id=42,
            token="oe-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=5.0,
        ) as oe,
        SbeMdClient(
            token="md-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
            connect_timeout=5.0,
        ) as md,
    ):
        try:
            await assert_cancel_unwrapped(rest.status)
            await assert_cancel_unwrapped(auth.health)
            await assert_cancel_unwrapped(ws.connect)
            await assert_cancel_unwrapped(fix.logon)
            await assert_cancel_unwrapped(oe.connect)
            await assert_cancel_unwrapped(md.connect)
        finally:
            release_silent.set()
