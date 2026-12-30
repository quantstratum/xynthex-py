# SPDX-License-Identifier: MIT
"""Shared helpers for the TLS stream clients."""

from __future__ import annotations

import asyncio
import contextlib
import ssl
import time

from xynthex.errors import SessionError


async def open_stream_connection(
    host: str,
    port: int,
    *,
    ssl_context: ssl.SSLContext | bool,
    timeout: float,
    protocol: str,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Open a TCP/TLS stream, wrapping transport and timeout errors in ``SessionError``."""
    try:
        return await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_context),
            timeout=timeout,
        )
    except TimeoutError as exc:
        raise SessionError(f"{protocol} connect timed out after {timeout:.3g}s") from exc
    except ssl.SSLError as exc:
        raise SessionError(f"{protocol} tls handshake failed: {exc}") from exc
    except OSError as exc:
        raise SessionError(f"{protocol} connect failed: {exc}") from exc


def write_frame(writer: asyncio.StreamWriter, data: bytes, *, protocol: str) -> None:
    """Write ``data`` to ``writer``, wrapping transport errors in ``SessionError``."""
    try:
        writer.write(data)
    except OSError as exc:
        raise SessionError(f"{protocol} send failed: {exc}") from exc


async def drain_writer(writer: asyncio.StreamWriter, *, protocol: str) -> None:
    """Drain ``writer``, wrapping transport errors in ``SessionError``."""
    try:
        await writer.drain()
    except OSError as exc:
        raise SessionError(f"{protocol} send failed: {exc}") from exc


async def write_and_drain(writer: asyncio.StreamWriter, data: bytes, *, protocol: str) -> None:
    """Write ``data`` to ``writer`` and drain it, wrapping transport errors in ``SessionError``."""
    write_frame(writer, data, protocol=protocol)
    await drain_writer(writer, protocol=protocol)


async def close_writer(writer: asyncio.StreamWriter) -> None:
    """Close ``writer`` and wait for it, whatever the peer still had in flight.

    A server that is sending when the client closes makes the TLS shutdown end in
    ``ssl.SSLError`` (application data after close notify), and one that has gone
    makes it end in ``ConnectionError``. The connection is closed in both cases, so
    neither is a failure of the caller, and raising here would replace an exception
    already leaving an ``async with`` block.
    """
    writer.close()
    try:
        await writer.wait_closed()
    except (ssl.SSLError, ConnectionError):
        return


def abort_writer(writer: asyncio.StreamWriter) -> None:
    """Abort ``writer`` immediately without waiting for TLS ``close_notify``.

    Used after a liveness timeout when the peer is already considered dead:
    awaiting ``writer.wait_closed()`` on a silent TLS socket blocks for the
    TLS shutdown timeout and raises ``TimeoutError``.
    """
    with contextlib.suppress(Exception):
        transport: asyncio.WriteTransport | None = writer.transport
        if transport is not None:
            transport.abort()
        else:
            writer.close()


async def compute_read_timeout(deadline: float) -> float:
    """Return remaining liveness budget, yielding once if already expired.

    When the deadline has already passed, yielding one event-loop turn lets the
    selector feed any already-arrived kernel/TLS bytes into ``StreamReader`` so
    a subsequent ``asyncio.timeout(0)`` read consumes buffered data before
    judging the session dead.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0.0:
        await asyncio.sleep(0)
        return 0.0
    return remaining
