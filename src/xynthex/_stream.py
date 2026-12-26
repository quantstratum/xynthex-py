# SPDX-License-Identifier: MIT
"""Shared helpers for the TLS stream clients."""

from __future__ import annotations

import ssl
from typing import TYPE_CHECKING

from xynthex.errors import SessionError

if TYPE_CHECKING:
    import asyncio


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
