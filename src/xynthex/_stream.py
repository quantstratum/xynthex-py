# SPDX-License-Identifier: MIT
"""Shared helpers for the TLS stream clients."""

from __future__ import annotations

import ssl
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import asyncio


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
