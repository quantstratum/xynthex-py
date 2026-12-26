# SPDX-License-Identifier: MIT
"""Tests for closing a TLS stream while the server is still sending."""

from __future__ import annotations

import asyncio
import ssl
from unittest.mock import create_autospec

import pytest

from xynthex._stream import close_writer


@pytest.mark.parametrize(
    "error",
    [
        ssl.SSLError(1, "application data after close notify"),
        ConnectionResetError("connection lost"),
    ],
)
async def test_close_writer_ends_without_the_shutdown_error(error: Exception) -> None:
    writer = create_autospec(asyncio.StreamWriter, instance=True)
    writer.wait_closed.side_effect = error
    await close_writer(writer)
    writer.close.assert_called_once_with()
    writer.wait_closed.assert_awaited_once_with()


async def test_close_writer_raises_anything_else() -> None:
    writer = create_autospec(asyncio.StreamWriter, instance=True)
    writer.wait_closed.side_effect = RuntimeError("bug")
    with pytest.raises(RuntimeError, match="bug"):
        await close_writer(writer)
