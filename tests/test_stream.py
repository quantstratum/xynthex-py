# SPDX-License-Identifier: MIT
"""Tests for closing a TLS stream while the server is still sending."""

from __future__ import annotations

import asyncio
import ssl
from unittest.mock import create_autospec

import pytest

from xynthex._stream import close_writer, drain_writer, write_and_drain, write_frame
from xynthex.errors import SessionError, XynthexError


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


@pytest.mark.parametrize("error", [ConnectionResetError("reset"), BrokenPipeError("broken pipe")])
def test_write_frame_wraps_os_error_in_session_error(error: OSError) -> None:
    writer = create_autospec(asyncio.StreamWriter, instance=True)
    writer.write.side_effect = error
    with pytest.raises(SessionError) as exc_info:
        write_frame(writer, b"payload", protocol="fix")
    assert isinstance(exc_info.value, XynthexError)
    assert exc_info.value.__cause__ is error


@pytest.mark.parametrize("error", [ConnectionResetError("reset"), BrokenPipeError("broken pipe")])
async def test_drain_writer_wraps_os_error_in_session_error(error: OSError) -> None:
    writer = create_autospec(asyncio.StreamWriter, instance=True)
    writer.drain.side_effect = error
    with pytest.raises(SessionError) as exc_info:
        await drain_writer(writer, protocol="sbe-oe")
    assert isinstance(exc_info.value, XynthexError)
    assert exc_info.value.__cause__ is error


async def test_write_and_drain_wraps_os_error_in_session_error() -> None:
    error = ConnectionResetError("connection lost")
    writer = create_autospec(asyncio.StreamWriter, instance=True)
    writer.drain.side_effect = error
    with pytest.raises(SessionError) as exc_info:
        await write_and_drain(writer, b"payload", protocol="sbe-md")
    assert isinstance(exc_info.value, XynthexError)
    assert exc_info.value.__cause__ is error
