# SPDX-License-Identifier: MIT
"""Typed exception hierarchy for xynthex-py."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from xynthex.types import PositionModeRejectReason


class XynthexError(Exception):
    """Base exception for all Xynthex client errors."""


class ApiError(XynthexError):
    """HTTP error returned by the Xynthex REST gateway."""

    def __init__(
        self,
        status_code: int,
        reason: str,
        *,
        path: str | None = None,
        param: str | None = None,
        detail: str | None = None,
        retry_after: int | None = None,
        text: str | None = None,
        sub_code: int | None = None,
    ) -> None:
        self.status_code = status_code
        self.reason = reason
        self.path = path
        self.param = param
        self.detail = detail
        self.retry_after = retry_after
        self.text = text
        self.sub_code = sub_code
        location = f" on {path}" if path else ""
        suffix = ""
        if text:
            suffix += f" ({text})"
        if param is not None:
            suffix += f" (param={param})"
        if retry_after is not None:
            suffix += f" (retry_after={retry_after}s)"
        if detail is not None:
            suffix += f" - {detail}"
        super().__init__(f"rest api error {status_code}{location}: {reason}{suffix}")

    @property
    def position_mode_reject_reason(self) -> PositionModeRejectReason | None:
        """Return typed 409 position-mode rejection reason if applicable."""
        if self.status_code != 409:
            return None
        from xynthex.types import PositionModeRejectReason

        return PositionModeRejectReason.parse(self.reason)


class AuthError(XynthexError):
    """HTTP error returned by the Xynthex account and authentication API."""

    def __init__(
        self,
        status_code: int,
        message: str,
        *,
        path: str | None = None,
        retry_after: int | None = None,
    ) -> None:
        self.status_code = status_code
        self.message = message
        self.path = path
        self.retry_after = retry_after
        location = f" on {path}" if path else ""
        suffix = f" (retry_after={retry_after}s)" if retry_after is not None else ""
        super().__init__(f"auth api error {status_code}{location}: {message}{suffix}")


class ProtocolError(XynthexError):
    """Protocol violation or unexpected message on a gateway connection."""


class SessionError(XynthexError):
    """Authentication, logon, handshake, or session lifecycle failure."""

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        reason: str | None = None,
    ) -> None:
        self.code = code
        self.reason = reason
        super().__init__(message)


class HeartbeatTimeoutError(SessionError):
    """Raised when no data is received from the peer within the liveness timeout."""


class CodecError(XynthexError):
    """Binary or text wire encoding/decoding error."""
