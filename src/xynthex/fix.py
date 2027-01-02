# SPDX-License-Identifier: MIT
"""Async FIX 4.4 client and wire codec for ``xynthex.quantstratum.com:9878`` (TLS)."""

from __future__ import annotations

import asyncio
import ssl
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Literal, NoReturn, Self

from xynthex._stream import (
    abort_writer,
    close_writer,
    compute_read_timeout,
    open_stream_connection,
    write_and_drain,
)
from xynthex.errors import CodecError, HeartbeatTimeoutError, ProtocolError, SessionError
from xynthex.types import DEFAULT_FIX_HOST, DEFAULT_FIX_PORT, U64_MAX, PositionSide

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Sequence

SOH: bytes = b"\x01"
FIX_BEGIN_STRING: str = "FIX.4.4"
FIX_TARGET_COMP_ID: str = "XYNTHEX"
_LIVENESS_MULTIPLIER: int = 3
_DEFAULT_FIX_HEARTBEAT_S: float = 30.0


def format_utc_timestamp(dt: datetime | None = None) -> str:
    """Format a UTC timestamp as ``YYYYMMDD-HH:MM:SS.sss``."""
    now = datetime.now(UTC) if dt is None else dt.astimezone(UTC)
    millis = now.microsecond // 1_000
    return f"{now:%Y%m%d-%H:%M:%S}.{millis:03d}"


def format_fix_decimal(value: Decimal | int) -> str:
    """Format an exact ``Decimal`` or ``int`` for FIX price fields without exponent notation."""
    if isinstance(value, int):
        return str(value)
    if not value.is_finite():
        raise CodecError(f"fix decimal must be finite, got: {value}")
    return format(value, "f")


def format_fix_cl_ord_id(cl_ord_id: int) -> str:
    """Validate and format ``ClOrdID (11)`` as ``1..=u64::MAX`` without leading zeros."""
    if not (1 <= cl_ord_id <= U64_MAX):
        raise CodecError(f"fix ClOrdID must be in 1..={U64_MAX}, got {cl_ord_id}")
    return str(cl_ord_id)


def compute_checksum(data: bytes) -> str:
    """Compute the 3-digit FIX ``CheckSum (10)`` over ``data``."""
    return f"{sum(data) % 256:03d}"


@dataclass(frozen=True, slots=True)
class FixMessage:
    """Decoded raw FIX 4.4 message preserving field order and repeated tags."""

    fields: tuple[tuple[int, str], ...]

    @property
    def msg_type(self) -> str:
        """Return ``MsgType (35)``."""
        val = self.get(35)
        if val is None:
            raise CodecError("fix message missing MsgType (35)")
        return val

    @property
    def seq_num(self) -> int:
        """Return ``MsgSeqNum (34)`` as an integer."""
        val = self.get_int(34)
        if val is None:
            raise CodecError("fix message missing MsgSeqNum (34)")
        return val

    def get(self, tag: int) -> str | None:
        """Return the first value for ``tag``, or ``None`` if absent."""
        for t, v in self.fields:
            if t == tag:
                return v
        return None

    def get_all(self, tag: int) -> tuple[str, ...]:
        """Return all values for ``tag`` in wire order."""
        return tuple(v for t, v in self.fields if t == tag)

    def get_int(self, tag: int) -> int | None:
        """Return the first value for ``tag`` parsed as ``int``."""
        val = self.get(tag)
        if val is None:
            return None
        try:
            return int(val)
        except ValueError as exc:
            raise CodecError(f"fix tag {tag} is not a valid int: {val!r}") from exc

    def get_decimal(self, tag: int) -> Decimal | None:
        """Return the first value for ``tag`` parsed as ``Decimal``."""
        val = self.get(tag)
        if val is None:
            return None
        try:
            return Decimal(val)
        except InvalidOperation as exc:
            raise CodecError(f"fix tag {tag} is not a valid decimal: {val!r}") from exc

    def get_bool(self, tag: int) -> bool | None:
        """Return the first value for ``tag`` parsed as a FIX boolean (``Y``/``N``)."""
        val = self.get(tag)
        if val is None:
            return None
        if val == "Y":
            return True
        if val == "N":
            return False
        raise CodecError(f"fix tag {tag} is not a valid FIX boolean (Y/N): {val!r}")


@dataclass(frozen=True, slots=True)
class FixLogonAck:
    """Parsed FIX ``Logon (A)`` acknowledgement from Xynthex."""

    raw: FixMessage
    heartbeat_int: int | None
    cash_decimals: int | None
    xyz_quantum: Decimal | None


@dataclass(frozen=True, slots=True)
class FixLogout:
    """Parsed FIX ``Logout (5)``."""

    raw: FixMessage
    text: str | None


@dataclass(frozen=True, slots=True)
class FixHeartbeat:
    """Parsed FIX ``Heartbeat (0)``."""

    raw: FixMessage
    test_req_id: str | None


@dataclass(frozen=True, slots=True)
class FixTestRequest:
    """Parsed FIX ``TestRequest (1)``."""

    raw: FixMessage
    test_req_id: str


@dataclass(frozen=True, slots=True)
class FixReject:
    """Parsed FIX session ``Reject (3)``."""

    raw: FixMessage
    ref_seq_num: int | None
    text: str | None


@dataclass(frozen=True, slots=True)
class FixExecutionReport:
    """Parsed FIX ``ExecutionReport (8)``."""

    raw: FixMessage
    order_id: str | None
    cl_ord_id: str | None
    exec_id: str | None
    exec_type: str | None
    ord_status: str | None
    symbol: str | None
    side: str | None
    leaves_qty: int | None
    cum_qty: int | None
    last_qty: int | None
    last_px: Decimal | None
    price: Decimal | None
    text: str | None
    oco_group: int | None = None
    position_effect: str | None = None
    position_side: PositionSide | None = None
    max_floor: int | None = None
    adl_lots: int | None = None
    adl_position: int | None = None
    adl_cash: str | None = None
    adl_at_mark: bool | None = None


@dataclass(frozen=True, slots=True)
class FixMassCancelReport:
    """Parsed FIX ``OrderMassCancelReport (r)``."""

    raw: FixMessage
    cl_ord_id: str | None
    order_id: str | None
    mass_cancel_request_type: str | None
    mass_cancel_response: str | None
    total_affected_orders: int | None
    mass_cancel_reject_reason: int | None
    symbol: str | None
    security_id: str | None
    side: str | None
    text: str | None
    account_seq: int | None
    owner_session: int | None
    req_id: str | None


@dataclass(frozen=True, slots=True)
class FixOrderCancelReject:
    """Parsed FIX ``OrderCancelReject (9)``."""

    raw: FixMessage
    order_id: str | None
    cl_ord_id: str | None
    orig_cl_ord_id: str | None
    ord_status: str | None
    cxl_rej_reason: int | None
    text: str | None


@dataclass(frozen=True, slots=True)
class FixBusinessMessageReject:
    """Parsed FIX ``BusinessMessageReject (j)``."""

    raw: FixMessage
    ref_msg_type: str | None
    business_reject_reason: int | None
    text: str | None


@dataclass(frozen=True, slots=True)
class FixSecurityList:
    """Parsed FIX ``SecurityList (y)``."""

    raw: FixMessage
    security_req_id: str | None
    security_response_id: str | None
    symbols: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FixSecurityStatus:
    """Parsed FIX ``SecurityStatus (f)``."""

    raw: FixMessage
    symbol: str | None
    security_id: str | None
    security_trading_status: int | None


@dataclass(frozen=True, slots=True)
class FixAccountReportStatus:
    """Parsed FIX ``AccountReportStatus (U2)``.

    ``status`` (tag 20005) is ``0`` for a gap marker and ``1`` for the end marker.
    ``account_seq`` (tag 20002) is the oldest kept report on a gap, or ``through`` at the end.
    ``latest_account_seq`` (tag 20007) is the latest account sequence at the end.
    """

    raw: FixMessage
    req_id: str | None
    text: str | None
    status: int | None = None
    account_seq: int | None = None
    latest_account_seq: int | None = None


@dataclass(frozen=True, slots=True)
class FixLiquidationReport:
    """Parsed FIX ``LiquidationReport (U3)``.

    ``account_seq`` is tag 20002, ``status`` (tag 20008) is ``0`` (started / going on)
    or ``1`` (ended), and ``outcome`` (tag 20009) is the outcome name when present.
    """

    raw: FixMessage
    text: str | None
    account_seq: int | None = None
    status: int | None = None
    outcome: str | None = None


type ParsedFixMessage = (
    FixLogonAck
    | FixLogout
    | FixHeartbeat
    | FixTestRequest
    | FixReject
    | FixExecutionReport
    | FixMassCancelReport
    | FixOrderCancelReject
    | FixBusinessMessageReject
    | FixSecurityList
    | FixSecurityStatus
    | FixAccountReportStatus
    | FixLiquidationReport
    | FixMessage
)


def encode_fix_message(
    *,
    msg_type: str,
    seq_num: int,
    sender_comp_id: str,
    body_fields: Sequence[tuple[int, str]] = (),
    target_comp_id: str = FIX_TARGET_COMP_ID,
    sending_time: str | None = None,
) -> bytes:
    """Encode a complete FIX 4.4 frame with ``8=FIX.4.4``, ``9=BodyLength``, and ``10=CheckSum``."""
    ts = format_utc_timestamp() if sending_time is None else sending_time
    body_parts: list[bytes] = [
        f"35={msg_type}".encode("ascii"),
        f"34={seq_num}".encode("ascii"),
        f"49={sender_comp_id}".encode("ascii"),
        f"52={ts}".encode("ascii"),
        f"56={target_comp_id}".encode("ascii"),
    ]
    for tag, value in body_fields:
        if "\x01" in value:
            raise CodecError(f"fix field {tag} value contains SOH byte")
        body_parts.append(f"{tag}={value}".encode("ascii"))
    body = SOH.join(body_parts) + SOH
    prefix = f"8={FIX_BEGIN_STRING}\x019={len(body)}\x01".encode("ascii")
    without_checksum = prefix + body
    checksum = compute_checksum(without_checksum)
    return without_checksum + f"10={checksum}\x01".encode("ascii")


def decode_fix_message(raw: bytes) -> FixMessage:
    """Decode and validate a complete FIX 4.4 frame."""
    if not raw.endswith(SOH):
        raise CodecError("fix message does not end with SOH")
    parts = raw[:-1].split(SOH)
    if len(parts) < 4:
        raise CodecError("fix message has too few fields")

    fields: list[tuple[int, str]] = []
    for part in parts:
        if b"=" not in part:
            raise CodecError(f"malformed fix field: {part!r}")
        tag_bytes, val_bytes = part.split(b"=", 1)
        try:
            tag = int(tag_bytes.decode("ascii"))
            val = val_bytes.decode("ascii")
        except (UnicodeDecodeError, ValueError) as exc:
            raise CodecError(f"invalid fix tag/value encoding: {exc}") from exc
        fields.append((tag, val))

    if fields[0] != (8, FIX_BEGIN_STRING):
        raise CodecError(f"unexpected fix BeginString: {fields[0]!r}")
    if fields[1][0] != 9:
        raise CodecError(f"expected BodyLength (9) as second field, got {fields[1][0]}")
    if fields[-1][0] != 10:
        raise CodecError(f"expected CheckSum (10) as last field, got {fields[-1][0]}")

    checksum_field = SOH + f"10={fields[-1][1]}".encode("ascii") + SOH
    if not raw.endswith(checksum_field):
        raise CodecError("malformed fix checksum trailer")
    body_start = raw.index(SOH, raw.index(SOH) + 1) + 1
    checksum_start = len(raw) - (len(checksum_field) - 1)
    expected_body_len = int(fields[1][1])
    actual_body_len = checksum_start - body_start
    if actual_body_len != expected_body_len:
        raise CodecError(
            f"fix BodyLength mismatch: header={expected_body_len}, actual={actual_body_len}"
        )

    expected_cs = compute_checksum(raw[:checksum_start])
    if fields[-1][1] != expected_cs:
        raise CodecError(f"fix CheckSum mismatch: header={fields[-1][1]}, computed={expected_cs}")

    return FixMessage(fields=tuple(fields))


def parse_fix_message(msg: FixMessage) -> ParsedFixMessage:
    """Convert a raw ``FixMessage`` into a typed FIX message dataclass."""
    mt = msg.msg_type
    if mt == "A":
        return FixLogonAck(
            raw=msg,
            heartbeat_int=msg.get_int(108),
            cash_decimals=msg.get_int(20017),
            xyz_quantum=msg.get_decimal(20018),
        )
    if mt == "5":
        return FixLogout(raw=msg, text=msg.get(58))
    if mt == "0":
        return FixHeartbeat(raw=msg, test_req_id=msg.get(112))
    if mt == "1":
        return FixTestRequest(raw=msg, test_req_id=msg.get(112) or "")
    if mt == "3":
        return FixReject(raw=msg, ref_seq_num=msg.get_int(45), text=msg.get(58))
    if mt == "8":
        side = msg.get(54)
        position_effect = msg.get(77)
        position_side: PositionSide | None = None
        if position_effect in ("O", "C") and side in ("1", "2"):
            position_side = PositionSide.from_fix_position_effect(side, position_effect)
        return FixExecutionReport(
            raw=msg,
            order_id=msg.get(37),
            cl_ord_id=msg.get(11),
            exec_id=msg.get(17),
            exec_type=msg.get(150),
            ord_status=msg.get(39),
            symbol=msg.get(55),
            side=side,
            leaves_qty=msg.get_int(151),
            cum_qty=msg.get_int(14),
            last_qty=msg.get_int(32),
            last_px=msg.get_decimal(31),
            price=msg.get_decimal(44),
            text=msg.get(58),
            oco_group=msg.get_int(20021),
            position_effect=position_effect,
            position_side=position_side,
            max_floor=msg.get_int(111),
            adl_lots=msg.get_int(20010),
            adl_position=msg.get_int(20011),
            adl_cash=msg.get(20012),
            adl_at_mark=msg.get_bool(20013),
        )
    if mt == "r":
        return FixMassCancelReport(
            raw=msg,
            cl_ord_id=msg.get(11),
            order_id=msg.get(37),
            mass_cancel_request_type=msg.get(530),
            mass_cancel_response=msg.get(531),
            total_affected_orders=msg.get_int(533),
            mass_cancel_reject_reason=msg.get_int(532),
            symbol=msg.get(55),
            security_id=msg.get(48),
            side=msg.get(54),
            text=msg.get(58),
            account_seq=msg.get_int(20002),
            owner_session=msg.get_int(20006),
            req_id=msg.get(20003),
        )
    if mt == "9":
        return FixOrderCancelReject(
            raw=msg,
            order_id=msg.get(37),
            cl_ord_id=msg.get(11),
            orig_cl_ord_id=msg.get(41),
            ord_status=msg.get(39),
            cxl_rej_reason=msg.get_int(102),
            text=msg.get(58),
        )
    if mt == "j":
        return FixBusinessMessageReject(
            raw=msg,
            ref_msg_type=msg.get(372),
            business_reject_reason=msg.get_int(380),
            text=msg.get(58),
        )
    if mt == "y":
        return FixSecurityList(
            raw=msg,
            security_req_id=msg.get(320),
            security_response_id=msg.get(322),
            symbols=msg.get_all(55),
        )
    if mt == "f":
        return FixSecurityStatus(
            raw=msg,
            symbol=msg.get(55),
            security_id=msg.get(48),
            security_trading_status=msg.get_int(326),
        )
    if mt == "U2":
        return FixAccountReportStatus(
            raw=msg,
            req_id=msg.get(20003),
            text=msg.get(58),
            status=msg.get_int(20005),
            account_seq=msg.get_int(20002),
            latest_account_seq=msg.get_int(20007),
        )
    if mt == "U3":
        return FixLiquidationReport(
            raw=msg,
            text=msg.get(58),
            account_seq=msg.get_int(20002),
            status=msg.get_int(20008),
            outcome=msg.get(20009),
        )
    return msg


async def _read_until_soh(
    reader: asyncio.StreamReader,
    *,
    read_timeout: float | None,
    deadline_fn: Callable[[], float] | None = None,
    on_rx: Callable[[], None] | None = None,
) -> bytes:
    if deadline_fn is not None:
        timeout = await compute_read_timeout(deadline_fn())
        async with asyncio.timeout(timeout):
            data = await reader.readuntil(SOH)
    elif read_timeout is not None:
        async with asyncio.timeout(read_timeout):
            data = await reader.readuntil(SOH)
    else:
        data = await reader.readuntil(SOH)
    if on_rx is not None:
        on_rx()
    return data


async def _read_exact_chunks(
    reader: asyncio.StreamReader,
    n: int,
    *,
    read_timeout: float | None,
    deadline_fn: Callable[[], float] | None = None,
    on_rx: Callable[[], None] | None = None,
) -> bytes:
    if deadline_fn is None and read_timeout is None:
        data = await reader.readexactly(n)
        if data and on_rx is not None:
            on_rx()
        return data
    buf = bytearray()
    while len(buf) < n:
        if deadline_fn is not None:
            timeout = await compute_read_timeout(deadline_fn())
        elif read_timeout is not None:
            timeout = read_timeout
        else:
            timeout = None
        async with asyncio.timeout(timeout):
            chunk = await reader.read(n - len(buf))
        if not chunk:
            raise asyncio.IncompleteReadError(bytes(buf), n)
        if on_rx is not None:
            on_rx()
        buf.extend(chunk)
    return bytes(buf)


async def read_fix_frame(
    reader: asyncio.StreamReader,
    *,
    read_timeout: float | None = None,
    deadline_fn: Callable[[], float] | None = None,
    on_rx: Callable[[], None] | None = None,
) -> bytes:
    """Read exactly one framed FIX 4.4 message from an ``asyncio.StreamReader``."""
    try:
        begin_field = await _read_until_soh(
            reader, read_timeout=read_timeout, deadline_fn=deadline_fn, on_rx=on_rx
        )
        len_field = await _read_until_soh(
            reader, read_timeout=read_timeout, deadline_fn=deadline_fn, on_rx=on_rx
        )
    except TimeoutError:
        raise
    except (asyncio.IncompleteReadError, OSError) as exc:
        raise SessionError("fix connection closed by peer") from exc
    if not begin_field.startswith(b"8=") or not len_field.startswith(b"9="):
        raise CodecError(f"invalid fix framing header: {begin_field!r} {len_field!r}")
    try:
        body_len = int(len_field[2:-1].decode("ascii"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise CodecError(f"invalid fix BodyLength field: {len_field!r}") from exc
    if body_len < 0:
        raise CodecError(f"negative fix BodyLength: {body_len}")
    try:
        body = await _read_exact_chunks(
            reader, body_len, read_timeout=read_timeout, deadline_fn=deadline_fn, on_rx=on_rx
        )
        trailer = await _read_until_soh(
            reader, read_timeout=read_timeout, deadline_fn=deadline_fn, on_rx=on_rx
        )
    except TimeoutError:
        raise
    except (asyncio.IncompleteReadError, OSError) as exc:
        raise SessionError("fix connection closed mid-message") from exc
    return begin_field + len_field + body + trailer


class FixClient:
    """Async FIX 4.4 order-entry client over TLS."""

    def __init__(
        self,
        *,
        account_id: int,
        token: str,
        host: str = DEFAULT_FIX_HOST,
        port: int = DEFAULT_FIX_PORT,
        sender_comp_id: str | None = None,
        target_comp_id: str = FIX_TARGET_COMP_ID,
        ssl_context: ssl.SSLContext | bool | None = None,
        connect_timeout: float = 10.0,
        liveness_timeout_s: float | None = None,
    ) -> None:
        if liveness_timeout_s is not None and liveness_timeout_s <= 0:
            raise ValueError("liveness_timeout_s must be positive")
        self._account_id = account_id
        self._token = token
        self._host = host
        self._port = port
        self._sender_comp_id = sender_comp_id if sender_comp_id is not None else f"ACC{account_id}"
        self._target_comp_id = target_comp_id
        self._ssl_context: ssl.SSLContext | bool = (
            ssl.create_default_context() if ssl_context is None else ssl_context
        )
        self._connect_timeout = connect_timeout
        self._liveness_timeout_override: float | None = liveness_timeout_s
        self._liveness_timeout_s: float = (
            _LIVENESS_MULTIPLIER * _DEFAULT_FIX_HEARTBEAT_S
            if liveness_timeout_s is None
            else liveness_timeout_s
        )
        self._terminal_error: SessionError | None = None
        self._last_rx_monotonic: float = time.monotonic()
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._seq_num: int = 1

    @property
    def sender_comp_id(self) -> str:
        """Return ``SenderCompID (49)``."""
        return self._sender_comp_id

    @property
    def next_seq_num(self) -> int:
        """Return the next outbound ``MsgSeqNum (34)``."""
        return self._seq_num

    @property
    def liveness_timeout_s(self) -> float:
        """Return the active silent-network-cut liveness timeout in seconds."""
        return self._liveness_timeout_s

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def connect(self) -> None:
        """Open the underlying TLS TCP connection."""
        self._terminal_error = None
        self._reader, self._writer = await open_stream_connection(
            self._host,
            self._port,
            ssl_context=self._ssl_context,
            timeout=self._connect_timeout,
            protocol="fix",
        )
        self._last_rx_monotonic = time.monotonic()

    def _abort_connection(self) -> None:
        self._terminal_error = None
        writer = self._writer
        self._reader = None
        self._writer = None
        if writer is not None:
            abort_writer(writer)

    async def close(self) -> None:
        """Close the underlying TLS TCP connection."""
        writer = self._writer
        self._reader = None
        self._writer = None
        if writer is not None:
            await close_writer(writer)

    def _fail_terminal(
        self,
        err: SessionError,
        *,
        cause: BaseException | None = None,
    ) -> NoReturn:
        self._terminal_error = err
        writer = self._writer
        self._reader = None
        self._writer = None
        if writer is not None:
            abort_writer(writer)
        if cause is not None:
            raise err from cause
        raise err

    def _fail_heartbeat_timeout(self) -> NoReturn:
        self._fail_terminal(
            HeartbeatTimeoutError(
                f"fix liveness timeout: no data received for {self._liveness_timeout_s:.3g}s"
            )
        )

    async def send_fields(
        self,
        msg_type: str,
        body_fields: Sequence[tuple[int, str]] = (),
    ) -> int:
        """Encode and send a FIX 4.4 message, returning its ``MsgSeqNum (34)``."""
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._writer is None:
            raise SessionError("fix client is not connected")
        seq = self._seq_num
        frame = encode_fix_message(
            msg_type=msg_type,
            seq_num=seq,
            sender_comp_id=self._sender_comp_id,
            target_comp_id=self._target_comp_id,
            body_fields=body_fields,
        )
        await write_and_drain(self._writer, frame, protocol="fix")
        self._seq_num += 1
        return seq

    async def logon(
        self,
        *,
        heartbeat_int: int = 30,
        cancel_on_disconnect: bool | None = None,
    ) -> FixLogonAck:
        """Connect (if not already connected), send ``Logon (A)``, and await ``Logon (A)``."""
        if not (1 <= heartbeat_int <= 120):
            raise CodecError(f"fix HeartBtInt (108) must be in 1..=120, got {heartbeat_int}")
        if self._writer is None:
            await self.connect()
        self._seq_num = 1
        fields: list[tuple[int, str]] = [
            (98, "0"),
            (108, str(heartbeat_int)),
            (141, "Y"),
            (553, str(self._account_id)),
            (554, self._token),
        ]
        if cancel_on_disconnect is not None:
            fields.append((20001, "Y" if cancel_on_disconnect else "N"))
        try:
            await self.send_fields("A", fields)
            reply = parse_fix_message(
                await asyncio.wait_for(
                    self._read_message(enforce_liveness=False),
                    timeout=self._connect_timeout,
                )
            )
        except asyncio.CancelledError:
            self._abort_connection()
            raise
        except TimeoutError as exc:
            self._abort_connection()
            raise SessionError(f"fix logon timed out after {self._connect_timeout:.3g}s") from exc
        except OSError as exc:
            self._abort_connection()
            raise SessionError(f"fix logon failed: {exc}") from exc
        except Exception:
            self._abort_connection()
            raise
        if isinstance(reply, FixLogonAck):
            hb_s = float(
                reply.heartbeat_int
                if reply.heartbeat_int is not None and reply.heartbeat_int > 0
                else heartbeat_int
            )
            self._liveness_timeout_s = (
                self._liveness_timeout_override
                if self._liveness_timeout_override is not None
                else _LIVENESS_MULTIPLIER * hb_s
            )
            return reply
        if isinstance(reply, FixLogout):
            await self.close()
            raise SessionError(f"fix logon rejected: {reply.text or 'logout'}", reason=reply.text)
        await self.close()
        raise ProtocolError(f"unexpected fix logon response: {type(reply).__name__}")

    async def logout(self, *, text: str | None = None) -> int:
        """Send ``Logout (5)``."""
        fields: list[tuple[int, str]] = [(58, text)] if text is not None else []
        return await self.send_fields("5", fields)

    async def heartbeat(self, *, test_req_id: str | None = None) -> int:
        """Send ``Heartbeat (0)``."""
        fields: list[tuple[int, str]] = [(112, test_req_id)] if test_req_id is not None else []
        return await self.send_fields("0", fields)

    async def test_request(self, *, test_req_id: str) -> int:
        """Send ``TestRequest (1)``."""
        return await self.send_fields("1", [(112, test_req_id)])

    async def new_order_single(
        self,
        *,
        cl_ord_id: int,
        side: str,
        order_qty: int,
        ord_type: str,
        symbol: str | None = None,
        security_id: int | None = None,
        price: Decimal | int | None = None,
        stop_px: Decimal | int | None = None,
        time_in_force: str | None = None,
        exec_inst: str | None = None,
        position_side: PositionSide | Literal["long", "short"] | None = None,
        trigger_source: str | None = None,
        oco_group: int | None = None,
        max_floor: int | None = None,
        account: str | None = None,
        transact_time: str | None = None,
    ) -> int:
        """Send ``NewOrderSingle (D)``.

        ``oco_group`` (tag 20021) is a shared OCO group identifier across linked legs
        (``0`` or ``None`` if none), not a partner ``cl_ord_id``.
        When ``position_side`` is given, emits ``PositionEffect (77)`` (``O`` or ``C``)
        computed from ``side`` and ``position_side``; omits tag ``77`` when ``None``.
        """
        if symbol is None and security_id is None:
            raise CodecError("new_order_single requires symbol (55) and/or security_id (48)")
        if oco_group is not None and not (0 <= oco_group <= U64_MAX):
            raise CodecError(f"fix OcoGroup (20021) must be in 0..={U64_MAX}, got {oco_group}")
        if max_floor is not None and (
            isinstance(max_floor, bool) or not (0 <= max_floor <= U64_MAX)
        ):
            raise CodecError(f"fix MaxFloor (111) must be in 0..={U64_MAX}, got {max_floor}")
        position_effect: str | None = None
        if position_side is not None:
            if isinstance(position_side, PositionSide):
                pos_side = position_side
            elif position_side in ("long", "short"):
                pos_side = PositionSide(position_side)
            else:
                raise CodecError(f"invalid fix position_side: {position_side!r}")
            position_effect = pos_side.to_fix_position_effect(side)
        fields: list[tuple[int, str]] = [(11, format_fix_cl_ord_id(cl_ord_id))]
        if account is not None:
            fields.append((1, account))
        if symbol is not None:
            fields.append((55, symbol))
        if security_id is not None:
            fields.append((48, str(security_id)))
            fields.append((22, "8"))
        fields.append((54, side))
        fields.append((60, format_utc_timestamp() if transact_time is None else transact_time))
        fields.append((38, str(order_qty)))
        fields.append((40, ord_type))
        if price is not None:
            fields.append((44, format_fix_decimal(price)))
        if stop_px is not None:
            fields.append((99, format_fix_decimal(stop_px)))
        if time_in_force is not None:
            fields.append((59, time_in_force))
        if exec_inst is not None:
            fields.append((18, exec_inst))
        if position_effect is not None:
            fields.append((77, position_effect))
        if trigger_source is not None:
            fields.append((20019, trigger_source))
        if oco_group is not None:
            fields.append((20021, str(oco_group)))
        if max_floor is not None:
            fields.append((111, str(max_floor)))
        return await self.send_fields("D", fields)

    async def mass_cancel_request(
        self,
        *,
        cl_ord_id: int,
        mass_cancel_request_type: str = "7",
        symbol: str | None = None,
        security_id: int | None = None,
        side: str | None = None,
        transact_time: str | None = None,
    ) -> int:
        """Send ``OrderMassCancelRequest (q)``."""
        if mass_cancel_request_type not in ("1", "7"):
            raise CodecError(
                f"fix MassCancelRequestType (530) must be '1' or '7', "
                f"got {mass_cancel_request_type!r}"
            )
        if mass_cancel_request_type == "1" and symbol is None and security_id is None:
            raise CodecError(
                "mass_cancel_request with type '1' requires symbol (55) and/or security_id (48)"
            )
        fields: list[tuple[int, str]] = [
            (11, format_fix_cl_ord_id(cl_ord_id)),
            (530, mass_cancel_request_type),
        ]
        if symbol is not None:
            fields.append((55, symbol))
        if security_id is not None:
            fields.append((48, str(security_id)))
            fields.append((22, "8"))
        if side is not None:
            fields.append((54, side))
        fields.append((60, format_utc_timestamp() if transact_time is None else transact_time))
        return await self.send_fields("q", fields)

    async def cancel_order(
        self,
        *,
        cl_ord_id: int,
        orig_cl_ord_id: int,
        side: str,
        order_id: str | None = None,
        symbol: str | None = None,
        security_id: int | None = None,
        order_qty: int | None = None,
        account: str | None = None,
        transact_time: str | None = None,
    ) -> int:
        """Send ``OrderCancelRequest (F)``."""
        fields: list[tuple[int, str]] = [
            (11, format_fix_cl_ord_id(cl_ord_id)),
            (41, format_fix_cl_ord_id(orig_cl_ord_id)),
        ]
        if order_id is not None:
            fields.append((37, order_id))
        if account is not None:
            fields.append((1, account))
        if symbol is not None:
            fields.append((55, symbol))
        if security_id is not None:
            fields.append((48, str(security_id)))
            fields.append((22, "8"))
        fields.append((54, side))
        fields.append((60, format_utc_timestamp() if transact_time is None else transact_time))
        if order_qty is not None:
            fields.append((38, str(order_qty)))
        return await self.send_fields("F", fields)

    async def replace_order(
        self,
        *,
        cl_ord_id: int,
        orig_cl_ord_id: int,
        side: str,
        order_qty: int,
        price: Decimal | int,
        symbol: str | None = None,
        security_id: int | None = None,
        order_id: str | None = None,
        time_in_force: str | None = None,
        max_floor: int | None = None,
        account: str | None = None,
        transact_time: str | None = None,
    ) -> int:
        """Send ``OrderCancelReplaceRequest (G)``."""
        if symbol is None and security_id is None:
            raise CodecError("replace_order requires symbol (55) and/or security_id (48)")
        if max_floor is not None and (
            isinstance(max_floor, bool) or not (0 <= max_floor <= U64_MAX)
        ):
            raise CodecError(f"fix MaxFloor (111) must be in 0..={U64_MAX}, got {max_floor}")
        fields: list[tuple[int, str]] = [
            (11, format_fix_cl_ord_id(cl_ord_id)),
            (41, format_fix_cl_ord_id(orig_cl_ord_id)),
        ]
        if order_id is not None:
            fields.append((37, order_id))
        if account is not None:
            fields.append((1, account))
        if symbol is not None:
            fields.append((55, symbol))
        if security_id is not None:
            fields.append((48, str(security_id)))
            fields.append((22, "8"))
        fields.append((54, side))
        fields.append((60, format_utc_timestamp() if transact_time is None else transact_time))
        fields.append((38, str(order_qty)))
        fields.append((40, "2"))
        fields.append((44, format_fix_decimal(price)))
        if time_in_force is not None:
            fields.append((59, time_in_force))
        if max_floor is not None:
            fields.append((111, str(max_floor)))
        return await self.send_fields("G", fields)

    async def security_list_request(
        self,
        *,
        security_req_id: str,
        subscription_request_type: str | None = None,
    ) -> int:
        """Send ``SecurityListRequest (x)`` with ``SecurityListRequestType (559)=4``."""
        fields: list[tuple[int, str]] = [(320, security_req_id), (559, "4")]
        if subscription_request_type is not None:
            fields.append((263, subscription_request_type))
        return await self.send_fields("x", fields)

    async def account_report_request(
        self,
        *,
        req_id: str,
        from_account_seq: int,
    ) -> int:
        """Send ``AccountReportRequest (U1)``."""
        return await self.send_fields(
            "U1",
            [(20003, req_id), (20004, str(from_account_seq))],
        )

    def _mark_rx(self) -> None:
        self._last_rx_monotonic = time.monotonic()

    def _liveness_deadline(self) -> float:
        return self._last_rx_monotonic + self._liveness_timeout_s

    async def _read_message(self, *, enforce_liveness: bool) -> FixMessage:
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._reader is None:
            raise SessionError("fix client is not connected")
        if enforce_liveness:
            try:
                raw = await read_fix_frame(
                    self._reader,
                    deadline_fn=self._liveness_deadline,
                    on_rx=self._mark_rx,
                )
            except TimeoutError:
                self._fail_heartbeat_timeout()
            except SessionError as exc:
                self._fail_terminal(exc)
        else:
            try:
                raw = await read_fix_frame(self._reader, on_rx=self._mark_rx)
            except SessionError as exc:
                self._fail_terminal(exc)
        return decode_fix_message(raw)

    async def read_message(self) -> FixMessage:
        """Read and decode the next raw FIX 4.4 message."""
        return await self._read_message(enforce_liveness=True)

    async def read_parsed_message(self) -> ParsedFixMessage:
        """Read and parse the next FIX 4.4 message into a typed dataclass."""
        return parse_fix_message(await self.read_message())

    def __aiter__(self) -> AsyncIterator[ParsedFixMessage]:
        return self._iter_messages()

    async def _iter_messages(self) -> AsyncIterator[ParsedFixMessage]:
        if self._terminal_error is not None:
            raise self._terminal_error
        while self._reader is not None:
            try:
                yield await self.read_parsed_message()
            except HeartbeatTimeoutError:
                raise
            except SessionError:
                break
