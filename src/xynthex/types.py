# SPDX-License-Identifier: MIT
"""Core domain types, exact decimal representations, and wire enums for Xynthex."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import IntEnum, StrEnum
from typing import Any

from xynthex.errors import CodecError

DEFAULT_REST_BASE_URL: str = "https://xynthex.quantstratum.com"
DEFAULT_WS_URL: str = "wss://xynthex.quantstratum.com/ws"
DEFAULT_FIX_HOST: str = "xynthex.quantstratum.com"
DEFAULT_FIX_PORT: int = 9878
DEFAULT_SBE_OE_HOST: str = "xynthex.quantstratum.com"
DEFAULT_SBE_OE_PORT: int = 9879
DEFAULT_SBE_MD_HOST: str = "xynthex.quantstratum.com"
DEFAULT_SBE_MD_PORT: int = 9880

EXEC_INST_POST_ONLY: int = 0x01
EXEC_INST_REDUCE_ONLY: int = 0x02
EXEC_INST_LONG_LEG: int = 0x04
EXEC_INST_SHORT_LEG: int = 0x08

SBE_POSITION_SIDE_NONE: int = 0
SBE_POSITION_SIDE_LONG: int = 1
SBE_POSITION_SIDE_SHORT: int = 2

U64_MASK: int = (1 << 64) - 1
U64_MAX: int = U64_MASK
I64_MIN: int = -(1 << 63)
I64_MAX: int = (1 << 63) - 1
U128_MAX: int = (1 << 128) - 1
I128_MIN: int = -(1 << 127)
I128_MAX: int = (1 << 127) - 1


@dataclass(frozen=True, slots=True)
class Dec128:
    """Exact 128-bit signed scaled decimal matching Xynthex SBE ``Dec128``.

    Wire layout (17 bytes, little-endian): ``lo: u64``, ``hi: i64``, ``scale: u8``.
    The signed 128-bit mantissa is ``(hi << 64) | lo`` and the value is
    ``mantissa * 10^(-scale)``.
    """

    lo: int
    hi: int
    scale: int

    def __post_init__(self) -> None:
        if not (0 <= self.lo <= U64_MAX):
            raise CodecError(f"dec128 lo out of u64 range: {self.lo}")
        if not (I64_MIN <= self.hi <= I64_MAX):
            raise CodecError(f"dec128 hi out of i64 range: {self.hi}")
        if not (0 <= self.scale <= 255):
            raise CodecError(f"dec128 scale out of u8 range: {self.scale}")

    @property
    def mantissa(self) -> int:
        """Return the signed 128-bit integer mantissa."""
        return (self.hi << 64) | self.lo

    def to_decimal(self) -> Decimal:
        """Convert to an exact ``Decimal`` without context precision loss."""
        m = self.mantissa
        sign = 1 if m < 0 else 0
        digits = tuple(int(ch) for ch in str(abs(m)))
        return Decimal((sign, digits, -self.scale))

    @classmethod
    def from_mantissa(cls, mantissa: int, scale: int) -> Dec128:
        """Construct a ``Dec128`` from a signed 128-bit mantissa and scale."""
        if not (I128_MIN <= mantissa <= I128_MAX):
            raise CodecError(f"dec128 mantissa out of i128 range: {mantissa}")
        if not (0 <= scale <= 255):
            raise CodecError(f"dec128 scale out of u8 range: {scale}")
        lo = mantissa & U64_MASK
        hi = mantissa >> 64
        return cls(lo=lo, hi=hi, scale=scale)

    @classmethod
    def from_decimal(cls, value: Decimal) -> Dec128:
        """Construct a ``Dec128`` from a finite ``Decimal``."""
        if not value.is_finite():
            raise CodecError(f"dec128 requires a finite decimal, got: {value}")
        sign, digits, exponent = value.as_tuple()
        if not isinstance(exponent, int):
            raise CodecError(f"dec128 requires a finite decimal exponent, got: {exponent}")
        abs_mantissa = 0
        for digit in digits:
            abs_mantissa = abs_mantissa * 10 + digit
        if exponent > 0:
            abs_mantissa *= 10**exponent
            scale = 0
        else:
            scale = -exponent
        mantissa = -abs_mantissa if sign else abs_mantissa
        return cls.from_mantissa(mantissa=mantissa, scale=scale)

    @classmethod
    def zero(cls, scale: int = 0) -> Dec128:
        """Return a zero ``Dec128`` with the given scale."""
        return cls(lo=0, hi=0, scale=scale)


class ReasonCode(IntEnum):
    """Unified Xynthex S1 reason codes (0..36)."""

    UNKNOWN_INSTRUMENT = 0
    NOT_ACTIVE = 1
    DUPLICATE_CL_ORD_ID = 2
    QUANTITY_OUT_OF_RANGE = 3
    ZERO_PRICE = 4
    ZERO_QUANTITY = 5
    RATE_LIMITED = 6
    INSUFFICIENT_COLLATERAL = 7
    ADMISSION_OTHER = 8
    NO_OPPOSITE_PRICE = 9
    COLLAR_OVERFLOW = 10
    ORDER_ID_EXHAUSTED = 11
    BOOK_REFUSED = 12
    PRICE_BAND = 13
    LEAF_REFUSED = 14
    UNKNOWN_ORDER = 15
    NOT_OWNER = 16
    SESSION_NOT_OPEN = 17
    SESSION_ACCOUNT_MISMATCH = 18
    INGRESS_FULL = 19
    SESSION_LIMIT = 20
    INVALID_CL_ORD_ID = 21
    INVALID_PRICE = 22
    INVALID_QUANTITY = 23
    UNKNOWN_ORDER_REF = 24
    UNSUPPORTED = 25
    RUN_ENDED = 26
    NOT_LOGGED_ON = 27
    NOT_AUTHORIZED = 28
    UNKNOWN_ACCOUNT = 29
    NOT_EXTERNAL = 30
    REDUCE_ONLY = 31
    POST_ONLY_WOULD_CROSS = 32
    REDUCE_ONLY_WOULD_INCREASE = 33
    UNKNOWN_POSITION = 34
    POSITION_SIDE = 35
    INVALID_DISPLAY_QTY = 36

    @property
    def wire_name(self) -> str:
        """Return the canonical PascalCase wire name for this reason code."""
        return _REASON_WIRE_NAMES[self]


_REASON_WIRE_NAMES: dict[ReasonCode, str] = {
    ReasonCode.UNKNOWN_INSTRUMENT: "UnknownInstrument",
    ReasonCode.NOT_ACTIVE: "NotActive",
    ReasonCode.DUPLICATE_CL_ORD_ID: "DuplicateClOrdId",
    ReasonCode.QUANTITY_OUT_OF_RANGE: "QuantityOutOfRange",
    ReasonCode.ZERO_PRICE: "ZeroPrice",
    ReasonCode.ZERO_QUANTITY: "ZeroQuantity",
    ReasonCode.RATE_LIMITED: "RateLimited",
    ReasonCode.INSUFFICIENT_COLLATERAL: "InsufficientCollateral",
    ReasonCode.ADMISSION_OTHER: "AdmissionOther",
    ReasonCode.NO_OPPOSITE_PRICE: "NoOppositePrice",
    ReasonCode.COLLAR_OVERFLOW: "CollarOverflow",
    ReasonCode.ORDER_ID_EXHAUSTED: "OrderIdExhausted",
    ReasonCode.BOOK_REFUSED: "BookRefused",
    ReasonCode.PRICE_BAND: "PriceBand",
    ReasonCode.LEAF_REFUSED: "LeafRefused",
    ReasonCode.UNKNOWN_ORDER: "UnknownOrder",
    ReasonCode.NOT_OWNER: "NotOwner",
    ReasonCode.SESSION_NOT_OPEN: "SessionNotOpen",
    ReasonCode.SESSION_ACCOUNT_MISMATCH: "SessionAccountMismatch",
    ReasonCode.INGRESS_FULL: "IngressFull",
    ReasonCode.SESSION_LIMIT: "SessionLimit",
    ReasonCode.INVALID_CL_ORD_ID: "InvalidClOrdId",
    ReasonCode.INVALID_PRICE: "InvalidPrice",
    ReasonCode.INVALID_QUANTITY: "InvalidQuantity",
    ReasonCode.UNKNOWN_ORDER_REF: "UnknownOrderRef",
    ReasonCode.UNSUPPORTED: "Unsupported",
    ReasonCode.RUN_ENDED: "RunEnded",
    ReasonCode.NOT_LOGGED_ON: "NotLoggedOn",
    ReasonCode.NOT_AUTHORIZED: "NotAuthorized",
    ReasonCode.UNKNOWN_ACCOUNT: "UnknownAccount",
    ReasonCode.NOT_EXTERNAL: "NotExternal",
    ReasonCode.REDUCE_ONLY: "ReduceOnly",
    ReasonCode.POST_ONLY_WOULD_CROSS: "PostOnlyWouldCross",
    ReasonCode.REDUCE_ONLY_WOULD_INCREASE: "ReduceOnlyWouldIncrease",
    ReasonCode.UNKNOWN_POSITION: "UnknownPosition",
    ReasonCode.POSITION_SIDE: "PositionSide",
    ReasonCode.INVALID_DISPLAY_QTY: "InvalidDisplayQty",
}


class PositionMode(StrEnum):
    """Account derivative position mode (ADR 0028)."""

    ONE_WAY = "oneWay"
    HEDGE = "hedge"


class PositionModeRejectReason(StrEnum):
    """Rejection reasons returned on HTTP 409 or WS ``positionModeRejected``."""

    OPEN_POSITION = "OpenPosition"
    LIVE_ORDER = "LiveOrder"
    OPEN_TRIGGER = "OpenTrigger"
    UNKNOWN_ACCOUNT = "UnknownAccount"

    @classmethod
    def parse(cls, reason: str) -> PositionModeRejectReason | None:
        """Parse a wire reason string (matching before any ``:``) into a reject reason."""
        head = reason.split(":", 1)[0].strip()
        try:
            return cls(head)
        except ValueError:
            return None


class PositionSide(StrEnum):
    """Derivative position leg in hedge mode (ADR 0028)."""

    LONG = "long"
    SHORT = "short"

    def to_sbe(self) -> int:
        """Encode as SBE ``uint8`` (1=long, 2=short)."""
        return SBE_POSITION_SIDE_LONG if self is PositionSide.LONG else SBE_POSITION_SIDE_SHORT

    @classmethod
    def from_sbe(cls, value: int) -> PositionSide | None:
        """Decode an SBE ``uint8`` positionSide (0=none, 1=long, 2=short)."""
        if value == SBE_POSITION_SIDE_NONE:
            return None
        if value == SBE_POSITION_SIDE_LONG:
            return cls.LONG
        if value == SBE_POSITION_SIDE_SHORT:
            return cls.SHORT
        raise CodecError(f"unknown sbe positionSide: {value}")

    def to_exec_inst_bit(self) -> int:
        """Return the SBE ``NewOrder.execInst`` bit for this leg (4=long, 8=short)."""
        return EXEC_INST_LONG_LEG if self is PositionSide.LONG else EXEC_INST_SHORT_LEG

    def to_fix_position_effect(self, side: Side | str) -> str:
        """Return FIX 4.4 ``PositionEffect (77)`` (``'O'`` or ``'C'``) for ``side``.

        Mapping: buy+long='O', buy+short='C', sell+long='C', sell+short='O'.
        """
        is_buy = _normalize_is_buy(side)
        if is_buy:
            return "O" if self is PositionSide.LONG else "C"
        return "C" if self is PositionSide.LONG else "O"

    @classmethod
    def from_fix_position_effect(
        cls,
        side: Side | str,
        position_effect: str | None,
    ) -> PositionSide | None:
        """Derive ``PositionSide`` from FIX ``Side (54)`` and ``PositionEffect (77)``."""
        if position_effect is None:
            return None
        if position_effect not in ("O", "C"):
            raise CodecError(
                f"invalid fix PositionEffect (77): {position_effect!r} (expected 'O' or 'C')"
            )
        is_buy = _normalize_is_buy(side)
        if is_buy:
            return cls.LONG if position_effect == "O" else cls.SHORT
        return cls.LONG if position_effect == "C" else cls.SHORT


def _normalize_is_buy(side: Side | str) -> bool:
    if isinstance(side, Side):
        return side is Side.BUY
    lowered = side.strip().lower()
    if lowered in ("1", "buy"):
        return True
    if lowered in ("2", "sell"):
        return False
    raise CodecError(f"invalid order side for position effect: {side!r}")


class Side(IntEnum):
    """Order or book side (SBE wire values)."""

    BUY = 0
    SELL = 1


class OrdType(IntEnum):
    """Order type (SBE wire values)."""

    LIMIT = 0
    MARKET = 1


class Tif(IntEnum):
    """Time in force (SBE wire values)."""

    GTC = 0
    IOC = 1
    FOK = 2


class MdScope(IntEnum):
    """SBE market-data subscription scope."""

    INSTRUMENTS = 0
    ALL = 1
    REFERENCE = 2
    DEFINITIONS = 3


class InstrumentKind(IntEnum):
    """Instrument kind (SBE wire values)."""

    SPOT = 0
    FUTURE = 1
    PERPETUAL = 2
    OPTION = 3


class PutCall(IntEnum):
    """Option right (SBE wire values)."""

    NONE = 0
    CALL = 1
    PUT = 2


class InstrumentStatus(IntEnum):
    """Instrument lifecycle status (SBE wire values)."""

    ACTIVE = 0
    HALTED = 1
    SETTLING = 2
    EXPIRED = 3


class CodMode(IntEnum):
    """Cancel-on-disconnect mode for SBE ``Credentials`` (100)."""

    ACCOUNT_DEFAULT = 0
    ON = 1
    OFF = 2


class OrderRefBy(IntEnum):
    """Order reference selector for SBE cancel/replace requests."""

    ORDER_ID = 0
    CL_ORD_ID = 1


class TriggerSource(IntEnum):
    """Price source for SBE ``PlaceTrigger`` (105)."""

    LAST = 0
    MARK = 1
    INDEX = 2


class TriggerOp(IntEnum):
    """Comparison operator for SBE ``PlaceTrigger`` (105)."""

    AT_OR_ABOVE = 0
    AT_OR_BELOW = 1


class Liquidity(IntEnum):
    """Fill liquidity indicator (SBE wire values)."""

    MAKER = 0
    TAKER = 1


class OrderStatus(IntEnum):
    """Order status (SBE wire values)."""

    NEW = 0
    PARTIALLY_FILLED = 1
    FILLED = 2
    CANCELLED = 3


class CancelReason(IntEnum):
    """Order cancellation reason (SBE wire values)."""

    REQUESTED = 0
    IOC_REMAINDER = 1
    ENGINE_ABORT = 2
    RESIDUAL_REFUSED = 3
    SELF_TRADE_PREVENTION = 4
    MASS_CANCEL = 5
    LIQUIDATION = 6
    AUTO_DELEVERAGE = 7
    REPLACE_REJECTED = 8
    SESSION_CLOSE = 9
    REDUCE_ONLY = 10
    EXPIRED = 11
    PRICE_BAND = 12


class MassCancelScope(IntEnum):
    """Mass-cancel scope (SBE wire values)."""

    ALL = 0
    INSTRUMENT = 1


class MassCancelSide(IntEnum):
    """Mass-cancel side filter (SBE wire values)."""

    BUY = 0
    SELL = 1
    BOTH = 2


class MassCancelOutcome(IntEnum):
    """Mass-cancel report outcome (SBE wire values)."""

    APPLIED = 0
    REJECTED = 1


class CloseReason(IntEnum):
    """Session close reason (SBE wire values)."""

    LOGOUT = 0
    DISCONNECT = 1
    HEARTBEAT_TIMEOUT = 2
    SLOW_CONSUMER = 3
    OPERATOR = 4


class TriggerReject(IntEnum):
    """Trigger rejection reason (SBE ``TriggerRejected`` wire values)."""

    UNKNOWN_ACCOUNT = 0
    UNKNOWN_INSTRUMENT = 1
    INVALID = 2
    DUPLICATE_CL_ORD_ID = 3
    UNKNOWN_TRIGGER = 4
    NOT_OWNER = 5
    SESSION = 6
    QUANTITY_OUT_OF_RANGE = 7
    POSITION_SIDE = 8


class TriggerCancelReason(IntEnum):
    """Trigger cancellation reason (SBE wire values)."""

    REQUESTED = 0
    LIQUIDATION = 1
    REDUCE_ONLY = 2
    OCO = 3
    EXPIRED = 4
    SESSION_CLOSED = 5


class FixpFlow(IntEnum):
    """FIXP flow type used in Negotiate (1) and NegotiationResponse (2)."""

    IDEMPOTENT = 1
    UNSEQUENCED = 2


@dataclass(frozen=True, slots=True)
class AuthConfig:
    """Public discovery payload returned by ``GET /auth/config``."""

    api_origin: str
    fix_endpoint: str
    google_enabled: bool
    guest_enabled: bool
    sbe_md_endpoint: str
    sbe_oe_endpoint: str


def _parse_wire_decimal(value: object, field: str) -> Decimal:
    if isinstance(value, bool):
        raise CodecError(f"invalid decimal for {field}: {value!r}")
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, (str, int)):
        try:
            dec = Decimal(value)
        except InvalidOperation as exc:
            raise CodecError(f"invalid decimal for {field}: {value!r}") from exc
    else:
        raise CodecError(f"invalid decimal for {field}: {value!r}")
    if not dec.is_finite():
        raise CodecError(f"non-finite decimal for {field}: {value!r}")
    return dec


def _parse_wire_u64(value: object, field: str) -> int:
    if isinstance(value, bool):
        raise CodecError(f"invalid u64 for {field}: {value!r}")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isdigit():
        parsed = int(value)
    else:
        raise CodecError(f"invalid u64 for {field}: {value!r}")
    if not (0 <= parsed <= U64_MAX):
        raise CodecError(f"u64 out of range for {field}: {parsed}")
    return parsed


def _require_mapping(value: object, context: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise CodecError(f"expected object for {context}, got {type(value).__name__}")
    return value


@dataclass(frozen=True, slots=True)
class Greeks:
    """Black-76 option Greeks: delta, gamma, vega, and theta."""

    delta: Decimal
    gamma: Decimal
    vega: Decimal
    theta: Decimal

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> Greeks:
        """Decode a wire ``Greeks`` object into exact ``Decimal`` values."""
        obj = _require_mapping(data, "Greeks")
        try:
            return cls(
                delta=_parse_wire_decimal(obj["delta"], "delta"),
                gamma=_parse_wire_decimal(obj["gamma"], "gamma"),
                vega=_parse_wire_decimal(obj["vega"], "vega"),
                theta=_parse_wire_decimal(obj["theta"], "theta"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in Greeks: {exc}") from exc


@dataclass(frozen=True, slots=True)
class MarkGreeks:
    """Option Greeks per unit of underlying at the mark.

    ``iv`` is ``None`` when the option is at the intrinsic limit.
    """

    forward: Decimal
    delta: Decimal
    gamma: Decimal
    vega: Decimal
    theta: Decimal
    iv: Decimal | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> MarkGreeks:
        """Decode a wire ``MarkGreeks`` object from REST ``/api/v1/marks`` or WS ``mark``."""
        obj = _require_mapping(data, "MarkGreeks")
        raw_iv = obj.get("iv")
        iv = None if raw_iv is None else _parse_wire_decimal(raw_iv, "iv")
        try:
            return cls(
                forward=_parse_wire_decimal(obj["forward"], "forward"),
                iv=iv,
                delta=_parse_wire_decimal(obj["delta"], "delta"),
                gamma=_parse_wire_decimal(obj["gamma"], "gamma"),
                vega=_parse_wire_decimal(obj["vega"], "vega"),
                theta=_parse_wire_decimal(obj["theta"], "theta"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in MarkGreeks: {exc}") from exc


@dataclass(frozen=True, slots=True)
class PositionGreeks:
    """Option position Greeks (per-unit and scaled to position size).

    ``iv`` is ``None`` when the option is at the intrinsic limit.
    """

    forward: Decimal
    unit: Greeks
    position: Greeks
    iv: Decimal | None = None

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> PositionGreeks:
        """Decode a wire ``PositionGreeks`` object from REST positions or WS ``collateral``."""
        obj = _require_mapping(data, "PositionGreeks")
        raw_iv = obj.get("iv")
        iv = None if raw_iv is None else _parse_wire_decimal(raw_iv, "iv")
        try:
            return cls(
                forward=_parse_wire_decimal(obj["forward"], "forward"),
                iv=iv,
                unit=Greeks.from_wire(obj["unit"]),
                position=Greeks.from_wire(obj["position"]),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in PositionGreeks: {exc}") from exc


@dataclass(frozen=True, slots=True)
class UnderlyingGreeks:
    """Portfolio Greeks aggregated per underlying."""

    underlying: str
    delta: Decimal
    gamma: Decimal
    vega: Decimal
    theta: Decimal

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> UnderlyingGreeks:
        """Decode a wire ``UnderlyingGreeks`` object."""
        obj = _require_mapping(data, "UnderlyingGreeks")
        try:
            underlying = obj["underlying"]
            if not isinstance(underlying, str):
                raise CodecError(f"invalid underlying in UnderlyingGreeks: {underlying!r}")
            return cls(
                underlying=underlying,
                delta=_parse_wire_decimal(obj["delta"], "delta"),
                gamma=_parse_wire_decimal(obj["gamma"], "gamma"),
                vega=_parse_wire_decimal(obj["vega"], "vega"),
                theta=_parse_wire_decimal(obj["theta"], "theta"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in UnderlyingGreeks: {exc}") from exc


@dataclass(frozen=True, slots=True)
class ArbitragePackages:
    """Arbitrageur package counters reported on ``GET /api/v1/status``."""

    started: int
    executed: int

    @classmethod
    def from_wire(cls, data: Mapping[str, Any]) -> ArbitragePackages:
        """Decode a wire ``ArbitragePackages`` object."""
        obj = _require_mapping(data, "ArbitragePackages")
        try:
            return cls(
                started=_parse_wire_u64(obj["started"], "started"),
                executed=_parse_wire_u64(obj["executed"], "executed"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in ArbitragePackages: {exc}") from exc


def parse_mark_greeks(mark: Mapping[str, Any] | None) -> MarkGreeks | None:
    """Extract optional :class:`MarkGreeks` from a REST mark row or WS ``mark`` frame."""
    if mark is None:
        return None
    raw = mark.get("greeks")
    if raw is None:
        return None
    return MarkGreeks.from_wire(raw)


def parse_position_greeks(position: Mapping[str, Any] | None) -> PositionGreeks | None:
    """Extract optional :class:`PositionGreeks` from a REST position or WS collateral position."""
    if position is None:
        return None
    raw = position.get("greeks")
    if raw is None:
        return None
    return PositionGreeks.from_wire(raw)


def parse_underlying_greeks(
    container: Mapping[str, Any] | None,
) -> tuple[UnderlyingGreeks, ...] | None:
    """Extract optional :class:`UnderlyingGreeks` list from WS ``collateral`` or REST positions."""
    if container is None:
        return None
    raw = container.get("greeks")
    if raw is None:
        return None
    if not isinstance(raw, list):
        raise CodecError(f"expected list for greeks, got {type(raw).__name__}")
    return tuple(UnderlyingGreeks.from_wire(item) for item in raw)


def parse_arbitrage_packages(status: Mapping[str, Any] | None) -> ArbitragePackages | None:
    """Extract optional :class:`ArbitragePackages` from a ``GET /api/v1/status`` payload."""
    if status is None:
        return None
    raw = status.get("arbitrage")
    if raw is None:
        return None
    return ArbitragePackages.from_wire(raw)
