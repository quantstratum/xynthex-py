# SPDX-License-Identifier: MIT
"""Low-level SBE 1.0 framing, header, and composite wire codecs."""

from __future__ import annotations

import struct
from dataclasses import dataclass

from xynthex.errors import CodecError
from xynthex.types import (
    I64_MAX,
    I64_MIN,
    I128_MAX,
    I128_MIN,
    U64_MASK,
    U64_MAX,
    U128_MAX,
    Dec128,
)

SOFH_HEADER_LEN: int = 6
SOFH_ENCODING_SBE_LE: int = 0xEB50
SOFH_MAX_FRAME_LEN: int = 4_096

MD_LENGTH_PREFIX_LEN: int = 4
MD_MAX_FRAME_LEN: int = 65_536

SBE_HEADER_LEN: int = 8
GROUP_SIZE_LEN: int = 4
VAR_STRING_LEN_SIZE: int = 2
TICKS128_LEN: int = 16
QUANTA128_LEN: int = 16
DEC128_LEN: int = 17

_SOFH_STRUCT = struct.Struct(">IH")
_MD_LEN_STRUCT = struct.Struct("<I")
_SBE_HEADER_STRUCT = struct.Struct("<HHHH")
_GROUP_SIZE_STRUCT = struct.Struct("<HH")
_VAR_LEN_STRUCT = struct.Struct("<H")
_TICKS128_STRUCT = struct.Struct("<QQ")
_QUANTA128_STRUCT = struct.Struct("<Qq")
_DEC128_STRUCT = struct.Struct("<QqB")


@dataclass(frozen=True, slots=True)
class SbeHeader:
    """Standard 8-byte little-endian SBE message header."""

    block_length: int
    template_id: int
    schema_id: int
    version: int


def encode_sofh(payload: bytes) -> bytes:
    """Wrap an SBE payload in a 6-byte big-endian SOFH frame (encoding ``0xEB50``)."""
    total_len = SOFH_HEADER_LEN + len(payload)
    if total_len > SOFH_MAX_FRAME_LEN:
        raise CodecError(f"sofh frame length {total_len} exceeds limit {SOFH_MAX_FRAME_LEN}")
    return _SOFH_STRUCT.pack(total_len, SOFH_ENCODING_SBE_LE) + payload


def decode_sofh_header(header_bytes: bytes) -> tuple[int, int]:
    """Decode a 6-byte SOFH header into ``(total_message_length, encoding_type)``."""
    if len(header_bytes) != SOFH_HEADER_LEN:
        raise CodecError(f"expected {SOFH_HEADER_LEN} sofh header bytes, got {len(header_bytes)}")
    msg_len, encoding_type = _SOFH_STRUCT.unpack(header_bytes)
    if msg_len < SOFH_HEADER_LEN or msg_len > SOFH_MAX_FRAME_LEN:
        raise CodecError(f"invalid sofh message length: {msg_len}")
    if encoding_type != SOFH_ENCODING_SBE_LE:
        raise CodecError(
            f"unexpected sofh encoding type: 0x{encoding_type:04x} "
            f"(expected 0x{SOFH_ENCODING_SBE_LE:04x})"
        )
    return msg_len, encoding_type


def decode_sofh(frame: bytes) -> bytes:
    """Decode a complete SOFH frame and return the enclosed SBE message bytes."""
    if len(frame) < SOFH_HEADER_LEN:
        raise CodecError(f"sofh frame too short: {len(frame)} bytes")
    msg_len, _ = decode_sofh_header(frame[:SOFH_HEADER_LEN])
    if len(frame) != msg_len:
        raise CodecError(f"sofh length mismatch: header={msg_len}, actual={len(frame)}")
    return frame[SOFH_HEADER_LEN:]


def encode_md_frame(payload: bytes) -> bytes:
    """Wrap an SBE-MD payload with a 4-byte little-endian length prefix."""
    length = len(payload)
    if length > MD_MAX_FRAME_LEN:
        raise CodecError(f"sbe-md frame length {length} exceeds limit {MD_MAX_FRAME_LEN}")
    return _MD_LEN_STRUCT.pack(length) + payload


def decode_md_length(prefix: bytes) -> int:
    """Decode a 4-byte little-endian SBE-MD length prefix."""
    if len(prefix) != MD_LENGTH_PREFIX_LEN:
        raise CodecError(f"expected {MD_LENGTH_PREFIX_LEN} md length bytes, got {len(prefix)}")
    (length,) = _MD_LEN_STRUCT.unpack(prefix)
    if length > MD_MAX_FRAME_LEN:
        raise CodecError(f"sbe-md frame length {length} exceeds limit {MD_MAX_FRAME_LEN}")
    return int(length)


def decode_md_frame(frame: bytes) -> bytes:
    """Decode a complete length-prefixed SBE-MD frame."""
    if len(frame) < MD_LENGTH_PREFIX_LEN:
        raise CodecError(f"sbe-md frame too short: {len(frame)} bytes")
    length = decode_md_length(frame[:MD_LENGTH_PREFIX_LEN])
    if len(frame) - MD_LENGTH_PREFIX_LEN != length:
        raise CodecError(
            f"sbe-md length mismatch: header={length}, actual={len(frame) - MD_LENGTH_PREFIX_LEN}"
        )
    return frame[MD_LENGTH_PREFIX_LEN:]


def encode_sbe_header(header: SbeHeader) -> bytes:
    """Encode an 8-byte little-endian SBE message header."""
    return _SBE_HEADER_STRUCT.pack(
        header.block_length,
        header.template_id,
        header.schema_id,
        header.version,
    )


def decode_sbe_header(buf: bytes, offset: int = 0) -> SbeHeader:
    """Decode an 8-byte little-endian SBE message header at ``offset``."""
    require_bytes(buf, offset, SBE_HEADER_LEN, "sbe header")
    block_length, template_id, schema_id, version = _SBE_HEADER_STRUCT.unpack_from(buf, offset)
    return SbeHeader(
        block_length=block_length,
        template_id=template_id,
        schema_id=schema_id,
        version=version,
    )


def require_bytes(buf: bytes, offset: int, size: int, label: str) -> None:
    """Ensure ``buf`` has at least ``size`` bytes available starting at ``offset``."""
    if offset < 0 or size < 0 or offset + size > len(buf):
        raise CodecError(
            f"truncated {label}: need {size} bytes at offset {offset}, buffer has {len(buf)}"
        )


def encode_ticks128(value: int) -> bytes:
    """Encode an unsigned 128-bit tick integer as ``Ticks128`` (16 bytes LE)."""
    if not (0 <= value <= U128_MAX):
        raise CodecError(f"ticks128 out of u128 range: {value}")
    lo = value & U64_MASK
    hi = value >> 64
    return _TICKS128_STRUCT.pack(lo, hi)


def decode_ticks128(buf: bytes, offset: int) -> int:
    """Decode ``Ticks128`` (16 bytes LE) into a Python ``int``."""
    require_bytes(buf, offset, TICKS128_LEN, "ticks128")
    lo, hi = _TICKS128_STRUCT.unpack_from(buf, offset)
    return int((hi << 64) | lo)


def encode_quanta128(value: int) -> bytes:
    """Encode a signed 128-bit quanta integer as ``Quanta128`` (16 bytes LE)."""
    if not (I128_MIN <= value <= I128_MAX):
        raise CodecError(f"quanta128 out of i128 range: {value}")
    lo = value & U64_MASK
    hi = value >> 64
    return _QUANTA128_STRUCT.pack(lo, hi)


def decode_quanta128(buf: bytes, offset: int) -> int:
    """Decode ``Quanta128`` (16 bytes LE) into a signed Python ``int``."""
    require_bytes(buf, offset, QUANTA128_LEN, "quanta128")
    lo, hi = _QUANTA128_STRUCT.unpack_from(buf, offset)
    return int((hi << 64) | lo)


def encode_dec128(value: Dec128) -> bytes:
    """Encode ``Dec128`` (17 bytes LE: ``lo:u64, hi:i64, scale:u8``)."""
    return _DEC128_STRUCT.pack(value.lo, value.hi, value.scale)


def decode_dec128(buf: bytes, offset: int) -> Dec128:
    """Decode ``Dec128`` (17 bytes LE) at ``offset``."""
    require_bytes(buf, offset, DEC128_LEN, "dec128")
    lo, hi, scale = _DEC128_STRUCT.unpack_from(buf, offset)
    return Dec128(lo=lo, hi=hi, scale=scale)


def encode_group_header(block_length: int, num_in_group: int) -> bytes:
    """Encode ``groupSizeEncoding`` (4 bytes LE: ``blockLength:u16, numInGroup:u16``)."""
    if not (0 <= block_length <= 0xFFFF):
        raise CodecError(f"group block_length out of u16 range: {block_length}")
    if not (0 <= num_in_group <= 0xFFFF):
        raise CodecError(f"group num_in_group out of u16 range: {num_in_group}")
    return _GROUP_SIZE_STRUCT.pack(block_length, num_in_group)


def decode_group_header(buf: bytes, offset: int) -> tuple[int, int, int]:
    """Decode ``groupSizeEncoding`` -> ``(block_length, num_in_group, next_offset)``."""
    require_bytes(buf, offset, GROUP_SIZE_LEN, "groupSizeEncoding")
    block_length, num_in_group = _GROUP_SIZE_STRUCT.unpack_from(buf, offset)
    return int(block_length), int(num_in_group), offset + GROUP_SIZE_LEN


def encode_var_bytes(data: bytes) -> bytes:
    """Encode ``varStringEncoding`` (u16 LE length + raw bytes)."""
    if len(data) > 0xFFFF:
        raise CodecError(f"varString length {len(data)} exceeds u16 max")
    return _VAR_LEN_STRUCT.pack(len(data)) + data


def decode_var_bytes(buf: bytes, offset: int) -> tuple[bytes, int]:
    """Decode ``varStringEncoding`` at ``offset`` -> ``(data, next_offset)``."""
    require_bytes(buf, offset, VAR_STRING_LEN_SIZE, "varStringEncoding length")
    (length,) = _VAR_LEN_STRUCT.unpack_from(buf, offset)
    start = offset + VAR_STRING_LEN_SIZE
    require_bytes(buf, start, length, "varStringEncoding data")
    return buf[start : start + length], start + length


def encode_var_str(text: str) -> bytes:
    """Encode a UTF-8 string as ``varStringEncoding``."""
    return encode_var_bytes(text.encode("utf-8"))


def decode_var_str(buf: bytes, offset: int) -> tuple[str, int]:
    """Decode a UTF-8 ``varStringEncoding`` at ``offset`` -> ``(text, next_offset)``."""
    raw, next_offset = decode_var_bytes(buf, offset)
    try:
        return raw.decode("utf-8"), next_offset
    except UnicodeDecodeError as exc:
        raise CodecError(f"invalid utf-8 in varString: {exc}") from exc


def encode_fixed_ascii(text: str, length: int) -> bytes:
    """Encode a fixed-length NUL-padded ASCII string."""
    raw = text.encode("ascii")
    if len(raw) > length:
        raise CodecError(f"ascii string length {len(raw)} exceeds fixed field length {length}")
    return raw.ljust(length, b"\x00")


def decode_fixed_ascii(buf: bytes, offset: int, length: int) -> str:
    """Decode a fixed-length NUL-padded ASCII string at ``offset``."""
    require_bytes(buf, offset, length, f"fixed ascii[{length}]")
    raw = buf[offset : offset + length].rstrip(b"\x00")
    try:
        return raw.decode("ascii")
    except UnicodeDecodeError as exc:
        raise CodecError(f"invalid ascii in fixed string: {exc}") from exc


def check_u64(value: int, name: str) -> int:
    """Validate that ``value`` fits in an unsigned 64-bit integer."""
    if not (0 <= value <= U64_MAX):
        raise CodecError(f"{name} out of u64 range: {value}")
    return value


def check_i64(value: int, name: str) -> int:
    """Validate that ``value`` fits in a signed 64-bit integer."""
    if not (I64_MIN <= value <= I64_MAX):
        raise CodecError(f"{name} out of i64 range: {value}")
    return value
