# SPDX-License-Identifier: MIT
"""Tests for low-level SBE 1.0 framing, header, and composite codecs."""

from __future__ import annotations

from decimal import Decimal

import pytest

from xynthex.errors import CodecError
from xynthex.sbe.codec import (
    MD_MAX_FRAME_LEN,
    SOFH_ENCODING_SBE_LE,
    SOFH_HEADER_LEN,
    SOFH_MAX_FRAME_LEN,
    SbeHeader,
    decode_dec128,
    decode_fixed_ascii,
    decode_group_header,
    decode_md_frame,
    decode_quanta128,
    decode_sbe_header,
    decode_sofh,
    decode_sofh_header,
    decode_ticks128,
    decode_var_str,
    encode_dec128,
    encode_fixed_ascii,
    encode_group_header,
    encode_md_frame,
    encode_quanta128,
    encode_sbe_header,
    encode_sofh,
    encode_ticks128,
    encode_var_str,
)
from xynthex.types import Dec128


def test_sofh_framing_big_endian_and_limits() -> None:
    payload = b"\x01\x02\x03\x04"
    frame = encode_sofh(payload)
    assert len(frame) == SOFH_HEADER_LEN + len(payload)
    assert frame[:4] == b"\x00\x00\x00\x0a"
    assert frame[4:6] == b"\xeb\x50"
    total_len, enc = decode_sofh_header(frame[:6])
    assert total_len == 10
    assert enc == SOFH_ENCODING_SBE_LE
    assert decode_sofh(frame) == payload

    with pytest.raises(CodecError):
        encode_sofh(b"\x00" * (SOFH_MAX_FRAME_LEN - SOFH_HEADER_LEN + 1))

    with pytest.raises(CodecError):
        decode_sofh_header(b"\x00\x00\x00\x0a\x00\x00")


def test_md_le_length_prefix_framing() -> None:
    payload = b"hello-sbe-md"
    frame = encode_md_frame(payload)
    assert frame[:4] == b"\x0c\x00\x00\x00"
    assert decode_md_frame(frame) == payload

    with pytest.raises(CodecError):
        encode_md_frame(b"\x00" * (MD_MAX_FRAME_LEN + 1))


def test_sbe_header_and_composites() -> None:
    hdr = SbeHeader(block_length=39, template_id=101, schema_id=22617, version=3)
    raw_hdr = encode_sbe_header(hdr)
    assert len(raw_hdr) == 8
    assert decode_sbe_header(raw_hdr) == hdr

    big_ticks = (1 << 80) + 12345
    assert decode_ticks128(encode_ticks128(big_ticks), 0) == big_ticks

    for q in (0, 1, -1, -(1 << 70) - 99, (1 << 70) + 42):
        assert decode_quanta128(encode_quanta128(q), 0) == q

    d = Dec128.from_decimal(Decimal("-12345.678901"))
    raw_d = encode_dec128(d)
    assert len(raw_d) == 17
    assert decode_dec128(raw_d, 0) == d
    assert decode_dec128(raw_d, 0).to_decimal() == Decimal("-12345.678901")

    raw_grp = encode_group_header(25, 4)
    assert decode_group_header(raw_grp, 0) == (25, 4, 4)

    raw_vs = encode_var_str("xynthex")
    assert decode_var_str(raw_vs, 0) == ("xynthex", 9)

    raw_ascii = encode_fixed_ascii("XYZ-USDC", 32)
    assert len(raw_ascii) == 32
    assert decode_fixed_ascii(raw_ascii, 0, 32) == "XYZ-USDC"
