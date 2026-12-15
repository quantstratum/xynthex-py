# SPDX-License-Identifier: MIT
"""Tests for FIX 4.4 codec, message parsing, and async FixClient."""

from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from xynthex.errors import CodecError
from xynthex.fix import (
    FixAccountReportStatus,
    FixBusinessMessageReject,
    FixClient,
    FixExecutionReport,
    FixHeartbeat,
    FixLiquidationReport,
    FixLogonAck,
    FixLogout,
    FixOrderCancelReject,
    FixReject,
    FixSecurityList,
    FixSecurityStatus,
    FixTestRequest,
    compute_checksum,
    decode_fix_message,
    encode_fix_message,
    parse_fix_message,
    read_fix_frame,
)


def test_fix_encode_decode_body_length_and_checksum() -> None:
    raw = encode_fix_message(
        msg_type="A",
        seq_num=1,
        sender_comp_id="ACC42",
        sending_time="20261215-06:00:00.000",
        body_fields=[(98, "0"), (108, "30"), (141, "Y"), (553, "42"), (554, "tok")],
    )
    assert raw.startswith(b"8=FIX.4.4\x019=")
    assert raw.endswith(b"\x01")
    decoded = decode_fix_message(raw)
    assert decoded.msg_type == "A"
    assert decoded.seq_num == 1
    assert decoded.get(49) == "ACC42"
    assert decoded.get(56) == "XYNTHEX"
    assert decoded.get(553) == "42"
    assert decoded.get(554) == "tok"

    # Corrupt checksum must fail.
    bad_cs = raw[:-4] + b"999\x01"
    if compute_checksum(raw[:-7]) == "999":
        bad_cs = raw[:-4] + b"000\x01"
    with pytest.raises(CodecError):
        decode_fix_message(bad_cs)


def test_fix_parse_all_server_message_types() -> None:
    def mk(msg_type: str, fields: list[tuple[int, str]]) -> object:
        raw = encode_fix_message(
            msg_type=msg_type,
            seq_num=1,
            sender_comp_id="XYNTHEX",
            target_comp_id="ACC42",
            sending_time="20261215-06:00:00.000",
            body_fields=fields,
        )
        return parse_fix_message(decode_fix_message(raw))

    logon = mk("A", [(108, "30"), (20017, "6"), (20018, "0.001")])
    assert isinstance(logon, FixLogonAck)
    assert logon.cash_decimals == 6
    assert logon.xyz_quantum == Decimal("0.001")

    assert isinstance(mk("5", [(58, "bye")]), FixLogout)
    assert isinstance(mk("0", [(112, "ping")]), FixHeartbeat)
    assert isinstance(mk("1", [(112, "ping")]), FixTestRequest)
    assert isinstance(mk("3", [(45, "2"), (58, "bad")]), FixReject)

    er = mk(
        "8",
        [
            (37, "9001"),
            (11, "1001"),
            (17, "ex1"),
            (150, "0"),
            (39, "0"),
            (55, "XYZ-USDC"),
            (54, "1"),
            (151, "10"),
            (14, "0"),
            (44, "100.50"),
        ],
    )
    assert isinstance(er, FixExecutionReport)
    assert er.price == Decimal("100.50")
    assert er.leaves_qty == 10

    assert isinstance(
        mk("9", [(37, "9001"), (11, "1002"), (41, "1001"), (102, "1")]), FixOrderCancelReject
    )
    assert isinstance(
        mk("j", [(372, "D"), (380, "3"), (58, "unsupported")]), FixBusinessMessageReject
    )
    sec_list = mk("y", [(320, "r1"), (322, "resp1"), (55, "XYZ-USDC"), (55, "XYZ-PERP")])
    assert isinstance(sec_list, FixSecurityList)
    assert sec_list.symbols == ("XYZ-USDC", "XYZ-PERP")
    assert isinstance(mk("f", [(55, "XYZ-USDC"), (48, "1"), (326, "17")]), FixSecurityStatus)
    assert isinstance(mk("U2", [(20003, "ar1"), (58, "done")]), FixAccountReportStatus)
    assert isinstance(mk("U3", [(58, "liquidating")]), FixLiquidationReport)


async def test_fix_client_loopback_session() -> None:
    received: list[str] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            frame = await read_fix_frame(reader)
            msg = decode_fix_message(frame)
            received.append(msg.msg_type)
            assert msg.get(49) == "ACC7"
            assert msg.get(553) == "7"
            assert msg.get(554) == "my-token"
            assert msg.get(20001) == "Y"
            ack = encode_fix_message(
                msg_type="A",
                seq_num=1,
                sender_comp_id="XYNTHEX",
                target_comp_id="ACC7",
                body_fields=[(98, "0"), (108, "30"), (20017, "6"), (20018, "0.001")],
            )
            writer.write(ack)
            await writer.drain()

            for _ in range(5):
                f = await read_fix_frame(reader)
                m = decode_fix_message(f)
                received.append(m.msg_type)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with (
        server,
        FixClient(
            account_id=7,
            token="my-token",
            host="127.0.0.1",
            port=port,
            ssl_context=False,
        ) as client,
    ):
        ack = await client.logon(heartbeat_int=30, cancel_on_disconnect=True)
        assert ack.cash_decimals == 6
        assert ack.xyz_quantum == Decimal("0.001")
        await client.new_order_single(
            cl_ord_id=101,
            symbol="XYZ-USDC",
            side="1",
            order_qty=5,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
        )
        await client.replace_order(
            cl_ord_id=102,
            orig_cl_ord_id=101,
            symbol="XYZ-USDC",
            side="1",
            order_qty=6,
            price=Decimal("100.10"),
        )
        await client.cancel_order(cl_ord_id=103, orig_cl_ord_id=102, side="1")
        await client.security_list_request(security_req_id="sl1")
        await client.account_report_request(req_id="ar1", from_account_seq=1)
    assert received == ["A", "D", "G", "F", "x", "U1"]
