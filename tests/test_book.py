# SPDX-License-Identifier: MIT
"""Tests for LocalBook L2/L3 order queue tracking across WS, REST, and SBE."""

from __future__ import annotations

import pytest

from xynthex import (
    BookPriceLevel,
    BookQueueOrder,
    LocalBook,
    OrderQueuePosition,
    ProtocolError,
    Side,
)
from xynthex.errors import CodecError
from xynthex.sbe.md import BookDelta, BookLevel, BookOrder, BookOrders, BookSnapshot


def test_local_book_ws_multipart_snapshot_delta_and_find_order() -> None:
    book = LocalBook(instrument=42)
    assert book.instrument == 42
    initial_seq = book.inst_seq
    assert initial_seq is None
    initial_bids = book.bids
    initial_asks = book.asks
    assert initial_bids == ()
    assert initial_asks == ()
    assert book.find_order(5001) is None

    # Multi-part WS bookSnapshot (part 0 + part 1).
    applied0 = book.apply_ws(
        {
            "type": "bookSnapshot",
            "feedSeq": "10",
            "releaseT": "1000",
            "instrument": 42,
            "instSeq": "5",
            "part": 0,
            "lastPart": False,
            "levels": [
                {
                    "side": "bid",
                    "price": "3000",
                    "qty": "15",
                    "orders": [
                        {"orderId": "101", "qty": "5"},
                        {"orderId": "102", "qty": "7"},
                        {"orderId": "103", "qty": "3"},
                    ],
                },
            ],
        }
    )
    assert applied0 is False
    pending_seq = book.inst_seq
    assert pending_seq is None

    applied1 = book.apply_ws(
        {
            "type": "bookSnapshot",
            "feedSeq": "10",
            "releaseT": "1000",
            "instrument": 42,
            "instSeq": "5",
            "part": 1,
            "lastPart": True,
            "levels": [
                {
                    "side": "bid",
                    "price": "3001",
                    "qty": "4",
                    "orders": [{"orderId": "104", "qty": "4"}],
                },
                {
                    "side": "ask",
                    "price": "3005",
                    "qty": "8",
                    "orders": [
                        {"orderId": "201", "qty": "2"},
                        {"orderId": "202", "qty": "6"},
                    ],
                },
            ],
        }
    )
    assert applied1 is True
    assert book.inst_seq == 5
    assert book.feed_seq == 10
    assert book.release_t == 1000
    assert [lvl.price for lvl in book.bids] == [3001, 3000]
    assert [lvl.price for lvl in book.asks] == [3005]
    assert book.best_bid == BookPriceLevel(
        side=Side.BUY,
        price=3001,
        qty=4,
        orders=(BookQueueOrder(order_id=104, qty=4),),
    )

    # Queue positions at bid 3000: 101 (pos 0, ahead 0), 102 (pos 1, ahead 5), 103 (pos 2, ahead 12)
    assert book.find_order(101) == OrderQueuePosition(
        order_id=101, side=Side.BUY, price=3000, qty=5, position=0, lots_ahead=0
    )
    assert book.find_order(102) == OrderQueuePosition(
        order_id=102, side=Side.BUY, price=3000, qty=7, position=1, lots_ahead=5
    )
    assert book.find_order(103) == OrderQueuePosition(
        order_id=103, side=Side.BUY, price=3000, qty=3, position=2, lots_ahead=12
    )
    assert book.find_order(202) == OrderQueuePosition(
        order_id=202, side=Side.SELL, price=3005, qty=6, position=1, lots_ahead=2
    )

    # Stale delta (instSeq <= 5) is ignored.
    assert (
        book.apply_ws(
            {
                "type": "bookDelta",
                "feedSeq": "10",
                "releaseT": "1000",
                "instrument": 42,
                "instSeq": "5",
                "levels": [{"side": "bid", "price": "3001", "qty": "0", "orders": []}],
            }
        )
        is False
    )
    assert book.find_order(104) is not None

    # Delta: iceberg 101 refills to back of queue at 3000, and bid 3001 empties.
    assert (
        book.apply_ws(
            {
                "type": "bookDelta",
                "feedSeq": "11",
                "releaseT": "2000",
                "instrument": 42,
                "instSeq": "6",
                "levels": [
                    {"side": "bid", "price": "3001", "qty": "0", "orders": []},
                    {
                        "side": "bid",
                        "price": "3000",
                        "qty": "12",
                        "orders": [
                            {"orderId": "102", "qty": "7"},
                            {"orderId": "103", "qty": "3"},
                            {"orderId": "101", "qty": "2"},
                        ],
                    },
                ],
            }
        )
        is True
    )
    assert book.inst_seq == 6
    assert book.find_order(104) is None
    assert book.best_bid is not None
    assert book.best_bid.price == 3000
    assert book.find_order(101) == OrderQueuePosition(
        order_id=101, side=Side.BUY, price=3000, qty=2, position=2, lots_ahead=10
    )
    assert book.find_order(102) == OrderQueuePosition(
        order_id=102, side=Side.BUY, price=3000, qty=7, position=0, lots_ahead=0
    )


def test_local_book_rest_apply() -> None:
    book = LocalBook(instrument=7)
    resp = {
        "feedSeq": "20",
        "releaseT": "5000",
        "book": {
            "type": "bookSnapshot",
            "feedSeq": "20",
            "releaseT": "5000",
            "instrument": 7,
            "instSeq": "9",
            "part": 0,
            "lastPart": True,
            "levels": [
                {
                    "side": "ask",
                    "price": "500",
                    "qty": "10",
                    "orders": [
                        {"orderId": "901", "qty": "4"},
                        {"orderId": "902", "qty": "6"},
                    ],
                }
            ],
        },
    }
    assert book.apply_rest(resp) is True
    assert book.inst_seq == 9
    assert book.find_order(902) == OrderQueuePosition(
        order_id=902, side=Side.SELL, price=500, qty=6, position=1, lots_ahead=4
    )


def test_local_book_sbe_snapshot_delta_and_multipart_book_orders() -> None:
    book = LocalBook(instrument=1)

    # Multi-part SBE BookSnapshot.
    assert (
        book.apply_sbe(
            BookSnapshot(
                feed_seq=1,
                release_t=100,
                instrument=1,
                inst_seq=10,
                part=0,
                last_part=False,
                levels=(BookLevel(side=0, price=10_000, qty=30),),
            )
        )
        is False
    )
    assert (
        book.apply_sbe(
            BookSnapshot(
                feed_seq=1,
                release_t=100,
                instrument=1,
                inst_seq=10,
                part=1,
                last_part=True,
                levels=(BookLevel(side=1, price=10_010, qty=20),),
            )
        )
        is True
    )
    assert book.inst_seq == 10
    best_bid = book.best_bid
    assert best_bid is not None
    assert best_bid.qty == 30
    best_ask = book.best_ask
    assert best_ask is not None
    assert best_ask.qty == 20

    # Multi-part SBE BookOrders for inst_seq=10.
    assert (
        book.apply_sbe(
            BookOrders(
                feed_seq=1,
                release_t=100,
                instrument=1,
                inst_seq=10,
                part=0,
                last_part=False,
                orders=(
                    BookOrder(side=0, price=10_000, order_id=1001, qty=10),
                    BookOrder(side=0, price=10_000, order_id=1002, qty=20),
                ),
            )
        )
        is False
    )
    assert book.find_order(1002) is None

    assert (
        book.apply_sbe(
            BookOrders(
                feed_seq=1,
                release_t=100,
                instrument=1,
                inst_seq=10,
                part=1,
                last_part=True,
                orders=(BookOrder(side=1, price=10_010, order_id=2001, qty=20),),
            )
        )
        is True
    )
    assert book.find_order(1001) == OrderQueuePosition(
        order_id=1001, side=Side.BUY, price=10_000, qty=10, position=0, lots_ahead=0
    )
    assert book.find_order(1002) == OrderQueuePosition(
        order_id=1002, side=Side.BUY, price=10_000, qty=20, position=1, lots_ahead=10
    )
    assert book.find_order(2001) == OrderQueuePosition(
        order_id=2001, side=Side.SELL, price=10_010, qty=20, position=0, lots_ahead=0
    )

    # SBE BookDelta removes ask 10_010 and updates bid 10_000 to 25.
    assert (
        book.apply_sbe(
            BookDelta(
                feed_seq=2,
                release_t=200,
                instrument=1,
                inst_seq=11,
                part=0,
                last_part=True,
                levels=(
                    BookLevel(side=1, price=10_010, qty=0),
                    BookLevel(side=0, price=10_000, qty=25),
                ),
            )
        )
        is True
    )
    asks_after = book.asks
    assert asks_after == ()
    assert book.find_order(2001) is None

    # SBE BookOrders for inst_seq=11 replaces bid 10_000 queue.
    assert (
        book.apply_sbe(
            BookOrders(
                feed_seq=2,
                release_t=200,
                instrument=1,
                inst_seq=11,
                part=0,
                last_part=True,
                orders=(
                    BookOrder(side=0, price=10_000, order_id=1002, qty=20),
                    BookOrder(side=0, price=10_000, order_id=1003, qty=5),
                ),
            )
        )
        is True
    )
    assert book.find_order(1001) is None
    assert book.find_order(1002) == OrderQueuePosition(
        order_id=1002, side=Side.BUY, price=10_000, qty=20, position=0, lots_ahead=0
    )
    assert book.find_order(1003) == OrderQueuePosition(
        order_id=1003, side=Side.BUY, price=10_000, qty=5, position=1, lots_ahead=20
    )

    # Stale SBE BookOrders (inst_seq < 11) is ignored.
    assert (
        book.apply_sbe(
            BookOrders(
                feed_seq=1,
                release_t=100,
                instrument=1,
                inst_seq=10,
                part=0,
                last_part=True,
                orders=(BookOrder(side=0, price=10_000, order_id=9999, qty=1),),
            )
        )
        is False
    )
    assert book.find_order(9999) is None


def test_local_book_validation_errors() -> None:
    book = LocalBook(instrument=1)
    with pytest.raises(ProtocolError):
        book.apply_ws(
            {
                "type": "bookSnapshot",
                "instrument": 2,
                "instSeq": "1",
                "levels": [],
            }
        )
    with pytest.raises(ProtocolError):
        book.apply_sbe(
            BookOrders(
                feed_seq=1,
                release_t=1,
                instrument=2,
                inst_seq=1,
                part=0,
                last_part=True,
                orders=(),
            )
        )
    with pytest.raises(CodecError):
        book.apply_ws(
            {
                "type": "bookSnapshot",
                "instrument": 1,
                "instSeq": "1",
                "levels": [{"side": "mid", "price": "1", "qty": "1"}],
            }
        )
    with pytest.raises(CodecError):
        LocalBook(instrument=-1)
