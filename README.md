<!-- SPDX-License-Identifier: MIT -->

[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Python](https://img.shields.io/badge/python-3.13%2B-blue.svg)](./pyproject.toml)
[![CI](https://img.shields.io/github/actions/workflow/status/quantstratum/xynthex-py/ci.yml?branch=main)](https://github.com/quantstratum/xynthex-py/actions/workflows/ci.yml)
[![Typing](https://img.shields.io/badge/typing-strict%20mypy-brightgreen.svg)](./src/xynthex/py.typed)
[![Live Venue](https://img.shields.io/badge/live-xynthex.quantstratum.com-brightgreen)](https://xynthex.quantstratum.com)

# xynthex-py

Official wire-accurate async Python client library for [Xynthex](https://github.com/quantstratum/xynthex), the deterministic multi-instrument exchange simulator and live trading laboratory by QuantStratum.

`xynthex-py` implements every Xynthex gateway protocol in strictly typed async Python (`>=3.13`) with exact `int` and `Decimal` arithmetic (zero `float` usage for prices, quantities, or cash balances).

## Architecture

```mermaid
flowchart LR
    App["Trading Strategy / Bot\n(xynthex-py)"] --> REST["RestClient\n(HTTPS /api/v1/*)"]
    App --> WS["WsClient\n(WSS /ws)"]
    App --> FIX["FixClient\n(FIX 4.4 over TLS :9878)"]
    App --> SBEOE["SbeOeClient\n(SBE 1.0 / FIXP over TLS :9879)"]
    App --> SBEMD["SbeMdClient\n(SBE 1.0 MD over TLS :9880)"]
    REST --> Venue["xynthex.quantstratum.com"]
    WS --> Venue
    FIX --> Venue
    SBEOE --> Venue
    SBEMD --> Venue
```

## Supported Protocols

| Protocol | Client Class | Default Endpoint | Transport & Framing | Authentication |
|---|---|---|---|---|
| **REST API** | `RestClient` | `https://xynthex.quantstratum.com/api/v1` | HTTPS (`httpx.AsyncClient`), JSON | `Authorization: Bearer <token>` |
| **WebSocket** | `WsClient` | `wss://xynthex.quantstratum.com/ws` | WSS (`websockets`), JSON UTF-8 | `hello.token` within 5s |
| **FIX 4.4** | `FixClient` | `xynthex.quantstratum.com:9878` | FIX 4.4 over TLS (`SOH` `\x01`) | `Username (553)` + `Password (554)` |
| **SBE Order Entry** | `SbeOeClient` | `xynthex.quantstratum.com:9879` | SOFH (6B BE `0xEB50`) + FIXP (`2748` v0) + SBE (`22617` v3) | `Credentials (100)` in FIXP Negotiate & Establish |
| **SBE Market Data** | `SbeMdClient` | `xynthex.quantstratum.com:9880` | 4B LE length prefix + SBE (`22617` v3) | `MdLogon (1)` token within 5s |

## Installation

Requires Python 3.13 or newer.

```sh
# With uv
uv add xynthex

# With pip
pip install xynthex
```

For local development:

```sh
uv sync
make pre-push
```

## Quick Start

### 1. REST API

```python
import asyncio
from xynthex import RestClient


async def main() -> None:
    async with RestClient(token="your-api-token") as client:
        status = await client.status()
        instruments = await client.instruments(status="active")
        book = await client.book(instruments["instruments"][0]["instrument"])
        print(status["phase"], len(book["book"]["bids"]))


asyncio.run(main())
```

### 2. WebSocket (Market Data & Order Entry)

```python
import asyncio
from xynthex import WsClient


async def main() -> None:
    async with WsClient(token="your-api-token") as ws:
        welcome = await ws.connect()
        await ws.subscribe(req_id=1, scope="instruments", instruments=[1])
        await ws.open_session(req_id=2, cod="accountDefault")
        await ws.new_order(
            req_id=10,
            cl_ord_id=1001,
            instrument=1,
            side="buy",
            qty=5,
            ord_type="limit",
            price=10000,
            tif="gtc",
        )
        async for msg in ws:
            print(msg["type"])
            break


asyncio.run(main())
```

### 3. FIX 4.4 Order Entry

```python
import asyncio
from decimal import Decimal
from xynthex import FixClient


async def main() -> None:
    async with FixClient(account_id=42, token="your-api-token") as fix:
        logon_ack = await fix.logon(heartbeat_int=30, cancel_on_disconnect=True)
        await fix.new_order_single(
            cl_ord_id=1001,
            symbol="XYZ-USDC",
            side="1",
            order_qty=10,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
        )
        report = await fix.read_message()
        print(logon_ack.msg_type, report.msg_type)


asyncio.run(main())
```

### 4. SBE Order Entry (FIXP)

```python
import asyncio
from xynthex import SbeOeClient, Side, OrdType, Tif


async def main() -> None:
    async with SbeOeClient(account_id=42, token="your-api-token") as oe:
        await oe.connect()
        await oe.new_order(
            cl_ord_id=1001,
            instrument=1,
            side=Side.BUY,
            qty=10,
            ord_type=OrdType.LIMIT,
            price=10000,
            tif=Tif.GTC,
        )
        msg = await oe.read_message()
        print(msg)


asyncio.run(main())
```

### 5. SBE Market Data

```python
import asyncio
from xynthex import SbeMdClient, MdScope


async def main() -> None:
    async with SbeMdClient(token="your-api-token") as md:
        ack = await md.connect()
        await md.subscribe(request_id=1, scope=MdScope.INSTRUMENTS, instruments=[1])
        msg = await md.read_message()
        print(ack.feed, msg)


asyncio.run(main())
```

## Repository Layout

```text
xynthex-py/
├── src/
│   └── xynthex/
│       ├── __init__.py       # Public exports
│       ├── py.typed          # PEP 561 marker
│       ├── errors.py         # Typed exception hierarchy
│       ├── types.py          # Dec128, ReasonCode (0..31), enums, dataclasses
│       ├── rest.py           # Async REST client (/api/v1/* + /auth/config)
│       ├── ws.py             # Async WebSocket client (/ws)
│       ├── fix.py            # Async FIX 4.4 client and codec (:9878)
│       └── sbe/
│           ├── __init__.py   # SBE exports
│           ├── codec.py      # SOFH, 4B LE framing, SBE header, composites
│           ├── fixp.py       # FIXP schema 2748 v0 templates (1..18)
│           ├── md.py         # SBE-MD schema 22617 v3 templates (1..24) + client
│           └── oe.py         # SBE-OE schema 22617 v3 templates (100..129) + client
├── tests/                    # Wire-accurate unit tests for all protocols
├── rules/
│   └── global_rules.md       # Project engineering rules
├── Makefile                  # fmt-check, lint, typecheck, test, pre-push
└── pyproject.toml            # Packaging, ruff, mypy strict, pytest config
```

## Verification

Run the full local quality gate before pushing:

```sh
make pre-push
```

`make pre-push` runs `ruff format --check`, `ruff check`, `mypy --strict`, and `pytest`.

## License

MIT; see [LICENSE](./LICENSE).

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** https://github.com/quantstratum/xynthex-py
- **Live Venue:** https://xynthex.quantstratum.com
- **Web:** https://quantstratum.com
