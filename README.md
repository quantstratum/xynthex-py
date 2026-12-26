<!-- SPDX-License-Identifier: MIT -->

[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![PyPI](https://img.shields.io/pypi/v/xynthex)](https://pypi.org/project/xynthex/)
[![Release](https://img.shields.io/github/v/release/quantstratum/xynthex-py)](https://github.com/quantstratum/xynthex-py/releases)
[![Xynthex Server](https://img.shields.io/badge/xynthex%20server-v1.2.37-purple)](https://github.com/quantstratum/xynthex/releases/tag/v1.2.37)
[![Python](https://img.shields.io/badge/python-3.13%2B-blue.svg)](./pyproject.toml)
[![Stars](https://img.shields.io/github/stars/quantstratum/xynthex-py.svg)](https://github.com/quantstratum/xynthex-py/stargazers)
[![Issues](https://img.shields.io/github/issues/quantstratum/xynthex-py.svg)](https://github.com/quantstratum/xynthex-py/issues)
[![PRs](https://img.shields.io/github/issues-pr/quantstratum/xynthex-py.svg)](https://github.com/quantstratum/xynthex-py/pulls)
[![Live Exchange](https://img.shields.io/badge/live-xynthex.quantstratum.com-brightgreen)](https://xynthex.quantstratum.com)

# xynthex-py

Official wire-accurate async Python client library for [Xynthex](https://github.com/quantstratum/xynthex), the deterministic multi-instrument exchange simulator and live trading laboratory by QuantStratum.

`xynthex` implements all five Xynthex gateway protocols in strictly typed async Python (`>=3.13`) with exact `int`, `Decimal`, and `Dec128` arithmetic (zero `float` usage for prices, quantities, marks, or cash balances). Authenticate with a single unified Ed25519 API key from [xynthex.quantstratum.com](https://xynthex.quantstratum.com) across REST, WebSocket, FIX 4.4, SBE Order Entry (FIXP), and SBE Market Data.

## Server Compatibility

The target Xynthex server version is pinned in [`XYNTHEX_VERSION`](./XYNTHEX_VERSION) and exposed via `xynthex.XYNTHEX_SERVER_VERSION`.

| `xynthex` (PyPI) | Xynthex Server | OpenAPI | SBE Schema | FIX 4.4 |
|---|---|---|---|---|
| `0.6.x` | `1.2.37` | `1.2.37` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.5.x` | `1.2.20` | `1.2.20` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.4.x` | `1.2.12` | `1.2.12` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.3.x` | `1.2.1` | `1.2.1` (23 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.2.x` | `1.1.4` | `1.1.4` (20 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.1.x` | `1.0.12` to `1.0.13` | `1.0.12` (14 paths) | `22617` v3 / FIXP `2748` v0 | `FIX.4.4` |

## Key Features

- **All Five Async TLS Gateways in One Package**:
  - **REST API** (`RestClient`): Market data, run history (`run`, `runs(before=..., limit=...)`), instrument definitions, order books, trades, OHLCV candles, index series, marks, funding, equity, account summary (`account`, including `AccountAnswer.previousRun`, `SettledRow.atRunStart`, and `ClosedTotals` via `collateral.closed`), paginated & filtered positions with optional Greeks (`positions`, `position`), full order entry (`place_order(instrument=..., symbol=...)`, `orders`, `order_by_id`, `replace_order_by_id`, `cancel_order_by_id`, `order_by_client_id`, `replace_order_by_client_id`, `cancel_order_by_client_id`, `mass_cancel_orders`), conditional triggers (`place_trigger`, `cancel_trigger`), fills (`fills(from_seq=..., limit=..., adl=..., run_id=...)`), session management (`session`, `close_session`), and public `/auth/config` discovery.
  - **WebSocket** (`WsClient`): Multiplexed JSON streaming over WSS for L2 book snapshots and deltas, trades, reference data, definitions, account updates (including `ClosedTotals` via `collateral.closed` on `collateral` and `accountSnapshot`), session takeover (`open_session(..., takeover=True)` / `sessionClosed` `"takenOver"`), order entry (including `postOnly` and `reduceOnly`), mass cancel (`massCancel`, `massCancelReport`, `massCancelRejected`), conditional triggers, and report replay.
  - **FIX 4.4 Order Entry** (`FixClient`): Full tag-value codec and async TLS client with dynamic `SenderCompID` (`ACC<account_id>`), `HeartBtInt (108)` validation, cancel-on-disconnect (`20001`), order entry/cancel/replace with `ExecInst (18)` (`"6"`, `"E"`, `"6 E"`) and `OcoGroup (20021)`, mass cancel (`OrderMassCancelRequest (q)` and `OrderMassCancelReport (r)`), security list, and account report replay (`U1`/`U2`).
  - **SBE Order Entry / FIXP** (`SbeOeClient`): Low-latency binary order management over TLS using 6-byte big-endian SOFH (`0xEB50`), FIXP session layer (Schema `2748` v0, Templates `1..18`), and SBE-OE application messages (Schema `22617` v4, Templates `100..130`, including `NewOrder.exec_inst`, `MassCancel (107)`, and `MassCancelReport (130)`).
  - **SBE Market Data** (`SbeMdClient`): Low-latency binary market-data feed over TLS using 4-byte little-endian length-prefixed framing and SBE-MD messages (Schema `22617` v4, Templates `1..24`).
- **Exact `int`, `Decimal`, and `Dec128` Numeric Model**:
  - Zero binary floating-point loss anywhere on the wire or in client state.
  - JSON decoders in REST and WebSocket parse decimal numbers directly with `parse_float=Decimal`, while `u64`/`u128` identifiers, ticks, and lots are serialized as exact strings.
  - FIX 4.4 formats prices with `format(value, "f")` (never scientific notation) and parses tags into `int` or `Decimal`.
  - SBE codecs preserve exact 128-bit unsigned ticks (`Ticks128`), 128-bit signed quanta (`Quanta128`), and 17-byte scaled decimals (`Dec128`).
- **Strict Static Typing & PEP 561 Compliance**:
  - Ships with `py.typed` and passes `mypy --strict` (`disallow_any_generics`, `no_implicit_reexport`, `warn_unreachable`, `warn_unused_ignores`).
  - Typed dataclasses for FIX messages, FIXP session frames, SBE-MD feed events, SBE-OE order/trigger reports, and `AuthConfig`.
- **Unified S1 Reason Codes, Cancel Reasons & Exception Hierarchy**:
  - Complete `ReasonCode` (`IntEnum`) covering all 35 Xynthex S1 reason codes (`0..34`, including `PostOnlyWouldCross`, `ReduceOnlyWouldIncrease`, and `ReasonCode.UNKNOWN_POSITION`) with canonical PascalCase `.wire_name` lookup.
  - Complete `CancelReason` (`IntEnum`, `0..12`, including `CancelReason.EXPIRED` and `CancelReason.PRICE_BAND`).
  - Clean exception hierarchy rooted at `XynthexError`: `ApiError` (with optional `param` and `detail` fields), `ProtocolError`, `SessionError`, and `CodecError`.
- **Minimal Runtime Dependencies**:
  - Depends only on `httpx>=0.28.1` and `websockets>=15.0.1`.
  - The FIX 4.4, FIXP, SBE-OE, and SBE-MD wire codecs and async TLS transports are implemented purely with the Python standard library (`asyncio`, `ssl`, `struct`).

## Architecture

```mermaid
flowchart LR
    Strategy["Trading Strategy / Bot\n(async Python 3.13+)"] --> REST["RestClient\nHTTPS /api/v1/* & /auth/config"]
    Strategy --> WS["WsClient\nWSS /ws (JSON)"]
    Strategy --> FIX["FixClient\nFIX 4.4 over TLS :9878"]
    Strategy --> SBEOE["SbeOeClient\nSOFH + FIXP + SBE-OE TLS :9879"]
    Strategy --> SBEMD["SbeMdClient\n4B LE + SBE-MD TLS :9880"]

    REST --> Edge["xynthex.quantstratum.com\nTLS Edge Proxy"]
    WS --> Edge
    FIX --> Edge
    SBEOE --> Edge
    SBEMD --> Edge

    Edge --> Auth["xynthex-auth\n/auth/config & Ed25519 Keys"]
    Edge --> Serve["xynthex serve\nDeterministic Venue Core"]
```

## Modules

| Module | Role | Key Exports |
|---|---|---|
| `xynthex.types` | Default endpoints, exact `Dec128`, S1 `ReasonCode` (`0..34`), wire enums, and `AuthConfig` | `Dec128`, `ReasonCode`, `EXEC_INST_POST_ONLY`, `EXEC_INST_REDUCE_ONLY`, `Side`, `OrdType`, `Tif`, `MassCancelScope`, `MassCancelSide`, `MassCancelOutcome`, `CancelReason`, `AuthConfig` |
| `xynthex.errors` | Typed exception hierarchy for HTTP, session, protocol, and codec failures | `XynthexError`, `ApiError`, `ProtocolError`, `SessionError`, `CodecError` |
| `xynthex.rest` | Async REST client over `httpx.AsyncClient` with `Decimal` JSON decoding, run history (`runs`), account (`previousRun`, `SettledRow.atRunStart`, `ClosedTotals` via `collateral.closed`), positions, order entry (`symbol`/`instrument`), mass cancel, triggers, fills (`adl`, `run_id`), and session management | `RestClient` |
| `xynthex.ws` | Async WebSocket client and compact JSON frame builders with 64 KiB frame validation | `WsClient`, `build_hello`, `build_subscribe`, `build_new_order`, `build_mass_cancel`, `build_place_trigger` |
| `xynthex.fix` | Async FIX 4.4 TLS client, `BodyLength`/`CheckSum` codec, and typed message parsers | `FixClient`, `FixMessage`, `FixLogonAck`, `FixExecutionReport`, `FixMassCancelReport`, `encode_fix_message`, `decode_fix_message` |
| `xynthex.sbe.codec` | Low-level SOFH, 4B LE framing, 8B SBE header, repeating groups, `Ticks128`, `Quanta128`, and `Dec128` | `SbeHeader`, `encode_sofh`, `decode_sofh`, `encode_md_frame`, `decode_md_frame`, `encode_dec128`, `decode_dec128` |
| `xynthex.sbe.fixp` | FIXP session layer codecs (Schema `2748` v0, Templates `1..18`) | `Negotiate`, `NegotiationResponse`, `Establish`, `EstablishmentAck`, `Terminate`, `UnsequencedHeartbeat` |
| `xynthex.sbe.md` | SBE Market Data codecs (Schema `22617` v4, Templates `1..24`) and async TLS client | `SbeMdClient`, `MdLogon`, `MdLogonAck`, `Subscribe`, `BookSnapshot`, `BookDelta`, `Trade`, `Mark`, `RefSnapshot` |
| `xynthex.sbe.oe` | SBE Order Entry codecs (Schema `22617` v4, Templates `100..130`) and async FIXP/TLS client | `SbeOeClient`, `Credentials`, `NewOrder`, `CancelOrder`, `ReplaceOrder`, `MassCancel`, `MassCancelReport`, `PlaceTrigger`, `OrderAccepted`, `Fill` |

## Live Public Instance & Endpoints

A public Xynthex venue is hosted at **[https://xynthex.quantstratum.com](https://xynthex.quantstratum.com)**. Sign in with Google OIDC or create a 24-hour guest account in the web terminal to issue a unified Ed25519 API key.

| Gateway / Endpoint | Default Target | Transport & Framing | Authentication | Frame Limit |
|---|---|---|---|---|
| **Auth Discovery** | `https://xynthex.quantstratum.com/auth/config` | HTTPS JSON (`GET`) | Public (none) | Standard HTTP |
| **REST API** | `https://xynthex.quantstratum.com/api/v1/*` | HTTPS JSON (`httpx.AsyncClient`) | `Authorization: Bearer <token>` (`/status` & `/openapi.json` public) | Standard HTTP |
| **WebSocket** | `wss://xynthex.quantstratum.com/ws` | WSS UTF-8 JSON (`websockets`) | `hello` frame with `token` within 5 s | `65,536` B client frame |
| **FIX 4.4** | `xynthex.quantstratum.com:9878` | FIX 4.4 over TLS (`SOH` `0x01`, tags `8`/`9`/`10`) | `SenderCompID=ACC<id>`, `Username (553)=<id>`, `Password (554)=<token>` | `BodyLength (9)` framed |
| **SBE Order Entry** | `xynthex.quantstratum.com:9879` | TLS + 6B BE SOFH (`0xEB50`) + FIXP (`2748` v0) + SBE (`22617` v4) | SBE `Credentials (100)` inside FIXP `Negotiate` & `Establish` | `4,096` B SOFH frame |
| **SBE Market Data** | `xynthex.quantstratum.com:9880` | TLS + 4B LE length prefix + SBE (`22617` v4) | `MdLogon (1)` with `token` within 5 s | `65,536` B payload |

## Exact Units & Wire Numeric Model

Xynthex executes on deterministic integer units with zero IEEE-754 floating-point arithmetic in the matching engine. `xynthex-py` preserves this exactness across every protocol:

- **Ticks (`u128` / `Ticks128`)**: Integer price ticks on the instrument's tick grid. Sent as decimal strings in WebSocket JSON (`price`, `level`) and as 16-byte little-endian `(lo: u64, hi: u64)` in SBE.
- **Lots (`u64`)**: Integer order and fill quantities. Sent as decimal strings in WebSocket JSON (`qty`), positive integers in FIX (`OrderQty (38)`), and little-endian `u64` in SBE.
- **Cash & Base Quanta (`i128` / `Quanta128`)**: Signed 128-bit integer cash and base-asset balances. Encoded as 16-byte little-endian `(lo: u64, hi: i64)` in SBE. The venue communicates `cash_decimals` and `xyz_quantum` on logon (`FixLogonAck`, `MdLogonAck`, and `SessionInfo`).
- **Scaled Decimals (`Dec128`)**: Exact 128-bit signed scaled decimal matching Xynthex SBE `Dec128` (17 bytes little-endian: `lo: u64`, `hi: i64`, `scale: u8`), representing `((hi << 64) | lo) * 10^(-scale)`. Convert losslessly with `Dec128.to_decimal()` and `Dec128.from_decimal(Decimal(...))`.
- **FIX & JSON Decimals**: FIX price fields (`Price (44)`, `StopPx (99)`) accept `Decimal | int` and are formatted without exponent notation via `format_fix_decimal`. REST and WebSocket JSON decoders pass `parse_float=Decimal` to `json.loads`.

## Installation

Requires Python 3.13 or newer.

```sh
# With pip
pip install xynthex

# With uv
uv add xynthex
```

For local development from a repository checkout:

```sh
uv sync
make pre-push
```

## Quick Start

Set your API token (and numeric `account_id` for FIX 4.4 and SBE-OE) from [xynthex.quantstratum.com](https://xynthex.quantstratum.com).

### 1. REST API & Endpoint Discovery

```python
import asyncio
from xynthex import RestClient


async def main() -> None:
    async with RestClient(token="your-api-token") as client:
        config = await client.auth_config()
        status = await client.status()
        instruments = await client.instruments(status="active")
        first_id = int(instruments["instruments"][0]["instrument"])
        book = await client.book(first_id)
        print(config.fix_endpoint, status["phase"], len(book["book"]["levels"]))


asyncio.run(main())
```

### 2. WebSocket (Market Data & Order Entry)

```python
import asyncio
from xynthex import WsClient


async def main() -> None:
    async with WsClient(token="your-api-token") as ws:
        welcome = await ws.connect()
        print("connected:", welcome["type"])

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
        print("logon:", logon_ack.raw.msg_type, "cash_decimals:", logon_ack.cash_decimals)

        await fix.new_order_single(
            cl_ord_id=1001,
            symbol="XYZ-USDC",
            side="1",
            order_qty=10,
            ord_type="2",
            price=Decimal("100.00"),
            time_in_force="1",
        )
        report = await fix.read_parsed_message()
        print("report:", report)
        await fix.logout(text="done")


asyncio.run(main())
```

### 4. SBE Market Data

```python
import asyncio
from xynthex import MdScope, SbeMdClient


async def main() -> None:
    async with SbeMdClient(token="your-api-token") as md:
        ack = await md.connect()
        print("feed:", ack.feed, "xyz_quantum:", ack.xyz_quantum.to_decimal())

        await md.subscribe(request_id=1, scope=MdScope.INSTRUMENTS, instruments=[1])
        async for msg in md:
            print(type(msg).__name__, msg)
            break


asyncio.run(main())
```

### 5. SBE Order Entry (FIXP)

```python
import asyncio
from xynthex import CodMode, OrdType, SbeOeClient, Side, Tif


async def main() -> None:
    async with SbeOeClient(
        account_id=42,
        token="your-api-token",
        cod=CodMode.ACCOUNT_DEFAULT,
    ) as oe:
        ack = await oe.connect()
        print("established next_seq_no:", ack.next_seq_no)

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
        print(type(msg).__name__, msg)
        await oe.terminate(reason="done")


asyncio.run(main())
```

## Repository Layout

```text
xynthex-py/
├── src/
│   └── xynthex/
│       ├── __init__.py       # Top-level public API exports
│       ├── py.typed          # PEP 561 typed package marker
│       ├── errors.py         # XynthexError hierarchy (Api, Protocol, Session, Codec)
│       ├── types.py          # Dec128, ReasonCode (0..34), wire enums, AuthConfig
│       ├── rest.py           # Async REST client (/api/v1/* and /auth/config)
│       ├── ws.py             # Async WebSocket client and JSON frame builders (/ws)
│       ├── fix.py            # Async FIX 4.4 TLS client and SOH tag-value codec (:9878)
│       └── sbe/
│           ├── __init__.py   # SBE subpackage exports
│           ├── codec.py      # SOFH, 4B LE framing, SBE header, Ticks128, Quanta128, Dec128
│           ├── fixp.py       # FIXP session codecs (Schema 2748 v0, Templates 1..18)
│           ├── md.py         # SBE-MD codecs (Schema 22617 v4, Templates 1..24) + SbeMdClient
│           └── oe.py         # SBE-OE codecs (Schema 22617 v4, Templates 100..130) + SbeOeClient
├── tests/                    # Wire-accurate unit tests across all five protocols
├── rules/
│   └── global_rules.md       # Project engineering and typing rules
├── Makefile                  # sync, fmt, fmt-check, lint, typecheck, test, pre-push
├── pyproject.toml            # Hatchling build, ruff, mypy strict, and pytest configuration
└── LICENSE                   # MIT license
```

## Building & Verification

Run the full local quality gate before pushing:

```sh
make pre-push
```

`make pre-push` runs:

1. `uv run ruff format --check src tests`
2. `uv run ruff check src tests`
3. `uv run mypy src tests` (strict mode)
4. `uv run pytest`

To build wheel and source distributions locally:

```sh
uv build
```

## Documentation

- [Xynthex Venue Repository](https://github.com/quantstratum/xynthex)
- [Xynthex Live Trading Terminal](https://xynthex.quantstratum.com)
- [Xynthex User Guide & Quick Start](https://github.com/quantstratum/xynthex/blob/main/docs/user/quick-start.md)
- [Public Accounts & Unified Ed25519 Auth](https://github.com/quantstratum/xynthex/blob/main/docs/design/public-accounts.md)
- [PyPI Package (`xynthex`)](https://pypi.org/project/xynthex/)

## License

MIT; see [LICENSE](./LICENSE).

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** https://github.com/quantstratum/xynthex-py
- **PyPI:** https://pypi.org/project/xynthex/
- **Web:** https://quantstratum.com
