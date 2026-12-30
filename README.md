<!-- SPDX-License-Identifier: MIT -->

[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![PyPI](https://img.shields.io/pypi/v/xynthex)](https://pypi.org/project/xynthex/)
[![Release](https://img.shields.io/github/v/release/quantstratum/xynthex-py)](https://github.com/quantstratum/xynthex-py/releases)
[![Xynthex Server](https://img.shields.io/badge/xynthex%20server-v1.2.83-purple)](https://github.com/quantstratum/xynthex/releases/tag/v1.2.83)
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
| `0.11.x` | `1.2.83` | `1.2.83` (Iceberg `displayQty`, Book by Orders `?orders=true`) | `22617` v6 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`77`/`111`/`20021` |
| `0.10.x` | `1.2.80` | `1.2.80` (Option Greeks on marks & WS, `status.arbitrage`) | `22617` v5 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`77`/`20021` |
| `0.9.x` | `1.2.76` | `1.2.76` (25 trading + 12 auth paths + Hedge Mode) | `22617` v5 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`77`/`20021` |
| `0.8.x` | `1.2.62` | `1.2.62` (24 trading + 12 auth paths + Phase 2 composite actions) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.7.x` | `1.2.61` | `1.2.61` (24 trading + 12 auth paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.6.x` | `1.2.37` | `1.2.37` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.5.x` | `1.2.20` | `1.2.20` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.4.x` | `1.2.12` | `1.2.12` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.3.x` | `1.2.1` | `1.2.1` (23 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.2.x` | `1.1.4` | `1.1.4` (20 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.1.x` | `1.0.12` to `1.0.13` | `1.0.12` (14 paths) | `22617` v3 / FIXP `2748` v0 | `FIX.4.4` |

## Key Features

- **Account, Session & API Key Management (`AuthClient` & `bootstrap_guest`)**:
  - Full coverage of the Xynthex `/auth/*` API: `health`, `config`, `openapi`, `create_guest`, `logout`, `me`, `update_account`, `deposit` (exact integer quanta up to `10^15`), `list_api_keys`, `create_api_key`, `revoke_api_key`, and `gateway_token`.
  - Supports both in-memory `xynthex_session` cookie mode (captured from `Set-Cookie` on guest sign-in and refreshed on `gateway_token`, cleared on `logout`) and `account`-scoped API key Bearer mode.
  - One-call `bootstrap_guest()` helper that creates a temporary 24-hour guest account, optionally configures role and cancel-on-disconnect, deposits test funds, mints a scoped API key, and returns a `GuestSession` with a ready-to-use `RestClient`.
  - Automatic redaction of secret API key tokens, gateway tokens, and session cookies in `repr()`.
- **Composite Trading Actions (`xynthex.trading`)**:
  - Protocol-agnostic, exact-integer planners (`plan_close_position`, `plan_close_all`, `build_tp_sl_tickets`) plus symmetric async helpers for both REST (`RestTrading`) and WebSocket (`WsTrading`): `close_position`, `close_all_positions`, `cancel_all_orders`, `place_tp_sl`, `replace_triggers`, and opt-in `place_triggers_again`.
  - Automatic OCO rollback if leg 2 of a TP/SL pair is rejected, safe place-new-before-cancel-old trigger replacement, and multi-session cancel-all (single mass cancel for own session plus individual `orderId` cancels for other sessions).
- **All Five Async TLS Gateways in One Package**:
  - **REST API** (`RestClient`): Market data, run history (`run`, `runs(before=..., limit=...)`), instrument definitions, order books (`book(id, orders=True)` for level-3 queues), trades, OHLCV candles, index series, marks, funding, equity, account summary (`account`, including `AccountAnswer.previousRun`, `SettledRow.atRunStart`, and `ClosedTotals` via `collateral.closed`), paginated & filtered positions with optional Greeks (`positions`, `position`), full order entry (`place_order(instrument=..., symbol=..., display_qty=...)`, `orders`, `order_by_id`, `replace_order_by_id`, `cancel_order_by_id`, `order_by_client_id`, `replace_order_by_client_id`, `cancel_order_by_client_id`, `mass_cancel_orders`), conditional triggers (`place_trigger`, `cancel_trigger`), fills (`fills(from_seq=..., limit=..., adl=..., run_id=...)`), session management (`session`, `close_session`), and public `/auth/config` discovery.
  - **WebSocket** (`WsClient`): Multiplexed JSON streaming over WSS for L2 and L3 (book by orders via `subscribe(..., orders=True)`) book snapshots and deltas, trades, reference data, definitions, account updates (including `ClosedTotals` via `collateral.closed` on `collateral` and `accountSnapshot`), session takeover (`open_session(..., takeover=True)` / `sessionClosed` `"takenOver"`), order entry (including `postOnly`, `reduceOnly`, and iceberg `displayQty`), mass cancel (`massCancel`, `massCancelReport`, `massCancelRejected`), conditional triggers, and report replay.
  - **FIX 4.4 Order Entry** (`FixClient`): Full tag-value codec and async TLS client with dynamic `SenderCompID` (`ACC<account_id>`), `HeartBtInt (108)` validation, cancel-on-disconnect (`20001`), order entry/cancel/replace with `ExecInst (18)` (`"6"`, `"E"`, `"6 E"`), `MaxFloor (111)` for iceberg orders, and `OcoGroup (20021)`, mass cancel (`OrderMassCancelRequest (q)` and `OrderMassCancelReport (r)`), security list, and account report replay (`U1`/`U2`).
  - **SBE Order Entry / FIXP** (`SbeOeClient`): Low-latency binary order management over TLS using 6-byte big-endian SOFH (`0xEB50`), FIXP session layer (Schema `2748` v0, Templates `1..18`), and SBE-OE application messages (Schema `22617` v6, Templates `100..130`, including `NewOrder.display_qty`, `OrderAccepted.display_qty`, `NewOrder.exec_inst` hedge-leg bits, `positionSide` on v5 triggers/reports, `MassCancel (107)`, and `MassCancelReport (130)`).
  - **SBE Market Data** (`SbeMdClient`): Low-latency binary market-data feed over TLS using 4-byte little-endian length-prefixed framing and SBE-MD messages (Schema `22617` v6, Templates `1..25`, including `Subscribe.orders` and `BookOrders (25)`).
  - **Local Order Book (`LocalBook`)**: Exact-integer L2/L3 order book builder supporting WS `bookSnapshot`/`bookDelta`, REST `book()`, and SBE `BookSnapshot`/`BookDelta`/`BookOrders` (with multi-part reassembly and `instSeq` ordering), maintaining FIFO order queues per price level and providing `find_order(order_id)` for exact queue index and lots ahead.
- **Exact `int`, `Decimal`, and `Dec128` Numeric Model**:
  - Zero binary floating-point loss anywhere on the wire or in client state.
  - JSON decoders in REST and WebSocket parse decimal numbers directly with `parse_float=Decimal`, while `u64`/`u128` identifiers, ticks, and lots are serialized as exact strings.
  - FIX 4.4 formats prices with `format(value, "f")` (never scientific notation) and parses tags into `int` or `Decimal`.
  - SBE codecs preserve exact 128-bit unsigned ticks (`Ticks128`), 128-bit signed quanta (`Quanta128`), and 17-byte scaled decimals (`Dec128`).
- **Strict Static Typing & PEP 561 Compliance**:
  - Ships with `py.typed` and passes `mypy --strict` (`disallow_any_generics`, `no_implicit_reexport`, `warn_unreachable`, `warn_unused_ignores`).
  - Typed dataclasses for FIX messages, FIXP session frames, SBE-MD feed events, SBE-OE order/trigger reports, and `AuthConfig`.
- **Unified S1 Reason Codes, Cancel Reasons & Exception Hierarchy**:
  - Complete `ReasonCode` (`IntEnum`) covering all 37 Xynthex S1 reason codes (`0..36`, including `PostOnlyWouldCross`, `ReduceOnlyWouldIncrease`, `ReasonCode.UNKNOWN_POSITION`, `ReasonCode.POSITION_SIDE`, and `ReasonCode.INVALID_DISPLAY_QTY`) with canonical PascalCase `.wire_name` lookup.
  - Complete `CancelReason` (`IntEnum`, `0..12`, including `CancelReason.EXPIRED` and `CancelReason.PRICE_BAND`).
  - Clean exception hierarchy rooted at `XynthexError`: `ApiError` (with optional `param`, `detail`, and `retry_after` fields), `AuthError` (with `status_code`, `message`, and optional `retry_after`), `ProtocolError`, `SessionError`, `HeartbeatTimeoutError` (subclass of `SessionError`), and `CodecError`. Connection, TLS, HTTP upgrade, handshake timeout, and HTTP transport failures across `RestClient`, `AuthClient`, `WsClient`, `FixClient`, `SbeOeClient`, and `SbeMdClient` raise `SessionError` with the underlying exception preserved as `__cause__`, release any partial socket resources cleanly so the same client instance remains reusable for a later retry, and never wrap `asyncio.CancelledError`.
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
| `xynthex.types` | Default endpoints, exact `Dec128`, S1 `ReasonCode` (`0..36`), wire enums, and `AuthConfig` | `Dec128`, `ReasonCode`, `EXEC_INST_POST_ONLY`, `EXEC_INST_REDUCE_ONLY`, `Side`, `OrdType`, `Tif`, `MassCancelScope`, `MassCancelSide`, `MassCancelOutcome`, `CancelReason`, `AuthConfig` |
| `xynthex.book` | Local L2/L3 order book with FIFO queue tracking and `find_order` across WS, REST, and SBE | `LocalBook`, `BookPriceLevel`, `BookQueueOrder`, `OrderQueuePosition` |
| `xynthex.errors` | Typed exception hierarchy for HTTP, auth, session, protocol, and codec failures | `XynthexError`, `ApiError`, `AuthError`, `ProtocolError`, `SessionError`, `HeartbeatTimeoutError`, `CodecError` |
| `xynthex.auth` | Async account, session, deposit, and API key client (`/auth/*`) plus guest bootstrap | `AuthClient`, `bootstrap_guest`, `GuestSession`, `CreatedApiKey`, `ApiKeyRecord`, `DepositAccepted`, `GatewayToken`, `AccountRole`, `KeyScope`, `UserKind`, `MAX_DEPOSIT_QUANTA` |
| `xynthex.rest` | Async REST client over `httpx.AsyncClient` with `Decimal` JSON decoding, run history (`runs`), account (`previousRun`, `SettledRow.atRunStart`, `ClosedTotals` via `collateral.closed`), positions, order entry (`symbol`/`instrument`), mass cancel, triggers, fills (`adl`, `run_id`), and session management | `RestClient` |
| `xynthex.trading` | Pure order/TP-SL planners and Phase 2 composite trading actions over both REST and WebSocket | `RestTrading`, `WsTrading`, `plan_close_position`, `plan_close_all`, `build_tp_sl_tickets`, `TpSlRequest`, `TriggerTicket` |
| `xynthex.ws` | Async WebSocket client and compact JSON frame builders with 64 KiB frame validation | `WsClient`, `build_hello`, `build_subscribe`, `build_new_order`, `build_mass_cancel`, `build_place_trigger` |
| `xynthex.fix` | Async FIX 4.4 TLS client, `BodyLength`/`CheckSum` codec, and typed message parsers | `FixClient`, `FixMessage`, `FixLogonAck`, `FixExecutionReport`, `FixMassCancelReport`, `encode_fix_message`, `decode_fix_message` |
| `xynthex.sbe.codec` | Low-level SOFH, 4B LE framing, 8B SBE header, repeating groups, `Ticks128`, `Quanta128`, and `Dec128` | `SbeHeader`, `encode_sofh`, `decode_sofh`, `encode_md_frame`, `decode_md_frame`, `encode_dec128`, `decode_dec128` |
| `xynthex.sbe.fixp` | FIXP session layer codecs (Schema `2748` v0, Templates `1..18`) | `Negotiate`, `NegotiationResponse`, `Establish`, `EstablishmentAck`, `Terminate`, `UnsequencedHeartbeat` |
| `xynthex.sbe.md` | SBE Market Data codecs (Schema `22617` v6, Templates `1..25`) and async TLS client | `SbeMdClient`, `MdLogon`, `MdLogonAck`, `Subscribe`, `BookSnapshot`, `BookDelta`, `BookOrders`, `Trade`, `Mark`, `RefSnapshot` |
| `xynthex.sbe.oe` | SBE Order Entry codecs (Schema `22617` v6, Templates `100..130`) and async FIXP/TLS client | `SbeOeClient`, `Credentials`, `NewOrder`, `CancelOrder`, `ReplaceOrder`, `MassCancel`, `MassCancelReport`, `PlaceTrigger`, `OrderAccepted`, `Fill` |

## Live Public Instance & Endpoints

A public Xynthex venue is hosted at **[https://xynthex.quantstratum.com](https://xynthex.quantstratum.com)**. You can either bootstrap a temporary 24-hour guest account programmatically with `bootstrap_guest()` / `AuthClient.create_guest()`, or sign in with Google in a browser to manage a persistent account.

### Google Sign-In Flow (Persistent Accounts)

Google OIDC sign-in (`/auth/google/login` and `/auth/google/callback`) is browser-only because Google requires an interactive consent screen with PKCE:

1. Open [https://xynthex.quantstratum.com](https://xynthex.quantstratum.com) in your browser and sign in with Google.
2. In the account panel, create an Ed25519 API key with the `account` scope (plus `trade` if the same key will trade).
3. Pass that key to `AuthClient(api_key="...")` to manage your account, deposit test funds, and rotate or revoke keys from Python without needing a browser cookie.

### Web Action Parity (Phase 1 & Phase 2)

| Phase | Web Terminal Action | Endpoint / Protocol | `xynthex` Function / Method | Auth Mode |
|---|---|---|---|---|
| Phase 1 | Check auth service health | `GET /auth/health` | `AuthClient.health()` | Public |
| Phase 1 | Discover endpoints & sign-in options | `GET /auth/config` | `AuthClient.config()` / `RestClient.auth_config()` | Public |
| Phase 1 | Download auth OpenAPI schema | `GET /auth/openapi.json` | `AuthClient.openapi()` | Public |
| Phase 1 | Start 24-hour guest account | `POST /auth/guest` | `AuthClient.create_guest()` / `bootstrap_guest()` | Public (sets session cookie) |
| Phase 1 | Sign out (deletes guest account & revokes keys) | `POST /auth/logout` | `AuthClient.logout()` | Session cookie |
| Phase 1 | View signed-in profile & account ID | `GET /auth/me` | `AuthClient.me()` | Session or `account` key |
| Phase 1 | Change trading role / cancel-on-disconnect | `PATCH /auth/account` | `AuthClient.update_account(...)` | Session or `account` key |
| Phase 1 | Deposit test cash / base quanta | `POST /auth/deposit` | `AuthClient.deposit(cash=..., base=...)` | Session or `account` key |
| Phase 1 | List personal API keys | `GET /auth/api-keys` | `AuthClient.list_api_keys()` | Session or `account` key |
| Phase 1 | Create scoped Ed25519 API key | `POST /auth/api-keys` | `AuthClient.create_api_key(...)` | Session or `account` key |
| Phase 1 | Revoke an API key | `DELETE /auth/api-keys/{id}` | `AuthClient.revoke_api_key(key_id, allow_self=...)` | Session or `account` key |
| Phase 1 | Mint 15-minute web gateway token | `POST /auth/gateway-token` | `AuthClient.gateway_token()` | Session cookie only |
| Phase 1 | Inspect account, equity, positions & orders | `GET /api/v1/*` | `RestClient.account()`, `equity()`, `positions()`, `orders()` | `trade` key |
| Phase 1 | Place, replace, cancel & mass-cancel orders | `POST`/`PUT`/`DELETE /api/v1/orders*` | `RestClient.place_order()`, `WsClient`, `FixClient`, `SbeOeClient` | `trade` key |
| Phase 2 | Plan single-position or full-portfolio market close | Pure (protocol-agnostic) | `plan_close_position()`, `plan_close_all()` | Offline |
| Phase 2 | Build TP/SL trigger tickets | Pure (protocol-agnostic) | `build_tp_sl_tickets(TpSlRequest(...))` | Offline |
| Phase 2 | Close a single position at market (reduce-only) | REST `POST /api/v1/orders` / WS `newOrder` | `RestTrading.close_position()`, `WsTrading.close_position()` | `trade` key |
| Phase 2 | Close all derivative positions (skipping spot & oversize unless split) | REST / WS | `RestTrading.close_all_positions()`, `WsTrading.close_all_positions()` | `trade` key |
| Phase 2 | Cancel all open account orders across all sessions | REST `DELETE /api/v1/orders` + `{orderId}` / WS `massCancel` + `cancelOrder` | `RestTrading.cancel_all_orders()`, `WsTrading.cancel_all_orders()` | `trade` key |
| Phase 2 | Place 1-leg or 2-leg OCO TP/SL triggers with automatic rollback | REST `POST /api/v1/triggers` / WS `placeTrigger` | `RestTrading.place_tp_sl()`, `WsTrading.place_tp_sl()` | `trade` key |
| Phase 2 | Safely replace triggers (place new reduce-only first, cancel old on success) | REST / WS | `RestTrading.replace_triggers()`, `WsTrading.replace_triggers()` | `trade` key |
| Phase 2 | Re-place lost trigger groups with fresh `clOrdId`s (opt-in only) | REST / WS | `RestTrading.place_triggers_again()`, `WsTrading.place_triggers_again()` | `trade` key |

Important trigger and OCO rules:

- **Same-session trigger cancellation**: A trigger can only be cancelled from the same session that placed it (the WebSocket session that placed it, or the REST session if placed over REST).
- **OCO semantics**: `oco` is a shared OCO group identifier across linked legs (`0` or omitted if none), not a partner `clOrdId`. Manually cancelling one leg of an OCO pair does **not** cancel the other leg; only a firing leg causes the venue to cancel the rest of the OCO group.
- **Opt-in re-placement**: `place_triggers_again` is strictly opt-in and never runs automatically on reconnect or session reset.

| Gateway / Endpoint | Default Target | Transport & Framing | Authentication | Frame Limit |
|---|---|---|---|---|
| **Auth Discovery** | `https://xynthex.quantstratum.com/auth/config` | HTTPS JSON (`GET`) | Public (none) | Standard HTTP |
| **REST API** | `https://xynthex.quantstratum.com/api/v1/*` | HTTPS JSON (`httpx.AsyncClient`) | `Authorization: Bearer <token>` (`/status` & `/openapi.json` public) | Standard HTTP |
| **WebSocket** | `wss://xynthex.quantstratum.com/ws` | WSS UTF-8 JSON (`websockets`) | `hello` frame with `token` within 5 s | `65,536` B client frame |
| **FIX 4.4** | `xynthex.quantstratum.com:9878` | FIX 4.4 over TLS (`SOH` `0x01`, tags `8`/`9`/`10`) | `SenderCompID=ACC<id>`, `Username (553)=<id>`, `Password (554)=<token>` | `BodyLength (9)` framed |
| **SBE Order Entry** | `xynthex.quantstratum.com:9879` | TLS + 6B BE SOFH (`0xEB50`) + FIXP (`2748` v0) + SBE (`22617` v6) | SBE `Credentials (100)` inside FIXP `Negotiate` & `Establish` | `4,096` B SOFH frame |
| **SBE Market Data** | `xynthex.quantstratum.com:9880` | TLS + 4B LE length prefix + SBE (`22617` v6) | `MdLogon (1)` with `token` within 5 s | `65,536` B payload |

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

### 0. Guest Bootstrap & Account Management (`AuthClient`)

Run directly against `https://xynthex.quantstratum.com` with zero manual setup. Note that calling `await guest.auth.logout()` (or `await guest.close(logout=True)`) permanently deletes the temporary guest account and revokes all of its API keys.

```python
import asyncio
from xynthex import AuthClient, bootstrap_guest


async def main() -> None:
    # One-call guest bootstrap: creates a guest account, sets role, deposits test funds,
    # mints an API key, and configures a RestClient.
    async with await bootstrap_guest(
        base_url="https://xynthex.quantstratum.com",
        label="quickstart-bot",
        role="retail",
        cancel_on_disconnect=True,
        cash=100_000_000_000,  # 100,000 USDC in 10^-6 quanta
        scopes=("trade", "account"),
    ) as guest:
        print("account:", guest.user["accountId"], guest.api_key.sender_comp_id)
        status = await guest.rest.status()
        account = await guest.rest.account()
        print("phase:", status["phase"], "account keys:", list(account.keys()))

        # Use the minted account-scoped API key directly with AuthClient.
        async with AuthClient(
            base_url="https://xynthex.quantstratum.com",
            api_key=guest.api_key.token,
        ) as auth:
            keys = await auth.list_api_keys()
            print("active api keys:", len(keys))

        # Optional: delete the temporary guest account and revoke its keys when finished.
        await guest.auth.logout()


asyncio.run(main())
```

Set your API token (and numeric `account_id` for FIX 4.4 and SBE-OE) from [xynthex.quantstratum.com](https://xynthex.quantstratum.com) for the protocol examples below.

### 1. Composite Trading Actions (`RestTrading` & `WsTrading`)

Run directly against `https://xynthex.quantstratum.com` using a temporary guest account that is always cleaned up in `finally`.

Note on new accounts and run changes: during the first ~1 s of a new account or ~3 s after a run change, read endpoints such as `GET /api/v1/positions` can return HTTP `503` with reason `IngressFull:hub` while the account view initializes. `RestTrading` automatically retries its read calls (`positions`, `instruments`, `instrument`, `orders`, `session`) on `503` `IngressFull*` responses with growing exponential backoff (configurable via `read_retry_timeout=5.0`, `read_retry_initial_delay=0.2`, and `read_retry_max_delay=1.0`). Order, trigger, and cancel writes are never retried; if the timeout is reached on a read, the original `ApiError` (`status_code=503`, `reason`) is raised.

```python
import asyncio
from xynthex import RestTrading, TpSlRequest, bootstrap_guest, build_tp_sl_tickets


async def main() -> None:
    guest = await bootstrap_guest(
        base_url="https://xynthex.quantstratum.com",
        label="phase2-demo",
        role="retail",
        cancel_on_disconnect=True,
        cash=100_000_000_000,
        scopes=("trade", "account"),
    )
    try:
        trading = RestTrading(guest.rest, start_cl_ord_id=1_000)

        # Pick the first active perpetual instrument.
        insts = await guest.rest.instruments(status="active")
        perp = next(i for i in insts["instruments"] if i["kind"] == "Perpetual")
        inst_id = int(perp["instrument"])

        # Open a small long position at market (REST market orders omit tif and price).
        await guest.rest.place_order(
            cl_ord_id=trading.next_cl_ord_id(),
            instrument=inst_id,
            side="buy",
            qty=2,
            ord_type="market",
        )

        # Attach a 2-leg OCO TP/SL pair (shared oco = first leg clOrdId; rolls back if leg 2 fails).
        book = await guest.rest.book(inst_id)
        mid_tick = int(book["book"]["levels"][0]["price"])
        tpsl = await trading.place_tp_sl(
            TpSlRequest(
                instrument=inst_id,
                position_lots=2,
                tp_level=mid_tick + 50,
                sl_level=max(1, mid_tick - 50),
            )
        )
        print("tp/sl placed:", [p.cl_ord_id for p in tpsl.placed], "oco:", tpsl.oco_group)

        # Safely replace TP/SL: places new reduce-only pair first, then cancels old legs.
        if tpsl.placed:
            new_tickets = build_tp_sl_tickets(
                TpSlRequest(
                    instrument=inst_id,
                    position_lots=2,
                    tp_level=mid_tick + 60,
                    sl_level=max(1, mid_tick - 40),
                )
            )
            rep = await trading.replace_triggers(
                old_cl_ord_ids=[p.cl_ord_id for p in tpsl.placed],
                new_tickets=new_tickets,
            )
            print("replaced:", [p.cl_ord_id for p in rep.placed_new], "old_kept:", rep.old_kept)

        # Cancel all open orders across sessions and close all derivative positions.
        cancelled = await trading.cancel_all_orders()
        closed = await trading.close_all_positions(split_oversize=False)
        print("cancelled:", cancelled.mass_cancelled_count, "closed:", len(closed.sent))
    finally:
        await guest.close(logout=True)


asyncio.run(main())
```

### 2. REST API & Endpoint Discovery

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

### Hedge Mode

Accounts default to `oneWay` (one net position per instrument) and can switch to `hedge` mode (simultaneous `long` and `short` legs per derivative) when no derivative position, live derivative order, or open derivative trigger exists. Switching while blocked raises `ApiError` with HTTP `409` and a typed `position_mode_reject_reason` (`PositionModeRejectReason.OPEN_POSITION`, `LIVE_ORDER`, `OPEN_TRIGGER`, or `UNKNOWN_ACCOUNT`).

```python
import asyncio
from xynthex import ApiError, PositionMode, PositionSide, RestClient, RestTrading


async def main() -> None:
    async with RestClient(token="your-api-token") as rest:
        try:
            await rest.set_position_mode(PositionMode.HEDGE)
        except ApiError as exc:
            print("cannot switch mode:", exc.position_mode_reject_reason)
            return

        await rest.place_order(
            cl_ord_id=501,
            symbol="XYZ-PERP",
            side="buy",
            qty=2,
            ord_type="market",
            position_side=PositionSide.LONG,
        )
        await rest.place_order(
            cl_ord_id=502,
            symbol="XYZ-PERP",
            side="sell",
            qty=1,
            ord_type="market",
            position_side=PositionSide.SHORT,
        )

        trading = RestTrading(rest, start_cl_ord_id=600)
        closed = await trading.close_all_positions()
        print("closed legs:", [(s.ticket.side, s.ticket.position_side) for s in closed.sent])


asyncio.run(main())
```

### Option Greeks

Xynthex exposes undiscounted Black-76 option Greeks in three places (all opt-in, off by default so callers that do not need Greeks pay zero extra payload):

1. **REST marks (`GET /api/v1/marks?includeGreeks=true`)**: call `await rest.marks(include_greeks=True)` to receive per-unit `MarkGreeks` (`forward`, optional `iv`, `delta`, `gamma`, `vega`, `theta`) on each option mark row, decoded with `parse_mark_greeks(row)` (`None` for spot, futures, and perpetuals; `iv` is `None` at the intrinsic limit).
2. **REST positions (`GET /api/v1/positions?includeGreeks=true` and `GET /api/v1/positions/{positionId}?includeGreeks=true`)**: call `await rest.positions(include_greeks=True)` or `await rest.position(position_id, include_greeks=True)` to receive `PositionGreeks` (`forward`, optional `iv`, `unit`, `position`) on each option position row and portfolio `UnderlyingGreeks` via `parse_position_greeks(pos)` and `parse_underlying_greeks(resp)`.
3. **WebSocket streaming (`subscribe` with `greeks=True`)**: pass `greeks=True` to `await ws.subscribe(req_id=..., scope=..., greeks=True)`. Market scopes (`"instruments"` and `"all"`) attach `MarkGreeks` to option `mark` frames; `scope="account"` attaches `PositionGreeks` to option rows in `collateral.positions` and `UnderlyingGreeks` to `collateral.greeks` (both on `collateral` and `accountSnapshot.collateral`). When `greeks=False` (the default), `"greeks"` is omitted from the wire frame for compatibility with pre-1.2.80 servers.

```python
import asyncio
from xynthex import (
    RestClient,
    WsClient,
    parse_arbitrage_packages,
    parse_mark_greeks,
    parse_position_greeks,
    parse_underlying_greeks,
)


async def main() -> None:
    async with RestClient(token="your-api-token") as rest:
        status = await rest.status()
        arb = parse_arbitrage_packages(status)
        print("arbitrage packages:", arb)

        marks = await rest.marks(include_greeks=True)
        for row in marks["marks"]:
            mg = parse_mark_greeks(row)
            if mg is not None:
                print(row["instrument"], "iv:", mg.iv, "delta:", mg.delta)

        pos_resp = await rest.positions(include_greeks=True)
        print("portfolio greeks:", parse_underlying_greeks(pos_resp))
        for pos in pos_resp.get("positions", []):
            pg = parse_position_greeks(pos)
            if pg is not None:
                print(pos["positionId"], "pos delta:", pg.position.delta)

    async with WsClient(token="your-api-token") as ws:
        await ws.connect()
        await ws.subscribe(req_id=1, scope="all", greeks=True)
        await ws.subscribe(req_id=2, scope="account", greeks=True)
        async for msg in ws:
            if msg["type"] == "mark":
                print("ws mark greeks:", parse_mark_greeks(msg))
                break


asyncio.run(main())
```

### Iceberg Orders

A resting `limit` `gtc` order can specify a display quantity so only that many lots show on the public book at a time; when the visible tranche fills, another tranche of the same size appears at the back of the price level's queue (ADR 0031). Invalid display quantities (0, below `minQty`, above `qty`, below `qty / 100`, or on market/IOC/FOK orders) are rejected with `ReasonCode.INVALID_DISPLAY_QTY` (`36`, `"InvalidDisplayQty"`).

- **REST**: pass `display_qty=2` (as `int` or decimal string) to `RestClient.place_order(...)`; omitted when `None`. Returned as `"displayQty"` on `orderAccepted`, `openOrder`, and `GET /api/v1/orders`.
- **WebSocket**: pass `display_qty=2` to `WsClient.new_order(...)` or `build_new_order(...)`; omitted when `None`.
- **FIX 4.4**: pass `max_floor=2` to `FixClient.new_order_single(...)` (emits `MaxFloor (111)`); decoded as `FixExecutionReport.max_floor`. Optional restatement on `FixClient.replace_order(..., max_floor=2)`.
- **SBE Order Entry (schema v6)**: pass `display_qty=2` to `SbeOeClient.new_order(...)` or `NewOrder(..., display_qty=2)`; decoded as `OrderAccepted.display_qty` (`0` for plain orders).

### Book by Orders & LocalBook

Opt into per-order FIFO queues on every price level (ADR 0032) and track your exact queue position with `LocalBook`:

- **REST**: `await rest.book(instrument_id, orders=True)` queries `GET /api/v1/book/{id}?orders=true`.
- **WebSocket**: `await ws.subscribe(req_id=1, scope="instruments", instruments=[1], orders=True)` attaches `orders` (`[{"orderId": ..., "qty": ...}]`) to each `bookSnapshot` and `bookDelta` level (`orders` is omitted from the subscribe frame unless `True`).
- **SBE Market Data (schema v6)**: `await md.subscribe(request_id=1, scope=MdScope.INSTRUMENTS, instruments=[1], orders=True)` delivers `BookOrders (25)` after each `BookSnapshot (10)` and `BookDelta (11)`.

```python
from xynthex import LocalBook

book = LocalBook(instrument=1)
# Feed WS bookSnapshot/bookDelta frames via book.apply_ws(frame),
# REST book answers via book.apply_rest(resp),
# or SBE BookSnapshot/BookDelta/BookOrders via book.apply_sbe(msg).
pos = book.find_order(order_id=5001)
if pos is not None:
    print(pos.side, pos.price, "index:", pos.position, "lots ahead:", pos.lots_ahead)
```

### 3. WebSocket (Market Data & Order Entry)

While market data is subscribed (such as `scope="all"`), the application must read continuously with `await ws.recv()` or `async for msg in ws`. If the application stops reading while market data is flowing, the receive buffer fills, keepalive pongs stop, the venue closes the session, and the next call raises `SessionError` (for example with `keepalive ping timeout`). The venue liveness window is three intervals as announced by the server (`3 * welcome.heartbeatMs`): with the current venue this is about 3 seconds, because the venue announces `1,000` ms.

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

### 4. FIX 4.4 Order Entry

Keeping a FIX 4.4 session alive is the application's responsibility: `FixClient` does not send heartbeats automatically. Call `await fix.heartbeat()` at least once every `heartbeat_int` seconds (the `HeartBtInt (108)` negotiated in `logon()`, default `30` s; sending every `heartbeat_int / 2` seconds leaves margin for network delay), and reply to any incoming `FixTestRequest` with `await fix.heartbeat(test_req_id=msg.test_req_id)`. If the session stays quiet past the heartbeat window, the venue closes it. `FixClient` does not read in the background: the application must read (`read_parsed_message()`, `read_message()`, or `async for`) to notice a venue close or a silent network cut. If nothing arrives while a read is waiting for 3x the negotiated `HeartBtInt (108)` (default ~90 s, overridable via `liveness_timeout_s`), the read raises `HeartbeatTimeoutError` (a subclass of `SessionError`), the session is marked closed, and every subsequent send or read raises the same `HeartbeatTimeoutError`.

```python
import asyncio
from contextlib import suppress
from decimal import Decimal
from xynthex import FixClient, FixTestRequest


async def keep_fix_alive(fix: FixClient, interval_s: float) -> None:
    while True:
        await asyncio.sleep(interval_s)
        await fix.heartbeat()


async def main() -> None:
    heartbeat_int = 30
    async with FixClient(account_id=42, token="your-api-token") as fix:
        logon_ack = await fix.logon(heartbeat_int=heartbeat_int, cancel_on_disconnect=True)
        print("logon:", logon_ack.raw.msg_type, "cash_decimals:", logon_ack.cash_decimals)

        interval = (logon_ack.heartbeat_int or heartbeat_int) / 2
        hb_task = asyncio.create_task(keep_fix_alive(fix, interval))
        try:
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
            if isinstance(report, FixTestRequest):
                await fix.heartbeat(test_req_id=report.test_req_id)
            print("report:", report)
            await fix.logout(text="done")
        finally:
            hb_task.cancel()
            with suppress(asyncio.CancelledError):
                await hb_task


asyncio.run(main())
```

### 5. SBE Market Data

`SbeMdClient` does not read in the background: read continuously with `await md.read_message()` or `async for msg in md` while subscribed so incoming frames, venue closes, and silent network cuts are observed promptly. The liveness timeout is three intervals as announced by the server (`3 * MdLogonAck.heartbeatMs`, exposed as `ack.heartbeat_ms`, overridable via `liveness_timeout_s`): with the current venue this is about 3 seconds, because the venue announces `1,000` ms even when the client default is `5,000` ms. If nothing arrives while a read is waiting for that timeout, the read raises `HeartbeatTimeoutError` (a subclass of `SessionError`), the session is marked closed, and every subsequent send or read raises the same `HeartbeatTimeoutError`.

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

### 6. SBE Order Entry (FIXP)

Keeping an SBE Order Entry session alive is the application's responsibility: `SbeOeClient` does not send keepalives automatically. Call `await oe.send_heartbeat()` at least once every `keepalive_interval_ms` milliseconds (returned on `EstablishmentAck.keepalive_interval`; sending every `ack.keepalive_interval / 2_000` seconds leaves margin for network delay). On the default idempotent flow `send_heartbeat()` emits FIXP `Sequence (8)`, and on an unsequenced flow it emits `UnsequencedHeartbeat (10)`. If the session stays quiet past the keepalive window, the venue terminates it with `keepalive interval lapsed`. `SbeOeClient` does not read in the background: the application must read (`read_message()` or `async for`) to notice a venue close or a silent network cut. The liveness timeout is three intervals as announced by the server (`3 * keepaliveInterval`, returned as `EstablishmentAck.keepalive_interval`, overridable via `liveness_timeout_s`): with the current venue this is about 3 seconds, because the venue announces `1,000` ms even when the client asks for `5,000` or `30,000` ms. If nothing arrives while a read is waiting for that timeout, the read raises `HeartbeatTimeoutError` (a subclass of `SessionError`), the session is marked closed, and every subsequent send or read raises the same `HeartbeatTimeoutError`.

```python
import asyncio
from contextlib import suppress
from xynthex import CodMode, OrdType, SbeOeClient, Side, Tif


async def keep_oe_alive(oe: SbeOeClient, interval_s: float) -> None:
    while True:
        await asyncio.sleep(interval_s)
        await oe.send_heartbeat()


async def main() -> None:
    async with SbeOeClient(
        account_id=42,
        token="your-api-token",
        cod=CodMode.ACCOUNT_DEFAULT,
        keepalive_interval_ms=30_000,
    ) as oe:
        ack = await oe.connect()
        print("established next_seq_no:", ack.next_seq_no)

        hb_task = asyncio.create_task(keep_oe_alive(oe, ack.keepalive_interval / 2_000))
        try:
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
        finally:
            hb_task.cancel()
            with suppress(asyncio.CancelledError):
                await hb_task


asyncio.run(main())
```

## Repository Layout

```text
xynthex-py/
├── src/
│   └── xynthex/
│       ├── __init__.py       # Top-level public API exports
│       ├── py.typed          # PEP 561 typed package marker
│       ├── errors.py         # XynthexError hierarchy (Api, Auth, Protocol, Session, Codec)
│       ├── types.py          # Dec128, ReasonCode (0..36), wire enums, AuthConfig
│       ├── book.py           # LocalBook L2/L3 order queue tracker across WS, REST, and SBE
│       ├── auth.py           # Async account, session, deposit, and API key client (/auth/*)
│       ├── rest.py           # Async REST client (/api/v1/* and /auth/config)
│       ├── trading.py        # Pure close/TP-SL planners and Phase 2 REST/WS composite actions
│       ├── ws.py             # Async WebSocket client and JSON frame builders (/ws)
│       ├── fix.py            # Async FIX 4.4 TLS client and SOH tag-value codec (:9878)
│       └── sbe/
│           ├── __init__.py   # SBE subpackage exports
│           ├── codec.py      # SOFH, 4B LE framing, SBE header, Ticks128, Quanta128, Dec128
│           ├── fixp.py       # FIXP session codecs (Schema 2748 v0, Templates 1..18)
│           ├── md.py         # SBE-MD codecs (Schema 22617 v6, Templates 1..25) + SbeMdClient
│           └── oe.py         # SBE-OE codecs (Schema 22617 v6, Templates 100..130) + SbeOeClient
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
