<!-- SPDX-License-Identifier: MIT -->

# Global rules for xynthex-py

Rules for writing Python in `xynthex-py`, the official wire-accurate async
client library for the Xynthex exchange gateways: REST (`/api/v1/*`),
WebSocket (`/ws`), FIX 4.4 (`:9878`), SBE Order Entry over FIXP (`:9879`),
and SBE Market Data (`:9880`). `make pre-push` enforces what tooling can
verify; code review enforces the rest.

---

## Language and writing

- Everything in English: code, docstrings, comments, documentation, commit
  messages, PR descriptions, and issue text.
- No em dashes or en dashes in prose, and no hyphen joining two clauses.
  Use a period, a colon, or a semicolon. Hyphens remain valid in code,
  paths, CLI flags, compound words, and Markdown list markers.
- Every source, configuration, build, and documentation file starts with
  its MIT SPDX header: `# SPDX-License-Identifier: MIT` in Python, TOML,
  YAML, shell, and Makefiles; `<!-- SPDX-License-Identifier: MIT -->` in
  Markdown.

---

## Financial precision and numeric types

- Never use `float` for prices, quantities, ticks, lots, cash quanta,
  funding rates, strikes, marks, index values, or account equity.
- Use `int` for exact discrete wire quantities: ticks (`Ticks128`, `u128`),
  lots (`u64` / `i64`), cash quanta (`Quanta128`, `i128`), sequence
  numbers, nanosecond timestamps, and identifiers.
- Use `decimal.Decimal` (or `Dec128` wrapping exact `(lo, hi, scale)`) for
  published decimal values such as mark prices, index values, tick sizes,
  lot sizes, contract sizes, strikes, and funding rates.
- JSON serialization for REST and WebSocket never emits JSON floats: wide
  integers serialize as decimal digit strings (`U64`, `U128`, `I128`) and
  decimals serialize as exact base-10 strings.

---

## Error handling and defensive parsing

- All library failures raise typed exceptions rooted at `XynthexError`:
  `ApiError`, `ProtocolError`, `SessionError`, and `CodecError`.
- Never swallow exceptions silently with bare `except:` or `except
  Exception: pass`.
- Never use `assert` for runtime input or wire validation in `src/xynthex/`
  (`python -O` strips assertions). Validate wire lengths, offsets, tags,
  checksums, and enum discriminants explicitly and raise `CodecError` or
  `ProtocolError`.
- Error messages are lowercase, concise, and include the offending value
  or field name (for example, `"unknown sbe template id: 999"`).
- Never log, print, or include bearer tokens, API keys, or passwords in
  exception messages or `__repr__` output.

---

## Type safety and static analysis

- `mypy --strict` must pass with zero errors across both `src/` and
  `tests/`.
- Ship `src/xynthex/py.typed` (PEP 561) so downstream consumers get full
  type checking.
- Every public function, method, class attribute, and module constant has
  explicit type annotations. Avoid `Any` in public signatures; use
  `object`, typed dataclasses, `Enum` / `IntEnum`, or `TypedDict`.
- Prefer frozen `@dataclass(frozen=True, slots=True)` for immutable wire
  messages and value objects.
- Avoid magic numbers: declare named constants for schema IDs, template
  IDs, block lengths, framing headers, FIX tags, and limits.

---

## Wire accuracy and codecs

- All binary codecs (SOFH, SBE header, FIXP schema `2748` v0, SBE-MD and
  SBE-OE schema `22617` v3) use explicit `struct` formats with declared
  endianness (`>` for SOFH big-endian, `<` for SBE little-endian).
- Every SBE decoder checks buffer bounds before unpacking and respects the
  wire `blockLength` when advancing to repeating groups and variable-length
  fields for forward schema evolution.
- FIX 4.4 encoding computes `BodyLength (9)` over the exact byte range
  after `9=<len>\x01` through the last field before `10=`, and computes
  `CheckSum (10)` as `sum(bytes) % 256` formatted as three zero-padded
  ASCII digits.
- WebSocket client frames emit only schema-valid camelCase keys, because
  the Xynthex gateway enforces `deny_unknown_fields`.

---

## Async I/O and resource management

- All network clients (`RestClient`, `WsClient`, `FixClient`,
  `SbeMdClient`, `SbeOeClient`) are `asyncio`-native and implement the
  async context manager protocol (`__aenter__` / `__aexit__`) plus an
  explicit `close()` method.
- Never block the event loop with synchronous socket or HTTP calls.
- All gateway connections default to TLS (`ssl.create_default_context()`)
  with certificate verification enabled; custom `ssl.SSLContext` injection
  is supported for local or private deployments.
- Library modules do not configure global logging handlers and never call
  `print()`.

---

## Dependencies

- Keep runtime dependencies minimal and well-maintained: `httpx` for async
  HTTP and `websockets` for async WebSocket; use the Python standard
  library (`asyncio`, `ssl`, `struct`, `decimal`, `dataclasses`, `enum`,
  `uuid`, `json`) for FIX 4.4 and SBE transports and codecs.
- Development dependencies (`pytest`, `pytest-asyncio`, `ruff`, `mypy`) stay
  in `[dependency-groups].dev` and are never imported by `src/xynthex/`.
- Commit `uv.lock` so CI and local runs use deterministic dependency
  resolution.

---

## Testing

- Unit tests live under `tests/` and cover every protocol codec, error
  path, boundary condition, and framing edge case without requiring live
  network access.
- REST tests use `httpx.MockTransport`; WebSocket, FIX, SBE-MD, and SBE-OE
  tests validate exact wire bytes, block lengths, offsets, checksums, and
  round-trip decode/encode fidelity.
- Test names describe the behavior verified.
- Every bug fix includes a regression test that fails without the fix.

---

## Pre-submission checklist

All checks in `make pre-push` must pass with zero errors and zero warnings:

- `make fmt-check`: `uv run ruff format --check src tests`
- `make lint`: `uv run ruff check src tests`
- `make typecheck`: `uv run mypy src tests`
- `make test`: `uv run pytest`

---

## DO NOT

- Use `float` for any financial price, quantity, rate, or balance.
- Use `assert` to validate untrusted network or wire data in `src/`.
- Leak tokens, API keys, or credentials into logs, exceptions, or reprs.
- Use `print()` or configure root logging handlers inside `src/xynthex/`.
- Introduce em dashes or en dashes in prose documentation.
- Add unapproved runtime dependencies or ignore `mypy --strict` / `ruff`
  errors with blanket suppressions.
