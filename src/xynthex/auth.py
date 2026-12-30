# SPDX-License-Identifier: MIT
"""Async account, session, and API key client for Xynthex ``/auth/*`` endpoints."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from http.cookies import SimpleCookie
from typing import TYPE_CHECKING, Any, Literal, Self
from urllib.parse import quote

import httpx

from xynthex.errors import AuthError, CodecError, SessionError
from xynthex.rest import RestClient
from xynthex.types import DEFAULT_REST_BASE_URL, AuthConfig

if TYPE_CHECKING:
    from collections.abc import Sequence

MAX_DEPOSIT_QUANTA: int = 1_000_000_000_000_000
SESSION_COOKIE_NAME: str = "xynthex_session"
_MAX_ERROR_SNIPPET: int = 256

type JsonDict = dict[str, Any]
type AuthMode = Literal["none", "session", "either"]


class AccountRole(StrEnum):
    """Trading role assigned to an account or API key."""

    RETAIL = "retail"
    MARKET_MAKER = "market_maker"
    ADMIN = "admin"


class KeyScope(StrEnum):
    """Permission scope granted to an Ed25519 API key."""

    TRADE = "trade"
    ACCOUNT = "account"


class UserKind(StrEnum):
    """Origin kind of a Xynthex user account."""

    GOOGLE = "google"
    GUEST = "guest"


type AccountRoleArg = AccountRole | Literal["retail", "market_maker", "admin"]
type KeyScopeArg = KeyScope | Literal["trade", "account"]


@dataclass(frozen=True, slots=True)
class PublicEndpoints:
    """Trading gateway endpoints returned inside ``CreatedApiKey`` (wire ``snake_case``)."""

    api_origin: str
    fix_endpoint: str
    sbe_oe_endpoint: str
    sbe_md_endpoint: str


@dataclass(frozen=True, slots=True)
class ApiKeyRecord:
    """Stored API key metadata (wire ``snake_case``; never includes the secret token)."""

    id: str
    user_id: str
    label: str
    prefix: str
    suffix: str
    role: AccountRole
    scopes: tuple[KeyScope, ...]
    expires_at: int
    revoked_at: int | None
    created_at: int


@dataclass(frozen=True, slots=True)
class CreatedApiKey:
    """Response from ``POST /auth/api-keys``; ``token`` is redacted in ``repr()``."""

    key: ApiKeyRecord
    token: str
    sender_comp_id: str
    endpoints: PublicEndpoints
    capped: bool

    def __repr__(self) -> str:
        return (
            f"CreatedApiKey(key={self.key!r}, token='[REDACTED]', "
            f"sender_comp_id={self.sender_comp_id!r}, "
            f"endpoints={self.endpoints!r}, capped={self.capped!r})"
        )


@dataclass(frozen=True, slots=True)
class DepositAccepted:
    """Response from ``POST /auth/deposit``."""

    accepted: bool
    account_id: int
    cash: int
    base: int


@dataclass(frozen=True, slots=True)
class GatewayToken:
    """Short-lived web session token from ``POST /auth/gateway-token``; redacted in ``repr()``."""

    token: str
    account_id: int
    sender_comp_id: str
    expires_at: int

    def __repr__(self) -> str:
        return (
            f"GatewayToken(token='[REDACTED]', account_id={self.account_id!r}, "
            f"sender_comp_id={self.sender_comp_id!r}, expires_at={self.expires_at!r})"
        )


@dataclass(slots=True)
class GuestSession:
    """Bootstrapped temporary guest account with an active API key and REST client."""

    auth: AuthClient
    user: JsonDict
    api_key: CreatedApiKey
    rest: RestClient

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self, *, logout: bool = False) -> None:
        """Close the underlying REST and Auth HTTP clients.

        Pass ``logout=True`` to call ``POST /auth/logout`` before closing, which
        deletes the temporary guest account and revokes all of its API keys.
        """
        try:
            if logout:
                await self.auth.logout()
        finally:
            await self.rest.close()
            await self.auth.close()


def _validate_exact_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CodecError(f"auth field {field} must be an exact int, got {type(value).__name__}")
    return value


def _validate_deposit_amount(value: int, field: str) -> int:
    checked = _validate_exact_int(value, field)
    if checked < 0 or checked > MAX_DEPOSIT_QUANTA:
        raise CodecError(
            f"deposit {field} must be between 0 and {MAX_DEPOSIT_QUANTA}, got {checked}"
        )
    return checked


def _decode_json_object(content: bytes, path: str) -> JsonDict:
    try:
        parsed = json.loads(content.decode("utf-8"), parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CodecError(f"invalid json response from {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise CodecError(f"expected json object from {path}, got {type(parsed).__name__}")
    return parsed


def _parse_retry_after(response: httpx.Response) -> int | None:
    raw = response.headers.get("retry-after")
    if raw is None:
        return None
    stripped = raw.strip()
    if stripped.isdigit():
        return int(stripped)
    return None


def _extract_auth_error_message(response: httpx.Response) -> str:
    try:
        payload = json.loads(response.content.decode("utf-8"))
        if isinstance(payload, dict) and isinstance(payload.get("error"), str):
            return str(payload["error"])
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    try:
        text = response.text.strip()
    except UnicodeDecodeError:
        text = ""
    if not text:
        return f"http {response.status_code}"
    collapsed = " ".join(text.split())
    if len(collapsed) > _MAX_ERROR_SNIPPET:
        return f"{collapsed[:_MAX_ERROR_SNIPPET]}..."
    return collapsed


def _extract_session_cookie(response: httpx.Response) -> str | None:
    for header in response.headers.get_list("set-cookie"):
        jar: SimpleCookie = SimpleCookie()
        jar.load(header)
        morsel = jar.get(SESSION_COOKIE_NAME)
        if morsel is not None:
            return morsel.value
    return None


def _parse_account_role(value: object, path: str) -> AccountRole:
    if not isinstance(value, str):
        raise CodecError(f"invalid account role in {path}: {value!r}")
    try:
        return AccountRole(value)
    except ValueError as exc:
        raise CodecError(f"unknown account role in {path}: {value!r}") from exc


def _parse_key_scopes(value: object, path: str) -> tuple[KeyScope, ...]:
    if value is None:
        return (KeyScope.TRADE,)
    if not isinstance(value, list):
        raise CodecError(f"invalid scopes in {path}: expected list, got {type(value).__name__}")
    scopes: list[KeyScope] = []
    for item in value:
        if not isinstance(item, str):
            raise CodecError(f"invalid key scope in {path}: {item!r}")
        try:
            scopes.append(KeyScope(item))
        except ValueError as exc:
            raise CodecError(f"unknown key scope in {path}: {item!r}") from exc
    return tuple(scopes)


def _parse_api_key_record(raw: object, path: str) -> ApiKeyRecord:
    if not isinstance(raw, dict):
        raise CodecError(f"invalid api key record in {path}: expected object")
    try:
        revoked_raw = raw["revoked_at"]
        revoked_at = None if revoked_raw is None else _validate_exact_int(revoked_raw, "revoked_at")
        return ApiKeyRecord(
            id=str(raw["id"]),
            user_id=str(raw["user_id"]),
            label=str(raw["label"]),
            prefix=str(raw["prefix"]),
            suffix=str(raw["suffix"]),
            role=_parse_account_role(raw["role"], path),
            scopes=_parse_key_scopes(raw.get("scopes"), path),
            expires_at=_validate_exact_int(raw["expires_at"], "expires_at"),
            revoked_at=revoked_at,
            created_at=_validate_exact_int(raw["created_at"], "created_at"),
        )
    except KeyError as exc:
        raise CodecError(f"missing field in {path} api key record: {exc}") from exc


def _parse_public_endpoints(raw: object, path: str) -> PublicEndpoints:
    if not isinstance(raw, dict):
        raise CodecError(f"invalid endpoints object in {path}: expected object")
    try:
        return PublicEndpoints(
            api_origin=str(raw["api_origin"]),
            fix_endpoint=str(raw["fix_endpoint"]),
            sbe_oe_endpoint=str(raw["sbe_oe_endpoint"]),
            sbe_md_endpoint=str(raw["sbe_md_endpoint"]),
        )
    except KeyError as exc:
        raise CodecError(f"missing field in {path} endpoints: {exc}") from exc


class AuthClient:
    """Async client for Xynthex ``/auth/*`` account, session, and API key endpoints.

    Supports two authentication modes:

    - **Session mode**: captures the ``xynthex_session`` cookie from ``Set-Cookie``
      on ``create_guest()`` and refreshes it on ``gateway_token()``. Stored in
      memory only and cleared on ``logout()``.
    - **API key mode**: sends ``Authorization: Bearer <api_key>`` for account
      routes when an ``account``-scoped key is provided. ``gateway_token()`` is
      session-only.
    """

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_REST_BASE_URL,
        api_key: str | None = None,
        session_cookie: str | None = None,
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._session_cookie = session_cookie
        self._owns_client = client is None
        if client is not None:
            self._client = client
        else:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=timeout,
                transport=transport,
            )

    def __repr__(self) -> str:
        api_key_state = "'[REDACTED]'" if self._api_key is not None else "None"
        cookie_state = "'[REDACTED]'" if self._session_cookie is not None else "None"
        return (
            f"AuthClient(base_url={self._base_url!r}, "
            f"api_key={api_key_state}, session_cookie={cookie_state})"
        )

    @property
    def has_api_key(self) -> bool:
        """Return ``True`` when an API key bearer token is configured."""
        return self._api_key is not None

    @property
    def has_session(self) -> bool:
        """Return ``True`` when an in-memory ``xynthex_session`` cookie is held."""
        return self._session_cookie is not None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying ``httpx.AsyncClient`` if owned by this instance."""
        if self._owns_client:
            await self._client.aclose()

    def _headers(self, *, auth_mode: AuthMode) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if auth_mode == "session":
            if self._session_cookie is not None:
                headers["Cookie"] = f"{SESSION_COOKIE_NAME}={self._session_cookie}"
        elif auth_mode == "either":
            if self._api_key is not None:
                headers["Authorization"] = f"Bearer {self._api_key}"
            elif self._session_cookie is not None:
                headers["Cookie"] = f"{SESSION_COOKIE_NAME}={self._session_cookie}"
        return headers

    async def _request(
        self,
        method: str,
        path: str,
        *,
        auth_mode: AuthMode = "either",
        params: dict[str, str] | None = None,
        json_body: JsonDict | None = None,
        capture_cookie: bool = False,
        clear_cookie_on_success: bool = False,
    ) -> JsonDict:
        try:
            response = await self._client.request(
                method,
                path,
                params=params,
                json=json_body,
                headers=self._headers(auth_mode=auth_mode),
            )
        except (httpx.HTTPError, OSError, TimeoutError) as exc:
            raise SessionError(f"auth transport error on {method} {path}: {exc}") from exc
        if self._owns_client:
            self._client.cookies.clear()
        if response.status_code >= 400:
            raise AuthError(
                status_code=response.status_code,
                message=_extract_auth_error_message(response),
                path=path,
                retry_after=_parse_retry_after(response),
            )
        if capture_cookie:
            cookie_value = _extract_session_cookie(response)
            if cookie_value:
                self._session_cookie = cookie_value
        if clear_cookie_on_success:
            self._session_cookie = None
        return _decode_json_object(response.content, path)

    async def health(self) -> JsonDict:
        """``GET /auth/health`` (public)."""
        return await self._request("GET", "/auth/health", auth_mode="none")

    async def config(self) -> AuthConfig:
        """``GET /auth/config`` (public gateway endpoint and sign-in discovery)."""
        data = await self._request("GET", "/auth/config", auth_mode="none")
        try:
            return AuthConfig(
                api_origin=str(data["apiOrigin"]),
                fix_endpoint=str(data["fixEndpoint"]),
                google_enabled=bool(data["googleEnabled"]),
                guest_enabled=bool(data["guestEnabled"]),
                sbe_md_endpoint=str(data["sbeMdEndpoint"]),
                sbe_oe_endpoint=str(data["sbeOeEndpoint"]),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in /auth/config response: {exc}") from exc

    async def openapi(self) -> JsonDict:
        """``GET /auth/openapi.json`` (public OpenAPI 3.1 document)."""
        return await self._request("GET", "/auth/openapi.json", auth_mode="none")

    async def create_guest(self) -> JsonDict:
        """``POST /auth/guest``: create a 24-hour guest account and capture its session cookie."""
        return await self._request(
            "POST",
            "/auth/guest",
            auth_mode="none",
            capture_cookie=True,
        )

    async def logout(self) -> JsonDict:
        """``POST /auth/logout``: end the session and clear the in-memory session cookie.

        Warning: logging out a guest account permanently deletes the guest account
        and immediately revokes all of its API keys and tokens.
        """
        return await self._request(
            "POST",
            "/auth/logout",
            auth_mode="session",
            clear_cookie_on_success=True,
        )

    async def me(self) -> JsonDict:
        """``GET /auth/me`` (session cookie or ``account``-scoped API key)."""
        return await self._request("GET", "/auth/me", auth_mode="either")

    async def update_account(
        self,
        *,
        role: AccountRoleArg | None = None,
        cancel_on_disconnect: bool | None = None,
    ) -> JsonDict:
        """``PATCH /auth/account`` (session cookie or ``account``-scoped API key)."""
        body: JsonDict = {}
        if role is not None:
            body["role"] = str(AccountRole(role))
        if cancel_on_disconnect is not None:
            body["cancel_on_disconnect"] = cancel_on_disconnect
        return await self._request("PATCH", "/auth/account", auth_mode="either", json_body=body)

    async def deposit(self, *, cash: int = 0, base: int = 0) -> DepositAccepted:
        """``POST /auth/deposit``: deposit exact test quanta (``0 <= v <= 10^15``, one ``> 0``)."""
        checked_cash = _validate_deposit_amount(cash, "cash")
        checked_base = _validate_deposit_amount(base, "base")
        if checked_cash == 0 and checked_base == 0:
            raise CodecError("deposit requires cash > 0 or base > 0")
        body: JsonDict = {}
        if checked_cash > 0:
            body["cash"] = checked_cash
        if checked_base > 0:
            body["base"] = checked_base
        data = await self._request("POST", "/auth/deposit", auth_mode="either", json_body=body)
        try:
            return DepositAccepted(
                accepted=bool(data["accepted"]),
                account_id=_validate_exact_int(data["accountId"], "accountId"),
                cash=_validate_exact_int(data["cash"], "cash"),
                base=_validate_exact_int(data["base"], "base"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in /auth/deposit response: {exc}") from exc

    async def list_api_keys(self) -> list[ApiKeyRecord]:
        """``GET /auth/api-keys`` (session cookie or ``account``-scoped API key)."""
        path = "/auth/api-keys"
        data = await self._request("GET", path, auth_mode="either")
        raw_keys = data.get("keys")
        if not isinstance(raw_keys, list):
            raise CodecError(f"missing or invalid keys list in {path} response")
        return [_parse_api_key_record(item, path) for item in raw_keys]

    async def create_api_key(
        self,
        *,
        label: str,
        role: AccountRoleArg | None = None,
        ttl_days: int | None = None,
        scopes: Sequence[KeyScopeArg] | None = None,
    ) -> CreatedApiKey:
        """``POST /auth/api-keys``: mint an Ed25519 API key (token shown once)."""
        path = "/auth/api-keys"
        body: JsonDict = {"label": label}
        if role is not None:
            body["role"] = str(AccountRole(role))
        if ttl_days is not None:
            checked_ttl = _validate_exact_int(ttl_days, "ttl_days")
            if checked_ttl < 0:
                raise CodecError(f"auth field ttl_days must be non-negative, got {checked_ttl}")
            body["ttl_days"] = checked_ttl
        if scopes is not None:
            body["scopes"] = [str(KeyScope(scope)) for scope in scopes]
        data = await self._request("POST", path, auth_mode="either", json_body=body)
        try:
            return CreatedApiKey(
                key=_parse_api_key_record(data["key"], path),
                token=str(data["token"]),
                sender_comp_id=str(data["senderCompId"]),
                endpoints=_parse_public_endpoints(data["endpoints"], path),
                capped=bool(data["capped"]),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in {path} response: {exc}") from exc

    async def revoke_api_key(self, key_id: str, *, allow_self: bool = False) -> JsonDict:
        """``DELETE /auth/api-keys/{id}`` (pass ``allow_self=True`` to revoke the active key)."""
        encoded_id = quote(key_id, safe="")
        params = {"allow_self": "true"} if allow_self else None
        return await self._request(
            "DELETE",
            f"/auth/api-keys/{encoded_id}",
            auth_mode="either",
            params=params,
        )

    async def gateway_token(self) -> GatewayToken:
        """``POST /auth/gateway-token`` (session-only; refreshes guest session cookie)."""
        path = "/auth/gateway-token"
        data = await self._request(
            "POST",
            path,
            auth_mode="session",
            capture_cookie=True,
        )
        try:
            return GatewayToken(
                token=str(data["token"]),
                account_id=_validate_exact_int(data["accountId"], "accountId"),
                sender_comp_id=str(data["senderCompId"]),
                expires_at=_validate_exact_int(data["expiresAt"], "expiresAt"),
            )
        except KeyError as exc:
            raise CodecError(f"missing field in {path} response: {exc}") from exc


async def bootstrap_guest(
    *,
    base_url: str = DEFAULT_REST_BASE_URL,
    label: str = "client-bootstrap",
    role: AccountRoleArg | None = None,
    cancel_on_disconnect: bool | None = None,
    cash: int = 0,
    base: int = 0,
    scopes: Sequence[KeyScopeArg] = ("trade", "account"),
    ttl_days: int | None = None,
    timeout: float = 15.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> GuestSession:
    """Create a guest account, optionally configure and fund it, and mint an API key.

    Returns a :class:`GuestSession` holding the active :class:`AuthClient`
    (with its in-memory guest session cookie so callers can later call
    ``await session.auth.logout()`` to delete the temporary guest account),
    the latest ``user`` payload, the newly minted :class:`CreatedApiKey`, and a
    ready-to-use :class:`RestClient`.
    """
    auth = AuthClient(base_url=base_url, timeout=timeout, transport=transport)
    try:
        user = await auth.create_guest()
        if role is not None or cancel_on_disconnect is not None:
            user = await auth.update_account(
                role=role,
                cancel_on_disconnect=cancel_on_disconnect,
            )
        if cash != 0 or base != 0:
            await auth.deposit(cash=cash, base=base)
        api_key = await auth.create_api_key(
            label=label,
            ttl_days=ttl_days,
            scopes=scopes,
        )
        rest = RestClient(
            base_url=base_url,
            token=api_key.token,
            timeout=timeout,
            transport=transport,
        )
    except BaseException:
        await auth.close()
        raise
    return GuestSession(auth=auth, user=user, api_key=api_key, rest=rest)


__all__ = [
    "MAX_DEPOSIT_QUANTA",
    "SESSION_COOKIE_NAME",
    "AccountRole",
    "ApiKeyRecord",
    "AuthClient",
    "AuthError",
    "CreatedApiKey",
    "DepositAccepted",
    "GatewayToken",
    "GuestSession",
    "KeyScope",
    "PublicEndpoints",
    "UserKind",
    "bootstrap_guest",
]
