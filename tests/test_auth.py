# SPDX-License-Identifier: MIT
"""Tests for async AuthClient and bootstrap_guest using httpx.MockTransport."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from xynthex import (
    MAX_DEPOSIT_QUANTA,
    AccountRole,
    AuthClient,
    AuthError,
    CodecError,
    KeyScope,
    UserKind,
    bootstrap_guest,
)


def _sample_user(
    *,
    role: str = "retail",
    cancel_on_disconnect: bool = False,
    kind: str = "guest",
) -> dict[str, Any]:
    return {
        "id": "usr-001",
        "accountId": 100042,
        "senderCompId": "ACC100042",
        "kind": kind,
        "email": None,
        "displayName": "Guest 100042",
        "role": role,
        "cancelOnDisconnect": cancel_on_disconnect,
        "isAdmin": False,
        "expiresAt": 1_800_000_000 if kind == "guest" else None,
    }


def _sample_key_record(
    *,
    key_id: str = "key-001",
    label: str = "bot-1",
    role: str = "retail",
    scopes: list[str] | None = None,
    include_scopes: bool = True,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": key_id,
        "user_id": "usr-001",
        "label": label,
        "prefix": "xyn_abc",
        "suffix": "9z1q",
        "role": role,
        "expires_at": 1_800_000_000,
        "revoked_at": None,
        "created_at": 1_799_000_000,
    }
    if include_scopes:
        record["scopes"] = scopes if scopes is not None else ["trade", "account"]
    return record


def _sample_endpoints() -> dict[str, str]:
    return {
        "api_origin": "https://xynthex.quantstratum.com",
        "fix_endpoint": "xynthex.quantstratum.com:9878",
        "sbe_oe_endpoint": "xynthex.quantstratum.com:9879",
        "sbe_md_endpoint": "xynthex.quantstratum.com:9880",
    }


async def test_auth_client_public_and_session_lifecycle() -> None:
    seen: list[tuple[str, str, str | None, str | None, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append(
            (
                request.method,
                request.url.path,
                request.headers.get("cookie"),
                request.headers.get("authorization"),
                body,
            )
        )
        if request.method == "GET" and request.url.path == "/auth/health":
            return httpx.Response(200, json={"status": "ok"})
        if request.method == "GET" and request.url.path == "/auth/config":
            return httpx.Response(
                200,
                json={
                    "googleEnabled": True,
                    "guestEnabled": True,
                    "apiOrigin": "",
                    "fixEndpoint": "xynthex.quantstratum.com:9878",
                    "sbeOeEndpoint": "xynthex.quantstratum.com:9879",
                    "sbeMdEndpoint": "xynthex.quantstratum.com:9880",
                },
            )
        if request.method == "GET" and request.url.path == "/auth/openapi.json":
            return httpx.Response(200, json={"openapi": "3.1.0", "info": {"version": "1.2.60"}})
        if request.method == "POST" and request.url.path == "/auth/guest":
            return httpx.Response(
                201,
                json=_sample_user(),
                headers={
                    "Set-Cookie": (
                        "xynthex_session=sess_initial_secret; HttpOnly; SameSite=Lax; "
                        "Secure; Path=/; Max-Age=86400"
                    )
                },
            )
        if request.method == "GET" and request.url.path == "/auth/me":
            return httpx.Response(200, json=_sample_user())
        if request.method == "POST" and request.url.path == "/auth/gateway-token":
            return httpx.Response(
                200,
                json={
                    "token": "gw_super_secret_token",
                    "accountId": 100042,
                    "senderCompId": "ACC100042",
                    "expiresAt": 1_799_000_900,
                },
                headers={
                    "Set-Cookie": (
                        "xynthex_session=sess_refreshed_secret; HttpOnly; SameSite=Lax; "
                        "Secure; Path=/; Max-Age=86400"
                    )
                },
            )
        if request.method == "POST" and request.url.path == "/auth/logout":
            return httpx.Response(
                200,
                json={"ok": True},
                headers={"Set-Cookie": "xynthex_session=; HttpOnly; Max-Age=0; Path=/"},
            )
        return httpx.Response(404, json={"error": "not found"})

    async with AuthClient(transport=httpx.MockTransport(handler)) as auth:
        assert auth.has_session is False
        assert auth.has_api_key is False

        health = await auth.health()
        assert health == {"status": "ok"}

        cfg = await auth.config()
        assert cfg.google_enabled is True
        assert cfg.guest_enabled is True
        assert cfg.fix_endpoint == "xynthex.quantstratum.com:9878"

        spec = await auth.openapi()
        assert spec["openapi"] == "3.1.0"

        guest = await auth.create_guest()
        assert guest["accountId"] == 100042
        assert guest["kind"] == UserKind.GUEST
        assert bool(auth.has_session) is True

        me = await auth.me()
        assert me["senderCompId"] == "ACC100042"

        gw = await auth.gateway_token()
        assert gw.token == "gw_super_secret_token"
        assert gw.account_id == 100042
        assert gw.sender_comp_id == "ACC100042"
        assert gw.expires_at == 1_799_000_900

        # Next request must use the refreshed cookie from gateway_token.
        await auth.me()

        logged_out = await auth.logout()
        assert logged_out == {"ok": True}
        assert bool(auth.has_session) is False

        # Subsequent call sends no Cookie header because logout cleared it.
        await auth.me()

    assert seen[0] == ("GET", "/auth/health", None, None, None)
    assert seen[1] == ("GET", "/auth/config", None, None, None)
    assert seen[2] == ("GET", "/auth/openapi.json", None, None, None)
    assert seen[3] == ("POST", "/auth/guest", None, None, None)
    assert seen[4] == ("GET", "/auth/me", "xynthex_session=sess_initial_secret", None, None)
    assert seen[5] == (
        "POST",
        "/auth/gateway-token",
        "xynthex_session=sess_initial_secret",
        None,
        None,
    )
    assert seen[6] == ("GET", "/auth/me", "xynthex_session=sess_refreshed_secret", None, None)
    assert seen[7] == ("POST", "/auth/logout", "xynthex_session=sess_refreshed_secret", None, None)
    assert seen[8] == ("GET", "/auth/me", None, None, None)


async def test_auth_client_wire_fidelity_update_deposit_and_api_keys() -> None:
    seen: list[tuple[str, str, str, str | None, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append(
            (
                request.method,
                request.url.path,
                request.url.query.decode("ascii"),
                request.headers.get("authorization"),
                body,
            )
        )
        if request.method == "PATCH" and request.url.path == "/auth/account":
            return httpx.Response(
                200,
                json=_sample_user(role="market_maker", cancel_on_disconnect=True, kind="google"),
            )
        if request.method == "POST" and request.url.path == "/auth/deposit":
            return httpx.Response(
                200,
                json={"accepted": True, "accountId": 100042, "cash": 500_000, "base": 250},
            )
        if request.method == "GET" and request.url.path == "/auth/api-keys":
            return httpx.Response(
                200,
                json={
                    "keys": [
                        _sample_key_record(key_id="k1", include_scopes=False),
                        _sample_key_record(
                            key_id="k2",
                            label="acct-key",
                            role="market_maker",
                            scopes=["trade", "account"],
                        ),
                    ]
                },
            )
        if request.method == "POST" and request.url.path == "/auth/api-keys":
            return httpx.Response(
                201,
                json={
                    "key": _sample_key_record(
                        key_id="k3",
                        label="mm-bot",
                        role="market_maker",
                        scopes=["trade"],
                    ),
                    "token": "xyn_secret_created_token",
                    "senderCompId": "ACC100042",
                    "endpoints": _sample_endpoints(),
                    "capped": True,
                },
            )
        if request.method == "DELETE" and request.url.path == "/auth/api-keys/k3":
            if request.url.query.decode("ascii") != "allow_self=true":
                return httpx.Response(
                    409,
                    json={
                        "error": (
                            "this request is authenticated with that key; "
                            "pass allow_self=true to revoke it"
                        )
                    },
                )
            return httpx.Response(200, json={"revoked": True})
        return httpx.Response(404, json={"error": "not found"})

    async with AuthClient(
        api_key="xyn_account_bearer_secret",
        transport=httpx.MockTransport(handler),
    ) as auth:
        assert auth.has_api_key
        assert not auth.has_session

        updated = await auth.update_account(
            role=AccountRole.MARKET_MAKER, cancel_on_disconnect=True
        )
        assert updated["role"] == "market_maker"
        assert updated["cancelOnDisconnect"] is True

        dep = await auth.deposit(cash=500_000, base=250)
        assert dep.accepted is True
        assert dep.account_id == 100042
        assert dep.cash == 500_000
        assert dep.base == 250

        keys = await auth.list_api_keys()
        assert len(keys) == 2
        # Legacy key without `scopes` defaults to ("trade",).
        assert keys[0].id == "k1"
        assert keys[0].scopes == (KeyScope.TRADE,)
        assert keys[1].id == "k2"
        assert keys[1].role == AccountRole.MARKET_MAKER
        assert keys[1].scopes == (KeyScope.TRADE, KeyScope.ACCOUNT)

        created = await auth.create_api_key(
            label="mm-bot",
            role="market_maker",
            ttl_days=500,
            scopes=("trade",),
        )
        assert created.token == "xyn_secret_created_token"
        assert created.sender_comp_id == "ACC100042"
        assert created.endpoints.fix_endpoint == "xynthex.quantstratum.com:9878"
        assert created.capped is True

        # Self-revoke without allow_self raises 409 AuthError.
        with pytest.raises(AuthError) as conflict_exc:
            await auth.revoke_api_key("k3")
        assert conflict_exc.value.status_code == 409
        assert "allow_self=true" in conflict_exc.value.message

        revoked = await auth.revoke_api_key("k3", allow_self=True)
        assert revoked == {"revoked": True}

    # Exact snake_case request bodies and unset field omission.
    assert seen[0] == (
        "PATCH",
        "/auth/account",
        "",
        "Bearer xyn_account_bearer_secret",
        {"role": "market_maker", "cancel_on_disconnect": True},
    )
    assert seen[1] == (
        "POST",
        "/auth/deposit",
        "",
        "Bearer xyn_account_bearer_secret",
        {"cash": 500_000, "base": 250},
    )
    assert seen[3] == (
        "POST",
        "/auth/api-keys",
        "",
        "Bearer xyn_account_bearer_secret",
        {"label": "mm-bot", "role": "market_maker", "ttl_days": 500, "scopes": ["trade"]},
    )
    assert seen[4][2] == ""
    assert seen[5][2] == "allow_self=true"


async def test_auth_client_deposit_validation_and_omits_zero_fields() -> None:
    bodies: list[object] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"accepted": True, "accountId": 1, "cash": MAX_DEPOSIT_QUANTA, "base": 0},
        )

    async with AuthClient(api_key="k", transport=httpx.MockTransport(handler)) as auth:
        with pytest.raises(CodecError, match="cash > 0 or base > 0"):
            await auth.deposit()
        with pytest.raises(CodecError, match="between 0 and"):
            await auth.deposit(cash=-1)
        with pytest.raises(CodecError, match="between 0 and"):
            await auth.deposit(base=MAX_DEPOSIT_QUANTA + 1)
        with pytest.raises(CodecError, match="exact int"):
            await auth.deposit(cash=True)

        # Exact upper bound succeeds and omits zero `base`.
        accepted = await auth.deposit(cash=MAX_DEPOSIT_QUANTA)
        assert accepted.cash == MAX_DEPOSIT_QUANTA

    assert bodies == [{"cash": MAX_DEPOSIT_QUANTA}]


async def test_auth_client_error_handling_403_429_and_non_json_5xx() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/me":
            return httpx.Response(403, json={"error": "api key lacks the account scope"})
        if request.url.path == "/auth/api-keys":
            return httpx.Response(
                429,
                json={"error": "rate limited"},
                headers={"Retry-After": "42"},
            )
        if request.url.path == "/auth/health":
            return httpx.Response(
                502,
                text="<html><body><h1>502 Bad Gateway</h1><p>nginx</p></body></html>",
                headers={"Content-Type": "text/html"},
            )
        if request.url.path == "/auth/config":
            return httpx.Response(
                503,
                text="Service Temporarily Unavailable",
                headers={"Content-Type": "text/plain"},
            )
        return httpx.Response(500, json={"error": "logout failed"})

    async with AuthClient(
        api_key="trade-only-key",
        session_cookie="keep-me",
        transport=httpx.MockTransport(handler),
    ) as auth:
        with pytest.raises(AuthError) as exc_403:
            await auth.me()
        assert exc_403.value.status_code == 403
        assert exc_403.value.message == "api key lacks the account scope"
        assert exc_403.value.retry_after is None

        with pytest.raises(AuthError) as exc_429:
            await auth.list_api_keys()
        assert exc_429.value.status_code == 429
        assert exc_429.value.message == "rate limited"
        assert exc_429.value.retry_after == 42

        with pytest.raises(AuthError) as exc_502:
            await auth.health()
        assert exc_502.value.status_code == 502
        assert "502 Bad Gateway" in exc_502.value.message

        with pytest.raises(AuthError) as exc_503:
            await auth.config()
        assert exc_503.value.status_code == 503
        assert exc_503.value.message == "Service Temporarily Unavailable"

        # 500 on logout must NOT clear the in-memory session cookie.
        with pytest.raises(AuthError) as exc_500:
            await auth.logout()
        assert exc_500.value.status_code == 500
        assert auth.has_session


async def test_auth_repr_redacts_tokens_and_cookies() -> None:
    secret_api_key = "xyn_super_secret_api_key_value"
    secret_cookie = "sess_super_secret_cookie_value"
    secret_created = "xyn_super_secret_minted_token"
    secret_gw = "gw_super_secret_gateway_token"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/api-keys":
            return httpx.Response(
                201,
                json={
                    "key": _sample_key_record(),
                    "token": secret_created,
                    "senderCompId": "ACC100042",
                    "endpoints": _sample_endpoints(),
                    "capped": False,
                },
            )
        if request.url.path == "/auth/gateway-token":
            return httpx.Response(
                200,
                json={
                    "token": secret_gw,
                    "accountId": 100042,
                    "senderCompId": "ACC100042",
                    "expiresAt": 1_800_000_000,
                },
            )
        return httpx.Response(404, json={"error": "not found"})

    async with AuthClient(
        api_key=secret_api_key,
        session_cookie=secret_cookie,
        transport=httpx.MockTransport(handler),
    ) as auth:
        auth_repr = repr(auth)
        assert secret_api_key not in auth_repr
        assert secret_cookie not in auth_repr
        assert "[REDACTED]" in auth_repr

        created = await auth.create_api_key(label="bot")
        assert secret_created not in repr(created)
        assert secret_created not in str(created)
        assert "[REDACTED]" in repr(created)

        gw = await auth.gateway_token()
        assert secret_gw not in repr(gw)
        assert secret_gw not in str(gw)
        assert "[REDACTED]" in repr(gw)


async def test_bootstrap_guest_full_flow_and_cleanup() -> None:
    calls: list[tuple[str, str, str | None, str | None, object]] = []
    minted_token = "xyn_bootstrapped_secret_token"
    cookie_val = "sess_bootstrapped_secret_cookie"

    def handler(request: httpx.Request) -> httpx.Response:
        body: object = json.loads(request.content.decode("utf-8")) if request.content else None
        calls.append(
            (
                request.method,
                request.url.path,
                request.headers.get("cookie"),
                request.headers.get("authorization"),
                body,
            )
        )
        if request.method == "POST" and request.url.path == "/auth/guest":
            return httpx.Response(
                201,
                json=_sample_user(),
                headers={"Set-Cookie": f"xynthex_session={cookie_val}; HttpOnly; Path=/"},
            )
        if request.method == "PATCH" and request.url.path == "/auth/account":
            return httpx.Response(
                200,
                json=_sample_user(role="market_maker", cancel_on_disconnect=True),
            )
        if request.method == "POST" and request.url.path == "/auth/deposit":
            return httpx.Response(
                200,
                json={"accepted": True, "accountId": 100042, "cash": 1_000_000, "base": 0},
            )
        if request.method == "POST" and request.url.path == "/auth/api-keys":
            return httpx.Response(
                201,
                json={
                    "key": _sample_key_record(
                        label="client-bootstrap",
                        role="market_maker",
                        scopes=["trade", "account"],
                    ),
                    "token": minted_token,
                    "senderCompId": "ACC100042",
                    "endpoints": _sample_endpoints(),
                    "capped": True,
                },
            )
        if request.method == "GET" and request.url.path == "/api/v1/account":
            return httpx.Response(200, json={"accountId": 100042})
        if request.method == "POST" and request.url.path == "/auth/logout":
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404, json={"error": "not found"})

    guest = await bootstrap_guest(
        role="market_maker",
        cancel_on_disconnect=True,
        cash=1_000_000,
        ttl_days=7,
        transport=httpx.MockTransport(handler),
    )
    try:
        assert guest.user["role"] == "market_maker"
        assert guest.user["cancelOnDisconnect"] is True
        assert guest.api_key.token == minted_token
        assert guest.api_key.capped is True
        assert bool(guest.auth.has_session) is True

        # GuestSession repr must not leak token or cookie.
        guest_repr = repr(guest)
        assert minted_token not in guest_repr
        assert cookie_val not in guest_repr

        # Returned RestClient is pre-authenticated with the minted API key.
        acct = await guest.rest.account()
        assert acct["accountId"] == 100042
    finally:
        await guest.close(logout=True)

    assert bool(guest.auth.has_session) is False
    assert calls == [
        ("POST", "/auth/guest", None, None, None),
        (
            "PATCH",
            "/auth/account",
            f"xynthex_session={cookie_val}",
            None,
            {"role": "market_maker", "cancel_on_disconnect": True},
        ),
        (
            "POST",
            "/auth/deposit",
            f"xynthex_session={cookie_val}",
            None,
            {"cash": 1_000_000},
        ),
        (
            "POST",
            "/auth/api-keys",
            f"xynthex_session={cookie_val}",
            None,
            {"label": "client-bootstrap", "ttl_days": 7, "scopes": ["trade", "account"]},
        ),
        ("GET", "/api/v1/account", None, f"Bearer {minted_token}", None),
        ("POST", "/auth/logout", f"xynthex_session={cookie_val}", None, None),
    ]
