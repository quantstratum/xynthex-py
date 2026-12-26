# SPDX-License-Identifier: MIT
"""Shared pytest fixtures for xynthex-py tests."""

from __future__ import annotations

import ssl
import subprocess

import pytest


@pytest.fixture(scope="session")
def tls_contexts(tmp_path_factory: pytest.TempPathFactory) -> tuple[ssl.SSLContext, ssl.SSLContext]:
    """Generate a self-signed loopback TLS certificate and return ``(server_ctx, client_ctx)``."""
    tls_dir = tmp_path_factory.mktemp("tls")
    cfg_path = tls_dir / "openssl.cnf"
    cert_path = tls_dir / "cert.pem"
    key_path = tls_dir / "key.pem"
    cfg_path.write_text(
        "[req]\n"
        "distinguished_name = dn\n"
        "x509_extensions = v3_ext\n"
        "prompt = no\n"
        "[dn]\n"
        "CN = 127.0.0.1\n"
        "[v3_ext]\n"
        "basicConstraints = critical,CA:TRUE\n"
        "keyUsage = critical,digitalSignature,keyEncipherment,keyCertSign\n"
        "subjectAltName = IP:127.0.0.1\n",
        encoding="ascii",
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "1",
            "-nodes",
            "-config",
            str(cfg_path),
        ],
        check=True,
        capture_output=True,
    )

    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))

    client_ctx = ssl.create_default_context(cafile=str(cert_path))
    return server_ctx, client_ctx
