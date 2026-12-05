# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import io
import json
import multiprocessing
import os
import pickle
import ssl
import subprocess
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPMessage
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs

import pytest

from multistorageclient import StorageClientConfig
from multistorageclient.providers.spiffe import SPIFFETokenExchangeCredentialsProvider

OPTIONS: dict[str, Any] = {
    "token_endpoint": "https://exchange.test/token",
    "audience": "storage",
    "spiffe_audience": "exchange",
}


@pytest.fixture
def exchange():
    with (
        patch("multistorageclient.providers.spiffe.WorkloadApiClient") as workload,
        patch("multistorageclient.providers.spiffe.urllib.request.build_opener") as build,
        patch("multistorageclient.providers.spiffe.time") as clock,
    ):
        workload.return_value.__enter__.return_value.fetch_jwt_svid.return_value = SimpleNamespace(
            token="identity-token"
        )
        clock.monotonic.return_value = 100
        opener = build.return_value
        opener.open.side_effect = lambda *a, **kw: io.BytesIO(
            json.dumps(
                {
                    "access_token": "access-token",
                    "token_type": "Bearer",
                    "expires_in": 300,
                }
            ).encode()
        )
        yield workload, opener, clock.monotonic


def test_refresh_and_config_loading(exchange):
    workload, opener, clock = exchange
    config = StorageClientConfig.from_dict(
        {
            "profiles": {
                "test": {
                    "storage_provider": {"type": "file", "options": {"base_path": "/tmp"}},
                    "credentials_provider": {"type": "SPIFFETokenExchangeCredentials", "options": OPTIONS.copy()},
                }
            }
        },
        "test",
    )
    provider = config.credentials_provider
    assert isinstance(provider, SPIFFETokenExchangeCredentialsProvider)
    first = provider.get_credentials()
    assert first.token == "access-token" and not first.is_expired()
    clock.return_value = 339
    assert provider.get_credentials() is first
    opener.open.assert_called_once()
    clock.return_value = 340
    assert provider.get_credentials() is not first
    assert opener.open.call_count == 2
    workload.return_value.__enter__.return_value.fetch_jwt_svid.assert_called_with(audience={"exchange"})
    form = parse_qs(opener.open.call_args.args[0].data.decode())
    assert form["subject_token"] == ["identity-token"]
    assert form["audience"] == ["storage"]
    assert form["grant_type"] == ["urn:ietf:params:oauth:grant-type:token-exchange"]


def test_concurrent_refresh_and_serialization(exchange):
    _, opener, _ = exchange
    provider = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    barrier = threading.Barrier(8)

    def get(_):
        barrier.wait()
        return provider.get_credentials()

    with ThreadPoolExecutor(max_workers=8) as pool:
        values = list(pool.map(get, range(8)))
    assert all(v is values[0] for v in values)
    opener.open.assert_called_once()
    serialized = pickle.dumps(provider)
    assert b"access-token" not in serialized and b"identity-token" not in serialized
    pickle.loads(serialized).get_credentials()
    assert opener.open.call_count == 2


@pytest.mark.parametrize(
    "provider_type",
    ["SPIFFETokenExchangeCredentials", "multistorageclient.providers.spiffe.SPIFFETokenExchangeCredentialsProvider"],
)
@pytest.mark.parametrize("exchange_options", [{}, {"timeout": 12.0, "ca_cert": "exchange-ca.pem"}])
def test_exchange_options_are_independent_of_storage(exchange, provider_type, exchange_options):
    with patch("multistorageclient.providers.spiffe.ssl.create_default_context") as tls:
        config = StorageClientConfig.from_dict(
            {
                "profiles": {
                    "test": {
                        "storage_provider": {
                            "type": "ais",
                            "options": {
                                "base_path": "bucket",
                                "endpoint": "https://ais.test",
                                "timeout": (3.0, 10.0),
                                "ca_cert": "ais-ca.pem",
                                "skip_verify": False,
                            },
                        },
                        "credentials_provider": {"type": provider_type, "options": OPTIONS | exchange_options},
                    }
                }
            },
            "test",
        )
    provider = config.credentials_provider
    assert isinstance(provider, SPIFFETokenExchangeCredentialsProvider)
    assert provider._options["timeout"] == exchange_options.get("timeout", 45.0)
    assert provider._options["ca_cert"] == exchange_options.get("ca_cert")
    tls.assert_called_once_with(cafile=exchange_options.get("ca_cert"))


def test_same_named_custom_provider_inherits_storage_options(monkeypatch):
    import sys

    class SPIFFETokenExchangeCredentialsProvider:
        def __init__(self, timeout=45.0):
            self.timeout = timeout

    module = ModuleType("custom_credentials")
    module.__dict__["SPIFFETokenExchangeCredentialsProvider"] = SPIFFETokenExchangeCredentialsProvider
    monkeypatch.setitem(sys.modules, module.__name__, module)
    config = StorageClientConfig.from_dict(
        {
            "profiles": {
                "test": {
                    "storage_provider": {"type": "file", "options": {"base_path": "/tmp", "timeout": 12.0}},
                    "credentials_provider": {"type": "custom_credentials.SPIFFETokenExchangeCredentialsProvider"},
                }
            }
        },
        "test",
    )
    assert isinstance(config.credentials_provider, SPIFFETokenExchangeCredentialsProvider)
    assert config.credentials_provider.timeout == 12.0


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")
def test_concurrent_refresh_after_fork_with_inherited_lock(exchange):
    _, opener, _ = exchange
    provider = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    parent_credentials = provider.get_credentials()
    context = multiprocessing.get_context("fork")
    receiver, sender = context.Pipe(duplex=False)

    def child():
        assert provider._credentials is None
        assert not provider._lock.locked()
        barrier = threading.Barrier(8)

        def get(_):
            barrier.wait()
            return provider.get_credentials()

        with ThreadPoolExecutor(max_workers=8) as pool:
            values = list(pool.map(get, range(8)))
        sender.send((all(v is values[0] for v in values), values[0] is not parent_credentials, opener.open.call_count))
        sender.close()

    process = context.Process(target=child)
    try:
        with provider._lock:
            process.start()
        sender.close()
        process.join(timeout=10)
        assert not process.is_alive(), "Child credential refresh deadlocked"
        assert process.exitcode == 0
        assert receiver.poll()
        assert receiver.recv() == (True, True, 2)
        assert provider.get_credentials() is parent_credentials
        opener.open.assert_called_once()
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
        receiver.close()
        sender.close()


@pytest.mark.parametrize("lifetime", [1, 30])
def test_short_lived_tokens_are_cached(exchange, lifetime):
    _, opener, clock = exchange
    opener.open.side_effect = lambda *a, **kw: io.BytesIO(
        json.dumps(
            {
                "access_token": "short",
                "token_type": "Bearer",
                "expires_in": lifetime,
            }
        ).encode()
    )
    provider = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    first = provider.get_credentials()
    clock.return_value = 100 + lifetime / 2
    assert provider.get_credentials() is first
    opener.open.assert_called_once()


@pytest.mark.parametrize(
    "result",
    [
        {},
        {"access_token": "secret", "token_type": "Bearer", "expires_in": 0},
        {"access_token": "secret", "token_type": "Bearer", "expires_in": "nan"},
        {"access_token": "secret", "token_type": "Other", "expires_in": 300},
        {"access_token": "", "token_type": "Bearer", "expires_in": 300},
        ["secret"],
    ],
)
def test_invalid_response_is_not_cached_or_disclosed(exchange, result):
    _, opener, _ = exchange
    opener.open.side_effect = lambda *a, **kw: io.BytesIO(json.dumps(result).encode())
    provider = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    with pytest.raises(ValueError) as error:
        provider.get_credentials()
    assert "secret" not in str(error.value)
    assert provider._credentials is None


@pytest.mark.parametrize(
    "options",
    [
        {"token_endpoint": "http://exchange.test/token"},
        {"audience": ""},
        {"spiffe_audience": ""},
        {"token_endpoint": "https://user:password@exchange.test/token"},
        {"timeout": 0},
        {"refresh_margin": -1},
    ],
)
def test_invalid_configuration(options):
    with pytest.raises(ValueError):
        SPIFFETokenExchangeCredentialsProvider(**(OPTIONS | options))


def test_redirect_is_refused(exchange):
    from multistorageclient.providers.spiffe import _NoRedirect

    with pytest.raises(RuntimeError, match="redirect"):
        _NoRedirect().redirect_request(
            urllib.request.Request("https://exchange.test/token"),
            io.BytesIO(),
            307,
            "redirect",
            HTTPMessage(),
            "https://other.test/token",
        )


def test_https_exchange_and_renewal(tmp_path):
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
        ],
        capture_output=True,
        check=True,
    )
    exchanges = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_POST(self):
            form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
            exchanges.append(form)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "access_token": f"token-{len(exchanges)}",
                        "token_type": "Bearer",
                        "expires_in": 300,
                    }
                ).encode()
            )

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"https://localhost:{server.server_port}"
    try:
        with patch("multistorageclient.providers.spiffe.WorkloadApiClient") as workload:
            workload.return_value.__enter__.return_value.fetch_jwt_svid.return_value = SimpleNamespace(token="svid")
            provider = SPIFFETokenExchangeCredentialsProvider(
                token_endpoint=endpoint + "/token",
                audience=OPTIONS["audience"],
                spiffe_audience=OPTIONS["spiffe_audience"],
                ca_cert=str(cert),
            )
            assert provider.get_credentials().token == "token-1"
            assert provider.get_credentials().token == "token-1"
            assert len(exchanges) == 1
            provider._refresh_at = 0
            assert provider.get_credentials().token == "token-2"
            assert all(form["subject_token"] == ["svid"] for form in exchanges)
            untrusted_options = OPTIONS.copy()
            untrusted_options["token_endpoint"] = endpoint + "/token"
            with pytest.raises(urllib.error.URLError):
                SPIFFETokenExchangeCredentialsProvider(**untrusted_options).get_credentials()
            assert len(exchanges) == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
