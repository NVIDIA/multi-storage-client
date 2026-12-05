# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import io
import json
import pickle
import ssl
import subprocess
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from http.client import HTTPMessage
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.providers.ais import AIStoreStorageProvider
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
        patch("multistorageclient.providers.spiffe.time.monotonic", return_value=100) as clock,
    ):
        workload.return_value.__enter__.return_value.fetch_jwt_svid.return_value = SimpleNamespace(
            token="identity-token"
        )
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
        yield workload, opener, clock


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
    with patch("multistorageclient.providers.spiffe.os.getpid", return_value=-1):
        provider.get_credentials()
    assert opener.open.call_count == 3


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


def test_failed_refresh_blocks_ais_request(exchange):
    _, opener, clock = exchange
    credentials = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    provider = AIStoreStorageProvider(endpoint="https://ais.test", credentials_provider=credentials)
    session = provider.client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send:
        send.return_value.status_code = 206
        send.return_value.headers = {}
        send.return_value.iter_content.return_value = [b"content"]
        assert provider.get_object("bucket/key") == b"content"
        assert send.call_args.args[0].headers["Authorization"] == "Bearer access-token"
        clock.return_value = 340
        opener.open.side_effect = urllib.error.HTTPError("https://exchange.test/token", 403, "denied", Message(), None)
        with pytest.raises(RuntimeError, match="HTTP 403"):
            provider.get_object("bucket/key")
        send.assert_called_once()


def test_ais_reuses_client_with_refreshed_token(exchange):
    _, opener, clock = exchange
    credentials = SPIFFETokenExchangeCredentialsProvider(**OPTIONS)
    provider = AIStoreStorageProvider(endpoint="https://ais.test", credentials_provider=credentials)
    client = provider.client
    session = client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send:
        send.return_value.status_code = 206
        send.return_value.headers = {}
        send.return_value.iter_content.side_effect = lambda **kw: iter([b"content"])
        provider.get_object("bucket/key")
        clock.return_value = 340
        opener.open.side_effect = lambda *a, **kw: io.BytesIO(
            json.dumps(
                {
                    "access_token": "rotated",
                    "token_type": "Bearer",
                    "expires_in": 300,
                }
            ).encode()
        )
        provider.get_object("bucket/key")
        assert send.call_args.args[0].headers["Authorization"] == "Bearer rotated"
        assert provider.client is client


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


def test_https_exchange_and_msc_reads(tmp_path):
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
    received, exchanges = [], []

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

        def do_GET(self):
            received.append(self.headers.get("Authorization"))
            self.send_response(200 if received[-1] == f"Bearer token-{len(exchanges)}" else 401)
            self.send_header("Content-Length", "7")
            self.end_headers()
            self.wfile.write(b"content")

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
            config = StorageClientConfig.from_dict(
                {
                    "profiles": {
                        "test": {
                            "storage_provider": {
                                "type": "ais",
                                "options": {
                                    "base_path": "bucket",
                                    "endpoint": endpoint,
                                    "skip_verify": False,
                                    "ca_cert": str(cert),
                                },
                            },
                            "credentials_provider": {
                                "type": "SPIFFETokenExchangeCredentials",
                                "options": {
                                    **OPTIONS,
                                    "token_endpoint": endpoint + "/token",
                                    "ca_cert": str(cert),
                                },
                            },
                        }
                    }
                },
                "test",
            )
            client = StorageClient(config)
            assert client.read("key") == b"content"
            credentials = config.credentials_provider
            assert isinstance(credentials, SPIFFETokenExchangeCredentialsProvider)
            credentials._refresh_at = 0
            assert client.read("key") == b"content"
            assert received == ["Bearer token-1", "Bearer token-2"]
            assert all(f["subject_token"] == ["svid"] for f in exchanges)
            untrusted_options = OPTIONS.copy()
            untrusted_options["token_endpoint"] = endpoint + "/token"
            with pytest.raises(urllib.error.URLError):
                SPIFFETokenExchangeCredentialsProvider(**untrusted_options).get_credentials()
            assert len(exchanges) == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
