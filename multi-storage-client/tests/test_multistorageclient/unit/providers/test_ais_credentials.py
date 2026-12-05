# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from unittest.mock import Mock, patch

import pytest
from requests import Request

from multistorageclient.providers.ais import AIStoreStorageProvider
from multistorageclient.types import Credentials, CredentialsProvider


def credentials(token: str, expiration: str | None = "2099-01-01T00:00:00+00:00") -> Credentials:
    return Credentials(access_key="", secret_key="", token=token, expiration=expiration)


def test_ais_uses_renewed_credentials_without_recreating_client():
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.return_value = credentials("initial")
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    client = provider.client
    session = client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send:
        send.return_value.status_code = 206
        send.return_value.headers = {}
        send.return_value.iter_content.side_effect = lambda **kw: iter([b"content"])
        assert provider.get_object("bucket/key") == b"content"
        assert send.call_args.args[0].headers["Authorization"] == "Bearer initial"
        source.get_credentials.return_value = credentials("renewed")
        assert provider.get_object("bucket/key") == b"content"
        assert send.call_args.args[0].headers["Authorization"] == "Bearer renewed"
        assert provider.client is client
        source.get_credentials.side_effect = RuntimeError("refresh failed")
        with pytest.raises(RuntimeError, match="refresh failed"):
            provider.get_object("bucket/key")
        assert send.call_count == 2


def test_ais_refreshes_each_request_within_an_operation():
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.side_effect = [credentials("initial"), credentials("page-1"), credentials("page-2")]
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    session = provider.client.bucket("bucket").client.session_manager.session

    def prepare_pages():
        return [
            session.prepare_request(Request("GET", "https://ais.test/page")).headers["Authorization"] for _ in range(2)
        ]

    assert provider._translate_errors(prepare_pages, operation="LIST", bucket="bucket", key="") == [
        "Bearer page-1",
        "Bearer page-2",
    ]


def test_ais_static_credentials_are_not_refetched():
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.return_value = credentials("static", expiration=None)
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    session = provider.client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send:
        send.return_value.status_code = 206
        send.return_value.headers = {}
        send.return_value.iter_content.side_effect = lambda **kw: iter([b"content"])
        for _ in range(2):
            assert provider.get_object("bucket/key") == b"content"
            assert send.call_args.args[0].headers["Authorization"] == "Bearer static"
    source.get_credentials.assert_called_once()
