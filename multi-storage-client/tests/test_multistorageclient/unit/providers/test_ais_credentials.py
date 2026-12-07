# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import os
from unittest.mock import Mock, patch

import pytest
from requests import HTTPError, Request, Response

from multistorageclient.providers.ais import AIStoreStorageProvider
from multistorageclient.providers.file_credentials import FileBasedCredentialsProvider
from multistorageclient.types import Credentials, CredentialsProvider


def credentials(token: str | None, expiration: str | None = "2099-01-01T00:00:00+00:00") -> Credentials:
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
        with pytest.raises(RuntimeError, match="Failed to refresh AIStore credentials"):
            provider.get_object("bucket/key")
        assert send.call_count == 2


def test_ais_refreshes_each_request_within_an_operation(tmp_path):
    credential_file = tmp_path / "credentials.json"

    def write_credentials(token, mtime):
        credential_file.write_text(
            json.dumps(
                {
                    "Version": 1,
                    "AccessKeyId": "",
                    "SecretAccessKey": "",
                    "SessionToken": token,
                    "Expiration": "2099-01-01T00:00:00+00:00",
                }
            )
        )
        os.utime(credential_file, (mtime, mtime))

    write_credentials("initial", 100)
    source = FileBasedCredentialsProvider(str(credential_file))
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    session = provider.client.bucket("bucket").client.session_manager.session

    def prepare_pages():
        headers = []
        for page in range(1, 3):
            write_credentials(f"page-{page}", 100 + page)
            headers.append(session.prepare_request(Request("GET", "https://ais.test/page")).headers["Authorization"])
        return headers

    assert provider._translate_errors(prepare_pages, operation="LIST", bucket="bucket", key="") == [
        "Bearer page-1",
        "Bearer page-2",
    ]


@pytest.mark.parametrize("credential_method", ["refresh_credentials", "get_credentials"])
@pytest.mark.parametrize("operation", ["get_object", "get_object_metadata", "is_file"])
def test_ais_credential_errors_are_not_missing_objects(credential_method, operation):
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.return_value = credentials("initial")
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    response = Response()
    response.status_code = 404
    error = HTTPError("Credential service endpoint not found", response=response)
    getattr(source, credential_method).side_effect = error
    session = provider.client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send, patch.object(provider, "_is_dir") as is_dir:
        with pytest.raises(RuntimeError, match="Failed to refresh AIStore credentials") as caught:
            getattr(provider, operation)("bucket/key")
        assert caught.value.__cause__ is not None
        assert caught.value.__cause__.__cause__ is error
        send.assert_not_called()
        is_dir.assert_not_called()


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
    source.refresh_credentials.assert_not_called()


@pytest.mark.parametrize("symlink", [False, True])
def test_ais_refresh_failure_after_content_write_does_not_roll_back(symlink):
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.return_value = credentials("initial")
    source.refresh_credentials.side_effect = [None, RuntimeError("refresh failed")]
    provider = AIStoreStorageProvider(endpoint="http://ais.test", skip_verify=False, credentials_provider=source)
    session = provider.client.bucket("bucket").client.session_manager.session
    response = Response()
    response.status_code = 200
    with patch.object(session, "send", return_value=response) as send:
        with pytest.raises(RuntimeError, match="Failed to refresh AIStore credentials"):
            if symlink:
                provider.make_symlink("bucket/key", "bucket/target")
            else:
                provider.put_object("bucket/key", b"content", attributes={"label": "value"})
        send.assert_called_once()
        request = send.call_args.args[0]
        assert request.method == "PUT"
        assert (request.body or b"") == (b"" if symlink else b"content")


@pytest.mark.parametrize("token", [None, ""])
def test_ais_rejects_missing_refreshed_token(token):
    source = Mock(spec=CredentialsProvider)
    source.get_credentials.return_value = credentials("initial")
    provider = AIStoreStorageProvider(endpoint="https://ais.test", skip_verify=False, credentials_provider=source)
    source.get_credentials.return_value = credentials(token)
    session = provider.client.bucket("bucket").client.session_manager.session
    with patch.object(session, "send") as send:
        with pytest.raises(RuntimeError, match="Failed to refresh AIStore credentials"):
            provider.get_object("bucket/key")
        send.assert_not_called()
