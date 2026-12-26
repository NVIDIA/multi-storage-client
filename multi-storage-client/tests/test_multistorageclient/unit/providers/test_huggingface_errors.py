# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from huggingface_hub.errors import EntryNotFoundError, LocalEntryNotFoundError
from huggingface_hub.utils import httpx

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.providers.huggingface import HuggingFaceStorageProvider
from multistorageclient.types import RetryableError, RetryConfig


@pytest.fixture
def hf_provider():
    with patch("multistorageclient.providers.huggingface.HfApi", return_value=MagicMock()):
        yield HuggingFaceStorageProvider(repository_id="org/repo")


@pytest.fixture
def hf_storage_client(hf_provider):
    return StorageClient(
        StorageClientConfig(
            profile="test",
            storage_provider=hf_provider,
            retry_config=RetryConfig(attempts=3, delay=0),
        )
    )


def test_download_retries_when_hub_unreachable(hf_provider, tmp_path):
    """hf_hub_download raises LocalEntryNotFoundError when it can't reach the Hub, so the file may still exist."""
    hf_provider._hf_client.hf_hub_download.side_effect = LocalEntryNotFoundError("connection error")

    with pytest.raises(RetryableError):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


def test_download_missing_file_raises_file_not_found(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = EntryNotFoundError("404 entry not found")

    with pytest.raises(FileNotFoundError, match="File not found in HuggingFace repository: data/a.bin"):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


@pytest.mark.parametrize("remote_path", ["model.bin", "data/model.bin", "copy.bin", "copy.bin/model.bin"])
def test_download_keeps_other_files_beside_the_destination(hf_provider, tmp_path, remote_path):
    """The Hub client writes the file under its repository path in the directory that it is given."""

    def hf_hub_download(filename, local_dir, **kwargs):
        path = Path(local_dir, filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"new")
        return str(path)

    hf_provider._hf_client.hf_hub_download.side_effect = hf_hub_download
    (tmp_path / "model.bin").write_bytes(b"mine")

    assert hf_provider._download_file(remote_path, str(tmp_path / "copy.bin")) == 3

    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {"model.bin": b"mine", "copy.bin": b"new"}


@pytest.mark.parametrize(
    "error_type",
    [httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError, ConnectionError, TimeoutError, OSError],
)
def test_download_retries_transport_errors(hf_provider, tmp_path, error_type):
    error = error_type("connection interrupted")
    hf_provider._hf_client.hf_hub_download.side_effect = error

    with pytest.raises(RetryableError) as exc_info:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))

    assert exc_info.value.__cause__ is error


@pytest.mark.parametrize("seekable", [True, False])
@pytest.mark.parametrize("error_type", [httpx.ReadTimeout, httpx.ConnectError, OSError])
def test_upload_transport_failure_does_not_replay_consumed_stream(hf_provider, hf_storage_client, seekable, error_type):
    payload = b"original upload content"
    stream = io.BytesIO(payload) if seekable else Mock(spec=["read"], read=io.BytesIO(payload).read)
    committed = []
    error = error_type("upload response lost")

    def upload(**kwargs):
        committed.append(Path(kwargs["path_or_fileobj"]).read_bytes())
        if len(committed) == 1:
            raise error

    hf_provider._hf_client.upload_file.side_effect = upload

    with patch("time.sleep") as sleep, pytest.raises(RuntimeError, match="outcome is unknown") as exc_info:
        hf_storage_client.upload_file("data/a.bin", stream)

    assert committed == [payload]
    assert exc_info.value.__cause__ is error
    sleep.assert_not_called()


def test_write_transport_failure_does_not_overwrite_newer_content(hf_provider, hf_storage_client):
    committed = {}
    error = httpx.ReadTimeout("upload response lost")

    def upload(**kwargs):
        committed["data/a.bin"] = Path(kwargs["path_or_fileobj"]).read_bytes()
        if hf_provider._hf_client.upload_file.call_count == 1:
            committed["data/a.bin"] = b"newer writer content"
            raise error

    hf_provider._hf_client.upload_file.side_effect = upload

    with patch("time.sleep") as sleep, pytest.raises(RuntimeError, match="outcome is unknown"):
        hf_storage_client.write("data/a.bin", b"original content")

    assert committed["data/a.bin"] == b"newer writer content"
    hf_provider._hf_client.upload_file.assert_called_once()
    sleep.assert_not_called()


def test_bulk_delete_transport_failure_does_not_delete_recreated_file(hf_provider, hf_storage_client):
    objects = {"data/a.bin": b"original content", "data/b.bin": b"untouched content"}

    def delete(**kwargs):
        path = kwargs["path_in_repo"]
        objects.pop(path, None)
        if hf_provider._hf_client.delete_file.call_count == 1:
            objects[path] = b"recreated content"
            raise httpx.ReadTimeout("delete response lost")

    hf_provider._hf_client.delete_file.side_effect = delete

    with patch("time.sleep") as sleep, pytest.raises(RuntimeError, match="outcome is unknown"):
        hf_storage_client.delete_many(["data/a.bin", "data/b.bin"])

    assert objects == {"data/a.bin": b"recreated content", "data/b.bin": b"untouched content"}
    hf_provider._hf_client.delete_file.assert_called_once()
    sleep.assert_not_called()


def test_provider_ignores_legacy_hf_transfer_flag(monkeypatch, hf_provider):
    monkeypatch.setenv("HF_HUB_ENABLE_HF_TRANSFER", "1")

    with (
        patch("multistorageclient.providers.huggingface.HfApi", return_value=hf_provider._hf_client),
        patch("importlib.util.find_spec", return_value=None),
    ):
        HuggingFaceStorageProvider(repository_id="org/repo")
