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

from unittest.mock import MagicMock, patch

import pytest
import requests
from huggingface_hub.errors import EntryNotFoundError, HfHubHTTPError, LocalEntryNotFoundError

from multistorageclient.providers.huggingface import HuggingFaceStorageProvider
from multistorageclient.types import RetryableError


@pytest.fixture
def hf_provider():
    with patch("multistorageclient.providers.huggingface.HfApi", return_value=MagicMock()):
        yield HuggingFaceStorageProvider(repository_id="org/repo")


def test_download_retries_when_hub_unreachable(hf_provider, tmp_path):
    """hf_hub_download raises LocalEntryNotFoundError when it can't reach the Hub, so the file may still exist."""
    hf_provider._hf_client.hf_hub_download.side_effect = LocalEntryNotFoundError("connection error")

    with pytest.raises(RetryableError):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


def _unreachable_with_http_status(status_code: int) -> LocalEntryNotFoundError:
    response = requests.Response()
    response.status_code = status_code
    try:
        try:
            raise HfHubHTTPError(f"{status_code} error", response=response)
        except HfHubHTTPError as http_error:
            raise LocalEntryNotFoundError("cannot find the requested files in the local cache") from http_error
    except LocalEntryNotFoundError as error:
        return error


@pytest.mark.parametrize("status_code", [429, 500, 503])
def test_download_retries_transient_http_error_behind_unreachable_hub(hf_provider, tmp_path, status_code):
    hf_provider._hf_client.hf_hub_download.side_effect = _unreachable_with_http_status(status_code)

    with pytest.raises(RetryableError, match=f"status_code: {status_code}"):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


def test_download_does_not_retry_permanent_http_error_behind_unreachable_hub(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = _unreachable_with_http_status(403)

    with pytest.raises(RuntimeError, match="HuggingFace API error during GET"):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


def test_download_rate_limit_carries_reset_time(hf_provider, tmp_path):
    response = requests.Response()
    response.status_code = 429
    response.headers["RateLimit"] = '"api";r=0;t=142'
    hf_provider._hf_client.hf_hub_download.side_effect = HfHubHTTPError("429 Too Many Requests", response=response)

    with pytest.raises(RetryableError) as exc_info:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))

    assert exc_info.value.retry_after == 142


def test_download_rate_limit_without_reset_time(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = _unreachable_with_http_status(429)

    with pytest.raises(RetryableError) as exc_info:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))

    assert exc_info.value.retry_after is None


def test_download_missing_file_raises_file_not_found(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = EntryNotFoundError("404 entry not found")

    with pytest.raises(FileNotFoundError, match="File not found in HuggingFace repository: data/a.bin"):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))
