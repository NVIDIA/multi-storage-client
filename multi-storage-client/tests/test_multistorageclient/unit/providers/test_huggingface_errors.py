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
from huggingface_hub.errors import (
    EntryNotFoundError,
    HfHubHTTPError,
    LocalEntryNotFoundError,
    RepositoryNotFoundError,
)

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


def test_download_missing_file_raises_file_not_found(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = EntryNotFoundError("404 entry not found")

    with pytest.raises(FileNotFoundError, match="File not found in HuggingFace repository: data/a.bin"):
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))


RATE_LIMIT_HEADERS = {
    "RateLimit": '"resolvers";r=0;t=142',
    "RateLimit-Policy": '"fixed window";"resolvers";q=3000;w=300',
}
RATE_LIMIT_INFO = (
    "Requests remaining in current window: 0 | Rate limit resets in: 142 seconds | "
    "Rate limit policy: 3000 requests per 5-minute window"
)


def _hub_response(status_code: int) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response.headers.update(RATE_LIMIT_HEADERS)
    return response


def test_unreachable_hub_error_includes_rate_limit_info(hf_provider, tmp_path):
    """hf_hub_download wraps a 429 from the Hub in LocalEntryNotFoundError, so the rate limit comes from its cause."""
    try:
        try:
            raise HfHubHTTPError("429 Too Many Requests", response=_hub_response(429))
        except HfHubHTTPError as http_error:
            raise LocalEntryNotFoundError("cannot find the requested files in the local cache") from http_error
    except LocalEntryNotFoundError as error:
        hf_provider._hf_client.hf_hub_download.side_effect = error

    with pytest.raises(RetryableError) as excinfo:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))
    assert str(excinfo.value).endswith(f" | {RATE_LIMIT_INFO}")


def test_unreachable_hub_error_without_response_has_no_rate_limit_info(hf_provider, tmp_path):
    hf_provider._hf_client.hf_hub_download.side_effect = LocalEntryNotFoundError("connection error")

    with pytest.raises(RetryableError) as excinfo:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))
    assert "Rate limit" not in str(excinfo.value)


@pytest.mark.parametrize(
    "error",
    [
        EntryNotFoundError("404 entry not found", response=_hub_response(404)),
        RepositoryNotFoundError("404 repository not found", response=_hub_response(404)),
        HfHubHTTPError("404 not found", response=_hub_response(404)),
    ],
)
def test_not_found_error_includes_rate_limit_info(hf_provider, tmp_path, error):
    hf_provider._hf_client.hf_hub_download.side_effect = error

    with pytest.raises(FileNotFoundError) as excinfo:
        hf_provider._download_file("data/a.bin", str(tmp_path / "a.bin"))
    assert str(excinfo.value).endswith(f" | {RATE_LIMIT_INFO}")
