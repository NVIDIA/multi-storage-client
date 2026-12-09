# SPDX-FileCopyrightText: Copyright (c) 2024 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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


import os

import pytest


def enable_xet():
    """
    Enable HuggingFace XET mode by removing HF_HUB_DISABLE_XET.
    """

    os.environ.pop("HF_HUB_DISABLE_XET", None)


@pytest.mark.parametrize("profile_name", ["test-hf-private-dataset"])
def test_hf_shortcuts_xet(profile_name):
    """Test HuggingFace using common shortcuts test pattern."""
    # enable_xet()
    # common.test_shortcuts(profile_name)


@pytest.mark.parametrize("profile_name", ["test-hf-private-dataset"])
def test_hf_storage_client_xet(profile_name):
    """Test HuggingFace using common storage client test pattern."""
    # Commented out until HF rate limiting issue is resolved.
    # enable_xet()
    # common.test_storage_client(profile_name)


def test_parse_rate_limit_headers_basic():
    """Test basic rate limit header parsing."""
    from unittest.mock import Mock

    from multistorageclient.providers.huggingface import HuggingFaceStorageProvider

    provider = HuggingFaceStorageProvider(repository_id="test/repo", repo_type="model")

    # Test with full rate limit info
    mock_response = Mock()
    mock_response.headers = {
        "RateLimit": '"api";r=50;t=142',
        "RateLimit-Policy": '"fixed window";"api";q=10000;w=300',
    }

    result = provider._parse_rate_limit_headers(mock_response)

    assert "Requests remaining in current window: 50" in result
    assert "Rate limit resets in: 142 seconds" in result
    assert "10000 requests per 5-minute window" in result


def test_parse_rate_limit_headers_zero_remaining():
    """Test rate limit header parsing when quota is exhausted."""
    from unittest.mock import Mock

    from multistorageclient.providers.huggingface import HuggingFaceStorageProvider

    provider = HuggingFaceStorageProvider(repository_id="test/repo", repo_type="model")

    mock_response = Mock()
    mock_response.headers = {
        "RateLimit": '"api";r=0;t=299',
        "RateLimit-Policy": '"fixed window";"api";q=2500;w=300',
    }

    result = provider._parse_rate_limit_headers(mock_response)

    assert "Requests remaining in current window: 0" in result
    assert "Rate limit resets in: 299 seconds" in result


def test_parse_rate_limit_headers_none_response():
    """Test rate limit header parsing with None response."""
    from multistorageclient.providers.huggingface import HuggingFaceStorageProvider

    provider = HuggingFaceStorageProvider(repository_id="test/repo", repo_type="model")

    result = provider._parse_rate_limit_headers(None)

    assert result == ""
