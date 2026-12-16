# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from io import BytesIO
from platform import python_version
from threading import Event, current_thread
from typing import Any
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import pytest

from multistorageclient import StorageClient, StorageClientConfig, __version__
from multistorageclient.telemetry import usage

ENDPOINT = "https://usage.example.test/v1/usage"


def test_usage_is_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    schedule = Mock()
    monkeypatch.setattr(usage.usage_reporter, "schedule", schedule)
    monkeypatch.setenv("REPORT_ENVIRONMENT", "staging")

    StorageClient(
        StorageClientConfig.from_dict({"opentelemetry": {}, "usage": {"labels": {"application": "indexing"}}})
    )
    schedule.assert_not_called()

    StorageClient(StorageClientConfig.from_dict({"usage": {"endpoint": ENDPOINT}}))
    schedule.assert_called_once_with(endpoint=ENDPOINT, labels=None)
    schedule.reset_mock()

    StorageClient(
        StorageClientConfig.from_dict(
            {"usage": {"endpoint": ENDPOINT, "labels": {"environment": "${REPORT_ENVIRONMENT}", "shard": 3}}}
        )
    )
    schedule.assert_called_once_with(endpoint=ENDPOINT, labels={"environment": "staging", "shard": 3})


def test_usage_requires_labels_mapping() -> None:
    with pytest.raises(RuntimeError, match="Failed to validate the config file"):
        StorageClientConfig.from_dict({"usage": {"endpoint": ENDPOINT, "labels": ["indexing"]}})


def test_concurrent_clients_schedule_one_daemon_ping(monkeypatch: pytest.MonkeyPatch) -> None:
    profile = {"storage_provider": {"type": "file", "options": {"base_path": "/"}}}
    config_dict = {
        "usage": {"endpoint": f"{ENDPOINT}?route=shared%2Ftest#local"},
        "profiles": {"a": profile, "b": profile},
    }
    configs = [StorageClientConfig.from_dict(config_dict, profile=name) for name in ("a", "b")]
    started = Event()
    release = Event()
    finished = Event()
    calls = []

    def send(endpoint: str, labels: dict[str, Any] | None) -> None:
        calls.append((endpoint, current_thread().daemon))
        started.set()
        release.wait(5)
        finished.set()

    reporter = usage.UsageReporter()
    monkeypatch.setattr(reporter, "_send", send)
    monkeypatch.setattr(usage, "usage_reporter", reporter)
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(StorageClient, configs * 8))
        assert started.wait(5)
        assert calls == [(f"{ENDPOINT}?route=shared%2Ftest", True)]
        assert not finished.is_set()
    finally:
        release.set()
        if started.is_set():
            assert finished.wait(5)


@pytest.mark.parametrize("labels", [None, {"application": "café & indexing", "shard": 3, "msc_version": "custom"}])
@pytest.mark.parametrize(
    ("endpoint", "expected_target"),
    [
        (ENDPOINT, "/v1/usage"),
        ("http://localhost:8080/v1/usage", "/v1/usage"),
        (f"{ENDPOINT}?route=shared%2Ftest&mode=usage", "/v1/usage?route=shared%2Ftest&mode=usage"),
        ("https://usage.example.test?route=shared", "/?route=shared"),
    ],
)
def test_usage_request_fields(labels: dict[str, Any] | None, endpoint: str, expected_target: str) -> None:
    with patch.object(urllib.request, "urlopen") as open_request:
        open_request.return_value.__enter__.return_value.status = 204
        usage.UsageReporter()._send(endpoint, labels)
        open_request.assert_called_once()
        (request,) = open_request.call_args.args
        assert open_request.call_args.kwargs == {"timeout": 2.0}
        assert request.get_method() == "POST"
        assert request.selector == expected_target
        assert "#" not in request.full_url
        assert request.get_header("Content-type") == "application/json"
        assert json.loads(request.data) == {
            "msc_version": __version__,
            "python_version": python_version(),
            "labels": labels or {},
        }
        open_request.return_value.__exit__.assert_called_once_with(None, None, None)


@pytest.mark.parametrize("endpoint", ["file:///tmp/usage.json", "https://user@usage.example.test/v1/usage"])
def test_usage_rejects_unsupported_endpoints(endpoint: str) -> None:
    with patch.object(usage, "Thread") as thread:
        usage.UsageReporter().schedule(endpoint)
        thread.assert_not_called()


def test_usage_drops_connection_errors() -> None:
    reporter = usage.UsageReporter()
    with patch.object(urllib.request, "urlopen") as open_request:
        open_request.side_effect = TimeoutError
        reporter._send(ENDPOINT, None)
        open_request.assert_called_once()


def test_usage_logs_http_error(caplog: pytest.LogCaptureFixture) -> None:
    with BytesIO() as response_body:
        error = HTTPError(ENDPOINT, 503, "Service Unavailable", Message(), response_body)
        with (
            caplog.at_level("DEBUG", logger=usage.__name__),
            patch.object(urllib.request, "urlopen", side_effect=error),
        ):
            usage.UsageReporter()._send(ENDPOINT, None)

    assert "Usage ping failed." in caplog.messages
    assert ENDPOINT not in caplog.text
