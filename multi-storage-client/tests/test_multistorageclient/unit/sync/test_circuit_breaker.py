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

import os
import tempfile
import threading
import time
from typing import Any, cast

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.retry import _RetryDecision, _run_with_retry, use_circuit_breaker
from multistorageclient.sync.circuit_breaker import (
    CircuitBreakerConfig,
    CircuitBreakerOpenError,
    CircuitBreakerState,
    Decision,
    SyncCircuitBreaker,
)
from multistorageclient.types import RetryableError, RetryConfig, SyncError


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make_breaker(clock: FakeClock, **overrides) -> SyncCircuitBreaker:
    config = CircuitBreakerConfig(
        **{
            "failure_threshold": 3,
            "break_duration": 10,
            "max_break_duration": 30,
            "max_open_duration": 100,
            **overrides,
        }
    )
    return SyncCircuitBreaker(config, CircuitBreakerState.for_threads(), clock=clock)


def test_config_from_config_dict():
    assert CircuitBreakerConfig.from_config_dict(None) == CircuitBreakerConfig()
    assert CircuitBreakerConfig.from_config_dict({"profiles": {}}) == CircuitBreakerConfig()
    config = CircuitBreakerConfig.from_config_dict({"sync": {"circuit_breaker": {"failure_threshold": 2}}})
    assert config == CircuitBreakerConfig(failure_threshold=2)
    assert SyncCircuitBreaker.create(CircuitBreakerConfig(enabled=False)) is None


def test_opens_after_failures_in_a_row_and_success_resets():
    clock = FakeClock()
    breaker = make_breaker(clock)
    a, b = breaker.new_token(), breaker.new_token()

    assert not breaker.record_failure(a)
    assert not breaker.record_failure(b)
    breaker.record_success(a)
    assert not breaker.record_failure(a)
    assert not breaker.record_failure(b)
    assert breaker.try_send(a) == (Decision.SEND, 0.0)

    assert breaker.record_failure(a)
    assert breaker.try_send(a)[0] is Decision.WAIT
    assert breaker.try_send(b)[0] is Decision.WAIT
    assert breaker.record_failure(b), "a failure while open doesn't use an attempt"


def test_one_probe_backs_off_and_its_success_closes():
    clock = FakeClock()
    breaker = make_breaker(clock)
    probe, other = breaker.new_token(), breaker.new_token()
    for _ in range(3):
        breaker.record_failure(probe)

    assert breaker.try_send(probe) == (Decision.WAIT, 1.0)
    clock.now += 10
    assert breaker.try_send(probe) == (Decision.SEND, 0.0)
    assert breaker.try_send(other)[0] is Decision.WAIT

    for expected_break in (20, 30, 30):
        assert breaker.record_failure(probe)
        clock.now += expected_break - 1
        assert breaker.try_send(probe)[0] is Decision.WAIT
        clock.now += 1
        assert breaker.try_send(probe) == (Decision.SEND, 0.0)
        assert breaker.try_send(other)[0] is Decision.WAIT

    breaker.record_success(other)
    assert breaker.try_send(other)[0] is Decision.WAIT, "only the probe's success closes the breaker"
    breaker.record_success(probe)
    assert breaker.try_send(other) == (Decision.SEND, 0.0)
    assert not breaker.record_failure(other), "closing resets the count of failures in a row"


def test_release_lets_another_thread_probe():
    clock = FakeClock()
    breaker = make_breaker(clock)
    probe, other = breaker.new_token(), breaker.new_token()
    for _ in range(3):
        breaker.record_failure(probe)
    clock.now += 10
    assert breaker.try_send(probe)[0] is Decision.SEND
    assert breaker.try_send(other)[0] is Decision.WAIT
    breaker.release(probe)
    assert breaker.try_send(other)[0] is Decision.SEND


def test_gives_up_after_max_open_duration_and_stops_with_the_sync():
    clock = FakeClock()
    breaker = make_breaker(clock)
    token = breaker.new_token()
    for _ in range(3):
        breaker.record_failure(token)

    stop = threading.Event()
    stop.set()
    with pytest.raises(CircuitBreakerOpenError, match="Sync stopped"):
        breaker.wait_to_send(token, stop)

    clock.now += 100
    assert breaker.try_send(token)[0] is Decision.GIVE_UP
    with pytest.raises(CircuitBreakerOpenError, match="stayed open"):
        breaker.wait_to_send(token)


def classify(error: Exception) -> _RetryDecision:
    return _RetryDecision(retryable=isinstance(error, RetryableError), error=error, message=str(error))


def test_retry_loop_does_not_spend_attempts_while_open(monkeypatch):
    monkeypatch.setattr("multistorageclient.retry.time.sleep", lambda _seconds: None)
    config = CircuitBreakerConfig(failure_threshold=2, break_duration=0.01, max_break_duration=0.02)
    breaker = SyncCircuitBreaker(config, CircuitBreakerState.for_threads())
    calls = {"count": 0}

    def flaky():
        calls["count"] += 1
        if calls["count"] <= 8:
            raise RetryableError("throttled")
        return "done"

    retry_config = RetryConfig(attempts=2, delay=0)
    with pytest.raises(RetryableError):
        _run_with_retry("op", retry_config, flaky, classify)
    assert calls["count"] == 2

    calls["count"] = 0
    with use_circuit_breaker(breaker.scope()):
        assert _run_with_retry("op", retry_config, flaky, classify) == "done"
    assert calls["count"] == 9
    assert breaker.try_send(breaker.new_token()) == (Decision.SEND, 0.0)


def test_last_attempt_opens_the_breaker_once(monkeypatch):
    monkeypatch.setattr("multistorageclient.retry.time.sleep", lambda _seconds: None)
    config = CircuitBreakerConfig(failure_threshold=5, break_duration=0.01, max_break_duration=0.02)
    breaker = SyncCircuitBreaker(config, CircuitBreakerState.for_threads())
    calls = {"count": 0}

    def flaky():
        calls["count"] += 1
        if calls["count"] <= 4:
            raise RetryableError("throttled")
        return "done"

    with use_circuit_breaker(breaker.scope()):
        assert _run_with_retry("op", RetryConfig(attempts=2, delay=0), flaky, classify) == "done"
    assert calls["count"] == 5

    calls["count"] = 0
    other = breaker.scope()

    def fails_until_other_closes():
        calls["count"] += 1
        if calls["count"] == 3:
            breaker.record_success(breaker._state.probe.value)
        raise RetryableError("broken file")

    with use_circuit_breaker(other), pytest.raises(RetryableError):
        _run_with_retry("op", RetryConfig(attempts=2, delay=0), fails_until_other_closes, classify)
    assert calls["count"] == 3, "after the breaker closes, the transfer fails on its next failure"


def test_giving_up_reports_the_failure_that_kept_the_breaker_open(monkeypatch):
    clock = FakeClock()

    def advance(seconds):
        clock.now += seconds

    monkeypatch.setattr("multistorageclient.retry.time.sleep", advance)
    breaker = make_breaker(clock, failure_threshold=1, max_open_duration=5)

    def failing():
        clock.now += 10
        raise RetryableError("upload timed out")

    with use_circuit_breaker(breaker.scope()), pytest.raises(CircuitBreakerOpenError) as exc_info:
        _run_with_retry("op", RetryConfig(attempts=2, delay=0), failing, classify)
    assert str(exc_info.value.__cause__) == "upload timed out"


def test_retry_loop_releases_the_probe_on_a_permanent_error(monkeypatch):
    monkeypatch.setattr("multistorageclient.retry.time.sleep", lambda _seconds: None)
    clock = FakeClock()
    breaker = make_breaker(clock, failure_threshold=1)
    scope = breaker.scope()
    breaker.record_failure(scope.token)
    clock.now += 10

    def permanent():
        raise RuntimeError("gone")

    with use_circuit_breaker(scope), pytest.raises(RuntimeError):
        _run_with_retry("op", RetryConfig(attempts=2, delay=0), permanent, classify)
    other = breaker.new_token()
    assert breaker.try_send(other) == (Decision.SEND, 0.0), "the next thread takes over the probe"


def test_many_threads_outlast_an_outage():
    config = CircuitBreakerConfig(failure_threshold=2, break_duration=0.01, max_break_duration=0.02)
    breaker = SyncCircuitBreaker(config, CircuitBreakerState.for_threads())
    lock = threading.Lock()
    calls = {"count": 0}

    def call():
        with lock:
            calls["count"] += 1
            down = calls["count"] <= 40
        time.sleep(0.001)
        if down:
            raise RetryableError("throttled")
        return "ok"

    results = []

    def worker():
        with use_circuit_breaker(breaker.scope()):
            for _ in range(5):
                results.append(_run_with_retry("op", RetryConfig(attempts=2, delay=0), call, classify))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert results == ["ok"] * 40


def sync_client(profile: str, base_path: str, circuit_breaker: dict | None = None) -> StorageClient:
    config: dict = {
        "profiles": {
            profile: {
                "storage_provider": {"type": "file", "options": {"base_path": base_path}},
                "retry": {"attempts": 2, "delay": 0, "backoff_multiplier": 1.0},
            }
        }
    }
    if circuit_breaker is not None:
        config["sync"] = {"circuit_breaker": circuit_breaker}
    return StorageClient(StorageClientConfig.from_dict(config, profile=profile))


@pytest.mark.parametrize("enabled", [True, False])
def test_sync_from_waits_out_a_long_outage(monkeypatch, enabled):
    monkeypatch.setattr("multistorageclient.retry.time.sleep", lambda _seconds: None)
    with tempfile.TemporaryDirectory() as src_dir, tempfile.TemporaryDirectory() as dst_dir:
        for i in range(4):
            with open(os.path.join(src_dir, f"file-{i}.txt"), "w") as f:
                f.write(f"content {i}\n")
        breaker_settings = {
            "enabled": enabled,
            "failure_threshold": 2,
            "break_duration": 0.01,
            "max_break_duration": 0.02,
        }
        source = sync_client("source", src_dir, breaker_settings)
        target = sync_client("target", dst_dir)
        source._is_posix_file_storage_provider = lambda: False  # type: ignore[method-assign]
        provider = cast(Any, source._storage_provider)
        real_download = provider._download_file
        lock = threading.Lock()
        calls = {"count": 0}

        def throttled_download(remote_path, f, metadata=None):
            with lock:
                calls["count"] += 1
                down = calls["count"] <= 12
            if down:
                raise RetryableError("429 Too Many Requests")
            return real_download(remote_path, f, metadata)

        provider._download_file = throttled_download  # type: ignore[method-assign]

        if enabled:
            target.sync_from(source, num_worker_processes=1, commit_metadata=False)
            for i in range(4):
                with open(os.path.join(dst_dir, f"file-{i}.txt")) as f:
                    assert f.read() == f"content {i}\n"
        else:
            with pytest.raises(SyncError):
                target.sync_from(source, num_worker_processes=1, commit_metadata=False)
