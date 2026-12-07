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

from types import SimpleNamespace
from typing import Any, ClassVar, cast
from unittest.mock import patch

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.providers.gcs import GoogleStorageProvider
from multistorageclient.retry import GATE_POLL_INTERVAL, RetryGate, batch_retry, retry, use_retry_gate
from multistorageclient.types import BatchTransferError, BatchTransferFailure, Range, RetryableError, StorageProvider


class FakeStorageProvider:
    def __init__(self, error_count):
        """
        Initializes the fake storage provider to simulate a specified number of connection time out errors.

        Args:
            error_count (int): The number of errors before a successful get_object.
        """
        self.attempts = 0
        self.error_count = error_count

    def get_object(self, path: str, byte_range: Range | None = None):
        # Simulates reading an object from storage, raising a retryable connection time out error
        # for the first 'error_count' attempts before succeeding.
        self.attempts += 1
        if self.attempts < self.error_count:
            raise RetryableError("Simulated connection time out error.")
        return b"File content"

    @retry
    def get_object_outside_storage_client(self, path: str):
        # Simulates reading an object, similar to get_object(), but intended for testing
        # the behavior of the @retry() decorator when used outside of StorageClient.
        self.attempts += 1
        if self.attempts < self.error_count:
            raise RetryableError("Simulated connection time out error.")
        return b"File content"


class FakeDeleteManyStorageProvider:
    def __init__(self, error_count):
        self.attempts = 0
        self.error_count = error_count

    def delete_objects(self, paths: list[str]) -> None:
        self.attempts += 1
        if self.attempts < self.error_count:
            raise RetryableError("Simulated delete_many transient error.")


def test_retry_decorator_in_storage_client():
    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )

    storage_client = StorageClient(config)

    # Set the fake storage provider to fail 2 times before succeeding
    storage_provider = FakeStorageProvider(error_count=2)
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    result = storage_client.read("some_path")
    assert result == b"File content"
    # Ensure we have 2 attempts before succeeding
    assert storage_provider.attempts == 2

    # Another fake storage provider to fail 5 times before succeeding
    storage_provider = FakeStorageProvider(error_count=5)
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    # Expect error when exceeding the default maximum number (3) of retries
    with pytest.raises(RetryableError) as e:
        result = storage_client.read("some_path")

    assert "Simulated connection time out error." in str(e), f"Unexpected error message: {e!s}"
    assert storage_provider.attempts == 3


def test_delete_many_retries_retryable_errors():
    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )
    storage_client = StorageClient(config)
    storage_provider = FakeDeleteManyStorageProvider(error_count=2)
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    with patch("time.sleep"):
        storage_client.delete_many(["some_path"])

    assert storage_provider.attempts == 2


def test_gcs_batch_delete_service_unavailable_response_is_retryable():
    class FakeBatch:
        _responses: ClassVar = [type("Response", (), {"status_code": 503, "text": "server(s) are not responding"})()]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

    class FakeBucket:
        def blob(self, key):
            return type("Blob", (), {"delete": lambda self: None})()

    class FakeGCSClient:
        def bucket(self, bucket):
            return FakeBucket()

        def batch(self, raise_exception=False):
            return FakeBatch()

    storage_provider = cast(Any, GoogleStorageProvider.__new__(GoogleStorageProvider))
    storage_provider._gcs_client = FakeGCSClient()
    storage_provider._refresh_gcs_client_if_needed = lambda: None

    with pytest.raises(RetryableError) as exc_info:
        storage_provider._delete_objects(["bucket/key"])

    assert "status_code: 503" in str(exc_info.value)


def test_retry_decorator_outside_storage_client():
    # Tests the behavior of the retry decorator when applied to a method outside of StorageClient.
    fake_storage_provider = FakeStorageProvider(error_count=2)

    # Ensure that calling the method raises a RetryableError without retries
    with pytest.raises(RetryableError) as e:
        _ = fake_storage_provider.get_object_outside_storage_client("some_path")

    assert "Simulated connection time out error." in str(e), f"Unexpected error message: {e!s}"
    assert fake_storage_provider.attempts == 1


def test_retry_with_custom_backoff_multiplier():
    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                },
                "retry": {
                    "attempts": 3,
                    "delay": 1.0,
                    "backoff_multiplier": 3.0
                }
            }
        }
    }""",
        profile="default",
    )

    storage_client = StorageClient(config)
    storage_client._storage_provider = cast(StorageProvider, FakeStorageProvider(error_count=4))

    sleep_times = []

    def mock_sleep(seconds):
        sleep_times.append(seconds)

    with patch("time.sleep", side_effect=mock_sleep), pytest.raises(RetryableError):
        storage_client.read("some_path")

    # We should have 2 sleep calls (attempts 0 and 1, but not on the final failure at attempt 2)
    assert len(sleep_times) == 2

    # First retry: delay * (3.0 ** 0) + jitter = 1.0 + jitter
    # Second retry: delay * (3.0 ** 1) + jitter = 3.0 + jitter
    # Jitter is between 0 and 1 second
    assert 1.0 <= sleep_times[0] <= 2.0, f"First sleep time {sleep_times[0]} should be between 1.0 and 2.0"
    assert 3.0 <= sleep_times[1] <= 4.0, f"Second sleep time {sleep_times[1]} should be between 3.0 and 4.0"


def test_file_not_found_error_logging(caplog):
    """Test that FileNotFoundError is logged at DEBUG level, not ERROR level."""
    import logging

    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )

    storage_client = StorageClient(config)

    class FileNotFoundStorageProvider:
        def __init__(self):
            self._retry_config = storage_client._retry_config

        @retry
        def get_object(self, path: str, byte_range: Range | None = None):
            raise FileNotFoundError(f"Object {path} not found")

    storage_client._storage_provider = cast(StorageProvider, FileNotFoundStorageProvider())

    with caplog.at_level(logging.DEBUG), pytest.raises(FileNotFoundError):
        storage_client.read("nonexistent_file.txt")

    error_logs = [record for record in caplog.records if record.levelname == "ERROR"]
    assert len(error_logs) == 0, "FileNotFoundError should not be logged at ERROR level"

    debug_logs = [record for record in caplog.records if record.levelname == "DEBUG" and "not found" in record.message]
    assert len(debug_logs) > 0, "FileNotFoundError should be logged at DEBUG level"


class FakeBatchStorageProvider:
    def __init__(self, failing_indices_by_call: list[set[int]], error: Exception):
        self.calls: list[dict[str, object]] = []
        self._failing_indices_by_call = failing_indices_by_call
        self._error = error

    def upload_files(self, local_paths, remote_paths, attributes=None, max_workers=16, transfer_callback=None):
        self.calls.append(
            {
                "local_paths": list(local_paths),
                "remote_paths": list(remote_paths),
                "attributes": list(attributes) if attributes is not None else None,
            }
        )
        self._raise_batch_error_for_call(local_paths, remote_paths, transfer_callback)

    def download_files(self, remote_paths, local_paths, metadata=None, max_workers=16, transfer_callback=None):
        self.calls.append(
            {
                "remote_paths": list(remote_paths),
                "local_paths": list(local_paths),
                "metadata": list(metadata) if metadata is not None else None,
            }
        )
        self._raise_batch_error_for_call(remote_paths, local_paths, transfer_callback)

    def _raise_batch_error_for_call(self, source_paths, destination_paths, transfer_callback=None):
        call_index = len(self.calls) - 1
        failing_indices = (
            self._failing_indices_by_call[call_index] if call_index < len(self._failing_indices_by_call) else set()
        )
        if transfer_callback is not None:
            for index in range(len(source_paths)):
                transfer_callback(source_paths[index], destination_paths[index], "started")
                transfer_callback(
                    source_paths[index], destination_paths[index], "failed" if index in failing_indices else "completed"
                )
        if failing_indices:
            raise BatchTransferError(
                [
                    BatchTransferFailure(
                        index=i,
                        source_path=source_paths[i],
                        destination_path=destination_paths[i],
                        error=self._error,
                    )
                    for i in sorted(failing_indices)
                ]
            )


@pytest.mark.parametrize("notify", [False, True])
def test_upload_files_retries_only_failed_files(notify):
    events = []

    def transfer_callback(source_path, destination_path, state):
        events.append((source_path, destination_path, state))

    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )
    storage_client = StorageClient(config)
    storage_provider = FakeBatchStorageProvider(
        failing_indices_by_call=[{1}, set()],
        error=RetryableError("temporary upload failure"),
    )
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    with patch("time.sleep"):
        storage_client.upload_files(
            remote_paths=["remote-a", "remote-b", "remote-c"],
            local_paths=["local-a", "local-b", "local-c"],
            attributes=[{"name": "a"}, {"name": "b"}, {"name": "c"}],
            transfer_callback=transfer_callback if notify else None,
        )

    assert storage_provider.calls == [
        {
            "local_paths": ["local-a", "local-b", "local-c"],
            "remote_paths": ["remote-a", "remote-b", "remote-c"],
            "attributes": [{"name": "a"}, {"name": "b"}, {"name": "c"}],
        },
        {
            "local_paths": ["local-b"],
            "remote_paths": ["remote-b"],
            "attributes": [{"name": "b"}],
        },
    ]

    if notify:
        for index in range(3):
            expected = ["started", "failed", "started", "completed"] if index in {1} else ["started", "completed"]
            assert [
                state
                for source, destination, state in events
                if (source, destination) == (f"local-{'abc'[index]}", f"remote-{'abc'[index]}")
            ] == expected
    else:
        assert events == []


@pytest.mark.parametrize("notify", [False, True])
def test_download_files_retries_only_failed_files(notify):
    events = []

    def transfer_callback(source_path, destination_path, state):
        events.append((source_path, destination_path, state))

    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )
    storage_client = StorageClient(config)
    storage_provider = FakeBatchStorageProvider(
        failing_indices_by_call=[{0, 2}, set()],
        error=RetryableError("temporary download failure"),
    )
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    with patch("time.sleep"):
        storage_client.download_files(
            remote_paths=["remote-a", "remote-b", "remote-c"],
            local_paths=["local-a", "local-b", "local-c"],
            transfer_callback=transfer_callback if notify else None,
        )

    assert storage_provider.calls == [
        {
            "remote_paths": ["remote-a", "remote-b", "remote-c"],
            "local_paths": ["local-a", "local-b", "local-c"],
            "metadata": None,
        },
        {
            "remote_paths": ["remote-a", "remote-c"],
            "local_paths": ["local-a", "local-c"],
            "metadata": None,
        },
    ]

    if notify:
        for index in range(3):
            expected = ["started", "failed", "started", "completed"] if index in {0, 2} else ["started", "completed"]
            assert [
                state
                for source, destination, state in events
                if (source, destination) == (f"remote-{'abc'[index]}", f"local-{'abc'[index]}")
            ] == expected
    else:
        assert events == []


def test_upload_files_does_not_retry_non_retryable_batch_failures():
    config = StorageClientConfig.from_json(
        """{
        "profiles": {
            "default": {
                "storage_provider": {
                    "type": "file",
                    "options": {
                        "base_path": "/"
                    }
                }
            }
        }
    }"""
    )
    storage_client = StorageClient(config)
    storage_provider = FakeBatchStorageProvider(
        failing_indices_by_call=[{1}],
        error=RuntimeError("permanent upload failure"),
    )
    storage_client._storage_provider = cast(StorageProvider, storage_provider)

    with pytest.raises(BatchTransferError) as exc_info:
        storage_client.upload_files(
            remote_paths=["remote-a", "remote-b"],
            local_paths=["local-a", "local-b"],
        )

    assert storage_provider.calls == [
        {
            "local_paths": ["local-a", "local-b"],
            "remote_paths": ["remote-a", "remote-b"],
            "attributes": None,
        }
    ]
    assert len(exc_info.value.failures) == 1
    assert isinstance(exc_info.value.failures[0].error, RuntimeError)


def test_batch_retry_remaps_failures_without_retry_config():
    class BatchOperation:
        _retry_config = None

        @batch_retry(operation_name="batch_operation")
        def run(self, indices: list[int]) -> None:
            raise BatchTransferError(
                [
                    BatchTransferFailure(
                        index=1,
                        source_path="source-b",
                        destination_path="destination-b",
                        error=RuntimeError("permanent failure"),
                    )
                ]
            )

    with pytest.raises(BatchTransferError) as exc_info:
        BatchOperation().run([0, 1, 2])

    assert [failure.index for failure in exc_info.value.failures] == [1]


OTHER_BATCH = 7


def _retryable_batch_error() -> BatchTransferError:
    return BatchTransferError(
        [
            BatchTransferFailure(
                index=0,
                source_path="source-a",
                destination_path="destination-a",
                error=RetryableError("rate limited"),
            )
        ]
    )


class GatedBatchOperation:
    def __init__(self, attempts: int, outcomes: list[Any]):
        self._retry_config: SimpleNamespace | None = SimpleNamespace(attempts=attempts, delay=0, backoff_multiplier=1)
        self.outcomes = outcomes
        self.calls = 0

    @batch_retry(operation_name="batch_operation")
    def run(self, indices: list[int]) -> Any:
        outcome = self.outcomes[self.calls]
        self.calls += 1
        if callable(outcome):
            outcome = outcome()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_batch_retry_waits_while_another_batch_holds_the_gate():
    gate = RetryGate()
    gate.claim(OTHER_BATCH)
    operation = GatedBatchOperation(attempts=1, outcomes=["done"])

    with (
        patch("multistorageclient.retry.time.sleep", side_effect=lambda _: gate.release(OTHER_BATCH)) as sleep,
        use_retry_gate(gate),
    ):
        assert operation.run([0]) == "done"

    sleep.assert_called_once_with(GATE_POLL_INTERVAL)
    assert operation.calls == 1


def test_batch_retry_failure_while_another_batch_retries_does_not_use_an_attempt():
    gate = RetryGate()

    def other_batch_claims_then_fails() -> Exception:
        gate.claim(OTHER_BATCH)
        return _retryable_batch_error()

    operation = GatedBatchOperation(attempts=1, outcomes=[other_batch_claims_then_fails, "done"])

    with (
        patch("multistorageclient.retry.time.sleep", side_effect=lambda _: gate.release(OTHER_BATCH)),
        use_retry_gate(gate),
    ):
        assert operation.run([0]) == "done"

    assert operation.calls == 2


def test_batch_retry_holds_the_gate_while_retrying_and_releases_it():
    gate = RetryGate()
    operation = GatedBatchOperation(attempts=2, outcomes=[_retryable_batch_error(), _retryable_batch_error()])

    def other_batch_is_blocked(_: float) -> None:
        assert gate.held_by_other(OTHER_BATCH)

    with (
        patch("multistorageclient.retry.time.sleep", side_effect=other_batch_is_blocked) as sleep,
        use_retry_gate(gate),
        pytest.raises(BatchTransferError),
    ):
        operation.run([0])

    assert operation.calls == 2
    sleep.assert_called_once()
    assert not gate.held_by_other(OTHER_BATCH)
    assert gate.claim(OTHER_BATCH)


def test_batch_retry_without_retry_config_ignores_the_gate():
    gate = RetryGate()
    gate.claim(OTHER_BATCH)
    operation = GatedBatchOperation(attempts=1, outcomes=["done"])
    operation._retry_config = None

    with use_retry_gate(gate):
        assert operation.run([0]) == "done"
