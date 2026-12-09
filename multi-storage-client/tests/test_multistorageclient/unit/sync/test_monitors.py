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

import multiprocessing
import queue
import threading
import time
from datetime import UTC, datetime
from typing import cast
from unittest import mock

import pytest

from multistorageclient.client import StorageClient
from multistorageclient.sync import progress_bar as progress_bar_module
from multistorageclient.sync.monitors import ErrorMonitorThread, ResultMonitorThread
from multistorageclient.sync.producer import ProducerThread
from multistorageclient.sync.progress_bar import ProgressBar
from multistorageclient.sync.transfer_progress import TransferActivity, TransferSnapshot
from multistorageclient.sync.types import ErrorInfo, OperationType, ResultMessage
from multistorageclient.types import ObjectMetadata


class MockStorageClient:
    def list(self, **kwargs):
        raise Exception("No Such Method")

    def list_recursive(self, **kwargs):
        return self.list(**kwargs)

    def commit_metadata(self, prefix: str | None = None) -> None:
        pass

    def _is_rust_client_enabled(self) -> bool:
        return False

    def _is_posix_file_storage_provider(self) -> bool:
        return False


def _publish_results_past_pipe_capacity(result_queue, failing_operation):
    metadata = ObjectMetadata(key="file", content_length=1, last_modified=datetime.now(UTC))
    snapshot = TransferSnapshot(1, (TransferActivity("path/" * 200, 0.0),))
    payload = snapshot if failing_operation == OperationType.PROGRESS else metadata
    result_queue.put((failing_operation, "worker", payload))
    for _ in range(1024):
        result_queue.put((OperationType.PROGRESS, "worker", snapshot))
    result_queue.put((OperationType.ADD, "after-error", metadata))


@pytest.mark.parametrize("failing_operation", [OperationType.ADD, OperationType.DELETE, OperationType.PROGRESS])
@pytest.mark.parametrize("refresh_before_results", [False, True])
def test_result_monitor_drains_worker_queue_after_processing_error(failing_operation, refresh_before_results):
    context = multiprocessing.get_context("spawn")
    result_queue = context.Queue()
    failure_seen = threading.Event()
    idle_refreshed = threading.Event()
    failure = RuntimeError("result processing failed")
    refresh_calls_before_failure = 0

    def fail(*args):
        nonlocal refresh_calls_before_failure
        refresh_calls_before_failure = progress.refresh.call_count
        failure_seen.set()
        raise failure

    provider = mock.Mock()
    progress = mock.Mock()
    progress.refresh.side_effect = idle_refreshed.set
    if failing_operation == OperationType.ADD:
        provider.add_file.side_effect = fail
    elif failing_operation == OperationType.DELETE:
        provider.remove_file.side_effect = fail
    else:
        progress.update_transfers.side_effect = fail
    monitor = ResultMonitorThread(
        cast(StorageClient, MockStorageClient()), "", progress, result_queue, metadata_provider=provider
    )
    process = context.Process(target=_publish_results_past_pipe_capacity, args=(result_queue, failing_operation))
    monitor.start()
    try:
        if refresh_before_results:
            assert idle_refreshed.wait(timeout=5.0)
        process.start()
        assert failure_seen.wait(timeout=5.0)
        process.join(timeout=5.0)
        assert not process.is_alive(), "Worker cannot exit while its result queue feeder is blocked"
        assert process.exitcode == 0
        assert monitor.is_alive(), "Monitor must drain results until STOP"
        assert monitor.error is failure
        assert monitor.shutdown_event.is_set()
        assert provider.add_file.call_count == int(failing_operation == OperationType.ADD)
        assert provider.remove_file.call_count == int(failing_operation == OperationType.DELETE)
        assert progress.update_transfers.call_count == int(failing_operation == OperationType.PROGRESS)
        progress.update_progress.assert_not_called()
        assert progress.refresh.call_count == refresh_calls_before_failure
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=5.0)
        result_queue.cancel_join_thread()
        if monitor.is_alive():
            result_queue.put((OperationType.STOP, None, None))
            monitor.join(timeout=5.0)
        result_queue.close()
    assert not monitor.is_alive()


def test_result_monitor_drains_after_idle_refresh_error():
    failure = RuntimeError("progress refresh failed")
    progress = mock.Mock()
    progress.refresh.side_effect = failure
    result_queue = mock.Mock()
    result_queue.get.side_effect = [queue.Empty(), (OperationType.STOP, None, None)]
    shutdown_event = threading.Event()
    monitor = ResultMonitorThread(
        cast(StorageClient, MockStorageClient()), "", progress, result_queue, shutdown_event=shutdown_event
    )

    monitor.run()

    assert monitor.error is failure
    assert shutdown_event.is_set()
    assert result_queue.get.call_count == 2
    progress.refresh.assert_called_once()


def test_result_monitor_rejects_unexpected_operation_and_drains():
    metadata = ObjectMetadata(key="file", content_length=1, last_modified=datetime.now(UTC))
    result_queue: queue.Queue[ResultMessage] = queue.Queue()
    result_queue.put(cast(ResultMessage, (OperationType.SYMLINK, "file", metadata)))
    result_queue.put((OperationType.ADD, "after-error", metadata))
    result_queue.put((OperationType.STOP, None, None))
    provider = mock.Mock()
    progress = mock.Mock()
    monitor = ResultMonitorThread(mock.Mock(), "", progress, result_queue, metadata_provider=provider)

    monitor.run()

    assert isinstance(monitor.error, AssertionError)
    assert monitor.shutdown_event.is_set()
    assert monitor.totals() == (0, 0, 0, 0)
    assert result_queue.empty()
    provider.add_file.assert_not_called()
    progress.update_progress.assert_not_called()


def test_result_consumer_exits_with_stop_signal():
    target_client = MockStorageClient()
    result_queue = queue.Queue()

    result_consumer_thread = ResultMonitorThread(
        target_client=cast(StorageClient, target_client),
        target_path="",
        progress=ProgressBar(desc="", show_progress=False),
        result_queue=result_queue,
    )

    result_consumer_thread.start()
    result_consumer_thread.join(timeout=1)

    assert result_consumer_thread.is_alive()

    result_queue.put((OperationType.STOP, None, None))
    result_consumer_thread.join(timeout=1)

    assert not result_consumer_thread.is_alive()


def test_activity_snapshots_do_not_count_as_completed_files():
    target_client = MockStorageClient()
    result_queue = queue.Queue()
    with ProgressBar("Syncing", True, total_items=100, show_transfer_progress=True) as progress:
        result_queue.put(
            (
                OperationType.PROGRESS,
                "worker",
                TransferSnapshot(24, (TransferActivity("large.tar", time.monotonic()),)),
            )
        )
        result_queue.put((OperationType.STOP, None, None))
        monitor = ResultMonitorThread(cast(StorageClient, target_client), "", progress, result_queue)
        monitor.run()
        assert monitor.error is None
        assert monitor.total_files_added == monitor.total_files_deleted == 0
        assert monitor.total_bytes_added == monitor.total_bytes_deleted == 0
        assert progress.pbar is not None
        assert progress.pbar.n == 0
        progress.refresh(force=True)
        assert "in-flight: 24" in str(progress.pbar)


def test_error_info_dataclass():
    """Test ErrorInfo dataclass can be created with proper fields."""
    error_info = ErrorInfo(
        worker_id="process-123-thread-0",
        exception_type="ValueError",
        exception_message="Invalid value",
        traceback_str="Traceback...",
        file_key="test.txt",
        operation="add",
    )

    assert error_info.worker_id == "process-123-thread-0"
    assert error_info.exception_type == "ValueError"
    assert error_info.exception_message == "Invalid value"
    assert error_info.traceback_str == "Traceback..."
    assert error_info.file_key == "test.txt"
    assert error_info.operation == "add"


def test_error_consumer_thread_fail_fast():
    """Test ErrorConsumerThread signals shutdown on first error."""
    error_queue = queue.Queue()
    shutdown_event = threading.Event()

    error_consumer = ErrorMonitorThread(
        error_queue=error_queue,
        shutdown_event=shutdown_event,
    )
    error_consumer.start()

    # Send an error
    error_info = ErrorInfo(
        worker_id="test-worker",
        exception_type="TestException",
        exception_message="Test error",
        traceback_str="Test traceback",
        file_key="test.txt",
        operation="add",
    )
    error_queue.put(error_info)

    # Wait for error consumer to process
    time.sleep(0.1)

    # Shutdown event should be set on first error
    assert shutdown_event.is_set()
    assert len(error_consumer.errors) == 1
    assert error_consumer.errors[0].worker_id == "test-worker"

    # Stop the consumer
    error_queue.put(None)
    error_consumer.join(timeout=1)
    assert not error_consumer.is_alive()


def test_result_monitor_refreshes_progress_while_producer_listing_blocks(monkeypatch):
    source_client = MockStorageClient()
    target_client = MockStorageClient()
    file_queue = queue.Queue()
    result_queue = queue.Queue()
    shutdown_event = threading.Event()
    sleep_started = threading.Event()
    refresh_times = []

    first = ObjectMetadata(key="file0.txt", content_length=100, last_modified=datetime(2025, 1, 1, tzinfo=UTC))
    second = ObjectMetadata(key="file1.txt", content_length=100, last_modified=datetime(2025, 1, 1, tzinfo=UTC))

    def slow_source_iter():
        yield first
        sleep_started.set()
        time.sleep(10.0)
        yield second

    source_client.list = lambda **kwargs: slow_source_iter()  # type: ignore[method-assign]
    target_client.list = lambda **kwargs: iter(())  # type: ignore[method-assign]

    network_monitor = mock.Mock(rate=1_500_000.0, error=None)
    monkeypatch.setattr(progress_bar_module, "NetworkThroughputMonitor", mock.Mock(return_value=network_monitor))
    progress = ProgressBar(desc="Syncing", show_progress=True, show_network_throughput=True)
    assert progress.pbar is not None

    original_refresh = progress.pbar.refresh

    def recording_refresh(*args, **kwargs):
        refresh_times.append(time.monotonic())
        return original_refresh(*args, **kwargs)

    progress.pbar.refresh = recording_refresh

    producer_thread = ProducerThread(
        source_client=cast(StorageClient, source_client),
        source_path="",
        target_client=cast(StorageClient, target_client),
        target_path="",
        progress=progress,
        file_queue=file_queue,
        num_workers=1,
        shutdown_event=shutdown_event,
    )
    result_monitor_thread = ResultMonitorThread(
        target_client=cast(StorageClient, target_client),
        target_path="",
        progress=progress,
        result_queue=result_queue,
    )

    with progress.network_throughput({123}):
        result_monitor_thread.start()
        producer_thread.start()
        assert sleep_started.wait(timeout=2.0)

        sleep_start = time.monotonic()
        producer_thread.join(timeout=15.0)
        sleep_end = time.monotonic()
        result_queue.put((OperationType.STOP, None, None))
        result_monitor_thread.join(timeout=2.0)
        progress.close()

    refreshes_during_sleep = [t for t in refresh_times if sleep_start <= t <= sleep_end]

    assert producer_thread.error is None
    assert not producer_thread.is_alive()
    assert not result_monitor_thread.is_alive()
    assert len(refreshes_during_sleep) >= 8
    network_monitor.start.assert_called_once()
    network_monitor.close.assert_called_once()
    assert "1.50MB/s" in str(progress.pbar)
    assert progress.pbar.n == 0
