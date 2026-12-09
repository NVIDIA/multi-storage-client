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

import json
import os
import queue
import sys
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import assert_type, cast
from unittest import mock

import pytest

import multistorageclient as msc
from multistorageclient import _xattr
from multistorageclient.providers.manifest_object_metadata import ManifestObjectMetadata
from multistorageclient.sync import worker as sync_worker_module
from multistorageclient.sync.transfer_progress import TransferProgress
from multistorageclient.sync.types import BatchOperation, ErrorInfo, OperationBatch, OperationType, ResultMessage
from multistorageclient.sync.worker import (
    check_skip_and_track_with_metadata_provider,
    update_posix_metadata,
)
from multistorageclient.types import ObjectMetadata, SyncError
from test_multistorageclient.unit.utils import config, tempdatastore


def _setup_test_clients(posix_profile: str, remote_profile: str, temp_posix, temp_remote):
    """Helper to set up test clients with profiles."""
    config.setup_msc_config(
        config_dict={
            "profiles": {
                posix_profile: temp_posix.profile_config_dict(),
                remote_profile: temp_remote.profile_config_dict(),
            }
        }
    )
    posix_client, _ = msc.resolve_storage_client(f"msc://{posix_profile}")
    remote_client, _ = msc.resolve_storage_client(f"msc://{remote_profile}")
    return posix_client, remote_client


class MockStorageClient:
    def list(self, **kwargs):
        raise Exception("No Such Method")

    def commit_metadata(self, prefix: str | None = None) -> None:
        pass

    def _is_rust_client_enabled(self) -> bool:
        return False

    def _is_posix_file_storage_provider(self) -> bool:
        return False


def test_object_metadata_replace():
    """Test ObjectMetadata.replace preserves fields and overrides specified ones."""
    target_metadata = ObjectMetadata(
        key="target/path/file.txt",
        content_length=4,
        last_modified=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
        etag="etag-1",
        metadata={"existing": "value", "version": "1"},
    )

    replaced = target_metadata.replace(metadata={"version": "2", "owner": "ml-team"})

    assert replaced.key == target_metadata.key
    assert replaced.content_length == target_metadata.content_length
    assert replaced.last_modified == target_metadata.last_modified
    assert replaced.etag == target_metadata.etag
    assert replaced.metadata == {"version": "2", "owner": "ml-team"}

    manifest_metadata = ManifestObjectMetadata.from_object_metadata(target_metadata, physical_path="physical/file.txt")
    manifest_copy = manifest_metadata.replace(key="renamed.txt")
    assert_type(manifest_copy, ManifestObjectMetadata)
    assert isinstance(manifest_copy, ManifestObjectMetadata)
    assert manifest_copy.physical_path == manifest_metadata.physical_path
    assert manifest_copy.key == "renamed.txt"
    assert manifest_metadata.key == target_metadata.key


@pytest.mark.parametrize("num_threads", [1, 2])
@pytest.mark.parametrize("operation", [OperationType.LOG, OperationType.PROGRESS])
def test_worker_reports_unexpected_batch_operation(num_threads, operation):
    source = mock.Mock(_metadata_provider=None, _bound_profile=None)
    target = mock.Mock(_metadata_provider=None)
    file_queue: queue.Queue[OperationBatch] = queue.Queue()
    result_queue: queue.Queue[ResultMessage] = queue.Queue()
    error_queue: queue.Queue[ErrorInfo | None] = queue.Queue()
    shutdown_event = threading.Event()
    file_queue.put(OperationBatch(cast(BatchOperation, operation), []))
    file_queue.put(OperationBatch(OperationType.STOP, []))

    sync_worker_module.sync_worker_process(
        source, "", target, "", num_threads, False, file_queue, result_queue, error_queue, shutdown_event
    )

    error = error_queue.get_nowait()
    assert error is not None
    assert error.exception_type == "AssertionError"
    assert error.operation == operation.value
    assert shutdown_event.is_set()
    assert result_queue.empty()


def test_sync_with_worker_error_fail_fast():
    """Test sync operation with worker error - sync should fail fast."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    source_profile = "source"
    target_profile = "target"

    with (
        tempdatastore.TemporaryPOSIXDirectory() as source_store,
        tempdatastore.TemporaryPOSIXDirectory() as target_store,
    ):
        config.setup_msc_config(
            config_dict={
                "profiles": {
                    source_profile: source_store.profile_config_dict(),
                    target_profile: target_store.profile_config_dict(),
                }
            }
        )

        source_url = f"msc://{source_profile}"
        target_url = f"msc://{target_profile}"

        # Create source files
        msc.write(f"{source_url}/file1.txt", b"content1")
        msc.write(f"{source_url}/file2.txt", b"content2")

        source_client, source_path = msc.resolve_storage_client(source_url)
        target_client, target_path = msc.resolve_storage_client(target_url)

        # Mock shutil.copy2 to raise error on first file (POSIX to POSIX uses shutil.copy2)
        sync_module = sys.modules["multistorageclient.sync"]
        original_copy2 = sync_module.worker.shutil.copy2
        call_count = [0]

        def mock_copy2(src: str, dst: str, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                raise PermissionError("Simulated permission error")
            return original_copy2(src, dst, **kwargs)

        # Sync should raise SyncError containing worker errors
        with (
            mock.patch.object(sync_module.worker.shutil, "copy2", side_effect=mock_copy2),
            pytest.raises(SyncError, match="Errors in sync operation"),
        ):
            target_client.sync_from(source_client, source_path, target_path)


@pytest.mark.parametrize("source_path", ["", "nested"])
def test_batch_posix_to_posix(source_path):
    """Test the live POSIX-to-POSIX handler path copies files between POSIX locations."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with (
        tempdatastore.TemporaryPOSIXDirectory() as temp_source,
        tempdatastore.TemporaryPOSIXDirectory() as temp_target,
    ):
        source_client, target_client = _setup_test_clients("source-test", "target-test", temp_source, temp_target)

        source_name = "nested/source.txt"
        target_name = "subdir/source.txt" if source_path else "subdir/nested/source.txt"
        content = b"test content"
        source_client.write(source_name, content)

        batch = OperationBatch(
            operation=OperationType.ADD,
            items=[
                (
                    ObjectMetadata(
                        key=source_name,
                        content_length=len(content),
                        last_modified=datetime.now(tz=UTC),
                        metadata=None,
                    ),
                    None,
                )
            ],
        )
        result_queue = queue.Queue()
        error_queue = queue.Queue()

        handler = sync_worker_module.create_sync_handler(
            source_client=source_client,
            source_path=source_path,
            target_client=target_client,
            target_path="subdir",
            preserve_source_attributes=False,
            result_queue=result_queue,
            error_queue=error_queue,
        )
        assert isinstance(handler, sync_worker_module.PosixToPosixHandler)

        progress = TransferProgress(lambda snapshot: None)
        original_copy = handler._copy_to_posix_target
        observed = []

        def copy(source, target):
            observed.append(progress.snapshot())
            original_copy(source, target)

        handler.progress = progress
        with mock.patch.object(handler, "_copy_to_posix_target", side_effect=copy):
            handler.process_add_batch(worker_id="test-worker", batch=batch)

        assert len(observed) == 1
        assert observed[0].count == 1
        assert observed[0].oldest[0].path == ("source.txt" if source_path else source_name)
        assert progress.snapshot().count == 0

        assert error_queue.empty(), f"Unexpected error: {error_queue.get()}"
        assert target_client.is_file(target_name)
        assert target_client.read(target_name) == content


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[[tempdatastore.TemporaryAWSS3Bucket]],
)
def test_batch_posix_to_remote(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test the live POSIX-to-remote handler path uploads files to remote storage."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with (
        tempdatastore.TemporaryPOSIXDirectory() as temp_posix,
        temp_data_store_type() as temp_remote,
    ):
        posix_client, remote_client = _setup_test_clients("posix-test", "remote-test", temp_posix, temp_remote)

        files = {
            "file1.txt": b"content for file 1",
            "file2.txt": b"content for file 2",
        }
        for name, content in files.items():
            posix_client.write(name, content)

        batch_items = []
        for name, content in files.items():
            batch_items.append(
                (
                    ObjectMetadata(
                        key=name,
                        content_length=len(content),
                        last_modified=datetime.now(tz=UTC),
                        metadata={"source": name},
                    ),
                    None,
                )
            )

        batch = OperationBatch(operation=OperationType.ADD, items=batch_items)
        result_queue = queue.Queue()
        error_queue = queue.Queue()

        handler = sync_worker_module.create_sync_handler(
            source_client=posix_client,
            source_path="",
            target_client=remote_client,
            target_path="uploaded/",
            preserve_source_attributes=False,
            result_queue=result_queue,
            error_queue=error_queue,
        )
        assert isinstance(handler, sync_worker_module.PosixToRemoteHandler)

        handler.process_add_batch(worker_id="test-worker", batch=batch)

        assert error_queue.empty(), f"Unexpected error: {error_queue.get()}"

        for name, content in files.items():
            target_key = f"uploaded/{name}"
            assert remote_client.is_file(target_key)
            assert remote_client.read(target_key) == content


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[[tempdatastore.TemporaryAWSS3Bucket]],
)
def test_batch_remote_to_posix(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test the live remote-to-POSIX handler path downloads files to POSIX storage."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with (
        tempdatastore.TemporaryPOSIXDirectory() as temp_posix,
        temp_data_store_type() as temp_remote,
    ):
        posix_client, remote_client = _setup_test_clients("posix-test", "remote-test", temp_posix, temp_remote)

        files = {
            "file1.txt": b"remote content 1",
            "file2.txt": b"remote content 2",
        }
        for name, content in files.items():
            remote_client.write(name, content)

        batch_items = []
        for name, content in files.items():
            batch_items.append(
                (
                    ObjectMetadata(
                        key=name,
                        content_length=len(content),
                        last_modified=datetime.now(tz=UTC),
                        metadata={"source": name},
                    ),
                    None,
                )
            )

        batch = OperationBatch(operation=OperationType.ADD, items=batch_items)
        result_queue = queue.Queue()
        error_queue = queue.Queue()

        handler = sync_worker_module.create_sync_handler(
            source_client=remote_client,
            source_path="",
            target_client=posix_client,
            target_path="downloaded/",
            preserve_source_attributes=False,
            result_queue=result_queue,
            error_queue=error_queue,
        )
        assert isinstance(handler, sync_worker_module.RemoteToPosixHandler)

        handler.process_add_batch(worker_id="test-worker", batch=batch)

        assert error_queue.empty(), f"Unexpected error: {error_queue.get()}"

        for name, content in files.items():
            target_key = f"downloaded/{name}"
            assert posix_client.is_file(target_key)
            assert posix_client.read(target_key) == content


@pytest.mark.parametrize("direction", ["download", "upload", "transfer"])
def test_batch_callbacks_remove_finished_files_before_batch_returns(tmp_path, direction):
    source = mock.Mock(_metadata_provider=None)
    target = mock.Mock(_metadata_provider=None)
    source._is_posix_file_storage_provider.return_value = direction == "upload"
    target._is_posix_file_storage_provider.return_value = direction == "download"
    source.get_posix_path.side_effect = lambda path: str(tmp_path / path)
    target.get_posix_path.side_effect = lambda path: str(tmp_path / path)
    progress = TransferProgress(lambda snapshot: None)
    stages = []

    def transfer(remote_paths, local_paths, items, *, transfer_callback):
        stages.append("download" if remote_paths[0].startswith("src/") else "upload")
        remote_paths = ["physical/" + path for path in remote_paths]
        paths = list(zip(remote_paths, local_paths) if stages[-1] == "download" else zip(local_paths, remote_paths))
        transfer_callback(*paths[0], "started")
        transfer_callback(*paths[1], "started")
        assert progress.snapshot().count == 2
        assert {item.path for item in progress.snapshot().oldest} == {"first.bin", "second.bin"}
        transfer_callback(*paths[0], "completed")
        assert [item.path for item in progress.snapshot().oldest] == ["second.bin"]
        transfer_callback(*paths[1], "completed")
        assert progress.snapshot().count == 0
        if stages[-1] == "download":
            for path in local_paths:
                Path(path).parent.mkdir(parents=True, exist_ok=True)
                Path(path).write_bytes(b"x")

    source.download_files.side_effect = transfer
    target.upload_files.side_effect = transfer
    handler = sync_worker_module.create_sync_handler(
        source, "src/", target, "dst/", False, queue.Queue(), queue.Queue(), str(tmp_path), progress
    )
    batch = OperationBatch(
        operation=OperationType.ADD,
        items=[
            (ObjectMetadata(key="src/" + name, content_length=1, last_modified=datetime.now(UTC)), None)
            for name in ["first.bin", "second.bin"]
        ],
    )
    handler.process_add_batch("worker", batch)
    assert handler.error_queue.empty()
    assert handler.result_queue.qsize() == 2
    assert stages == (["download", "upload"] if direction == "transfer" else [direction])
    assert progress.snapshot().count == 0


def _make_handler_with_metadata_provider():
    """Create a PosixToPosixHandler with a mocked metadata-provider-enabled target client."""
    from multistorageclient.sync.worker import PosixToPosixHandler

    target_client = mock.MagicMock()
    target_client._metadata_provider = mock.MagicMock()
    target_client._metadata_provider_lock = None

    handler = PosixToPosixHandler(
        source_client=mock.MagicMock(),
        source_path="src/",
        target_client=target_client,
        target_path="dst/",
        preserve_source_attributes=False,
        result_queue=queue.Queue(),
        error_queue=queue.Queue(),
    )
    return handler


def _make_add_batch(n: int):
    items: list[tuple[ObjectMetadata, ObjectMetadata | None]] = [
        (
            ObjectMetadata(key=f"src/file{i}.txt", content_length=100, last_modified=datetime(2025, 1, 1, tzinfo=UTC)),
            None,
        )
        for i in range(n)
    ]
    return OperationBatch(operation=OperationType.ADD, items=items)


def _make_delete_handler(target_client, source_path: str, target_path: str) -> sync_worker_module.PosixToPosixHandler:
    return sync_worker_module.PosixToPosixHandler(
        source_client=mock.Mock(),
        source_path=source_path,
        target_client=target_client,
        target_path=target_path,
        preserve_source_attributes=False,
        result_queue=queue.Queue(),
        error_queue=queue.Queue(),
    )


def _make_delete_batch(*keys: str) -> OperationBatch:
    items: list[tuple[ObjectMetadata, ObjectMetadata | None]] = [
        (ObjectMetadata(key=key, content_length=1, last_modified=datetime(2025, 1, 1, tzinfo=UTC)), None)
        for key in keys
    ]
    return OperationBatch(operation=OperationType.DELETE, items=items)


def test_process_delete_batch_reports_errors():
    """delete_many failures are reported on the error queue instead of escaping the worker thread."""
    target_client = mock.Mock()
    target_client.delete_many.side_effect = RuntimeError("delete failed")
    handler = _make_delete_handler(target_client, source_path="src", target_path="dst")

    handler.process_delete_batch("w-0", _make_delete_batch("dst/f1.txt", "dst/f2.txt"))

    error = handler.error_queue.get(block=False)
    assert error is not None
    assert error.worker_id == "w-0"
    assert error.file_key == "dst/f1.txt"
    assert "delete failed" in error.exception_message
    assert handler.result_queue.empty()


def test_filter_with_metadata_provider_mixed_skip_and_transfer():
    handler = _make_handler_with_metadata_provider()
    batch = _make_add_batch(6)
    skip_keys = {"src/file0.txt", "src/file2.txt", "src/file4.txt"}

    def side_effect(_client, _path, fm, _preserve):
        return fm.key in skip_keys

    with mock.patch.object(sync_worker_module, "check_skip_and_track_with_metadata_provider", side_effect=side_effect):
        result = handler._filter_with_metadata_provider("w-0", batch)

    assert {fm.key for fm, _ in result} == {"src/file1.txt", "src/file3.txt", "src/file5.txt"}


def test_filter_with_metadata_provider_reports_errors():
    handler = _make_handler_with_metadata_provider()
    batch = _make_add_batch(4)

    def side_effect(_client, _path, fm, _preserve):
        if fm.key == "src/file1.txt":
            raise FileExistsError("overwrites not allowed")
        return False

    with mock.patch.object(sync_worker_module, "check_skip_and_track_with_metadata_provider", side_effect=side_effect):
        result = handler._filter_with_metadata_provider("w-0", batch)

    assert len(result) == 3
    error = handler.error_queue.get()
    assert error is not None
    assert "overwrites not allowed" in error.exception_message


def test_check_skip_and_track_with_metadata_provider_skips_up_to_date():
    """Test check_skip_and_track_with_metadata_provider returns True when target is up-to-date."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with tempdatastore.TemporaryPOSIXDirectory() as temp_posix:
        config.setup_msc_config(config_dict={"profiles": {"posix-test": temp_posix.profile_config_dict()}})
        client, _ = msc.resolve_storage_client("msc://posix-test")

        content = b"existing content"
        client.write("target.txt", content)
        info = client.info("target.txt")

        resolved = mock.MagicMock()
        resolved.exists = True
        resolved.physical_path = "target.txt"

        mp = mock.MagicMock()
        mp.realpath.return_value = resolved
        mp.allow_overwrites.return_value = True

        client._metadata_provider = mp
        client._metadata_provider_lock = None

        file_metadata_small = ObjectMetadata(
            key="source.txt",
            content_length=info.content_length,
            last_modified=info.last_modified,
        )

        file_metadata_large = ObjectMetadata(
            key="source.txt",
            content_length=sync_worker_module.METADATA_LOOKUP_MIN_CONTENT_LENGTH + 1,
            last_modified=info.last_modified,
        )

        skipped_small = check_skip_and_track_with_metadata_provider(
            client, "target.txt", file_metadata_small, preserve_source_attributes=False
        )
        assert skipped_small is False

        skipped_large = check_skip_and_track_with_metadata_provider(
            client, "target.txt", file_metadata_large, preserve_source_attributes=False
        )
        assert skipped_large is False


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[[tempdatastore.TemporaryAWSS3Bucket]],
)
def test_sync_single_file_to_directory(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test syncing a single file (source path = object key) to a directory writes to <dir>/<basename>."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with (
        tempdatastore.TemporaryPOSIXDirectory() as temp_posix,
        temp_data_store_type() as temp_remote,
    ):
        posix_client, remote_client = _setup_test_clients("posix-test", "remote-test", temp_posix, temp_remote)

        single_file_key = "test/dir/file.txt"
        content = b"test content"
        remote_client.write(single_file_key, content)

        source_url = f"msc://remote-test/{single_file_key}"
        target_url = "msc://posix-test/"
        msc.sync(source_url, target_url)

        assert posix_client.is_file("file.txt")
        assert posix_client.read("file.txt") == content


@pytest.mark.parametrize(
    "failure, parent_owned",
    [(None, True), ("download", True), ("upload", True), (None, False)],
)
def test_remote_staging_cleanup(tmp_path, failure, parent_owned):
    source = mock.Mock(_is_posix_file_storage_provider=lambda: False)
    target = mock.Mock(_is_posix_file_storage_provider=lambda: False)
    staged_files = []
    unrelated = tmp_path / "unrelated"
    unrelated.write_bytes(b"keep")

    def download(remote_paths, local_paths, metadata, transfer_callback=None):
        staged_files.extend(Path(path) for path in local_paths)
        for path in staged_files:
            path.write_bytes(b"downloaded")
            if parent_owned:
                assert path.parent.parent == tmp_path
        if failure == "download":
            raise RuntimeError("download failed")

    def upload(remote_paths, local_paths, attributes, transfer_callback=None):
        assert all(Path(path).read_bytes() == b"downloaded" for path in local_paths)
        if failure == "upload":
            raise RuntimeError("upload failed")

    source.download_files.side_effect = download
    target.upload_files.side_effect = upload
    handler = sync_worker_module.create_sync_handler(
        source, "", target, "", False, queue.Queue(), queue.Queue(), str(tmp_path) if parent_owned else None
    )
    item = ObjectMetadata(key="large.bin", content_length=10, last_modified=datetime.now(UTC))
    if failure:
        with pytest.raises(RuntimeError, match=f"{failure} failed"):
            handler._execute_batch_transfer("worker", [(item, "target.bin")])
    else:
        handler._execute_batch_transfer("worker", [(item, "target.bin")])
    assert staged_files and all(not path.parent.exists() for path in staged_files)
    assert unrelated.read_bytes() == b"keep"


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[[tempdatastore.TemporaryAWSS3Bucket]],
)
def test_batch_remote_to_remote(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test the live remote-to-remote handler path copies batches between remotes."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with (
        temp_data_store_type() as temp_source,
        temp_data_store_type() as temp_target,
    ):
        source_client, target_client = _setup_test_clients("source-test", "target-test", temp_source, temp_target)

        files = {
            "small.txt": b"small content",
            "nested/large.txt": b"large content" * 32,
        }
        batch_items = []
        for name, content in files.items():
            source_client.write(name, content)
            batch_items.append(
                (
                    ObjectMetadata(
                        key=name,
                        content_length=len(content),
                        last_modified=datetime.now(tz=UTC),
                        metadata={"source": name},
                    ),
                    None,
                )
            )

        batch = OperationBatch(operation=OperationType.ADD, items=batch_items)
        result_queue = queue.Queue()
        error_queue = queue.Queue()

        handler = sync_worker_module.create_sync_handler(
            source_client=source_client,
            source_path="",
            target_client=target_client,
            target_path="copied/",
            preserve_source_attributes=False,
            result_queue=result_queue,
            error_queue=error_queue,
        )
        assert isinstance(handler, sync_worker_module.RemoteToRemoteHandler)

        handler.process_add_batch(worker_id="test-worker", batch=batch)

        assert error_queue.empty(), f"Unexpected error: {error_queue.get()}"

        for name, content in files.items():
            target_key = f"copied/{name}"
            assert target_client.is_file(target_key)
            assert target_client.read(target_key) == content


@pytest.mark.parametrize(
    argnames=["use_metadata_provider"],
    argvalues=[[True], [False]],
)
def test_update_posix_metadata(use_metadata_provider: bool):
    """Test update_posix_metadata updates metadata via provider or xattr."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with tempdatastore.TemporaryPOSIXDirectory() as temp_posix:
        profile_config = temp_posix.profile_config_dict()
        if use_metadata_provider:
            profile_config.update({"manifest_base_dir": ".msc_metadata", "use_manifest_metadata": True})

        config.setup_msc_config(config_dict={"profiles": {"posix-test": profile_config}})
        client, _ = msc.resolve_storage_client("msc://posix-test")

        # Create test file and metadata
        test_file = "test.txt"
        content = b"test content"
        client.write(test_file, content)

        target_physical_path = client.get_posix_path(test_file)
        assert target_physical_path is not None

        custom_metadata = {"custom_key": "custom_value", "author": "test"}
        # Use a specific timestamp to verify mtime is set correctly
        expected_mtime = datetime(2025, 6, 15, 10, 30, 45, tzinfo=UTC)
        file_metadata = ObjectMetadata(
            key=test_file,
            content_length=len(content),
            last_modified=expected_mtime,
            metadata=custom_metadata,
        )

        # Update metadata
        update_posix_metadata(client, target_physical_path, test_file, file_metadata)

        # Verify metadata storage
        if use_metadata_provider:
            info = client.info(test_file)
            assert info.metadata == custom_metadata
        else:
            # Verify xattr is set with custom metadata
            try:
                xattr_value = _xattr.getxattr(target_physical_path, "user.json")
                stored_metadata = json.loads(xattr_value.decode("utf-8"))
                assert stored_metadata == custom_metadata
            except OSError:
                pytest.skip("xattr not supported on this filesystem")

            # Verify mtime was updated to match file_metadata.last_modified
            actual_mtime = os.path.getmtime(target_physical_path)
            expected_mtime_timestamp = expected_mtime.timestamp()
            assert abs(actual_mtime - expected_mtime_timestamp) < 0.001, (
                f"mtime not updated correctly: {actual_mtime} != {expected_mtime_timestamp}"
            )
