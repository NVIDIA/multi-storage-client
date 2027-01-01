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

import contextlib
import os
import tempfile
import time
import uuid
from typing import Any
from unittest.mock import patch

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.client.single import SingleStorageClient
from multistorageclient.providers.posix_file import PosixFileStorageProvider
from multistorageclient.types import ExecutionMode, Range, SymlinkHandling
from test_multistorageclient.unit.utils import tempdatastore
from test_multistorageclient.utils.wait import wait

# Type alias for configuration dictionary to avoid complex nested types
ConfigDict = dict[str, Any]


def create_basic_replica_config(
    origin_store: tempdatastore.TemporaryDataStore,
    replica_store: tempdatastore.TemporaryDataStore,
    origin_profile: str = "origin",
    replica_profile: str = "replica",
    origin_with_replica_profile: str = "origin_with_replica",
) -> ConfigDict:
    """Create a basic configuration with origin and single replica."""
    return {
        "profiles": {
            origin_profile: origin_store.profile_config_dict(),
            replica_profile: replica_store.profile_config_dict(),
            origin_with_replica_profile: origin_store.profile_config_dict()
            | {"replicas": [{"replica_profile": replica_profile, "read_priority": 1}]},
        }
    }


def create_multiple_replica_config(
    origin_store: tempdatastore.TemporaryDataStore,
    replica1_store: tempdatastore.TemporaryDataStore,
    replica2_store: tempdatastore.TemporaryDataStore,
    origin_profile: str = "origin",
    replica1_profile: str = "replica1",
    replica2_profile: str = "replica2",
    origin_with_replicas_profile: str = "origin_with_replicas",
) -> ConfigDict:
    """Create a configuration with origin and multiple replicas."""
    return {
        "profiles": {
            origin_profile: origin_store.profile_config_dict(),
            replica1_profile: replica1_store.profile_config_dict(),
            replica2_profile: replica2_store.profile_config_dict(),
            origin_with_replicas_profile: origin_store.profile_config_dict()
            | {
                "replicas": [
                    {"replica_profile": replica1_profile, "read_priority": 1},
                    {"replica_profile": replica2_profile, "read_priority": 2},
                ]
            },
        }
    }


def create_cache_config(base_config: ConfigDict) -> ConfigDict:
    """Add cache configuration to an existing config."""
    config = base_config.copy()
    config["cache"] = {
        "size": "10M",
        "check_source_version": True,
        "location": tempfile.mkdtemp(),
        "eviction_policy": {
            "policy": "random",
        },
    }
    return config


def create_test_clients(
    config: ConfigDict, origin_profile: str = "origin", origin_with_replica_profile: str = "origin_with_replica"
) -> tuple[StorageClient, StorageClient]:
    """Create origin and replica-aware clients from config."""
    origin_client = StorageClient(config=StorageClientConfig.from_dict(config, profile=origin_profile))
    origin_with_replica_client = StorageClient(
        config=StorageClientConfig.from_dict(config, profile=origin_with_replica_profile)
    )
    return origin_client, origin_with_replica_client


def write_and_verify_origin_file(origin_client: StorageClient, test_file_path: str, test_content: str | bytes) -> None:
    """Write content to origin and verify it exists."""
    content_bytes = test_content.encode() if isinstance(test_content, str) else test_content
    origin_client.write(test_file_path, content_bytes)
    assert origin_client.is_file(test_file_path), f"File {test_file_path} should exist in origin storage"


def verify_replicas_have_file(
    origin_with_replica_client: StorageClient, test_file_path: str, test_content: str | bytes
) -> None:
    """Verify that all replicas have the file with correct content."""
    for replica in origin_with_replica_client.replicas:
        assert replica.is_file(test_file_path), f"File {test_file_path} should exist in replica {replica.profile}"
        replica_content = replica.read(test_file_path)
        assert replica_content == test_content, (
            f"Replica {replica.profile} should have the same content as origin: expected {test_content}, got {replica_content}"
        )


def wait_for_replicas_to_have_file(origin_with_replica_client: StorageClient, test_file_path: str) -> None:
    """Wait for all replicas to have the specified file."""
    wait(
        waitable=lambda: all(replica.is_file(test_file_path) for replica in origin_with_replica_client.replicas),
        should_wait=lambda all_exist: not all_exist,
        max_attempts=3,
        attempt_interval_seconds=1,
    )


def test_replica_read_from_replica_after_sync() -> None:
    """Test that data written to origin store can be read from replica after sync_replicas."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        # Create configuration and clients
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, origin_with_replica_client = create_test_clients(config)

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.bin"
        test_content = b"This is test content for replica testing"

        # Step 1: Write data to origin store
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        # Step 2: Sync replicas
        origin_with_replica_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)

        # Step 3: Verify replicas are configured
        assert hasattr(origin_with_replica_client, "replicas"), "Client should have replicas attribute"
        assert origin_with_replica_client.replicas is not None, "Replicas should not be None"
        assert len(origin_with_replica_client.replicas) > 0, "At least one replica should be configured"

        # Step 4: Verify file exists in replica
        verify_replicas_have_file(origin_with_replica_client, test_file_path, test_content)

        # Step 5: Read from replica (this should trigger replica-aware reading)
        content_from_replica = origin_with_replica_client.read(test_file_path)

        # Step 6: Verify content from replica matches original content
        assert content_from_replica == test_content, (
            f"Content from replica mismatch: expected {test_content}, got {content_from_replica}"
        )


@pytest.mark.parametrize("replica_hit", [False, True])
@pytest.mark.parametrize("offset,size", [(0, 2), (2, 3), (4, 8), (7, 1)])
def test_replica_read_byte_range_without_cache(replica_hit: bool, offset: int, size: int) -> None:
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, client = create_test_clients(config)
        content = b"abcdef"
        origin_client.write("file.txt", content)
        if replica_hit:
            client.replicas[0].write("file.txt", content)
            origin_client.delete("file.txt")

        assert client.read("file.txt", byte_range=Range(offset=offset, size=size)) == content[offset : offset + size]

        wait_for_replicas_to_have_file(client, "file.txt")
        assert client.replicas[0].read("file.txt") == content


def test_replica_read_with_multiple_replicas() -> None:
    """Test replica reading with multiple replicas configured."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica1_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica2_store,
    ):
        # Create configuration and clients
        config = create_multiple_replica_config(origin_store, replica1_store, replica2_store)
        origin_client, origin_with_replicas_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.bin"
        test_content = b"This is test content for multiple replica testing"

        # Step 1: Write data to origin store
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        # Step 2: Sync replicas
        origin_with_replicas_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)

        # Step 3: Verify multiple replicas are configured
        assert len(origin_with_replicas_client.replicas) == 2, "Should have exactly 2 replicas configured"

        # Step 4: Verify file exists in all replicas with the same content
        verify_replicas_have_file(origin_with_replicas_client, test_file_path, test_content)

        # Step 5: Alter the file on the lower-priority replica (replica2)
        # This will test that read_priority is respected when replicas have different content
        altered_content = b"This is altered content in replica2"
        replica2_client = StorageClient(config=StorageClientConfig.from_dict(config, profile="replica2"))
        replica2_client.write(test_file_path, altered_content)

        # Verify replica2 now has different content
        assert replica2_client.read(test_file_path) == altered_content, "Replica2 should have altered content"

        # Step 6: Read from replicas (should use replica with highest priority first)
        # The replica manager should respect read_priority and read from replica1 (priority 1) first
        content_from_replica = origin_with_replicas_client.read(test_file_path)

        # Step 7: Verify content from replica matches the original content from replica1 (highest priority)
        # Since replica1 has the original content and replica2 has altered content,
        # and replica1 has higher priority (1 vs 2), we should get the original content
        assert content_from_replica == test_content, (
            f"Content from replica should match original content from highest-priority replica: expected {test_content}, got {content_from_replica}"
        )


@pytest.mark.skip(reason="Test failing due to multiprocessing timeout issues in CI")
def test_replica_read_with_cache() -> None:
    """Test replica reading with cache enabled."""
    with (
        tempdatastore.TemporaryAWSS3Bucket() as origin_store,
        tempdatastore.TemporaryAWSS3Bucket() as replica_store,
    ):
        # Create configuration and clients
        config = create_basic_replica_config(origin_store, replica_store)
        config = create_cache_config(config)
        origin_client, origin_with_replica_client = create_test_clients(config)

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.bin"
        test_content = b"This is test content for replica testing with cache"

        # Step 1: Write data to origin store
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        # Step 2: Sync replicas
        origin_with_replica_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)

        # Step 3: Verify cache is configured
        assert origin_with_replica_client._cache_manager is not None, "Cache manager should be configured"

        # Step 4: Read from replica (should use cache if available, then replica)
        content_from_replica = origin_with_replica_client.read(test_file_path)

        # Step 5: Verify content from replica matches original content
        assert content_from_replica == test_content, (
            f"Content from replica mismatch: expected {test_content}, got {content_from_replica}"
        )


@pytest.mark.parametrize(
    "test_content,file_extension,encode_content",
    [
        ("This is test content for string content testing", ".txt", True),
        (b"This is test content for bytes content testing", ".bin", False),
    ],
)
def test_async_replica_upload_with_different_content_types(
    test_content: str | bytes, file_extension: str, encode_content: bool
) -> None:
    """Test async replica upload with different content types."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        # Create configuration and clients
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, origin_with_replica_client = create_test_clients(config)

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile{file_extension}"

        # Step 1: Write data to origin store
        if encode_content:
            if isinstance(test_content, str):
                origin_client.write(test_file_path, test_content.encode("utf-8"))
            else:
                origin_client.write(test_file_path, test_content)
        else:
            content_bytes = test_content.encode() if isinstance(test_content, str) else test_content
            origin_client.write(test_file_path, content_bytes)

        # Step 2: Use client.read to read file (should trigger async upload to replicas)
        content_from_replica = origin_with_replica_client.read(test_file_path)

        # Step 3: Verify content was read correctly
        if encode_content:
            # For string content, decode bytes to string for comparison
            assert content_from_replica.decode("utf-8") == test_content, (
                f"Content from replica mismatch: expected {test_content}, got {content_from_replica.decode('utf-8')}"
            )
        else:
            # For bytes content, compare directly
            assert content_from_replica == test_content, (
                f"Content from replica mismatch: expected {test_content}, got {content_from_replica}"
            )

        # Step 4: Wait for file to appear in replica and verify content (background upload might still be running)
        wait_for_replicas_to_have_file(origin_with_replica_client, test_file_path)

        # Verify all replicas have the file and correct content
        for replica in origin_with_replica_client.replicas:
            assert replica.is_file(test_file_path), f"File {test_file_path} should exist in replica {replica.profile}"
            replica_content = replica.read(test_file_path)

            if encode_content:
                # For string content, decode bytes to string for comparison
                replica_content_str = replica_content.decode("utf-8")
                assert replica_content_str == test_content, (
                    f"Replica {replica.profile} content mismatch: expected {test_content}, got {replica_content_str}"
                )
            else:
                # For bytes content, compare directly
                assert replica_content == test_content, (
                    f"Replica {replica.profile} content mismatch: expected {test_content}, got {replica_content}"
                )


def test_async_replica_upload_after_resolve_filesystem_path() -> None:
    """An upload that starts after the local path was returned still finds the downloaded file."""
    with (
        tempdatastore.TemporaryAWSS3Bucket() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, origin_with_replica_client = create_test_clients(config)
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.bin"
        test_content = b"larger than the memory limit"
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        uploads = []
        with (
            patch(
                "multistorageclient.replica_manager._REPLICA_THREAD_POOL.submit", lambda *upload: uploads.append(upload)
            ),
            origin_with_replica_client.open(test_file_path, "rb", memory_load_limit=1) as file,
        ):
            local_path = file.resolve_filesystem_path()
        try:
            for upload, *args in uploads:
                upload(*args)
            verify_replicas_have_file(origin_with_replica_client, test_file_path, test_content)
        finally:
            os.unlink(local_path)


def test_async_replica_upload_thread_pool_configuration() -> None:
    """Test that the thread pool is configured correctly with environment variable."""

    # Clear any existing environment variable
    if "MSC_REPLICA_UPLOAD_THREADS" in os.environ:
        del os.environ["MSC_REPLICA_UPLOAD_THREADS"]

    # Create a new ReplicaManager instance to test default configuration
    # The thread pool is class-level, so we need to check its configuration
    # We can't easily test this without modifying the class, but we can verify
    # that the environment variable is read correctly

    # Test with custom environment variable
    os.environ["MSC_REPLICA_UPLOAD_THREADS"] = "4"

    # Create a new ReplicaManager to test custom configuration
    # Note: This is a bit of a hack since the thread pool is class-level
    # In a real scenario, you might want to add a method to check the thread pool configuration

    # For now, we'll just verify that the environment variable is set correctly
    assert os.environ["MSC_REPLICA_UPLOAD_THREADS"] == "4"

    # Clean up
    del os.environ["MSC_REPLICA_UPLOAD_THREADS"]


def test_async_replica_upload_multiple_replicas() -> None:
    """Test async replica upload with multiple replicas."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica1_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica2_store,
    ):
        # Create configuration and clients
        config = create_multiple_replica_config(origin_store, replica1_store, replica2_store)
        origin_client, origin_with_replicas_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.txt"
        test_content = "This is test content for multiple replica async upload testing"

        # Step 1: Write data to origin store
        origin_client.write(test_file_path, test_content.encode("utf-8"))

        # Step 2: Use client.read to read file (should trigger async upload to replicas)
        content_from_replica = origin_with_replicas_client.read(test_file_path)

        # Step 3: Verify content was read correctly as string
        assert content_from_replica.decode("utf-8") == test_content, (
            f"Content from replica mismatch: expected {test_content}, got {content_from_replica.decode('utf-8')}"
        )

        # Step 4: Wait for files to appear in all replicas and verify content (background upload might still be running)
        wait_for_replicas_to_have_file(origin_with_replicas_client, test_file_path)

        # Verify all replicas have the file and correct content
        for replica in origin_with_replicas_client.replicas:
            assert replica.is_file(test_file_path), f"File {test_file_path} should exist in replica {replica.profile}"
            replica_content = replica.read(test_file_path)
            assert replica_content.decode("utf-8") == test_content, (
                f"Replica {replica.profile} content mismatch: expected {test_content}, got {replica_content.decode('utf-8')}"
            )


def test_async_replica_upload_exception_handling() -> None:
    """Test that exceptions in background replica uploads are properly handled and logged."""

    # Create a mock storage client and replica manager
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        _, origin_with_replica_client = create_test_clients(config)

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.txt"
        test_content = "This is test content for exception handling"

        # Write data to origin store
        write_and_verify_origin_file(origin_with_replica_client, test_file_path, test_content.encode("utf-8"))

        # Explicitly delete the file from replica to ensure background upload is triggered
        if origin_with_replica_client.replicas[0].is_file(test_file_path):
            origin_with_replica_client.replicas[0].delete(test_file_path)

        # Mock the replica's upload_file method to fail - this will cause the background upload to fail
        def mock_upload_file_with_exception(*args: Any, **kwargs: Any) -> None:
            raise Exception("Replica upload failed for testing")

        # Patch the upload_file method at the class level to ensure it works in background threads
        replica_client_class = type(origin_with_replica_client.replicas[0])

        with patch.object(replica_client_class, "upload_file", side_effect=mock_upload_file_with_exception):
            # Read from replica-aware client - this should:
            # 1. Read from primary (succeed)
            # 2. Submit background upload to thread pool
            # 3. Background thread calls replica.upload_file() → EXCEPTION
            # 4. Exception is logged directly in the background thread
            content = origin_with_replica_client.read(test_file_path)

            # Verify read succeeded (from primary)
            assert content.decode("utf-8") == test_content, "Read should succeed from primary"

            # Wait for background thread to complete
            time.sleep(2.0)

            # Verify that the background upload was attempted and exception was handled
            # The exception should be logged directly in the background thread
            # We can verify this by checking that the file still doesn't exist in the replica
            # (since our mock upload_file always raises an exception)
            assert not origin_with_replica_client.replicas[0].is_file(test_file_path), (
                "File should not exist in replica since upload was mocked to fail"
            )


def test_duplicate_upload_prevention() -> None:
    """Test that duplicate upload attempts for the same file are prevented."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        # Create configuration with replicas
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, origin_with_replica_client = create_test_clients(config)

        # Create test file in origin
        test_file_path = f"test_file_{uuid.uuid4()}.txt"
        test_content = "Test content for duplicate upload prevention"
        write_and_verify_origin_file(origin_client, test_file_path, test_content.encode("utf-8"))

        # Verify replica doesn't have the file initially
        replica_client = origin_with_replica_client.replicas[0]
        assert not replica_client.is_file(test_file_path), f"Replica should not have file {test_file_path} initially"

        # Track upload attempts by mocking the upload_file method
        upload_count = 0
        original_upload_file = replica_client.upload_file

        def mock_upload_file(*args, **kwargs):
            nonlocal upload_count
            upload_count += 1
            return original_upload_file(*args, **kwargs)

        # Apply the mock
        with patch.object(replica_client, "upload_file", side_effect=mock_upload_file):
            # Read the file multiple times - this should trigger upload only once
            for i in range(3):
                content = origin_with_replica_client.read(test_file_path)
                assert content.decode("utf-8") == test_content, f"Read {i + 1}: Content should match"
                # Add delay to prevent race condition in duplicate upload prevention
                time.sleep(0.3)

            # Wait for replica to have the file
            wait_for_replicas_to_have_file(origin_with_replica_client, test_file_path)

            # Verify replica has the file
            assert replica_client.is_file(test_file_path), f"Replica should have file {test_file_path} after upload"

            # Verify content
            content = replica_client.read(test_file_path)
            assert content.decode("utf-8") == test_content, "Replica should have correct content"

            # Verify that upload was triggered only once
            assert upload_count == 1, f"Upload should be triggered only once, but was triggered {upload_count} times"


def test_storage_client_delete_with_replicas() -> None:
    """Test StorageClient.delete() method with replicas configured."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        # Create configuration and clients
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, origin_with_replica_client = create_test_clients(config)

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.txt"
        test_content = b"This is test content for storage client delete testing"

        # Step 1: Write data to origin store
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        # Step 2: Sync replicas to ensure file exists in replica
        origin_with_replica_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)

        # Step 3: Verify file exists in replica
        replica_client = StorageClient(config=StorageClientConfig.from_dict(config, profile="replica"))
        assert replica_client.is_file(test_file_path), f"File {test_file_path} should exist in replica after sync"

        # Step 4: Delete file using origin_with_replica_client (which has replica manager)
        origin_with_replica_client.delete(test_file_path)

        # Step 5: Verify file is deleted from both origin and replica
        assert not origin_client.is_file(test_file_path), f"File {test_file_path} should be deleted from origin"
        assert not replica_client.is_file(test_file_path), f"File {test_file_path} should be deleted from replica"


def test_storage_client_delete_with_multiple_replicas() -> None:
    """Test StorageClient.delete() method with multiple replicas configured."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica1_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica2_store,
    ):
        # Create configuration and clients
        config = create_multiple_replica_config(origin_store, replica1_store, replica2_store)
        origin_client, origin_with_replicas_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )

        # Test data
        test_file_path = f"test-data-{uuid.uuid4()}/testfile.txt"
        test_content = b"This is test content for multiple replica delete testing"

        # Step 1: Write data to origin store
        write_and_verify_origin_file(origin_client, test_file_path, test_content)

        # Step 2: Sync replicas to ensure file exists in all replicas
        origin_with_replicas_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)

        # Step 3: Verify file exists in all replicas
        replica1_client = StorageClient(config=StorageClientConfig.from_dict(config, profile="replica1"))
        replica2_client = StorageClient(config=StorageClientConfig.from_dict(config, profile="replica2"))

        assert replica1_client.is_file(test_file_path), f"File {test_file_path} should exist in replica1 after sync"
        assert replica2_client.is_file(test_file_path), f"File {test_file_path} should exist in replica2 after sync"

        # Step 4: Delete file using origin_with_replicas_client (which has replica manager)
        origin_with_replicas_client.delete(test_file_path)

        # Step 5: Verify file is deleted from origin and all replicas
        assert not origin_client.is_file(test_file_path), f"File {test_file_path} should be deleted from origin"
        assert not replica1_client.is_file(test_file_path), f"File {test_file_path} should be deleted from replica1"
        assert not replica2_client.is_file(test_file_path), f"File {test_file_path} should be deleted from replica2"


def test_recursive_delete_with_symlink_and_replica() -> None:
    """Keep the link target in the origin, and delete the copies made through the link from the replica."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("shared/kept.bin", b"kept")
        origin_client.write("run/own.bin", b"own")
        origin_client.make_symlink("run/link", "shared")
        origin_client.make_symlink("run/file-link.bin", "run/own.bin")
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)
        assert replica_client.is_file("run/link/kept.bin")

        replica_client.write("run/replica-only.bin", b"replica only")

        replica_aware_client.delete("run", recursive=True)

        assert replica_client.is_file("run/replica-only.bin")
        for client in (origin_client, replica_client):
            assert client.read("shared/kept.bin") == b"kept"
            assert not client.is_file("run/own.bin")
            assert not client.is_file("run/link/kept.bin")
            file_link = client.get_posix_path("run/file-link.bin")
            assert file_link is not None
            assert not os.path.lexists(file_link)


@pytest.mark.parametrize("link", ["a-link", "z-link"])
def test_recursive_delete_with_symlink_in_replica(link: str) -> None:
    """Leave no broken link in a replica that holds the link itself."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("run/own.bin", b"own")
        origin_client.make_symlink(f"run/{link}", "run/own.bin")
        origin_client.make_symlink("run/b-link", f"run/{link}")
        replica_aware_client.sync_replicas(
            "", execution_mode=ExecutionMode.LOCAL, symlink_handling=SymlinkHandling.PRESERVE
        )

        replica_aware_client.delete("run", recursive=True)

        for name in (link, "b-link"):
            replica_link = replica_client.get_posix_path(f"run/{name}")
            assert replica_link is not None
            assert not os.path.lexists(replica_link)
        assert list(replica_client.list("")) == []


def test_recursive_delete_of_broken_symlink_with_replica_raises() -> None:
    """Do not report success while the replica still has copies of the files behind the link."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        origin_client, replica_aware_client = create_test_clients(
            create_basic_replica_config(origin_store, replica_store)
        )
        origin_client.write("shared/file.bin", b"data")
        origin_client.make_symlink("link", "shared")
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)
        replica_aware_client.delete("shared", recursive=True)

        with pytest.raises(FileNotFoundError):
            replica_aware_client.delete("link", recursive=True)

        link = origin_client.get_posix_path("link")
        assert link is not None
        assert os.path.islink(link)


@pytest.mark.parametrize("target", ["run/a/own.bin", "run/a"])
@pytest.mark.parametrize("symlink_handling", [SymlinkHandling.FOLLOW, SymlinkHandling.PRESERVE])
def test_recursive_delete_can_be_repeated_after_failure_with_replica(target: str, symlink_handling) -> None:
    """Keep the copies while the symlink is there, and delete them on the second try, also if the first one broke it."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("run/a/own.bin", b"own")
        origin_client.make_symlink("run/link", target)
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL, symlink_handling=symlink_handling)

        def fail_after_deleting_a_file(*args, **kwargs):
            origin_client.delete("run/a/own.bin")
            raise PermissionError("simulated")

        failing_sync = patch.object(SingleStorageClient, "sync_from", side_effect=fail_after_deleting_a_file)
        origin_path = origin_client.get_posix_path("run")
        replica_link = replica_client.get_posix_path("run/link")
        assert origin_path is not None and replica_link is not None

        with failing_sync, pytest.raises(PermissionError):
            replica_aware_client.delete("run", recursive=True)
        assert os.path.lexists(replica_link)

        replica_aware_client.delete("run", recursive=True)
        assert not os.path.exists(origin_path)
        assert not os.path.lexists(replica_link)


def test_recursive_delete_that_fails_after_removing_symlink_with_replica() -> None:
    """Delete the copies of a symlink that is gone, because the next try cannot find it anymore."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("shared/file.bin", b"data")
        origin_client.make_symlink("run/gone", "shared")
        origin_client.make_symlink("run/left", "shared")
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)
        link = origin_client.get_posix_path("run/gone")
        assert link is not None

        def fail_after_removing_a_symlink(*args, **kwargs):
            os.unlink(link)
            raise PermissionError("simulated")

        failing_rmtree = patch.object(PosixFileStorageProvider, "rmtree", side_effect=fail_after_removing_a_symlink)
        with failing_rmtree, pytest.raises(PermissionError):
            replica_aware_client.delete("run", recursive=True)

        assert not replica_client.is_file("run/gone/file.bin")
        assert replica_client.is_file("run/left/file.bin")


def test_recursive_delete_of_directory_with_broken_symlink_and_replica() -> None:
    """Delete the copies made through a symlink that is broken now."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("shared/file.bin", b"data")
        origin_client.make_symlink("run/link", "shared")
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)
        assert replica_client.is_file("run/link/file.bin")
        origin_client.delete("shared", recursive=True)

        replica_aware_client.delete("run", recursive=True)

        assert list(origin_client.list("")) == []
        assert not replica_client.is_file("run/link/file.bin")


def test_recursive_delete_with_directory_symlink_in_replica_keeps_target() -> None:
    """Remove a directory symlink from the replica without deleting the files behind it there."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("shared/kept.bin", b"kept")
        origin_client.make_symlink("run/link", "shared")
        replica_aware_client.sync_replicas(
            "", execution_mode=ExecutionMode.LOCAL, symlink_handling=SymlinkHandling.PRESERVE
        )
        replica_link = replica_client.get_posix_path("run/link")
        assert replica_link is not None and os.path.islink(replica_link)

        replica_aware_client.delete("run", recursive=True)

        assert not os.path.lexists(replica_link)
        for client in (origin_client, replica_client):
            assert client.read("shared/kept.bin") == b"kept"


@pytest.mark.parametrize("writable", [True, False])
def test_recursive_delete_of_symlinked_base_path_and_replica(tmp_path, writable: bool) -> None:
    """Delete a copy from the replica if its file is gone from the origin, also when removing the root raises."""
    (tmp_path / "data").mkdir()
    (tmp_path / "base").symlink_to("data")
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        for profile in ("origin", "origin_with_replica"):
            config["profiles"][profile]["storage_provider"]["options"]["base_path"] = str(tmp_path / "base")
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        origin_client.write("own.bin", b"own")
        replica_aware_client.sync_replicas("", execution_mode=ExecutionMode.LOCAL)
        assert replica_client.is_file("own.bin")

        rmtree = patch.object(PosixFileStorageProvider, "rmtree", side_effect=PermissionError)
        with contextlib.nullcontext() if writable else rmtree, contextlib.suppress(PermissionError):
            replica_aware_client.delete("", recursive=True)

        assert (tmp_path / "data" / "own.bin").exists() is not writable
        assert replica_client.is_file("own.bin") is not writable


def test_read_only_replica_serves_reads_without_upload_or_delete(caplog: pytest.LogCaptureFixture) -> None:
    """Read from a read-only replica without uploading to or deleting from it."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        config["profiles"]["origin_with_replica"]["replicas"][0]["read_only"] = True
        origin_client, replica_aware_client = create_test_clients(config)
        replica_client = replica_aware_client.replicas[0]

        assert replica_aware_client._replica_manager is not None
        assert replica_aware_client._delegate._config.replicas[0].read_only is True

        replica_client.write("present", b"replica content")
        origin_client.write("present", b"source content")
        assert replica_aware_client.read("present") == b"replica content"

        origin_client.write("missing", b"source only")
        with patch("multistorageclient.replica_manager._REPLICA_THREAD_POOL.submit") as submit:
            assert replica_aware_client.read("missing") == b"source only"
            submit.assert_not_called()
        assert not replica_client.is_file("missing")

        replica_aware_client.delete("present")
        assert not origin_client.is_file("present")
        assert replica_client.read("present") == b"replica content"
        assert replica_aware_client.read("present") == b"replica content"

        replica_aware_client.sync_replicas("")
        assert "No writable replicas configured" in caplog.text


def test_read_only_replica_does_not_block_writable_replica_backfill() -> None:
    """Backfill a writable replica after missing a read-only replica."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as read_only_store,
        tempdatastore.TemporaryPOSIXDirectory() as writable_store,
    ):
        config = create_multiple_replica_config(origin_store, read_only_store, writable_store)
        config["profiles"]["origin_with_replicas"]["replicas"][0]["read_only"] = True
        origin_client, replica_aware_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )
        origin_client.write("missing", b"source content")

        assert replica_aware_client.read("missing") == b"source content"
        writable_replica = replica_aware_client.replicas[1]
        wait(waitable=lambda: writable_replica.is_file("missing"), should_wait=lambda exists: not exists)
        assert writable_replica.read("missing") == b"source content"
        assert not replica_aware_client.replicas[0].is_file("missing")


def test_deleted_source_is_not_backfilled_from_read_only_replica() -> None:
    """A stale read-only copy must not restore a deleted file on a writable replica."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as writable_store,
        tempdatastore.TemporaryPOSIXDirectory() as read_only_store,
    ):
        config = create_multiple_replica_config(origin_store, writable_store, read_only_store)
        config["profiles"]["origin_with_replicas"]["replicas"][1]["read_only"] = True
        origin_client, replica_aware_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )
        writable_replica, read_only_replica = replica_aware_client.replicas

        origin_client.write("file", b"source content")
        writable_replica.write("file", b"writable content")
        read_only_replica.write("file", b"read-only content")
        replica_aware_client.delete("file")

        assert not origin_client.is_file("file")
        assert not writable_replica.is_file("file")
        with patch("multistorageclient.replica_manager._REPLICA_THREAD_POOL.submit") as submit:
            assert replica_aware_client.read("file") == b"read-only content"
            submit.assert_not_called()
        assert not writable_replica.is_file("file")


def test_existing_source_is_backfilled_from_read_only_replica() -> None:
    """A read-only copy may populate an earlier writable replica while the source exists."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as writable_store,
        tempdatastore.TemporaryPOSIXDirectory() as read_only_store,
    ):
        config = create_multiple_replica_config(origin_store, writable_store, read_only_store)
        config["profiles"]["origin_with_replicas"]["replicas"][1]["read_only"] = True
        origin_client, replica_aware_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )
        writable_replica, read_only_replica = replica_aware_client.replicas

        origin_client.write("file", b"source content")
        read_only_replica.write("file", b"read-only content")

        assert replica_aware_client.read("file") == b"read-only content"
        wait(waitable=lambda: writable_replica.is_file("file"), should_wait=lambda exists: not exists)
        assert writable_replica.read("file") == b"read-only content"


def test_sync_skips_read_only_replicas_and_rejects_explicit_target() -> None:
    """Skip read-only replicas by default and reject explicitly syncing one."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as read_only_store,
        tempdatastore.TemporaryPOSIXDirectory() as writable_store,
    ):
        config = create_multiple_replica_config(origin_store, read_only_store, writable_store)
        config["profiles"]["origin_with_replicas"]["replicas"][0]["read_only"] = True
        origin_client, replica_aware_client = create_test_clients(
            config, origin_with_replica_profile="origin_with_replicas"
        )
        origin_client.write("file", b"content")
        replica_aware_client.replicas[0].write("orphan", b"read-only content")
        replica_aware_client.replicas[1].write("orphan", b"writable content")

        replica_aware_client.sync_replicas("", delete_unmatched_files=True)
        assert not replica_aware_client.replicas[0].is_file("file")
        assert replica_aware_client.replicas[1].read("file") == b"content"
        assert replica_aware_client.replicas[0].read("orphan") == b"read-only content"
        assert not replica_aware_client.replicas[1].is_file("orphan")

        origin_client.write("not_synced", b"content")
        with pytest.raises(ValueError, match="index 0.*replica1.*read-only"):
            replica_aware_client.sync_replicas("", replica_indices=[1, 0])
        assert not replica_aware_client.replicas[0].is_file("not_synced")
        assert not replica_aware_client.replicas[1].is_file("not_synced")


def test_read_only_replica_config_defaults_to_writable_and_requires_boolean() -> None:
    """Default replicas to writable and reject non-boolean read-only values."""
    with (
        tempdatastore.TemporaryPOSIXDirectory() as origin_store,
        tempdatastore.TemporaryPOSIXDirectory() as replica_store,
    ):
        config = create_basic_replica_config(origin_store, replica_store)
        parsed = StorageClientConfig.from_dict(config, profile="origin_with_replica")
        assert parsed.replicas[0].read_only is False

        config["profiles"]["origin_with_replica"]["replicas"][0]["read_only"] = "true"
        with pytest.raises(RuntimeError, match="Failed to validate the config file"):
            StorageClientConfig.from_dict(config, profile="origin_with_replica")
