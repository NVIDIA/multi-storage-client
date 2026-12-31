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

import copy
import dataclasses
import fnmatch
import itertools
import json
import os
import tempfile
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.providers.base import BaseStorageProvider
from multistorageclient.providers.manifest_metadata import (
    DEFAULT_MANIFEST_BASE_DIR,
    MANIFEST_COMMIT_PREFIX,
    MANIFEST_INDEX_FILENAME,
    ManifestMetadataProvider,
)
from multistorageclient.providers.manifest_object_metadata import ManifestObjectMetadata
from multistorageclient.providers.posix_file import PosixFileStorageProvider
from multistorageclient.types import ObjectMetadata, PreconditionFailedError, ResolvedPathState, RetryableError
from test_multistorageclient.unit.utils import tempdatastore


@pytest.mark.parametrize("buffer_type", [bytes, memoryview])
def test_manifest_metadata_loads_buffer_content(buffer_type):
    storage_provider = MagicMock()
    storage_provider.is_file.return_value = True
    storage_provider.get_object.side_effect = [
        buffer_type(b'{"version": "1", "parts": [{"path": "part.jsonl"}]}'),
        buffer_type(b'{"key": "file.txt", "size_bytes": 3, "last_modified": "2026-01-01T00:00:00Z"}\n'),
    ]

    provider = ManifestMetadataProvider(storage_provider, "index.json")

    metadata = provider.get_object_metadata("file.txt")
    assert metadata.content_length == 3
    assert storage_provider.get_object.call_count == 2


def test_manifest_parts_survive_republishing_the_same_index(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    clock = MagicMock(wraps=datetime)
    clock.now.return_value = now
    monkeypatch.setattr("multistorageclient.providers.manifest_metadata.datetime", clock)

    objects: dict[str, bytes] = {}
    storage_provider = MagicMock()
    storage_provider.is_file.side_effect = objects.__contains__
    storage_provider.glob.return_value = []
    storage_provider.get_object.side_effect = objects.__getitem__
    storage_provider.put_object.side_effect = objects.__setitem__
    publisher = ManifestMetadataProvider(storage_provider, "data", writable=True)
    publisher.add_file("first", ObjectMetadata(key="first", content_length=1, last_modified=now))
    publisher.commit_updates()

    index = os.path.join("data", DEFAULT_MANIFEST_BASE_DIR, now.isoformat(timespec="seconds"), MANIFEST_INDEX_FILENAME)

    def get_during_republish(path: str) -> bytes:
        body = objects[path]
        if path == index:
            publisher.add_file("second", ObjectMetadata(key="second", content_length=2, last_modified=now))
            publisher.commit_updates()
        return body

    storage_provider.get_object.side_effect = get_during_republish
    first = ManifestMetadataProvider(storage_provider, index)
    storage_provider.get_object.side_effect = objects.__getitem__
    latest = ManifestMetadataProvider(storage_provider, index)

    assert [entry.key for entry in first.list_objects("")] == ["first"]
    assert [entry.key for entry in latest.list_objects("")] == ["first", "second"]


def test_manifest_commit_retries_after_index_write_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = PosixFileStorageProvider(base_path=str(tmp_path))
    publisher = ManifestMetadataProvider(storage, "data", writable=True)
    now = datetime.now(UTC)
    publisher.add_file("old", ObjectMetadata(key="old", content_length=1, last_modified=now))
    publisher.commit_updates()
    publisher.remove_file("old")
    publisher.add_file("new", ObjectMetadata(key="new", content_length=2, last_modified=now))

    put_object = storage.put_object

    def fail_index_write(path: str, body: bytes) -> None:
        if path.endswith(MANIFEST_INDEX_FILENAME):
            raise OSError("index write failed")
        put_object(path, body)

    with monkeypatch.context() as patch:
        patch.setattr(storage, "put_object", fail_index_write)
        with pytest.raises(OSError, match="index write failed"):
            publisher.commit_updates()

    assert [entry.key for entry in publisher.list_objects("")] == ["old"]
    assert publisher.get_object_metadata("new", include_pending=True).content_length == 2
    with pytest.raises(FileNotFoundError):
        publisher.get_object_metadata("old", include_pending=True)

    publisher.commit_updates()
    reader = ManifestMetadataProvider(storage, "data")
    assert [entry.key for entry in reader.list_objects("")] == ["new"]


@pytest.mark.parametrize(
    argnames=["temp_data_store_type", "replace_base_path"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory, False],
        [tempdatastore.TemporaryAWSS3Bucket, False],
        [tempdatastore.TemporaryPOSIXDirectory, True],
        [tempdatastore.TemporaryAWSS3Bucket, True],
    ],
)
def test_manifest_metadata(temp_data_store_type: type[tempdatastore.TemporaryDataStore], replace_base_path: bool):
    with temp_data_store_type() as temp_data_store:
        data_profile = "data"
        data_with_manifest_profile = "data_with_manifest"

        data_profile_config_dict = temp_data_store.profile_config_dict()

        base_path = ""
        if replace_base_path:
            base_path = data_profile_config_dict["storage_provider"]["options"]["base_path"].removeprefix("/")

        data_with_manifest_profile_config_dict = copy.deepcopy(data_profile_config_dict) | {
            "metadata_provider": {
                "type": "manifest",
                "options": {
                    "manifest_path": os.path.join(base_path, DEFAULT_MANIFEST_BASE_DIR),
                    "writable": True,
                },
            }
        }
        if replace_base_path:
            data_with_manifest_profile_config_dict["storage_provider"]["options"]["base_path"] = "/"

        storage_client_config_dict = {
            "profiles": {
                data_profile: data_profile_config_dict,
                data_with_manifest_profile: data_with_manifest_profile_config_dict,
            }
        }

        file_path = os.path.join(base_path, "dir/file.txt")
        file_content_length = 1
        file_body_bytes = b"\x00" * file_content_length

        # Create the data storage client.
        data_storage_client = StorageClient(
            config=StorageClientConfig.from_dict(config_dict=storage_client_config_dict, profile=data_profile)
        )
        assert data_storage_client._metadata_provider is None

        # Create the data with manifest storage client.
        data_with_manifest_storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict=storage_client_config_dict, profile=data_with_manifest_profile
            )
        )
        assert data_with_manifest_storage_client._metadata_provider is not None

        # Check if the manifest metadata tracks no files.
        assert len(list(data_with_manifest_storage_client.list())) == 0
        assert data_with_manifest_storage_client.is_empty(path="dir")

        # Write a file.
        data_with_manifest_storage_client.write(path=file_path, body=file_body_bytes)
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 0
        assert data_with_manifest_storage_client.is_empty(path="dir")

        data_with_manifest_storage_client.commit_metadata()
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 1

        # Check if the manifest is persisted.
        data_with_manifest_storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict=storage_client_config_dict, profile=data_with_manifest_profile
            )
        )
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 1
        assert not data_with_manifest_storage_client.is_empty(path=os.path.join(base_path, "dir"))

        # Check the file metadata.
        file_info = data_with_manifest_storage_client.info(path=file_path)
        assert file_info is not None
        assert file_info.key.endswith(file_path)
        assert file_info.content_length == file_content_length
        assert file_info.type == "file"
        assert file_info.last_modified is not None

        file_info_list = list(data_with_manifest_storage_client.list(path=base_path))
        assert len(file_info_list) == 1
        listed_file_info = file_info_list[0]
        assert listed_file_info is not None
        assert listed_file_info.key.endswith(file_path)
        assert listed_file_info.content_length == file_info.content_length
        assert listed_file_info.type == file_info.type
        assert listed_file_info.last_modified == file_info.last_modified

        # Check that info() detects directories too.
        for dir_path in ["dir", "dir/"]:
            dir_info = data_with_manifest_storage_client.info(path=os.path.join(base_path, dir_path), strict=False)
            assert dir_info.type == "directory"
            assert dir_info.key == os.path.join(base_path, "dir/")
            assert dir_info.content_length == 0

        # But "di" is not a valid directory, even though it is a valid prefix.
        with pytest.raises(FileNotFoundError):
            data_with_manifest_storage_client.info(path="di", strict=False)

        # Delete the file.
        data_with_manifest_storage_client.delete(path=file_path)
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 1
        data_with_manifest_storage_client.commit_metadata()
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 0
        reader = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict=storage_client_config_dict, profile=data_with_manifest_profile
            )
        )
        assert list(reader.list()) == []

        # Upload the file.
        with tempfile.NamedTemporaryFile(delete=False) as temp_file:
            temp_file.write(file_body_bytes)
            temp_file.close()
            data_with_manifest_storage_client.upload_file(remote_path=file_path, local_path=temp_file.name)
        os.unlink(temp_file.name)
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 0
        data_with_manifest_storage_client.commit_metadata()
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 1

        # Check the file metadata.
        file_info = data_with_manifest_storage_client.info(path=file_path)
        assert file_info is not None
        assert file_info.key.endswith(file_path)
        assert file_info.content_length == file_content_length
        assert file_info.type == "file"

        # Copy the file.
        file_copy_path = os.path.join(base_path, "copy-" + file_path)
        data_with_manifest_storage_client.copy(src_path=file_path, dest_path=file_copy_path)
        assert len(data_with_manifest_storage_client.glob(pattern=file_copy_path)) == 0
        data_with_manifest_storage_client.commit_metadata()
        assert len(data_with_manifest_storage_client.glob(pattern=file_copy_path)) == 1

        # Check the file copy metadata.
        file_copy_info = data_with_manifest_storage_client.info(path=file_copy_path)
        assert file_copy_info is not None
        assert file_copy_info.key.endswith(file_copy_path)
        assert file_copy_info.content_length == file_content_length
        assert file_copy_info.type == "file"

        # Delete the file and its copy.
        for path in [file_path, file_copy_path]:
            data_with_manifest_storage_client.delete(path=path)
        data_with_manifest_storage_client.commit_metadata()

        # Write files.
        file_directory = os.path.join(base_path, "directory")
        file_count = 10
        for i in range(file_count):
            data_storage_client.write(path=os.path.join("directory", f"{i}.txt"), body=file_body_bytes)
        assert len(list(data_with_manifest_storage_client.list(path=file_directory + "/"))) == 0

        data_with_manifest_storage_client.commit_metadata(prefix=f"{file_directory}/")
        assert len(list(data_with_manifest_storage_client.list(path=file_directory + "/"))) == file_count

        # Test listing with directories
        with_dirs = list(data_with_manifest_storage_client.list(path=base_path, include_directories=True))
        assert len(with_dirs) == 1
        assert with_dirs[0].key == file_directory


def test_nonexistent_and_read_only():
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        data_with_manifest_profile = "data_with_manifest"
        data_with_read_only_manifest_profile = "data_with_read_only_manifest"

        data_with_manifest_profile_config_dict = temp_data_store.profile_config_dict() | {
            "metadata_provider": {
                "type": "manifest",
                "options": {
                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                    "writable": True,
                },
            }
        }
        data_with_read_only_manifest_profile_config_dict = temp_data_store.profile_config_dict() | {
            "metadata_provider": {
                "type": "manifest",
                "options": {
                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                    "writable": False,
                },
            }
        }

        storage_client_config_dict = {
            "profiles": {
                data_with_manifest_profile: data_with_manifest_profile_config_dict,
                data_with_read_only_manifest_profile: data_with_read_only_manifest_profile_config_dict,
            }
        }

        file_path = "file.txt"
        file_body_bytes = b"\x00"

        # Create the data with manifest storage client.
        data_with_manifest_storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict=storage_client_config_dict, profile=data_with_manifest_profile
            )
        )

        # Write a file.
        data_with_manifest_storage_client.write(path=file_path, body=file_body_bytes)
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 0
        data_with_manifest_storage_client.commit_metadata()
        assert len(data_with_manifest_storage_client.glob(pattern=file_path)) == 1

        # Create the data with read-only manifest storage client.
        data_with_read_only_manifest_storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict=storage_client_config_dict, profile=data_with_read_only_manifest_profile
            )
        )

        # Attempt an overwrite.
        with pytest.raises(FileExistsError):
            data_with_read_only_manifest_storage_client.write(path=file_path, body=file_body_bytes)

        # Attempt a write.
        with pytest.raises(RuntimeError):
            data_with_read_only_manifest_storage_client.write(path=f"nonexistent-{file_path}", body=file_body_bytes)

        # Attempt a non-existent delete.
        with pytest.raises(FileNotFoundError):
            data_with_read_only_manifest_storage_client.delete(path=f"nonexistent-{file_path}")

        # Attempt a delete.
        with pytest.raises(RuntimeError):
            data_with_read_only_manifest_storage_client.delete(path=file_path)


def test_manifest_delete_many_missing_objects_is_idempotent():
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data_with_manifest"
        profile_config_dict = temp_data_store.profile_config_dict() | {
            "metadata_provider": {
                "type": "manifest",
                "options": {
                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                    "writable": True,
                },
            }
        }
        storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={"profiles": {profile: profile_config_dict}},
                profile=profile,
            )
        )

        prefix = uuid.uuid4().hex
        existing_path = f"{prefix}/existing.txt"
        missing_path = f"{prefix}/missing.txt"
        another_missing_path = f"{prefix}/another-missing.txt"

        storage_client.write(path=existing_path, body=b"payload")
        storage_client.commit_metadata()
        assert len(storage_client.glob(pattern=existing_path)) == 1

        storage_client.delete_many([missing_path, existing_path, another_missing_path])
        storage_client.commit_metadata()

        assert len(storage_client.glob(pattern=existing_path)) == 0
        assert len(storage_client.glob(pattern=missing_path)) == 0
        reader = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={"profiles": {profile: profile_config_dict}},
                profile=profile,
            )
        )
        assert list(reader.list()) == []
        storage_client.delete_many([missing_path, existing_path, another_missing_path])


def test_manifest_delete_symlink_keeps_target():
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data_with_manifest"
        profile_config_dict = temp_data_store.profile_config_dict() | {
            "metadata_provider": {
                "type": "manifest",
                "options": {"manifest_path": DEFAULT_MANIFEST_BASE_DIR, "writable": True},
            }
        }
        storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={"profiles": {profile: profile_config_dict}},
                profile=profile,
            )
        )
        storage_provider = storage_client._storage_provider
        assert storage_provider is not None
        prefix = uuid.uuid4().hex
        target_path = f"{prefix}/target.txt"
        storage_client.write(path=target_path, body=b"payload")
        for index, delete in enumerate((lambda p: storage_client.delete(p), lambda p: storage_client.delete_many([p]))):
            link_path = f"{prefix}/link{index}.txt"
            physical_link_path = f"{prefix}/physical{index}.txt"
            storage_provider.make_symlink(physical_link_path, target_path)
            storage_client._metadata_provider.add_file(  # type: ignore[ty:missing-union-attribute]
                link_path,
                ObjectMetadata(
                    key=link_path, content_length=0, last_modified=datetime.now(tz=UTC), symlink_target="target.txt"
                ),
            )
            storage_client._metadata_provider.add_file(  # type: ignore[ty:missing-union-attribute]
                physical_link_path, storage_provider.get_object_metadata(physical_link_path)
            )
            storage_client.commit_metadata()
            delete(link_path)
            delete(physical_link_path)
            storage_client.commit_metadata()
            assert storage_client.read(target_path) == b"payload"
            with pytest.raises(FileNotFoundError):
                storage_provider.get_object_metadata(physical_link_path)


@pytest.mark.parametrize(
    argnames="temp_data_store_type",
    argvalues=[
        tempdatastore.TemporaryAWSS3Bucket,
    ],
)
def test_autocommit(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    with temp_data_store_type() as temp_data_store:
        manifest_profile = "manifest"

        storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={
                    "profiles": {
                        manifest_profile: {
                            **temp_data_store.profile_config_dict(),
                            "metadata_provider": {
                                "type": "manifest",
                                "options": {
                                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                                    "writable": True,
                                },
                            },
                            "autocommit": {
                                "interval_minutes": 0.05,  # 0.05 minutes = 3 seconds
                                "at_exit": False,
                            },
                        }
                    }
                },
                profile=manifest_profile,
            )
        )

        file_count = 10
        for i in range(file_count):
            fname = f"folder/filename-{i}.txt"
            if not storage_client.is_file(fname):
                storage_client.write(fname, f"contents for {i}".encode())

        # Wait 3 seconds for the autocommit to commit the files.
        time.sleep(5)

        assert len(list(storage_client.list(path="folder/"))) == file_count
        for i in range(file_count):
            fname = f"folder/filename-{i}.txt"
            assert storage_client.is_file(fname)
            assert storage_client.open(fname, mode="r").read() == f"contents for {i}"


def test_manifest_metadata_attribute_filtering():
    """Test attribute filter support in manifest metadata provider."""
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        manifest_profile = "manifest"

        storage_client = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={
                    "profiles": {
                        manifest_profile: {
                            **temp_data_store.profile_config_dict(),
                            "metadata_provider": {
                                "type": "manifest",
                                "options": {
                                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                                    "writable": True,
                                },
                            },
                        }
                    }
                },
                profile=manifest_profile,
            )
        )

        # Create test files with different attributes
        test_files = [
            {
                "path": "models/model_v1.bin",
                "content": b"model_v1_content",
                "attributes": {
                    "model_name": "gpt",
                    "version": "1.0",
                    "environment": "prod",
                    "size": "large",
                    "priority": "10",
                },
            },
            {
                "path": "models/model_v2.bin",
                "content": b"model_v2_content",
                "attributes": {
                    "model_name": "gpt",
                    "version": "2.0",
                    "environment": "dev",
                    "size": "small",
                    "priority": "5",
                },
            },
            {
                "path": "data/dataset.bin",
                "content": b"dataset_content",
                "attributes": {
                    "model_name": "bert",
                    "version": "1.5",
                    "environment": "test",
                    "size": "medium",
                    "priority": "8",
                },
            },
            {
                "path": "data/data_v1.bin",
                "content": b"data_v1_content",
                "attributes": {
                    "model_name": "bert",
                    "version": "1.0",
                    "environment": "prod",
                    "size": "large",
                    "priority": "15",
                },
            },
            {
                "path": "config/settings.txt",
                "content": b"settings_content",
                "attributes": {
                    "type": "config",
                    "version": "0.5",
                    "environment": "prod",
                    "size": "small",
                    "priority": "20",
                },
            },
            {
                "path": "cache/cache.tmp",
                "content": b"cache_content",
                "attributes": {
                    "type": "cache",
                    "version": "1.2",
                    "environment": "dev",
                    "size": "medium",
                    "priority": "12",
                },
            },
        ]

        # Write all test files with attributes
        for test_file in test_files:
            storage_client.write(test_file["path"], test_file["content"], attributes=test_file["attributes"])  # type: ignore[ty:invalid-argument-type]

        # Commit metadata to manifest
        storage_client.commit_metadata()

        # Test 1: list_objects with attribute filter expressions

        # Test multiple filters (AND logic) - bert model in prod environment
        results = list(
            storage_client.list(attribute_filter_expression='(model_name = "bert" AND environment = "prod")')
        )
        assert len(results) == 1
        result_paths = [r.key for r in results]
        assert "data/data_v1.bin" in result_paths

        # Test multiple filters (OR logic) - gpt or bert models
        results = list(storage_client.list(attribute_filter_expression='(model_name = "gpt" OR model_name = "bert")'))
        assert len(results) == 4  # All model files
        result_paths = [r.key for r in results]
        assert "models/model_v1.bin" in result_paths
        assert "models/model_v2.bin" in result_paths
        assert "data/dataset.bin" in result_paths
        assert "data/data_v1.bin" in result_paths

        # Test inequality filter - find files not in prod environment
        results = list(storage_client.list(attribute_filter_expression='environment != "prod"'))
        assert len(results) == 3  # dev + test + dev files
        result_paths = [r.key for r in results]
        assert "models/model_v2.bin" in result_paths  # dev
        assert "data/dataset.bin" in result_paths  # test
        assert "cache/cache.tmp" in result_paths  # dev

        # Test string comparison (greater than) - priority > 10
        results = list(storage_client.list(attribute_filter_expression='priority > "10"'))
        assert len(results) == 3
        result_paths = [r.key for r in results]
        assert "data/data_v1.bin" in result_paths  # priority: 15
        assert "config/settings.txt" in result_paths  # priority: 20
        assert "cache/cache.tmp" in result_paths  # priority: 12

        # Test numeric comparison (less than or equal) - priority <= 8
        results = list(storage_client.list(attribute_filter_expression="priority <= 8.0"))
        assert len(results) == 2
        result_paths = [r.key for r in results]
        assert "models/model_v2.bin" in result_paths  # priority: 5
        assert "data/dataset.bin" in result_paths  # priority: 8

        # Test empty filter (should return all files)
        results = list(storage_client.list(attribute_filter_expression=""))
        assert len(results) == 6

        # Test 2: glob with attribute filter expressions

        # Test glob with multiple filters (AND logic) - large files in prod
        results = storage_client.glob("**/*", attribute_filter_expression='(size = "large" AND environment = "prod")')
        assert len(results) == 2
        result_paths = [path for path in results]
        assert "models/model_v1.bin" in result_paths
        assert "data/data_v1.bin" in result_paths

        # Test filtering with mixed numeric and string comparisons
        results = storage_client.glob("**/*", attribute_filter_expression='(priority > 7 AND size != "large")')
        # Should return files with priority > 7 AND size != large
        # That's: cache.tmp (12, medium), settings.txt (20, small)
        assert len(results) >= 1
        result_paths = [path for path in results]
        assert "cache/cache.tmp" in result_paths or "config/settings.txt" in result_paths

        # Test glob pattern specificity with filters - only .bin files that are small
        results = storage_client.glob("**/*.bin", attribute_filter_expression='size = "small"')
        assert len(results) == 1
        assert "models/model_v2.bin" in results

        # Test complex glob pattern with attribute filters
        results = storage_client.glob("**/model_*.bin", attribute_filter_expression='environment != "test"')
        assert len(results) == 2  # model_v1.bin (prod) and model_v2.bin (dev)
        result_paths = [path for path in results]
        assert "models/model_v1.bin" in result_paths
        assert "models/model_v2.bin" in result_paths

        # Test 3: Edge cases and error handling

        # Test invalid filter format should raise error
        with pytest.raises(ValueError, match="Invalid attribute filter expression"):
            list(storage_client.list(attribute_filter_expression="incomplete_filter"))

        # Test unsupported operator should raise error
        with pytest.raises(ValueError, match="Invalid attribute filter expression"):
            list(storage_client.list(attribute_filter_expression='model_name ~= "value"'))


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_manifest_metadata_allow_overwrites(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test the allow_overwrites functionality in manifest metadata provider."""
    with temp_data_store_type() as temp_data_store:
        # Test with allow_overwrites=False (default)
        profile_no_overwrite = "no_overwrite"
        storage_client_no_overwrite = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={
                    "profiles": {
                        profile_no_overwrite: {
                            **temp_data_store.profile_config_dict(),
                            "metadata_provider": {
                                "type": "manifest",
                                "options": {
                                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                                    "writable": True,
                                    "allow_overwrites": False,  # Explicitly set to False
                                },
                            },
                        }
                    }
                },
                profile=profile_no_overwrite,
            )
        )

        # Write a file
        test_path = "test_file.txt"
        test_content = b"original content"
        storage_client_no_overwrite.write(test_path, test_content)
        storage_client_no_overwrite.commit_metadata()

        # Verify file exists
        assert storage_client_no_overwrite.read(test_path) == test_content

        # Try to overwrite with write() - should fail
        with pytest.raises(FileExistsError, match=f"The file at path '{test_path}' already exists"):
            storage_client_no_overwrite.write(test_path, b"new content")

        # Try to overwrite with upload_file() - should fail
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(b"new content from file")
            tmp_path = tmp.name

        try:
            with pytest.raises(FileExistsError, match=f"The file at path '{test_path}' already exists"):
                storage_client_no_overwrite.upload_file(test_path, tmp_path)
        finally:
            os.unlink(tmp_path)

        # Try to copy to existing file - should fail
        test_path2 = "test_file2.txt"
        storage_client_no_overwrite.write(test_path2, b"second file")
        storage_client_no_overwrite.commit_metadata()

        with pytest.raises(FileExistsError, match=f"The file at path '{test_path2}' already exists"):
            storage_client_no_overwrite.copy(test_path, test_path2)

        # Test with allow_overwrites=True
        profile_with_overwrite = "with_overwrite"
        storage_client_with_overwrite = StorageClient(
            config=StorageClientConfig.from_dict(
                config_dict={
                    "profiles": {
                        profile_with_overwrite: {
                            **temp_data_store.profile_config_dict(),
                            "metadata_provider": {
                                "type": "manifest",
                                "options": {
                                    "manifest_path": DEFAULT_MANIFEST_BASE_DIR,
                                    "writable": True,
                                    "allow_overwrites": True,  # Enable overwrites
                                },
                            },
                        }
                    }
                },
                profile=profile_with_overwrite,
            )
        )

        # Write a file
        test_path3 = "test_file3.txt"
        original_content = b"original content for overwrite test"
        storage_client_with_overwrite.write(test_path3, original_content)
        storage_client_with_overwrite.commit_metadata()

        # Verify file exists
        assert storage_client_with_overwrite.read(test_path3) == original_content

        # Overwrite with write() - should succeed
        new_content = b"overwritten content"
        storage_client_with_overwrite.write(test_path3, new_content)
        storage_client_with_overwrite.commit_metadata()
        assert storage_client_with_overwrite.read(test_path3) == new_content

        # Overwrite with upload_file() - should succeed
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(b"overwritten from file")
            tmp_path = tmp.name

        try:
            storage_client_with_overwrite.upload_file(test_path3, tmp_path)
            storage_client_with_overwrite.commit_metadata()
            assert storage_client_with_overwrite.read(test_path3) == b"overwritten from file"
        finally:
            os.unlink(tmp_path)

        # Copy to existing file - should succeed
        test_path4 = "test_file4.txt"
        test_path5 = "test_file5.txt"
        storage_client_with_overwrite.write(test_path4, b"source file")
        storage_client_with_overwrite.write(test_path5, b"dest file")
        storage_client_with_overwrite.commit_metadata()

        storage_client_with_overwrite.copy(test_path4, test_path5)
        storage_client_with_overwrite.commit_metadata()
        assert storage_client_with_overwrite.read(test_path5) == b"source file"

        # Write again after an uncommitted delete - should keep the new file
        storage_client_with_overwrite.delete(test_path5)
        storage_client_with_overwrite.write(test_path5, b"rewritten after delete")
        storage_client_with_overwrite.commit_metadata()
        assert storage_client_with_overwrite.read(test_path5) == b"rewritten after delete"

        # Scan a prefix after an uncommitted delete - should register the object that is in storage now
        storage_provider = storage_client_with_overwrite._storage_provider
        assert storage_provider is not None
        storage_client_with_overwrite.delete(test_path5)
        storage_provider.put_object(test_path5, b"put in storage after delete")
        storage_client_with_overwrite.commit_metadata(prefix=test_path5)
        assert storage_client_with_overwrite.read(test_path5) == b"put in storage after delete"


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_manifest_metadata_realpath_for_write(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test the realpath method with for_write parameter in manifest metadata provider."""
    with temp_data_store_type() as temp_data_store:
        # Create storage client to get storage_provider
        config = StorageClientConfig.from_dict(
            config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}},
            profile="test",
        )
        storage_client = StorageClient(config)

        # Create manifest provider with allow_overwrites=False
        assert storage_client._storage_provider is not None
        provider = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
            allow_overwrites=False,
        )

        # Test realpath for non-existing file
        resolved = provider.realpath("new_file.txt")
        assert not resolved.exists
        assert resolved.physical_path == "new_file.txt"

        # Test generate_physical_path for non-existing file
        resolved = provider.generate_physical_path("new_file.txt", for_overwrite=False)
        assert resolved.physical_path == "new_file.txt"
        assert not resolved.exists

        # Add a file to the manifest
        metadata = ObjectMetadata(
            key="existing_file.txt",
            content_length=1024,
            last_modified=datetime.now(tz=UTC),
            content_type="text/plain",
            etag="abc123",
        )
        provider.add_file("existing_file.txt", metadata)

        # Test realpath for pending file - should NOT be found (only checks committed)
        resolved = provider.realpath("existing_file.txt")
        assert not resolved.exists  # Pending files are not found by realpath

        # Test generate_physical_path for pending file
        resolved = provider.generate_physical_path("existing_file.txt", for_overwrite=False)
        assert resolved.physical_path == "existing_file.txt"
        assert not resolved.exists

        # Commit the file
        provider.commit_updates()

        # Now realpath should find the committed file
        resolved = provider.realpath("existing_file.txt")
        assert resolved.exists
        assert resolved.physical_path == "existing_file.txt"

        # Test generate_physical_path for existing file (overwrite scenario)
        resolved = provider.generate_physical_path("existing_file.txt", for_overwrite=True)
        assert resolved.physical_path == "existing_file.txt"
        assert not resolved.exists  # generate always returns exists=False

        # Create manifest provider with allow_overwrites=True
        provider_with_overwrite = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
            allow_overwrites=True,
        )

        # Add the same file
        provider_with_overwrite.add_file("existing_file.txt", metadata)

        # Test realpath for existing file with overwrites allowed
        resolved = provider_with_overwrite.realpath("existing_file.txt")
        assert resolved.exists
        assert resolved.physical_path == "existing_file.txt"


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_manifest_physical_path_tracking(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test that ManifestMetadataProvider properly tracks logical and physical paths."""
    with temp_data_store_type() as temp_data_store:
        # Create storage client to get storage_provider
        config = StorageClientConfig.from_dict(
            config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}},
            profile="test",
        )
        storage_client = StorageClient(config)

        # Create manifest provider
        assert storage_client._storage_provider is not None
        provider = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
            allow_overwrites=True,
        )

        # Test realpath for non-existing file
        resolved = provider.realpath("new_file.txt")
        assert not resolved.exists

        # Test generate_physical_path for new file
        resolved = provider.generate_physical_path("new_file.txt", for_overwrite=False)
        assert resolved.physical_path == "new_file.txt"  # Currently, physical = logical

        # Add a file - note that metadata.key is the physical path from storage
        metadata = ObjectMetadata(
            key="storage/path/file.txt",  # This is the actual storage path
            content_length=1024,
            last_modified=datetime.now(tz=UTC),
            content_type="text/plain",
            etag="abc123",
            storage_class="STANDARD_IA",
        )
        converted_metadata = ManifestObjectMetadata.from_object_metadata(metadata)
        assert converted_metadata.storage_class == metadata.storage_class
        assert converted_metadata.to_object_metadata() == metadata
        provider.add_file("logical/file.txt", metadata)  # Logical path

        # Test that realpath returns exists=False for uncommitted files
        resolved = provider.realpath("logical/file.txt")
        assert not resolved.exists  # File not yet committed

        # Test generate_physical_path for uncommitted file
        resolved = provider.generate_physical_path("logical/file.txt", for_overwrite=False)
        assert resolved.physical_path == "logical/file.txt"
        assert not resolved.exists

        # Test that get_object_metadata returns logical path in key
        obj_metadata = provider.get_object_metadata("logical/file.txt", include_pending=True)
        assert obj_metadata.key == "logical/file.txt"
        assert obj_metadata.storage_class == metadata.storage_class

        # Commit the pending changes
        provider.commit_updates()

        # Now realpath should find the committed file
        resolved = provider.realpath("logical/file.txt")
        assert resolved.exists
        assert resolved.physical_path == "storage/path/file.txt"

        # Test list_objects returns logical paths
        objects = list(provider.list_objects(""))
        assert len(objects) == 1
        assert objects[0].key == "logical/file.txt"

        provider.add_file(
            "logical/link.txt",
            ObjectMetadata(
                key="logical/link.txt",
                content_length=0,
                last_modified=metadata.last_modified,
                symlink_target="file.txt",
            ),
        )
        provider.commit_updates()
        provider = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
            allow_overwrites=True,
        )
        assert provider.get_object_metadata("logical/file.txt").storage_class == metadata.storage_class
        assert provider.realpath("logical/link.txt").physical_path == "storage/path/file.txt"

        provider.add_file(
            "logical/moved/link.txt",
            ObjectMetadata(
                key="storage/path/link.txt",
                content_length=0,
                last_modified=metadata.last_modified,
                symlink_target="file.txt",
            ),
        )
        assert provider.get_object_metadata("logical/moved/link.txt", include_pending=True).symlink_target == (
            "../file.txt"
        )
        provider.commit_updates()
        assert provider.realpath("logical/moved/link.txt").physical_path == "storage/path/file.txt"

        # Test overwrite scenario
        new_metadata = ObjectMetadata(
            key="storage/path/file-v2.txt",  # New physical path
            content_length=2048,
            last_modified=datetime.now(tz=UTC),
            content_type="text/plain",
            etag="def456",
        )
        provider.add_file("logical/file.txt", new_metadata)  # Same logical path

        # realpath should still see old committed version
        resolved_path = provider.realpath("logical/file.txt")
        assert resolved_path.exists
        assert resolved_path.physical_path == "storage/path/file.txt"  # Old committed version

        # But get_object_metadata with include_pending should see new version
        obj_metadata = provider.get_object_metadata("logical/file.txt", include_pending=True)
        # Note: ManifestObjectMetadata stores physical path separately, but returns logical path in key
        assert obj_metadata.key == "logical/file.txt"
        assert obj_metadata.content_length == new_metadata.content_length
        assert obj_metadata.etag == new_metadata.etag
        assert provider.get_object_metadata("logical/file.txt").content_length == 1024

        # Commit and verify physical path is updated
        provider.commit_updates()
        resolved_path = provider.realpath("logical/file.txt")
        assert resolved_path.exists
        assert resolved_path.physical_path == "storage/path/file-v2.txt"  # Now committed with new physical path

        # Test generate_physical_path for overwrite
        # Currently returns same path, but in future could generate unique path
        overwrite_path = provider.generate_physical_path("logical/file.txt", for_overwrite=True)
        assert overwrite_path.physical_path == "logical/file.txt"

        # Test that add_file can accept ManifestObjectMetadata directly
        manifest_obj = ManifestObjectMetadata(
            key="direct/logical.txt",
            content_length=512,
            last_modified=datetime.now(tz=UTC),
            content_type="text/plain",
            etag="xyz789",
            physical_path="direct/physical/path.txt",
        )
        provider.add_file("direct/logical.txt", manifest_obj)

        # Verify it was added correctly
        resolved = provider.realpath("direct/logical.txt")
        assert not resolved.exists  # Not committed yet

        provider.commit_updates()
        resolved = provider.realpath("direct/logical.txt")
        assert resolved.exists
        assert resolved.physical_path == "direct/physical/path.txt"


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_manifest_get_object_metadata_directory(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test that get_object_metadata handles directory paths by detecting files under the prefix."""
    with temp_data_store_type() as temp_data_store:
        config = StorageClientConfig.from_dict(
            config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}},
            profile="test",
        )
        storage_client = StorageClient(config)

        assert storage_client._storage_provider is not None
        provider = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
        )

        now = datetime.now(tz=UTC)

        provider.add_file(
            "models/v1/weights.bin",
            ObjectMetadata(
                key="models/v1/weights.bin",
                content_length=100,
                last_modified=now,
            ),
        )
        provider.add_file(
            "models/v1/config.json",
            ObjectMetadata(
                key="models/v1/config.json",
                content_length=50,
                last_modified=now,
            ),
        )
        provider.add_file(
            "data/train.csv",
            ObjectMetadata(
                key="data/train.csv",
                content_length=200,
                last_modified=now,
            ),
        )
        provider.commit_updates()

        # Directory without trailing slash
        meta = provider.get_object_metadata("models")
        assert meta.type == "directory"
        assert meta.key == "models/"
        assert meta.content_length == 0

        for root_path in ("", "/"):
            meta = provider.get_object_metadata(root_path)
            assert meta.type == "directory"
            assert meta.key == ""
            assert meta.content_length == 0

        # Directory with trailing slash
        meta = provider.get_object_metadata("models/")
        assert meta.type == "directory"
        assert meta.key == "models/"

        # Nested directory
        meta = provider.get_object_metadata("models/v1")
        assert meta.type == "directory"
        assert meta.key == "models/v1/"

        # Non-existent path that is not a valid directory or file
        with pytest.raises(FileNotFoundError):
            provider.get_object_metadata("nonexistent")

        # Partial prefix that does not align to a directory boundary
        with pytest.raises(FileNotFoundError):
            provider.get_object_metadata("mod")

        # File path still works
        meta = provider.get_object_metadata("data/train.csv")
        assert meta.type == "file"
        assert meta.key == "data/train.csv"


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_manifest_get_object_metadata_directory_pending(temp_data_store_type: type[tempdatastore.TemporaryDataStore]):
    """Test directory detection interacts correctly with pending adds and removes."""
    with temp_data_store_type() as temp_data_store:
        config = StorageClientConfig.from_dict(
            config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}},
            profile="test",
        )
        storage_client = StorageClient(config)

        assert storage_client._storage_provider is not None
        provider = ManifestMetadataProvider(
            storage_provider=storage_client._storage_provider,
            manifest_path=DEFAULT_MANIFEST_BASE_DIR,
            writable=True,
        )

        now = datetime.now(tz=UTC)

        # Directory only exists in pending adds (not yet committed)
        provider.add_file(
            "pending_dir/file.txt",
            ObjectMetadata(
                key="pending_dir/file.txt",
                content_length=10,
                last_modified=now,
            ),
        )

        # Without include_pending, the directory should not be found
        with pytest.raises(FileNotFoundError):
            provider.get_object_metadata("pending_dir")
        for root_path in ("", "/"):
            with pytest.raises(FileNotFoundError):
                provider.get_object_metadata(root_path)
            assert provider.get_object_metadata(root_path, include_pending=True).type == "directory"

        # With include_pending, the directory should be detected
        meta = provider.get_object_metadata("pending_dir", include_pending=True)
        assert meta.type == "directory"
        assert meta.key == "pending_dir/"

        # Commit, then mark the only file for removal
        provider.commit_updates()

        meta = provider.get_object_metadata("pending_dir")
        assert meta.type == "directory"

        provider.remove_file("pending_dir/file.txt")

        # Without include_pending, committed file still visible so directory exists
        meta = provider.get_object_metadata("pending_dir")
        assert meta.type == "directory"

        # With include_pending, the file is pending removal so directory should not exist
        with pytest.raises(FileNotFoundError):
            provider.get_object_metadata("pending_dir", include_pending=True)
        for root_path in ("", "/"):
            assert provider.get_object_metadata(root_path).type == "directory"
            with pytest.raises(FileNotFoundError):
                provider.get_object_metadata(root_path, include_pending=True)


def _make_manifest_provider(files: dict[str, ManifestObjectMetadata]) -> ManifestMetadataProvider:
    """Create a ManifestMetadataProvider with pre-populated _files, bypassing storage loading."""
    mock_storage = MagicMock()
    mock_storage.is_file.return_value = False
    mock_storage.glob.return_value = []
    provider = ManifestMetadataProvider(
        storage_provider=mock_storage,
        manifest_path="fake_manifest",
        writable=False,
    )
    provider._files = files
    return provider


def test_list_objects_includes_directory_without_trailing_slash():
    now = datetime.now(tz=UTC)
    provider = _make_manifest_provider(
        {
            "dataset/images/0001.jpg": ManifestObjectMetadata(
                key="dataset/images/0001.jpg",
                content_length=100,
                last_modified=now,
            )
        }
    )

    objects = list(provider.list_objects("dataset", include_directories=True))

    assert len(objects) == 1
    assert objects[0].key == "dataset/images"
    assert objects[0].type == "directory"


def test_list_objects_uses_existing_directory_metadata_without_duplicate():
    now = datetime.now(tz=UTC)
    provider = _make_manifest_provider(
        {
            "dataset/images": ManifestObjectMetadata(
                key="dataset/images",
                content_length=0,
                last_modified=now,
                type="directory",
            ),
            "dataset/images/0001.jpg": ManifestObjectMetadata(
                key="dataset/images/0001.jpg",
                content_length=100,
                last_modified=now,
            ),
            "dataset/labels/0001.txt": ManifestObjectMetadata(
                key="dataset/labels/0001.txt",
                content_length=20,
                last_modified=now,
            ),
            "dataset/a.txt": ManifestObjectMetadata(
                key="dataset/a.txt",
                content_length=10,
                last_modified=now,
            ),
            "dataset/b/0001.txt": ManifestObjectMetadata(
                key="dataset/b/0001.txt",
                content_length=30,
                last_modified=now,
            ),
            "dataset/readme.txt": ManifestObjectMetadata(
                key="dataset/readme.txt",
                content_length=10,
                last_modified=now,
            ),
        }
    )

    objects = list(provider.list_objects("dataset", include_directories=True))

    assert [(obj.key, obj.type) for obj in objects] == [
        ("dataset/b", "directory"),
        ("dataset/images", "directory"),
        ("dataset/labels", "directory"),
        ("dataset/a.txt", "file"),
        ("dataset/readme.txt", "file"),
    ]


def test_list_objects_filters_synthetic_directories_by_directory_key():
    now = datetime.now(tz=UTC)
    provider = _make_manifest_provider(
        {
            "dataset/b/0001.txt": ManifestObjectMetadata(
                key="dataset/b/0001.txt",
                content_length=30,
                last_modified=now,
            ),
            "dataset/c/0001.txt": ManifestObjectMetadata(
                key="dataset/c/0001.txt",
                content_length=40,
                last_modified=now,
            ),
        }
    )

    objects = list(provider.list_objects("dataset", end_at="dataset/b", include_directories=True))

    assert [(obj.key, obj.type) for obj in objects] == [("dataset/b", "directory")]


def test_list_objects_excludes_existing_directories_when_not_requested():
    now = datetime.now(tz=UTC)
    provider = _make_manifest_provider(
        {
            "dataset/images": ManifestObjectMetadata(
                key="dataset/images",
                content_length=0,
                last_modified=now,
                type="directory",
            ),
            "dataset/images/0001.jpg": ManifestObjectMetadata(
                key="dataset/images/0001.jpg",
                content_length=100,
                last_modified=now,
            ),
            "dataset/readme.txt": ManifestObjectMetadata(
                key="dataset/readme.txt",
                content_length=10,
                last_modified=now,
            ),
        }
    )

    objects = list(provider.list_objects("dataset", include_directories=False))

    assert [(obj.key, obj.type) for obj in objects] == [
        ("dataset/images/0001.jpg", "file"),
        ("dataset/readme.txt", "file"),
    ]


def test_realpath_follows_symlink_chain():
    now = datetime.now(tz=UTC)
    files = {
        "link_a": ManifestObjectMetadata(
            key="link_a", content_length=0, last_modified=now, symlink_target="link_b", physical_path="link_a"
        ),
        "link_b": ManifestObjectMetadata(
            key="link_b", content_length=0, last_modified=now, symlink_target="target.txt", physical_path="link_b"
        ),
        "target.txt": ManifestObjectMetadata(
            key="target.txt", content_length=100, last_modified=now, physical_path="phys/target.txt"
        ),
    }
    provider = _make_manifest_provider(files)
    resolved = provider.realpath("link_a")
    assert resolved.physical_path == "phys/target.txt"
    assert resolved.state == ResolvedPathState.EXISTS


def test_realpath_symlink_cycle_raises():
    now = datetime.now(tz=UTC)
    files = {
        "a": ManifestObjectMetadata(
            key="a", content_length=0, last_modified=now, symlink_target="b", physical_path="a"
        ),
        "b": ManifestObjectMetadata(
            key="b", content_length=0, last_modified=now, symlink_target="a", physical_path="b"
        ),
    }
    provider = _make_manifest_provider(files)
    with pytest.raises(ValueError, match="cycle"):
        provider.realpath("a")


def _manifest_client(data_store: tempdatastore.TemporaryDataStore, **options: Any) -> StorageClient:
    profile = data_store.profile_config_dict()
    profile["caching_enabled"] = False
    profile["metadata_provider"] = {
        "type": "manifest",
        "options": {"manifest_path": "data", "writable": True, **options},
    }
    return StorageClient(StorageClientConfig.from_dict({"profiles": {"test": profile}}, profile="test"))


@pytest.mark.parametrize(
    "temp_data_store_type",
    [tempdatastore.TemporaryAWSS3Bucket, tempdatastore.TemporaryGoogleCloudStorageBucket],
)
@pytest.mark.parametrize("retry", [True, False])
def test_manifest_concurrent_commits_keep_both_updates(temp_data_store_type, retry: bool) -> None:
    with temp_data_store_type() as data_store:
        first = _manifest_client(data_store, retry_on_conflict=retry)
        second = _manifest_client(data_store, retry_on_conflict=retry)

        first.write("a.txt", b"a")
        second.write("b.txt", b"b")
        first.commit_metadata()
        if not retry:
            with pytest.raises(PreconditionFailedError, match="Another writer committed"):
                second.commit_metadata()
            assert _listed_keys(data_store) == ["a.txt"]
            assert [entry.key for entry in second.list("")] == ["a.txt"]  # It shows what the other one committed.
        second.commit_metadata()

        assert _listed_keys(data_store) == ["a.txt", "b.txt"]


def _listed_keys(data_store: tempdatastore.TemporaryDataStore) -> list[str]:
    return [entry.key for entry in _manifest_client(data_store).list("")]


def _provider_of(client: StorageClient) -> ManifestMetadataProvider:
    return client._delegate._metadata_provider  # type: ignore


@pytest.mark.parametrize("retry", [True, False])
def test_manifest_commit_that_loses_the_race(retry: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    with tempdatastore.TemporaryAWSS3Bucket() as data_store:
        first = _manifest_client(data_store, retry_on_conflict=retry)
        second = _manifest_client(data_store)
        first.write("a.txt", b"a")
        second.write("b.txt", b"b")

        storage_provider = _provider_of(first)._storage_provider
        put_object = storage_provider.put_object
        lost_races = []

        def commit_second_before_the_record(path: str, body: bytes, **kwargs: Any) -> None:
            if os.path.basename(path).startswith(MANIFEST_COMMIT_PREFIX) and not lost_races:
                lost_races.append(path)
                second.commit_metadata()
            put_object(path, body, **kwargs)

        monkeypatch.setattr(storage_provider, "put_object", commit_second_before_the_record)
        if not retry:
            with pytest.raises(PreconditionFailedError, match="Another writer committed"):
                first.commit_metadata()
        first.commit_metadata()

        assert lost_races
        assert _listed_keys(data_store) == ["a.txt", "b.txt"]


def test_manifest_commit_publishes_the_manifest_an_interrupted_writer_left(monkeypatch: pytest.MonkeyPatch) -> None:
    with tempdatastore.TemporaryAWSS3Bucket() as data_store:
        first = _manifest_client(data_store)
        second = _manifest_client(data_store)
        first.write("a.txt", b"a")
        second.write("b.txt", b"b")

        storage_provider = _provider_of(first)._storage_provider
        put_object = storage_provider.put_object

        def fail_on_the_index(path: str, body: bytes, **kwargs: Any) -> None:
            if os.path.basename(path) == MANIFEST_INDEX_FILENAME:
                raise OSError("interrupted")
            put_object(path, body, **kwargs)

        monkeypatch.setattr(storage_provider, "put_object", fail_on_the_index)
        with pytest.raises(OSError, match="interrupted"):
            first.commit_metadata()
        assert _listed_keys(data_store) == []

        with pytest.raises(PreconditionFailedError, match="Another writer committed"):
            second.commit_metadata()
        assert _listed_keys(data_store) == ["a.txt"]
        second.commit_metadata()
        assert _listed_keys(data_store) == ["a.txt", "b.txt"]

        # The interrupted writer can commit again: its file is already there.
        monkeypatch.undo()
        first.commit_metadata()
        assert _listed_keys(data_store) == ["a.txt", "b.txt"]


@pytest.mark.parametrize("retry", [True, False])
@pytest.mark.parametrize("allow_overwrites", [True, False])
def test_manifest_commit_conflicts_when_both_changed_a_file(retry: bool, allow_overwrites: bool) -> None:
    store = _Store()
    options = {"retry_on_conflict": retry, "allow_overwrites": allow_overwrites}
    first, second = store.writer(**options), store.writer(**options)
    first.add_file("same", _entry("same"))
    first.commit_updates()
    second.add_file("same", _entry("same", 22))
    second.add_file("other", _entry("other"))

    with pytest.raises(PreconditionFailedError, match=r"changed the same files: \['same'\]"):
        second.commit_updates()
    assert store.sizes() == {"same": 1}
    assert sorted(second._pending_adds) == ["other", "same"]

    if allow_overwrites:
        second.commit_updates()
        assert store.sizes() == {"other": 1, "same": 22}
    else:
        with pytest.raises(FileExistsError, match="overwrites are not allowed"):
            second.commit_updates()
        assert store.sizes() == {"same": 1}
        second.commit_updates()
        assert store.sizes() == {"other": 1, "same": 1}


def test_manifest_commit_merges_the_same_change_with_retry() -> None:
    store = _Store()
    seed = store.writer()
    for name in ("old", "changed"):
        seed.add_file(name, _entry(name))
    seed.commit_updates()
    first = store.writer(retry_on_conflict=True, allow_overwrites=True)
    second = store.writer(retry_on_conflict=True, allow_overwrites=True)
    for writer in (first, second):
        writer.remove_file("old")
        writer.add_file("same", _entry("same"))
    first.add_file("changed", _entry("changed", 2))
    first.commit_updates()
    second.add_file("b", _entry("b"))
    second.commit_updates()
    assert store.sizes() == {"b": 1, "changed": 2, "same": 1}

    seed.remove_file("changed")  # It has not seen the newer one.
    with pytest.raises(PreconditionFailedError, match="Another writer"):
        seed.commit_updates()
    seed.commit_updates()
    assert store.sizes() == {"b": 1, "same": 1}


@pytest.mark.parametrize("manifest_format", ["jsonl", "parquet"])
def test_manifest_commit_does_not_take_an_unchanged_file_for_a_conflict(manifest_format: str) -> None:
    if manifest_format == "parquet":
        pytest.importorskip("pyarrow")
    store = _Store()
    options = {"manifest_format": manifest_format, "retry_on_conflict": True, "allow_overwrites": True}
    first, second = store.writer(**options), store.writer(**options)
    entry = dataclasses.replace(_entry("x"), content_type="text/plain", storage_class="STANDARD", metadata={})
    first.add_file("x", entry)
    first.commit_updates()
    second.add_file("y", _entry("y"))
    second.add_file("x", entry)  # The same change is not a conflict either.
    second.commit_updates()

    first.add_file("x", _entry("x", 2))  # It still holds the entry it added, with fields that Parquet does not keep.
    first.commit_updates()
    assert store.sizes() == {"x": 2, "y": 1}


def test_manifest_commit_reports_a_conflict_after_a_failed_publish() -> None:
    store = _Store()
    first, second = store.writer(), store.writer()
    first.add_file("a", _entry("a"))
    store.fault = (2, False, RuntimeError("interrupted"))  # Part, record, then the index.
    with pytest.raises(RuntimeError, match="interrupted"):
        first.commit_updates()

    second.add_file("b", _entry("b"))
    store.fault = (3, False, RuntimeError("publish failed"))  # The first writer's index.
    with pytest.raises(RuntimeError, match="publish failed"):
        second.commit_updates()
    with pytest.raises(PreconditionFailedError, match="Another writer committed"):
        second.commit_updates()
    second.commit_updates()
    assert store.sizes() == {"a": 1, "b": 1}


@pytest.mark.parametrize("response_lost", [True, False])
def test_manifest_commit_leaves_later_changes_to_the_next_one(response_lost: bool) -> None:
    store = _Store()
    if response_lost:
        store.fault = (1, True, RetryableError("response lost"))
    writer = store.writer()
    writer.add_file("a", _entry("a"))

    def stage_more() -> None:
        writer.add_file("a", _entry("a", 2))
        writer.add_file("late", _entry("late"))

    store.before[1] = stage_more  # While the record is written.
    writer.commit_updates()
    assert store.sizes() == {"a": 1}
    with pytest.raises(FileExistsError, match=r"\['a'\] already exist"):
        writer.commit_updates()
    writer.commit_updates()
    assert store.sizes() == {"a": 1, "late": 1}


def test_manifest_commit_deletes_the_part_of_a_lost_race() -> None:
    store = _Store()
    first, second = store.writer(retry_on_conflict=True), store.writer()
    first.add_file("a", _entry("a"))
    second.add_file("b", _entry("b"))
    store.before[1] = second.commit_updates  # Between the first writer's part and its record.
    first.commit_updates()
    assert store.sizes() == {"a": 1, "b": 1}
    assert len(store.objects) == 6  # A part, a record and an index for each commit.


def test_manifest_own_commit_is_not_a_conflict() -> None:
    store = _Store()
    writer = store.writer(allow_overwrites=True)
    writer.add_file("a", _entry("a"))
    store.fault = (1, True, RuntimeError("interrupted after the record"))
    with pytest.raises(RuntimeError, match="interrupted"):
        writer.commit_updates()
    writer.add_file("a", _entry("a", 2))
    writer.commit_updates()
    assert store.sizes() == {"a": 2}


def test_manifest_rolls_back_by_publishing_an_older_one_again() -> None:
    store = _Store()
    writer = store.writer(allow_overwrites=True)
    writer.add_file("a", _entry("a"))
    writer.add_file("b", _entry("b"))
    writer.commit_updates()
    version = writer._base[0]  # type: ignore
    stale = store.writer()
    writer.add_file("a", _entry("a", 2))
    writer.add_file("c", _entry("c"))
    writer.remove_file("b")
    writer.commit_updates()

    # The example in the user guide.
    older = ManifestMetadataProvider(
        store.provider, f"data/{DEFAULT_MANIFEST_BASE_DIR}/{version}/{MANIFEST_INDEX_FILENAME}"
    )
    newest = store.writer(allow_overwrites=True)
    for entry in newest.list_objects(""):
        newest.remove_file(entry.key)
    for entry in older.list_objects(""):
        newest.add_file(entry.key, entry)
    newest.commit_updates()

    assert store.sizes() == {"a": 1, "b": 1}
    stale.add_file("d", _entry("d"))
    with pytest.raises(PreconditionFailedError):
        stale.commit_updates()
    stale.commit_updates()
    assert store.sizes() == {"a": 1, "b": 1, "d": 1}


def test_manifest_commit_stays_newest_when_the_writer_clock_is_behind(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = MagicMock(wraps=datetime)
    monkeypatch.setattr("multistorageclient.providers.manifest_metadata.datetime", clock)
    with tempdatastore.TemporaryAWSS3Bucket() as data_store:
        first = _manifest_client(data_store)
        second = _manifest_client(data_store, retry_on_conflict=True)

        clock.now.return_value = datetime(2026, 1, 1, 12, tzinfo=UTC)
        first.write("a.txt", b"a")
        first.commit_metadata()
        clock.now.return_value = datetime(2026, 1, 1, 11, tzinfo=UTC)
        second.write("b.txt", b"b")
        second.commit_metadata()

        assert _listed_keys(data_store) == ["a.txt", "b.txt"]
        folders = _provider_of(first)._storage_provider.list_objects(
            f"data/{DEFAULT_MANIFEST_BASE_DIR}/", include_directories=True
        )
        assert [os.path.basename(entry.key) for entry in folders if entry.type == "directory"] == [
            "2026-01-01T12:00:00+00:00",
            "2026-01-01T12:00:00.000001+00:00",
        ]


def test_manifest_commit_without_conditional_write_support(monkeypatch: pytest.MonkeyPatch) -> None:
    with tempdatastore.TemporaryAWSS3Bucket() as data_store:
        client = _manifest_client(data_store)
        client.write("a.txt", b"a")

        storage_provider = _provider_of(client)._storage_provider
        put_object = storage_provider.put_object

        def reject_conditions(path: str, body: bytes, **kwargs: Any) -> None:
            if kwargs:
                raise NotImplementedError("501")
            put_object(path, body)

        monkeypatch.setattr(storage_provider, "put_object", reject_conditions)
        client.commit_metadata()

        assert _listed_keys(data_store) == ["a.txt"]


class _Store:
    """
    An in-memory storage provider with create-only puts, on which a test can act before and after each put.
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.puts = 0
        self.before: dict[int, Callable[[], None]] = {}
        self.fault: tuple[int, bool, Exception] | None = None  # Which put, whether it is applied, and the error.
        self.provider = MagicMock(spec=BaseStorageProvider)
        self.provider._create_if_absent_args.return_value = {"if_none_match": "*"}
        self.provider.put_object.side_effect = self.put_object
        self.provider.get_object.side_effect = self.get_object
        self.provider.delete_object.side_effect = self.objects.pop
        self.provider.is_file.side_effect = self.objects.__contains__
        self.provider.glob.side_effect = lambda pattern: fnmatch.filter(self.objects, pattern)

    def get_object(self, path: str) -> bytes:
        if path not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[path]

    def put_object(self, path: str, body: bytes, if_none_match: str | None = None) -> None:
        number, self.puts = self.puts, self.puts + 1
        if number in self.before:
            self.before.pop(number)()
        fault = None
        if self.fault is not None and self.fault[0] == number:
            fault, self.fault = self.fault, None
        if fault is not None and not fault[1]:
            raise fault[2]
        if if_none_match is not None and path in self.objects:
            raise PreconditionFailedError(path)
        self.objects[path] = body
        if fault is not None:
            raise fault[2]

    def writer(self, **kwargs: Any) -> ManifestMetadataProvider:
        return ManifestMetadataProvider(self.provider, "data", writable=True, **kwargs)

    def sizes(self) -> dict[str, int]:
        return {entry.key: entry.content_length for entry in self.writer().list_objects("")}

    def history(self) -> list[dict[str, int]]:
        """The files of every manifest, in the order the commit records give them."""
        provider = self.writer()
        versions: list[dict[str, int]] = [{}]
        version = None
        while provider._commit_path(version) in self.objects:
            record = json.loads(self.objects[provider._commit_path(version)])
            version = record["folder"], record["index"].encode()
            files: dict[str, ManifestObjectMetadata] = {}
            base = os.path.join(provider._manifests_path(), record["folder"])
            provider._load_manifest_file(self.provider, version[1], base, "json", files)
            versions.append({key: entry.content_length for key, entry in files.items()})
        return versions


def _entry(key: str, size: int = 1) -> ObjectMetadata:
    return ObjectMetadata(key=key, content_length=size, last_modified=datetime(2026, 1, 1, tzinfo=UTC))


def _commit(writer: ManifestMetadataProvider) -> None:
    for _ in range(8):
        try:
            return writer.commit_updates()
        except (RetryableError, PreconditionFailedError, RuntimeError):
            pass
    writer.commit_updates()


_FAULTS = [
    (True, RetryableError("response lost")),
    (False, RetryableError("request lost")),
    (True, PreconditionFailedError("applied, then retried by the SDK")),
    (True, RuntimeError("interrupted after")),
    (False, RuntimeError("interrupted before")),
]


def _run_interleaved(
    second_at: int, third_at: int | None, fault: tuple[int, bool, Exception] | None, **options: Any
) -> None:
    store = _Store()
    seed = store.writer(**options)
    seed.add_file("seed", _entry("seed"))
    seed.commit_updates()
    first = store.writer(**options)
    second = store.writer(allow_overwrites=True, **options)
    third = store.writer(**options)
    expected = [({"seed": 1}, set()), ({"a": 1}, set()), ({"b": 1}, set())]

    def run_second() -> None:
        second.add_file("b", _entry("b"))
        _commit(second)
        if second.realpath("a").exists:
            expected.append(({"a": 99}, set()))
            second.add_file("a", _entry("a", 99))
            _commit(second)

    def run_third() -> None:
        expected.append(({"c": 1}, {"seed"}))
        third.add_file("c", _entry("c"))
        third._pending_removes.add("seed")  # It may not have loaded the file it removes.
        _commit(third)
        if third.realpath("a").exists:
            expected.append(({}, {"a"}))
            third.remove_file("a")
            _commit(third)

    store.puts = 0
    store.before[second_at] = run_second
    if third_at is not None:
        store.before[third_at] = run_third
    store.fault = fault
    first.add_file("a", _entry("a"))
    _commit(first)
    while store.before:  # Writers whose turn did not come during the first one's commit.
        store.before.pop(min(store.before))()

    versions = store.history()
    changes = [
        ({k: v for k, v in new.items() if old.get(k) != v}, set(old) - set(new))
        for old, new in itertools.pairwise(versions)
    ]
    # Every change is committed exactly once, and the newest manifest is the published one.
    assert sorted(map(repr, changes)) == sorted(map(repr, expected))
    assert store.sizes() == versions[-1]


@pytest.mark.parametrize(["manifest_format", "retry"], [("jsonl", True), ("jsonl", False), ("parquet", True)])
@pytest.mark.parametrize("writers", [2, 3])
def test_manifest_interleaved_commits_with_failing_puts(
    manifest_format: str, writers: int, retry: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    if manifest_format == "parquet":
        pytest.importorskip("pyarrow")
    monkeypatch.setattr("multistorageclient.providers.manifest_metadata.time.sleep", lambda seconds: None)
    faults: list[tuple[int, bool, Exception] | None] = [None]
    faults += [(number, applied, error) for number in range(10) for applied, error in _FAULTS]

    for second_at in range(5):
        for third_at in [None] if writers == 2 else range(second_at + 1, 9):
            for fault in faults:
                try:
                    _run_interleaved(
                        second_at, third_at, fault, manifest_format=manifest_format, retry_on_conflict=retry
                    )
                except Exception as error:
                    raise AssertionError(f"{second_at=} {third_at=} {fault=}") from error


@pytest.mark.parametrize("second_at", range(3))
@pytest.mark.parametrize("second_adds", [True, False])
def test_manifest_removing_the_last_file_merges_with_a_concurrent_commit(second_at: int, second_adds: bool) -> None:
    store = _Store()
    seed = store.writer()
    seed.add_file("seed", _entry("seed"))
    seed.commit_updates()
    first, second = store.writer(retry_on_conflict=True), store.writer(retry_on_conflict=True)
    first.remove_file("seed")
    if second_adds:
        second.add_file("b", _entry("b"))
    else:
        second.remove_file("seed")

    store.puts = 0
    store.before[second_at] = second.commit_updates
    first.commit_updates()
    while store.before:  # An empty manifest has no part, so the first commit makes two puts.
        store.before.popitem()[1]()

    assert store.sizes() == ({"b": 1} if second_adds else {})
    assert store.sizes() == store.history()[-1]
    first.add_file("later", _entry("later"))
    first.commit_updates()
    assert store.sizes() == ({"b": 1, "later": 1} if second_adds else {"later": 1})


def test_manifest_commit_is_not_applied_again_after_a_failed_publish() -> None:
    store = _Store()
    writer = store.writer()
    writer.add_file("a", _entry("a"))
    store.fault = (2, False, RuntimeError("publish failed"))  # Part, record, then the index.
    with pytest.raises(RuntimeError, match="publish failed"):
        writer.commit_updates()
    assert not writer._pending_adds
    assert store.sizes() == {}

    writer.commit_updates()
    assert store.sizes() == {"a": 1}


@pytest.mark.parametrize("removes", [True, False])
def test_manifest_change_repeated_after_an_unknown_outcome_is_not_dropped(removes: bool) -> None:
    # The first writer never learns that its change was committed and undone, so its next commit is a conflict.
    store = _Store()
    seed = store.writer()
    seed.add_file("seed", _entry("seed"))
    if removes:
        seed.add_file("x", _entry("x"))
    seed.commit_updates()
    writer = store.writer()
    entry = ManifestObjectMetadata.from_object_metadata(_entry("x"))

    def change(provider: ManifestMetadataProvider, remove: bool) -> None:
        if remove:
            provider.remove_file("x")
        else:
            provider.add_file("x", entry)

    def lose_the_connection() -> None:
        store.provider.get_object.side_effect = RuntimeError("connection lost")

    # The record is created, but the writer sees neither the response nor the record.
    change(writer, removes)
    store.puts = 0
    store.before[1] = lose_the_connection
    store.fault = (1, True, RetryableError("response lost"))
    with pytest.raises(RuntimeError, match="connection lost"):
        writer.commit_updates()
    store.provider.get_object.side_effect = store.get_object

    # Another writer undoes the change, then the first one makes it again.
    other = store.writer()
    other._follow_commits()
    change(other, not removes)
    with pytest.raises(PreconditionFailedError):
        other.commit_updates()
    other.commit_updates()
    assert ("x" in store.sizes()) == removes
    change(writer, removes)
    with pytest.raises(PreconditionFailedError, match=r"changed the same files: \['x'\]"):
        writer.commit_updates()
    writer.commit_updates()
    assert ("x" in store.sizes()) != removes


def test_manifest_commit_writes_again_when_another_manifest_took_its_path(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = MagicMock(wraps=datetime)
    clock.now.return_value = datetime(2026, 1, 1, tzinfo=UTC)
    monkeypatch.setattr("multistorageclient.providers.manifest_metadata.datetime", clock)
    store = _Store()
    writer = store.writer()
    writer.add_file("new", _entry("new"))
    # A writer of an earlier release publishes in the same second.
    store.writer()._write_manifest_files(store.provider, [ManifestObjectMetadata.from_object_metadata(_entry("old"))])
    old = dict(store.objects)

    store.fault = (3, False, RuntimeError("interrupted"))  # The part of the second manifest.
    with pytest.raises(RuntimeError, match="interrupted"):
        writer.commit_updates()
    writer.commit_updates()

    assert store.sizes() == {"new": 1}
    assert old.items() <= store.objects.items()  # The other manifest is not overwritten.


def test_manifest_commit_keeps_the_view_and_later_changes() -> None:
    store = _Store()
    seed = store.writer()
    seed.add_file("seed", _entry("seed"))
    seed.commit_updates()
    writer = store.writer(retry_on_conflict=True)
    other = store.writer()
    other.add_file("other", _entry("other"))
    other.commit_updates()
    writer.add_file("a", _entry("a"))
    seen = []

    def read_and_add() -> None:
        seen.append([entry.key for entry in writer.list_objects("")])
        writer.add_file("late", _entry("late"))

    store.puts = 0
    store.before[0] = read_and_add
    writer.commit_updates()
    assert seen == [["other", "seed"]]  # Never empty while another writer's manifest is loaded.

    writer.commit_updates()
    assert sorted(store.sizes()) == ["a", "late", "other", "seed"]


def test_manifest_commit_does_not_need_earlier_manifests() -> None:
    store = _Store()
    seed = store.writer()
    seed.add_file("seed", _entry("seed"))
    seed.commit_updates()
    stale = store.writer(retry_on_conflict=True)
    other = store.writer()
    other.add_file("b", _entry("b"))
    other.commit_updates()
    pruned = [path for path in store.objects if MANIFEST_COMMIT_PREFIX not in path]
    other.add_file("c", _entry("c"))
    other.commit_updates()
    for path in pruned:
        del store.objects[path]

    stale.add_file("a", _entry("a"))
    stale.commit_updates()

    assert sorted(store.sizes()) == ["a", "b", "c", "seed"]


def test_manifest_commit_gives_up_with_changes_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("multistorageclient.providers.manifest_metadata.time.sleep", lambda seconds: None)
    store = _Store()

    def reject_records(path: str, body: bytes, if_none_match: str | None = None) -> None:
        if MANIFEST_COMMIT_PREFIX in path:
            raise RetryableError("busy")
        store.put_object(path, body, if_none_match)

    store.provider.put_object.side_effect = reject_records
    writer = store.writer()
    writer.add_file("a", _entry("a"))
    with pytest.raises(PreconditionFailedError, match="still pending"):
        writer.commit_updates()
    assert list(writer._pending_adds) == ["a"]
    assert len(store.objects) == 1  # Every attempt used the same manifest part.
