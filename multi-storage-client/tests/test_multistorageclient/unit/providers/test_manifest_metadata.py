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
import os
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from multistorageclient import StorageClient, StorageClientConfig
from multistorageclient.providers.manifest_metadata import (
    DEFAULT_MANIFEST_BASE_DIR,
    MANIFEST_INDEX_FILENAME,
    ManifestMetadataProvider,
)
from multistorageclient.providers.manifest_object_metadata import ManifestObjectMetadata
from multistorageclient.providers.posix_file import PosixFileStorageProvider
from multistorageclient.types import ObjectMetadata, ResolvedPathState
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

        # Scan a prefix after an uncommitted delete - should not register another object under the deleted path
        storage_provider = storage_client_with_overwrite._storage_provider
        metadata_provider = storage_client_with_overwrite._metadata_provider
        assert storage_provider is not None and metadata_provider is not None
        storage_provider.put_object("physical.txt", b"deleted")
        metadata_provider.add_file("scan/deleted.txt", storage_provider.get_object_metadata("physical.txt"))
        storage_client_with_overwrite.commit_metadata()
        storage_provider.put_object("scan/deleted.txt", b"another object")
        storage_provider.put_object("scan/new.txt", b"new")
        storage_client_with_overwrite.delete("scan/deleted.txt")
        storage_client_with_overwrite.commit_metadata(prefix="scan/")
        assert [obj.key for obj in storage_client_with_overwrite.list(path="scan/")] == ["scan/new.txt"]
        storage_provider.put_object("scan/new.txt", b"changed")
        storage_client_with_overwrite.commit_metadata(prefix="scan/new.txt")
        assert storage_client_with_overwrite.info("scan/new.txt").content_length == len(b"changed")
        # The same for a deleted link without a target, a deleted link to itself and a deleted directory entry
        another_object = storage_provider.get_object_metadata("scan/deleted.txt")
        for entry in (
            another_object.replace(symlink_target="missing.txt"),
            another_object.replace(symlink_target="deleted.txt"),
            another_object.replace(type="directory"),
        ):
            metadata_provider.add_file("scan/deleted.txt", entry)
            storage_client_with_overwrite.commit_metadata()
            metadata_provider.remove_file("scan/deleted.txt")
            storage_client_with_overwrite.commit_metadata(prefix="scan/")
            with pytest.raises(FileNotFoundError):
                metadata_provider.get_object_metadata("scan/deleted.txt")
        storage_client_no_overwrite.delete(test_path2)
        storage_provider.put_object(test_path2, b"another object")
        with pytest.raises(FileExistsError):
            storage_client_no_overwrite.commit_metadata(prefix=test_path2)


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
