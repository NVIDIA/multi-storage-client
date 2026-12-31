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

import errno
import os
import shutil
import stat
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
import xattr

import multistorageclient.cache as cache_module
from multistorageclient import StorageClient, _xattr
from multistorageclient.cache import DEFAULT_CACHE_REFRESH_INTERVAL, CacheManager
from multistorageclient.caching.cache_config import (
    CacheConfig,
    EvictionPolicyConfig,
)
from multistorageclient.client.single import SingleStorageClient
from multistorageclient.config import StorageClientConfig
from multistorageclient.file import ObjectFile
from multistorageclient.types import Range, SourceVersionCheckMode
from test_multistorageclient.unit.utils import tempdatastore
from test_multistorageclient.unit.utils.tempdatastore import create_test_data


def _cache_manager(tmpdir, cache_line_size="1M") -> CacheManager:
    return CacheManager(
        profile="data",
        cache_config=CacheConfig(
            location=str(tmpdir),
            size="10M",
            cache_line_size=cache_line_size,
            check_source_version=False,
            eviction_policy=EvictionPolicyConfig(policy="LRU"),
        ),
    )


@pytest.mark.parametrize("object_size", [512, 2 * 1024**2])
def test_cache_range_attributes_concurrent_fill_to_cache(tmp_path, object_size):
    cache = _cache_manager(tmp_path)
    provider = RangeAwareStorageProvider(b"x" * object_size)
    fetching = threading.Event()
    second_reader_found_missing = threading.Event()
    get_object = provider.get_object
    identify_missing = cache._identify_missing_chunks

    def wait_for_second_reader(*args, **kwargs):
        fetching.set()
        assert second_reader_found_missing.wait(timeout=5)
        return get_object(*args, **kwargs)

    def signal_missing_chunk(*args, **kwargs):
        missing = identify_missing(*args, **kwargs)
        if fetching.is_set():
            assert missing == [0]
            second_reader_found_missing.set()
        return missing

    def read():
        return cache._read_range_with_source(
            "data.bin", Range(0, 16), provider, None, None, SourceVersionCheckMode.DISABLE
        )

    with (
        patch.object(provider, "get_object", side_effect=wait_for_second_reader),
        patch.object(cache, "_identify_missing_chunks", side_effect=signal_missing_chunk),
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        first = executor.submit(read)
        assert fetching.wait(timeout=5)
        second = executor.submit(read)
        cold = first.result(timeout=10)
        warm = second.result(timeout=10)
        assert cold.data == warm.data == b"x" * 16
        assert cold.cached_bytes() == 0
        assert warm.cached_bytes() == 16

    assert provider.call_count == 1


@pytest.mark.parametrize("cached_at_start", [True, False])
def test_range_read_uses_same_file_for_version_check_and_data(tmp_path, cached_at_start):
    cache = _cache_manager(tmp_path)
    key = "data.bin"
    data = b"x" * (2 * 1024**2)
    provider = RangeAwareStorageProvider(data)
    identify_missing = cache._identify_missing_chunks
    getxattr = _xattr.getxattr

    def publish_after_lookup(*args, **kwargs):
        missing = identify_missing(*args, **kwargs)
        cache.set(key, data, source_version="v1")
        return missing

    def replace_after_version_check(path, name):
        value = getxattr(path, name)
        if name == "user.etag" and value == b"v1":
            cache.set(key, b"y" * len(data), source_version="v2")
        return value

    if cached_at_start:
        cache.set(key, data, source_version="v1")

    with (
        patch.object(cache, "_identify_missing_chunks", side_effect=publish_after_lookup),
        patch.object(_xattr, "getxattr", side_effect=replace_after_version_check),
    ):
        result = cache._read_range_with_source(
            key, Range(0, 16), provider, "v1", len(data), SourceVersionCheckMode.ENABLE
        )

    assert _xattr.getxattr(cache._get_cache_file_path(key), "user.etag") == b"v2"
    assert result.data == data[:16]
    assert result.cached_bytes() == 16
    assert provider.call_count == 0


@pytest.mark.parametrize("size", [32, 1024**2])
def test_range_read_handles_eof_in_concurrently_published_whole_file(tmp_path, size):
    cache = _cache_manager(tmp_path)
    key = "data.bin"
    data = b"x" * 512
    provider = RangeAwareStorageProvider(data)
    identify_missing = cache._identify_missing_chunks

    def publish_after_lookup(*args, **kwargs):
        missing = identify_missing(*args, **kwargs)
        cache.set(key, data, source_version="v1")
        return missing

    with patch.object(cache, "_identify_missing_chunks", side_effect=publish_after_lookup):
        result = cache._read_range_with_source(
            key, Range(500, size), provider, "v1", len(data), SourceVersionCheckMode.ENABLE
        )

    assert result.data == data[500:]
    assert result.cached_bytes() == 12
    assert provider.call_count == 0
    assert cache.contains(key, source_version="v1")


@pytest.mark.parametrize(("old_cache_line_size", "new_cache_line_size"), [("2M", "1M"), ("1M", "2M")])
@pytest.mark.parametrize("unsupported_xattrs", [False, True])
def test_range_read_ignores_chunks_cached_with_other_cache_line_size(
    tmp_path, monkeypatch, old_cache_line_size, new_cache_line_size, unsupported_xattrs
):
    """Keep ranges and warm hits correct across line sizes, with or without xattrs."""
    if unsupported_xattrs:

        def no_xattrs(*args, **kwargs):
            raise OSError(errno.ENOTSUP, "xattrs unavailable")

        monkeypatch.setattr(_xattr, "getxattr", no_xattrs)
        monkeypatch.setattr(xattr, "setxattr", no_xattrs)

    data = bytes(range(251)) * (6 * 1024**2 // 251 + 1)
    provider = RangeAwareStorageProvider(data)
    old_cache = _cache_manager(tmp_path, old_cache_line_size)
    old_offset = old_cache._cache_line_size
    assert (
        old_cache.read("data.bin", byte_range=Range(old_offset, 16), storage_provider=provider)
        == data[old_offset : old_offset + 16]
    )

    new_cache = _cache_manager(tmp_path, new_cache_line_size)
    new_offset = new_cache._cache_line_size
    assert data[old_offset : old_offset + 16] != data[new_offset : new_offset + 16]
    for cache, offset in [(new_cache, new_offset), (new_cache, new_offset), (old_cache, old_offset)]:
        assert (
            cache.read("data.bin", byte_range=Range(offset, 16), storage_provider=provider)
            == data[offset : offset + 16]
        )
    assert provider.call_count == 2


def test_cache_line_size_concurrent_reads(tmp_path):
    """Keep overlapping readers with different line sizes isolated."""
    data = bytes(range(251)) * (6 * 1024**2 // 251 + 1)
    provider = RangeAwareStorageProvider(data)
    large = _cache_manager(tmp_path, "2M")
    small = _cache_manager(tmp_path, "1M")
    large_offset = large._cache_line_size
    small_offset = small._cache_line_size
    assert (
        large.read("data.bin", byte_range=Range(large_offset, 16), storage_provider=provider)
        == data[large_offset : large_offset + 16]
    )
    validated = threading.Event()
    resume = threading.Event()
    assemble = large._assemble_result_from_chunks

    def pause_before_open(*args, **kwargs):
        validated.set()
        assert resume.wait(timeout=5)
        return assemble(*args, **kwargs)

    with (
        patch.object(large, "_assemble_result_from_chunks", side_effect=pause_before_open),
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        pending = executor.submit(large.read, "data.bin", byte_range=Range(large_offset, 16), storage_provider=provider)
        try:
            assert validated.wait(timeout=5)
            assert (
                small.read("data.bin", byte_range=Range(small_offset, 16), storage_provider=provider)
                == data[small_offset : small_offset + 16]
            )
        finally:
            resume.set()
        assert pending.result(timeout=5) == data[large_offset : large_offset + 16]
    assert provider.call_count == 2


def test_cache_line_size_legacy_chunk_is_a_miss(tmp_path):
    """Refetch legacy chunks of unknown line size under the new key."""
    data = bytes(range(251)) * (6 * 1024**2 // 251 + 1)
    cache = _cache_manager(tmp_path, "1M")
    provider = RangeAwareStorageProvider(data)
    legacy = tmp_path / "data" / ".data.bin#chunk1"
    legacy.write_bytes(data[2 * 1024**2 : 4 * 1024**2])
    offset = 1024**2
    for _ in range(2):
        assert (
            cache.read("data.bin", byte_range=Range(offset, 16), storage_provider=provider)
            == data[offset : offset + 16]
        )
    assert provider.call_count == 1
    assert (legacy.parent / ".data.bin#chunk-1048576-1").exists()
    assert legacy.exists()


@pytest.mark.parametrize("unsupported_xattrs", [False, True])
def test_cache_line_size_chunk_zero_promotion(tmp_path, monkeypatch, unsupported_xattrs):
    """Reuse a promoted complete file across cache line sizes."""
    if unsupported_xattrs:

        def no_xattrs(*args, **kwargs):
            raise OSError(errno.ENOTSUP, "xattrs unavailable")

        monkeypatch.setattr(_xattr, "getxattr", no_xattrs)
        monkeypatch.setattr(xattr, "setxattr", no_xattrs)
    data = (bytes(range(251)) * (2 * 1024**2 // 251))[: 1536 * 1024]
    provider = RangeAwareStorageProvider(data)
    small = _cache_manager(tmp_path, "1M")
    large = _cache_manager(tmp_path, "2M")
    assert small.read("data.bin", byte_range=Range(0, 16), storage_provider=provider) == data[:16]
    assert not (tmp_path / "data" / "data.bin").exists()
    assert large.read("data.bin", byte_range=Range(0, 16), storage_provider=provider) == data[:16]
    assert (tmp_path / "data" / "data.bin").read_bytes() == data
    offset = 1280 * 1024
    assert small.read("data.bin", byte_range=Range(offset, 16), storage_provider=provider) == data[offset : offset + 16]
    assert provider.call_count == 2


def test_cache_line_size_normalized_key(tmp_path):
    """Share chunks for equivalent configured line sizes."""
    data = bytes(range(251)) * (3 * 1024**2 // 251 + 1)
    provider = RangeAwareStorageProvider(data)
    first = _cache_manager(tmp_path, "1M")
    equivalent = _cache_manager(tmp_path, "1.0M")
    offset = 1024**2
    for cache in (first, equivalent):
        assert (
            cache.read("data.bin", byte_range=Range(offset, 16), storage_provider=provider)
            == data[offset : offset + 16]
        )
    assert provider.call_count == 1


@pytest.mark.parametrize("policy", ["FIFO", "LRU", "MRU", "RANDOM", "NO_EVICTION"])
def test_update_access_time_only_for_access_based_eviction(tmpdir, policy):
    cache_manager = CacheManager(
        profile="data",
        cache_config=CacheConfig(
            location=str(tmpdir), size="10M", cache_line_size="1M", eviction_policy=EvictionPolicyConfig(policy=policy)
        ),
    )
    file_path = os.path.join(str(tmpdir), "cached.bin")
    with open(file_path, "wb") as f:
        f.write(b"data")
    os.utime(file_path, (0, 123456789))
    cache_manager._make_readonly(file_path)
    original_stat = os.stat(file_path)

    with (
        patch.object(cache_module.os, "open", wraps=os.open) as open_file,
        patch.object(cache_module.os, "utime", wraps=os.utime) as update_time,
    ):
        cache_manager._update_access_time(file_path)

    updated_stat = os.stat(file_path)
    tracks_access = policy in {"LRU", "MRU"}
    assert open_file.call_count == int(tracks_access)
    assert update_time.call_count == int(tracks_access)
    if tracks_access:
        assert updated_stat.st_atime > original_stat.st_atime
    else:
        assert updated_stat.st_atime_ns == original_stat.st_atime_ns
    assert updated_stat.st_mtime_ns == original_stat.st_mtime_ns
    assert stat.S_IMODE(updated_stat.st_mode) == 0o444


def test_update_access_time_tolerates_permission_error_on_restore(tmpdir):
    """A cached file owned by another user: the atime update may fail and the read-only restore must not raise."""
    cache_manager = _cache_manager(tmpdir)
    file_path = os.path.join(str(tmpdir), "shared.bin")
    with open(file_path, "wb") as f:
        f.write(b"data")
    os.utime(file_path, (0, 0))  # atime far in the past so the update is observable
    readonly_calls: list[int] = []

    def make_readonly_denied(fd: int) -> None:
        readonly_calls.append(fd)
        raise PermissionError("Operation not permitted")

    cache_manager._make_readonly = make_readonly_denied  # type: ignore
    cache_manager._update_access_time(file_path)

    # The atime update ran (so _make_writable succeeded) and the failing restore was attempted exactly once.
    assert os.stat(file_path).st_atime > 0
    assert len(readonly_calls) == 1


def test_update_access_time_tolerates_missing_file(tmpdir):
    """_update_access_time must swallow errors from a concurrently evicted file."""
    cache_manager = _cache_manager(tmpdir)
    cache_manager._update_access_time(os.path.join(str(tmpdir), "does-not-exist"))


def test_update_access_time_does_not_touch_a_replacement_file(tmpdir):
    """Eviction + recreation of the same path mid-update must not chmod the replacement to read-only."""
    cache_manager = _cache_manager(tmpdir)
    file_path = os.path.join(str(tmpdir), "file.bin")
    with open(file_path, "wb") as f:
        f.write(b"original")
    cache_manager._make_readonly(file_path)
    original_make_writable = cache_manager._make_writable

    def make_writable_then_replace(fd: int) -> None:
        original_make_writable(fd)
        # Another process evicts the file and recreates the same path with a new inode.
        os.unlink(file_path)
        with open(file_path, "wb") as f:
            f.write(b"replacement")
        os.chmod(file_path, 0o644)

    cache_manager._make_writable = make_writable_then_replace  # type: ignore
    cache_manager._update_access_time(file_path)

    assert stat.S_IMODE(os.stat(file_path).st_mode) == 0o644
    with open(file_path, "rb") as f:
        assert f.read() == b"replacement"


def test_cache_set_tolerates_concurrent_eviction_during_access_time_update(tmpdir):
    """set() must not raise when another process removes the file between the rename and the atime update."""
    cache_manager = _cache_manager(tmpdir)
    original_make_writable = cache_manager._make_writable

    def make_writable_then_evict(fd: int) -> None:
        original_make_writable(fd)
        os.unlink(cache_manager._get_cache_file_path("file.bin"))

    cache_manager._make_writable = make_writable_then_evict  # type: ignore
    cache_manager.set("file.bin", b"data")
    assert cache_manager.read("file.bin") is None


class RangeAwareStorageProvider:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self.call_count = 0
        self._lock = threading.Lock()

    def get_object(self, _key: str, byte_range: Range | None = None) -> bytes:
        with self._lock:
            self.call_count += 1

        if byte_range is None:
            return self._data

        return self._data[byte_range.offset : byte_range.offset + byte_range.size]


@pytest.fixture
def profile_name():
    return "test-cache"


@pytest.fixture
def cache_config(tmpdir):
    """Fixture for CacheConfig object."""
    return CacheConfig(size="10M", cache_line_size="64M", check_source_version=False, location=str(tmpdir))


@pytest.fixture
def cache_config_with_etag(tmpdir):
    """Fixture for CacheConfig object with etag support enabled."""
    return CacheConfig(size="10M", cache_line_size="64M", check_source_version=True, location=str(tmpdir))


@pytest.fixture
def cache_manager(profile_name, cache_config):
    """Fixture for CacheManager object."""
    return CacheManager(profile=profile_name, cache_config=cache_config)


@pytest.fixture
def cache_manager_with_etag(profile_name, cache_config_with_etag):
    """Fixture for CacheManager object with etag support enabled."""
    return CacheManager(profile=profile_name, cache_config=cache_config_with_etag)


def test_cache_config_size_bytes(cache_config):
    """Test that CacheConfig size_bytes converts MB to bytes correctly."""
    assert cache_config.size_bytes() == 10 * 1024 * 1024  # 10 MB


def test_cache_manager_read_file(profile_name, tmpdir, cache_manager):
    """Test that CacheManager can read a file from the cache."""
    file = tmpdir.join(profile_name, "test_file.txt")
    file.write("cached data")

    cache_manager.set("bucket/test_file.txt", str(file))
    assert cache_manager.read("bucket/test_file.txt") == b"cached data"

    cache_manager.set("bucket/test_file.bin", b"binary data")
    assert cache_manager.read("bucket/test_file.bin") == b"binary data"


def test_cache_manager_preserves_directory_structure(profile_name, tmpdir, cache_manager):
    """Test that CacheManager preserves directory structure in the cache."""
    # Create test files in different directories with more diverse paths

    test_uuid = str(uuid.uuid4())

    # Generate unique file namestest
    files = {
        "folder1/file1.txt": "data1",
        "folder1/subfolder/file2.txt": "data2",
        "folder2/file3.txt": "data3",
        "folder3/folder4/file4.txt": "data4",
        "folder3/folder4/subfolder/file5.txt": "data5",
        "folder3/folder4/subfolder/deep/file6.txt": "data6",
        "root_file.txt": "data7",
        "folder4/empty_folder/file7.txt": "data8",
    }

    # Store files directly in cache
    for path, content in files.items():
        cache_manager.set(f"bucket/{test_uuid}/{path}", content.encode())

    # Verify each file exists in cache with correct directory structure and content
    for path, content in files.items():
        # Read from cache
        cached_data = cache_manager.read(f"bucket/{test_uuid}/{path}")
        assert cached_data == content.encode(), f"Content mismatch for {path}"

        # Verify file exists in cache
        cache_path = os.path.join(tmpdir, profile_name, f"bucket/{test_uuid}/{path}")
        assert os.path.exists(cache_path), f"File not found in cache: {path}"

    # Get all directories in the cache
    cache_root = os.path.join(tmpdir, profile_name)
    all_dirs = set()
    for root, dirs, _ in os.walk(cache_root):
        for dir_name in dirs:
            # Skip lock files
            if not dir_name.startswith("."):
                rel_path = os.path.relpath(os.path.join(root, dir_name), cache_root)
                all_dirs.add(rel_path)

    # Expected directory structure
    expected_dirs = {
        "bucket",
        os.path.join("bucket", test_uuid),
        os.path.join(f"bucket/{test_uuid}", "folder1"),
        os.path.join(f"bucket/{test_uuid}", "folder1", "subfolder"),
        os.path.join(f"bucket/{test_uuid}", "folder2"),
        os.path.join(f"bucket/{test_uuid}", "folder3"),
        os.path.join(f"bucket/{test_uuid}", "folder3", "folder4"),
        os.path.join(f"bucket/{test_uuid}", "folder3", "folder4", "subfolder"),
        os.path.join(f"bucket/{test_uuid}", "folder3", "folder4", "subfolder", "deep"),
        os.path.join(f"bucket/{test_uuid}", "folder4"),
        os.path.join(f"bucket/{test_uuid}", "folder4", "empty_folder"),
    }

    assert all_dirs == expected_dirs, (
        f"Unexpected directories found in cache. Got: {all_dirs}, Expected: {expected_dirs}"
    )

    # Verify that all files are accessible through the cache manager
    for path in files:
        assert cache_manager.contains(f"bucket/{test_uuid}/{path}"), f"Cache manager should contain {path}"


def test_cache_manager_read_file_with_etag(profile_name, tmpdir, cache_manager_with_etag):
    """Test that CacheManager can read a file from the cache with etag in the key."""
    file = tmpdir.join(profile_name, "test_file.txt")
    file.write("cached data")

    test_uuid = str(uuid.uuid4())
    # Test with etag in the key
    key = f"bucket/{test_uuid}/test_file.txt"
    source_version = "etag123"
    cache_manager_with_etag.set(key, str(file), source_version=source_version)
    assert cache_manager_with_etag.read(key, source_version=source_version) == b"cached data"

    # Test with binary data and etag
    key_bin = f"bucket/{test_uuid}/test_file.bin"
    source_version = "etag456"
    cache_manager_with_etag.set(key_bin, b"binary data", source_version=source_version)
    assert cache_manager_with_etag.read(key_bin, source_version=source_version) == b"binary data"

    # Verify that the file is stored with the etag in the path
    expected_path = os.path.join(tmpdir, profile_name, key)
    assert os.path.exists(expected_path), f"File should exist at {expected_path}"

    # Test that reading without etag returns None
    key_without_etag = f"bucket/{test_uuid}/test_file.txt"
    assert cache_manager_with_etag.read(key_without_etag) is None


def test_cache_manager_read_delete_file_with_etag(profile_name, tmpdir, cache_manager_with_etag):
    """Test that CacheManager can read and delete a file from the cache with etag in the key."""

    test_uuid = str(uuid.uuid4())
    file = tmpdir.join(profile_name, "test_file.txt")
    file.write("cached data")

    key = f"bucket/{test_uuid}/test_file.txt"
    source_version = "etag123"

    with cache_manager_with_etag.acquire_lock(key):
        cache_manager_with_etag.set(key, str(file), source_version=source_version)

    # Verify the lock file is in the same directory as the file
    lock_path = os.path.join(tmpdir, profile_name, os.path.dirname(key), f".{os.path.basename(key)}.lock")
    assert os.path.exists(lock_path)

    # Verify we can read the file
    assert cache_manager_with_etag.read(key, source_version=source_version) == b"cached data"

    # Delete the file
    cache_manager_with_etag.delete(key)

    # Verify the file and its lock are deleted
    assert not os.path.exists(os.path.join(tmpdir, profile_name, key))
    assert not os.path.exists(lock_path)

    # Test that reading after delete returns None
    assert cache_manager_with_etag.read(key, source_version=source_version) is None


def test_cache_manager_read_delete_file(profile_name, tmpdir, cache_manager):
    """Test that CacheManager can read a file from the cache."""
    file = tmpdir.join(profile_name, "test_file.txt")
    file.write("cached data")

    test_uuid = str(uuid.uuid4())
    key = f"bucket/{test_uuid}/test_file.txt"

    with cache_manager.acquire_lock(key):
        cache_manager.set(key, str(file))

    # Verify the lock file is in the same directory
    lock_path = os.path.join(tmpdir, profile_name, os.path.dirname(key), f".{os.path.basename(key)}.lock")
    assert os.path.exists(lock_path)

    assert cache_manager.read(key) == b"cached data"

    cache_manager.delete(key)

    # Verify the file and its lock are deleted
    assert not os.path.exists(os.path.join(tmpdir, profile_name, key))
    assert not os.path.exists(lock_path)


@pytest.mark.parametrize("key", ["dataset/shard.tar", "/dataset/shard.tar", "//dataset/shard.tar"])
def test_object_file_cache_lock_stays_with_cached_file(tmpdir, key):
    cache_manager = _cache_manager(tmpdir)
    expected_path = os.path.join(str(tmpdir), "data", "dataset", "shard.tar")
    expected_lock = os.path.join(os.path.dirname(expected_path), ".shard.tar.lock")
    assert cache_manager.acquire_lock(key).lock_file == expected_lock

    content = b"dataset contents"
    client = Mock()
    client._cache_manager = cache_manager
    client.info.return_value = Mock(content_length=len(content), etag="etag-1")

    def download_file(remote_path, local_path, metadata):
        assert remote_path == key
        assert os.path.exists(expected_lock)
        with open(local_path, "wb") as file:
            file.write(content)

    client.download_file.side_effect = download_file
    for _ in range(2):
        with ObjectFile(client, key) as file:
            assert file.read() == content

    client.download_file.assert_called_once()
    assert os.path.exists(expected_path)


def test_cache_manager_delete_rejects_absolute_path(profile_name, tmpdir, cache_manager):
    """Test that CacheManager rejects absolute delete paths."""
    outside_file = tmpdir.join("outside.txt")
    outside_file.write("outside data")
    absolute_key = str(outside_file)

    cache_manager.set(absolute_key, b"cached data")
    cached_path = cache_manager._get_cache_file_path(absolute_key)
    assert os.path.exists(cached_path)

    with pytest.raises(ValueError, match="relative to the profile cache root"):
        cache_manager.delete(absolute_key)

    assert outside_file.read() == "outside data"
    assert os.path.exists(cached_path)


def test_cache_manager_delete_rejects_path_outside_profile_root(profile_name, tmpdir, cache_manager):
    """Test that CacheManager rejects delete paths that escape the profile cache root."""
    sibling_dir = tmpdir.mkdir("other-profile")
    sibling_file = sibling_dir.join("victim.txt")
    sibling_file.write("victim data")

    with pytest.raises(ValueError, match="escapes the profile cache root"):
        cache_manager.delete_file(os.path.join("..", "other-profile", "victim.txt"))

    assert sibling_file.read() == "victim data"


def test_cache_manager_delete_rejects_symlink_escape(profile_name, tmpdir, cache_manager):
    """Test that CacheManager rejects delete paths that escape through a symlinked directory."""
    sibling_dir = tmpdir.mkdir("symlink-target")
    sibling_file = sibling_dir.join("victim.txt")
    sibling_file.write("victim data")

    escape_link = os.path.join(str(tmpdir), profile_name, "escape-link")
    os.symlink(str(sibling_dir), escape_link)

    with pytest.raises(ValueError, match="escapes the profile cache root"):
        cache_manager.delete_file(os.path.join("escape-link", "victim.txt"))

    assert sibling_file.read() == "victim data"


def test_cache_manager_delete_normalizes_safe_relative_path(profile_name, tmpdir, cache_manager):
    """Test that CacheManager allows normalized relative delete paths that stay within the profile cache root."""
    key = "bucket/test_file.txt"
    cache_manager.set(key, b"cached data")

    cache_manager.delete_file(os.path.join("bucket", "nested", "..", "test_file.txt"))

    assert not os.path.exists(cache_manager._get_cache_file_path(key))


def test_cache_manager_open_file(profile_name, tmpdir, cache_manager):
    """Test that CacheManager can open a file from the cache."""
    file = tmpdir.join(profile_name, "test_file.txt")
    file.write("cached data")

    test_uuid = str(uuid.uuid4())
    key = f"bucket/{test_uuid}/test_file.txt"

    cache_manager.set(key, str(file))

    with cache_manager.open(key, "r") as result:
        assert result.read() == "cached data"
        assert result.name == os.path.join(tmpdir, profile_name, key)

    with cache_manager.open(key, "rb") as result:
        assert result.read() == b"cached data"
        assert result.name == os.path.join(tmpdir, profile_name, key)


@pytest.mark.parametrize("key", ["bucket/concurrent.bin", "/bucket/concurrent.bin"])
def test_partial_chunk_publish_is_atomic_without_source_version(tmpdir, monkeypatch, key):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="10M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    storage_provider = RangeAwareStorageProvider(create_test_data(2))
    byte_range = Range(offset=0, size=16 * 1024)

    cache_path = cache_manager._get_cache_file_path(key)
    chunk_path = cache_manager._get_chunk_path(cache_path, 0)
    replace_started = threading.Event()
    allow_replace = threading.Event()
    results: list[bytes] = []
    errors: list[Exception] = []
    original_replace = cache_module.os.replace

    def blocking_replace(src: str, dst: str) -> None:
        if dst == chunk_path:
            assert os.path.exists(src), "Temporary chunk should exist before publication"
            assert not os.path.exists(dst), "Chunk should remain invisible until replace completes"
            assert os.path.exists(os.path.join(os.path.dirname(cache_path), "..concurrent.bin#chunk-1048576-0.lock"))
            replace_started.set()
            assert allow_replace.wait(timeout=5), "Timed out waiting to complete atomic replace"
        original_replace(src, dst)

    monkeypatch.setattr(cache_module.os, "replace", blocking_replace)

    def read_range() -> None:
        try:
            results.append(
                cache_manager.read(key, byte_range=byte_range, storage_provider=storage_provider)  # type: ignore[arg-type]
                or b""
            )
        except Exception as exc:  # pragma: no cover - failure path asserted below
            errors.append(exc)

    thread1 = threading.Thread(target=read_range)
    thread2 = threading.Thread(target=read_range)

    thread1.start()
    assert replace_started.wait(timeout=5), "First reader never reached the publication point"
    assert not os.path.exists(chunk_path), "Chunk should not be visible while publication is paused"

    thread2.start()

    allow_replace.set()
    thread1.join(timeout=5)
    thread2.join(timeout=5)

    assert not errors, f"Unexpected read errors: {errors}"
    assert len(results) == 2
    expected = storage_provider._data[: byte_range.size]
    assert results == [expected, expected]
    assert os.path.exists(chunk_path), "Chunk should exist after atomic publication completes"
    assert storage_provider.call_count == 1
    assert not [name for name in os.listdir(os.path.dirname(chunk_path)) if name.startswith(".chunk_tmp_")]


@pytest.mark.parametrize("policy", ["FIFO", "LRU", "MRU", "RANDOM", "NO_EVICTION"])
@pytest.mark.parametrize("object_size", [512, 2 * 1024 * 1024])
def test_partial_chunk_metadata_is_set_before_publish(tmpdir, monkeypatch, policy, object_size):
    probe_path = os.path.join(tmpdir, "xattr-probe")
    with open(probe_path, "wb") as probe_file:
        probe_file.write(b"probe")
    try:
        xattr.setxattr(probe_path, "user.etag", b"probe")
        _xattr.getxattr(probe_path, "user.etag")
    except OSError:
        pytest.skip("xattr is not supported on this filesystem")
    finally:
        os.unlink(probe_path)

    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(
            size="10M",
            cache_line_size="1M",
            check_source_version=True,
            location=str(tmpdir),
            eviction_policy=EvictionPolicyConfig(policy=policy),
        ),
    )
    storage_provider = RangeAwareStorageProvider(b"x" * object_size)
    key = "bucket/versioned.bin"
    source_version = "etag-123"
    byte_range = Range(offset=0, size=16 * 1024)

    cache_path = cache_manager._get_cache_file_path(key)
    chunk_path = cache_manager._get_chunk_path(cache_path, 0)
    observed: dict[str, str | bool | int] = {}
    original_replace = cache_module.os.replace

    def checking_replace(src: str, dst: str) -> None:
        if dst == chunk_path:
            observed["chunk_visible_before_replace"] = os.path.exists(dst)
            observed["mode"] = stat.S_IMODE(os.stat(src).st_mode)
            observed["etag"] = _xattr.getxattr(src, "user.etag").decode("utf-8")
            observed["cache_line_size"] = _xattr.getxattr(src, "user.cache_line_size").decode("utf-8")
            observed["object_size"] = _xattr.getxattr(src, "user.size").decode("utf-8")
        original_replace(src, dst)

    monkeypatch.setattr(cache_module.os, "replace", checking_replace)

    result = cache_manager.read(
        key,
        source_version=source_version,
        byte_range=byte_range,
        storage_provider=storage_provider,  # type: ignore[arg-type]
        source_size=len(storage_provider._data),
    )

    assert result == storage_provider._data[: byte_range.size]
    assert observed["chunk_visible_before_replace"] is False
    assert observed["mode"] == 0o444
    assert observed["etag"] == source_version
    assert observed["cache_line_size"] == str(1024 * 1024)
    assert observed["object_size"] == str(len(storage_provider._data))
    published_path = cache_path if object_size < 1024 * 1024 else chunk_path
    assert stat.S_IMODE(os.stat(published_path).st_mode) == 0o444
    assert _xattr.getxattr(published_path, "user.etag").decode("utf-8") == source_version


def test_assemble_result_handles_short_final_chunk(tmpdir):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="10M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    key = "bucket/edge_case.bin"
    cache_path = cache_manager._get_cache_file_path(key)
    chunk_path = cache_manager._get_chunk_path(cache_path, 3)
    os.makedirs(os.path.dirname(chunk_path), exist_ok=True)

    # Simulate a valid final chunk for a non-4MiB object. The chunk is shorter than cache_line_size
    # because the object ends before the 4th MiB boundary.
    short_final_chunk = b"x" * 917504
    with open(chunk_path, "wb") as chunk_file:
        chunk_file.write(short_final_chunk)
    cache_manager._set_chunk_metadata(chunk_path, None, 1024 * 1024, 3 * 1024 * 1024 + len(short_final_chunk))

    # This range matches the existing edge-case test: it starts past the real EOF implied by the
    # short final chunk, so assembly should return empty bytes rather than invalidating the chunk.
    result = cache_manager._assemble_result_from_chunks(
        cache_path=cache_path,
        start_chunk=3,
        end_chunk=3,
        configured_cache_line_size=1024 * 1024,
        byte_range=Range(offset=4 * 1024 * 1024 - 1024, size=1024),
        downloaded=set(),
    )

    assert result.data == b""
    assert os.path.exists(chunk_path), "Valid short final chunk should not be treated as corruption"


def test_assemble_result_invalidates_corrupt_short_chunk(tmpdir):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="10M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    key = "bucket/corrupt_chunk.bin"
    cache_path = cache_manager._get_cache_file_path(key)
    chunk_path = cache_manager._get_chunk_path(cache_path, 1)
    os.makedirs(os.path.dirname(chunk_path), exist_ok=True)

    with open(chunk_path, "wb") as chunk_file:
        chunk_file.write(b"x" * (512 * 1024))
    cache_manager._set_chunk_metadata(chunk_path, None, 1024 * 1024, 3 * 1024 * 1024)

    with pytest.raises(IOError, match="smaller than expected object metadata"):
        cache_manager._assemble_result_from_chunks(
            cache_path=cache_path,
            start_chunk=1,
            end_chunk=1,
            configured_cache_line_size=1024 * 1024,
            byte_range=Range(offset=1024 * 1024 + 700 * 1024, size=1024),
            downloaded=set(),
        )

    assert not os.path.exists(chunk_path), "Corrupt undersized chunk should be invalidated"


def test_short_final_chunk_without_xattr_falls_back_to_remote_read(tmpdir, monkeypatch):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="10M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    test_content = create_test_data(4)
    storage_provider = RangeAwareStorageProvider(test_content)
    key = "bucket/no_xattr_edge_case.bin"
    cache_path = cache_manager._get_cache_file_path(key)
    chunk_path = cache_manager._get_chunk_path(cache_path, 3)
    byte_range = Range(offset=len(test_content) - 512, size=1024)

    def raise_xattr_error(*_args, **_kwargs):
        raise OSError("xattr unsupported")

    monkeypatch.setattr(cache_module.xattr, "setxattr", raise_xattr_error)
    monkeypatch.setattr(cache_module._xattr, "getxattr", raise_xattr_error)

    result = cache_manager.read(
        key,
        source_version="etag-123",
        byte_range=byte_range,
        storage_provider=storage_provider,  # type: ignore[arg-type]
        source_size=len(test_content),
    )

    assert result == test_content[byte_range.offset : byte_range.offset + byte_range.size]
    assert not os.path.exists(chunk_path), "Chunk should be invalidated when size metadata cannot be persisted"
    assert storage_provider.call_count == 2, "Read should fall back to a direct remote range fetch"


def test_cache_manager_generate_temp_file_path(cache_manager):
    """Test that CacheManager can generate a temporary file path."""
    temp_file_path = cache_manager.generate_temp_file_path()
    assert os.path.exists(temp_file_path) is False
    assert cache_manager._cache_temp_dir in temp_file_path
    assert cache_manager._cache_temp_dir == os.path.join(cache_manager._cache_dir, f".tmp-{cache_manager._profile}")


def test_cache_manager_refresh_cache(tmpdir):
    """Test that cache refresh works correctly."""
    # Use a separate cache directory for this test
    cache_dir = os.path.join(str(tmpdir), "refresh_test")
    os.makedirs(cache_dir, exist_ok=True)

    cache_config = CacheConfig(size="10M", cache_line_size="64M", check_source_version=False, location=cache_dir)
    cache_manager = CacheManager(profile="refresh_test", cache_config=cache_config)

    data_10mb = b"*" * 10 * 1024 * 1024
    for i in range(20):
        file_name = f"bucket/test_{i:04d}.bin"
        cache_manager.set(file_name, data_10mb)

    # Force refresh by setting last refresh time to the past
    cache_manager._last_refresh_time = datetime.now(tz=UTC) - timedelta(
        seconds=cache_manager._cache_refresh_interval + 1
    )

    cache_manager.refresh_cache()
    assert cache_manager.cache_size() <= 10 * 1024 * 1024

    # Clean up
    shutil.rmtree(cache_dir)


def test_chunk_write_schedules_refresh(tmpdir, monkeypatch):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="10M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    storage_provider = RangeAwareStorageProvider(create_test_data(2))
    key = "bucket/scheduled_refresh.bin"
    refresh_called = threading.Event()

    monkeypatch.setattr(cache_manager, "_should_refresh_cache", lambda: True)

    def fake_refresh_cache() -> bool:
        refresh_called.set()
        return True

    monkeypatch.setattr(cache_manager, "refresh_cache", fake_refresh_cache)

    cache_manager.read(
        key,
        byte_range=Range(offset=0, size=16 * 1024),
        storage_provider=storage_provider,  # type: ignore[arg-type]
        source_size=len(storage_provider._data),
    )

    assert refresh_called.wait(timeout=5), "Chunk writes should schedule asynchronous cache refresh"
    refresh_thread = cache_manager._cache_refresh_thread
    if refresh_thread is not None:
        refresh_thread.join(timeout=5)
    assert storage_provider.call_count == 1


def test_partial_chunk_write_triggers_background_eviction(tmpdir):
    cache_manager = CacheManager(
        profile="test",
        cache_config=CacheConfig(size="2M", cache_line_size="1M", check_source_version=False, location=str(tmpdir)),
    )
    storage_provider = RangeAwareStorageProvider(create_test_data(5))
    key = "bucket/cleanup.bin"
    cache_path = cache_manager._get_cache_file_path(key)
    chunk0_path = cache_manager._get_chunk_path(cache_path, 0)
    chunk1_path = cache_manager._get_chunk_path(cache_path, 1)
    chunk2_path = cache_manager._get_chunk_path(cache_path, 2)

    assert (
        cache_manager.read(
            key,
            byte_range=Range(offset=0, size=1024 * 1024),
            storage_provider=storage_provider,  # type: ignore[arg-type]
            source_size=len(storage_provider._data),
        )
        == storage_provider._data[: 1024 * 1024]
    )
    assert (
        cache_manager.read(
            key,
            byte_range=Range(offset=1024 * 1024, size=1024 * 1024),
            storage_provider=storage_provider,  # type: ignore[arg-type]
            source_size=len(storage_provider._data),
        )
        == storage_provider._data[1024 * 1024 : 2 * 1024 * 1024]
    )

    assert os.path.exists(chunk0_path)
    assert os.path.exists(chunk1_path)

    cache_manager._last_refresh_time = datetime.now(tz=UTC) - timedelta(
        seconds=cache_manager._cache_refresh_interval + 1
    )

    assert (
        cache_manager.read(
            key,
            byte_range=Range(offset=2 * 1024 * 1024, size=1024 * 1024),
            storage_provider=storage_provider,  # type: ignore[arg-type]
            source_size=len(storage_provider._data),
        )
        == storage_provider._data[2 * 1024 * 1024 : 3 * 1024 * 1024]
    )

    for _ in range(100):
        if not os.path.exists(chunk0_path):
            break
        time.sleep(0.05)

    assert not os.path.exists(chunk0_path), "Oldest chunk should be evicted by scheduled background refresh"
    assert os.path.exists(chunk1_path)
    assert os.path.exists(chunk2_path)
    assert cache_manager.cache_size() <= 2 * 1024 * 1024


@pytest.fixture
def lru_cache_config(tmpdir):
    cache_dir = os.path.join(str(tmpdir), "lru_cache")
    return CacheConfig(
        size="10M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="LRU"),
    )


@pytest.fixture
def mru_cache_config(tmpdir):
    cache_dir = os.path.join(str(tmpdir), "mru_cache")
    return CacheConfig(
        size="10M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="MRU"),
    )


def test_lru_eviction_policy(profile_name, lru_cache_config):
    # Create the CacheManager with the provided lru_cache_config
    cache_manager = CacheManager(profile=profile_name, cache_config=lru_cache_config)

    test_uuid = str(uuid.uuid4())
    # Add files to the cache (each file is 3 MB)
    cache_manager.set(f"{test_uuid}/file1", b"a" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)
    cache_manager.set(f"{test_uuid}/file2", b"b" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)
    cache_manager.set(f"{test_uuid}/file3", b"c" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)

    # Access file1 to make it the most recently used
    cache_manager.read(f"{test_uuid}/file1")  # force update ts
    time.sleep(1)

    # Add another file to trigger eviction
    cache_manager.set(f"{test_uuid}/file4", b"d" * 3 * 1024 * 1024)  # 3 MB

    time.sleep(1)  # Ensure time difference for LRU
    # Record the current last_refresh_time and set it to past to force refresh
    old_refresh_time = cache_manager._last_refresh_time
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()
    # Verify that refresh occurred by checking last_refresh_time was updated
    assert cache_manager._last_refresh_time > old_refresh_time, "Cache refresh should update last_refresh_time"

    # Verify that file1 is still in the cache (LRU policy)
    assert cache_manager.contains(f"{test_uuid}/file1"), "Most recently used file should be kept"

    # Verify that the least recently used file (file2 or file3) has been evicted
    assert not cache_manager.contains(f"{test_uuid}/file2") or not cache_manager.contains(f"{test_uuid}/file3"), (
        "Least recently used file should be evicted"
    )


def test_mru_eviction_policy(profile_name, mru_cache_config):
    """Test the MRU (Most Recently Used) eviction policy.

    This test verifies that the cache manager correctly implements MRU eviction, where
    the most recently accessed files are evicted first, preserving older files.
    """
    # Create the CacheManager with the provided mru_cache_config
    cache_manager = CacheManager(profile=profile_name, cache_config=mru_cache_config)

    test_uuid = str(uuid.uuid4())
    # Add files to the cache (each file is 3 MB)
    cache_manager.set(f"{test_uuid}/file1", b"a" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)
    cache_manager.set(f"{test_uuid}/file2", b"b" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)
    cache_manager.set(f"{test_uuid}/file3", b"c" * 3 * 1024 * 1024)  # 3 MB
    time.sleep(1)

    # Access file1 to make it the most recently used
    cache_manager.read(f"{test_uuid}/file1")  # force update ts
    time.sleep(1)

    # Add another file to trigger eviction
    cache_manager.set(f"{test_uuid}/file4", b"d" * 3 * 1024 * 1024)  # 3 MB

    time.sleep(1)  # Ensure time difference for MRU
    # Record the current last_refresh_time and set it to past to force refresh
    old_refresh_time = cache_manager._last_refresh_time
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()
    # Verify that refresh occurred by checking last_refresh_time was updated
    assert cache_manager._last_refresh_time > old_refresh_time, "Cache refresh should update last_refresh_time"

    # Verify that file1 (most recently used) OR file4 (newly added, also recently used) has been evicted (MRU policy)
    # With MRU, the most recently accessed/added files should be evicted
    file1_present = cache_manager.contains(f"{test_uuid}/file1")
    file4_present = cache_manager.contains(f"{test_uuid}/file4")

    # At least one of the most recent files (file1 or file4) should be evicted
    assert not (file1_present and file4_present), (
        "MRU should evict most recently used files (file1 was accessed, file4 was just added)"
    )

    # Verify that at least one of the older files (file2 or file3) is still in cache
    assert cache_manager.contains(f"{test_uuid}/file2") or cache_manager.contains(f"{test_uuid}/file3"), (
        "Older files should be preserved with MRU policy"
    )


@pytest.fixture
def fifo_cache_config(tmpdir):
    cache_dir = os.path.join(str(tmpdir), "fifo_cache")
    return CacheConfig(
        size="10M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="FIFO"),
    )


def test_fifo_eviction_policy(profile_name, fifo_cache_config):
    # Create the CacheManager with the provided fifo_cache_config
    cache_manager = CacheManager(profile=profile_name, cache_config=fifo_cache_config)

    test_uuid = str(uuid.uuid4())
    # Add files to the cache (each file is 3 MB)
    cache_manager.set(f"{test_uuid}/file1", b"a" * 3 * 1024 * 1024)  # 3 MB - First in
    time.sleep(1)  # Ensure files have different timestamps
    cache_manager.set(f"{test_uuid}/file2", b"b" * 3 * 1024 * 1024)  # 3 MB - Second in
    time.sleep(1)  # Ensure files have different timestamps
    cache_manager.set(f"{test_uuid}/file3", b"c" * 3 * 1024 * 1024)  # 3 MB - Third in

    # Access files in different order to verify FIFO is independent of access patterns
    cache_manager.read(f"{test_uuid}/file3")  # Access the newest file
    cache_manager.read(f"{test_uuid}/file2")  # Access the middle file
    cache_manager.read(f"{test_uuid}/file1")  # Access the oldest file

    # Add another file to trigger eviction
    cache_manager.set(f"{test_uuid}/file4", b"d" * 3 * 1024 * 1024)  # 3 MB - Fourth in

    # Force refresh to trigger eviction
    old_refresh_time = cache_manager._last_refresh_time
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()
    assert cache_manager._last_refresh_time > old_refresh_time, "Cache refresh should update last_refresh_time"

    # Verify that file1 (first in) has been evicted
    assert not cache_manager.contains(f"{test_uuid}/file1"), "First file in should be evicted (FIFO)"

    # Verify that later files are still in the cache
    assert cache_manager.contains(f"{test_uuid}/file2"), "Second file in should be kept"
    assert cache_manager.contains(f"{test_uuid}/file3"), "Third file in should be kept"
    assert cache_manager.contains(f"{test_uuid}/file4"), "Newly added file should be in the cache"

    # Add one more file to verify FIFO continues to work
    cache_manager.set(f"{test_uuid}/file5", b"e" * 3 * 1024 * 1024)  # 3 MB - Fifth in

    # Force refresh to trigger eviction
    old_refresh_time = cache_manager._last_refresh_time
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()
    assert cache_manager._last_refresh_time > old_refresh_time, "Cache refresh should update last_refresh_time"

    # Verify that file2 (now the oldest) is evicted
    assert not cache_manager.contains(f"{test_uuid}/file2"), "Second file in should now be evicted"
    assert cache_manager.contains(f"{test_uuid}/file3"), "Third file in should still be kept"
    assert cache_manager.contains(f"{test_uuid}/file4"), "Fourth file in should still be kept"
    assert cache_manager.contains(f"{test_uuid}/file5"), "Most recently added file should be in the cache"


@pytest.fixture
def random_cache_config(tmpdir):
    cache_dir = os.path.join(str(tmpdir), "random_cache")
    return CacheConfig(
        size="10M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="RANDOM"),
    )


def test_random_eviction_policy(profile_name, random_cache_config):
    """Test the random eviction policy of the cache manager.

    This test verifies that the cache manager correctly implements random eviction when the cache is full.
    The test follows these steps:
    1. Creates a cache with a 10MB limit
    2. Adds three files of 3MB each (total 9MB)
    3. Adds a fourth file to trigger eviction
    4. Verifies that:
       - Exactly one file is evicted
       - Total cache size stays within limits

    The test ensures that:
    - The cache respects its size limit
    - Eviction occurs when needed
    - The random eviction policy works as expected
    - Cache operations maintain consistency

    :param profile_name: The name of the cache profile to use
    :param random_cache_config: Cache configuration with random eviction policy
    """
    # Clean the entire cache directory
    cache_dir = random_cache_config.location
    if os.path.exists(cache_dir):
        shutil.rmtree(cache_dir)
    os.makedirs(cache_dir)

    # Create the CacheManager with the provided random_cache_config
    cache_manager = CacheManager(profile=profile_name, cache_config=random_cache_config)

    test_uuid = str(uuid.uuid4())
    # Add files to the cache (each file is 3 MB)
    cache_manager.set(f"{test_uuid}/file1", b"a" * 3 * 1024 * 1024)  # 3 MB
    cache_manager.set(f"{test_uuid}/file2", b"b" * 3 * 1024 * 1024)  # 3 MB
    cache_manager.set(f"{test_uuid}/file3", b"c" * 3 * 1024 * 1024)  # 3 MB

    # Verify initial state
    assert cache_manager.contains(f"{test_uuid}/file1")
    assert cache_manager.contains(f"{test_uuid}/file2")
    assert cache_manager.contains(f"{test_uuid}/file3")

    # Force a refresh to ensure cache state is up to date
    cache_manager.refresh_cache()

    # Add another file to trigger eviction
    cache_manager.set(f"{test_uuid}/file4", b"d" * 3 * 1024 * 1024)  # 3 MB

    # Force refresh to trigger eviction by setting last refresh time to the past
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()

    # Verify that exactly one file was evicted (could be any of the files)
    all_files = [f"{test_uuid}/file1", f"{test_uuid}/file2", f"{test_uuid}/file3", f"{test_uuid}/file4"]
    remaining_files = sum(1 for f in all_files if cache_manager.contains(f))
    assert remaining_files == 3, "Exactly one file should be evicted"

    # Verify total cache size
    total_size = 0
    for f in all_files:
        if cache_manager.contains(f):
            data = cache_manager.read(f)
            if data is not None:  # Handle potential None return from read()
                total_size += len(data)
    assert total_size <= 10 * 1024 * 1024, "Total cache size should not exceed 10MB"


def verify_cache_operations(cache_manager):
    # Add files to the cache (each file is 3 MB)
    test_uuid = str(uuid.uuid4())
    key1 = f"{test_uuid}/test_file1"
    key2 = f"{test_uuid}/test_file2"
    key3 = f"{test_uuid}/test_file3"
    cache_manager.set(key1, b"a" * 1 * 1024 * 1024, source_version="etag1")  # 1 MB - First in
    cache_manager.set(key2, b"b" * 1 * 1024 * 1024, source_version="etag2")  # 1 MB - Second in
    cache_manager.set(key3, b"c" * 1 * 1024 * 1024, source_version="etag3")  # 1 MB - Third in

    # Access files in different order to verify FIFO is independent of access patterns
    cache_manager.read(key3, source_version="etag3")  # Access the newest file
    cache_manager.read(key2, source_version="etag2")  # Access the middle file
    cache_manager.read(key1, source_version="etag1")  # Access the oldest file

    # Verify that later files are still in the cache with correct ETags
    assert cache_manager.contains(key1, source_version="etag1"), "Second file in should be kept"
    assert cache_manager.contains(key2, source_version="etag2"), "Third file in should be kept"
    assert cache_manager.contains(key3, source_version="etag3"), "Newly added file should be in the cache"


def create_legacy_cache_config(profile_config, tmpdir):
    """Helper function to create legacy cache config."""
    return {
        "profiles": {"s3-local": profile_config},
        "cache": {"size_mb": 10, "check_source_version": False, "location": str(tmpdir), "eviction_policy": "fifo"},
    }


def create_new_cache_config(profile_config, tmpdir):
    """Helper function to create new cache config."""
    profile_config["caching_enabled"] = True
    return {
        "profiles": {"s3-local": profile_config},
        "cache": {
            "size": "10M",
            "cache_line_size": "1M",  # Set explicitly to avoid default 64M exceeding cache size
            "check_source_version": False,
            "eviction_policy": {"policy": "random", "refresh_interval": 300},
        },
    }


def create_mixed_cache_config(profile_config, tmpdir):
    """Helper function to create mixed cache config."""
    return {
        "profiles": {"s3-local": profile_config},
        "cache": {
            "size_mb": 10,
            "check_source_version": False,
            "eviction_policy": {"policy": "random", "refresh_interval": 300},
        },
    }


def create_incorrect_size_cache_config(profile_config, tmpdir):
    """Helper function to create incorrect size cache config."""
    return {"profiles": {"s3-local": profile_config}, "cache": {"size": "one-thousand-gigabytes"}}


@pytest.mark.parametrize(
    argnames=["temp_data_store_type", "config_creator"],
    argvalues=[
        [tempdatastore.TemporaryAWSS3Bucket, create_legacy_cache_config],
        [tempdatastore.TemporaryAWSS3Bucket, create_new_cache_config],
    ],
    ids=["legacy_config", "new_config"],
)
def test_storage_provider_cache_configs(config_creator, temp_data_store_type, tmpdir):
    """Test that both legacy and new cache config formats work correctly."""
    with temp_data_store_type() as temp_store:
        config_dict = config_creator(temp_store.profile_config_dict(), tmpdir)

        if config_creator == create_legacy_cache_config:
            with pytest.raises(RuntimeError, match="Failed to validate the config file"):
                StorageClientConfig.from_dict(config_dict)
        else:
            storage_config = StorageClientConfig.from_dict(config_dict, profile="s3-local")
            real_storage_provider = storage_config.storage_provider
            assert real_storage_provider is not None
            tmpdir_path = os.path.abspath(str(tmpdir))
            for obj in real_storage_provider.list_objects(path=tmpdir_path):
                real_storage_provider.delete_object(obj.key)
            cache_manager = storage_config.cache_manager
            verify_cache_operations(cache_manager)


@pytest.mark.parametrize(
    argnames=["temp_data_store_type", "config_creator", "expected_error", "error_message"],
    argvalues=[
        [
            tempdatastore.TemporaryAWSS3Bucket,
            create_mixed_cache_config,
            ValueError,
            "The 'size_mb' property is no longer supported",
        ],
        [
            tempdatastore.TemporaryAWSS3Bucket,
            create_incorrect_size_cache_config,
            RuntimeError,
            "Failed to validate the config file",
        ],
    ],
    ids=["mixed_config", "incorrect_size"],
)
def test_storage_provider_invalid_cache_configs(
    config_creator, temp_data_store_type, expected_error, error_message, tmpdir
):
    """
    Test that invalid cache configurations raise appropriate errors.

    This test verifies that:
    1. Mixing old and new cache config formats raises a ValueError
    2. Using an incorrect size format raises a RuntimeError
    """
    with temp_data_store_type() as temp_store:
        config_dict = config_creator(temp_store.profile_config_dict(), tmpdir)
        with pytest.raises(expected_error, match=error_message):
            StorageClientConfig.from_dict(config_dict, profile="s3-local")


@pytest.fixture
def storage_provider_partial_cache_config(tmpdir):
    """
    New cache config format
    """

    # Create a config dictionary with profile and cache configuration
    def _config_builder(profile_config):
        return {
            "profiles": {"s3-local": profile_config},
            "cache": {"size": "100M", "eviction_policy": {"policy": "fifo"}},
        }

    return _config_builder


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_storage_provider_partial_cache_config(storage_provider_partial_cache_config, temp_data_store_type):
    with temp_data_store_type() as temp_store:
        config_dict = storage_provider_partial_cache_config(temp_store.profile_config_dict())
        storage_config = StorageClientConfig.from_dict(config_dict, profile="s3-local")
        cache_manager = storage_config.cache_manager

        # Access the CacheManager
        verify_cache_operations(cache_manager)

        cache_config = storage_config.cache_config
        assert cache_config is not None
        assert cache_config.size == "100M"
        assert cache_config.location is not None and isinstance(cache_config.location, str)
        assert cache_config.eviction_policy.policy == "fifo"
        assert cache_config.eviction_policy.refresh_interval == DEFAULT_CACHE_REFRESH_INTERVAL
        assert cache_config.check_source_version
        assert isinstance(cache_manager, CacheManager)


@pytest.fixture
def no_eviction_cache_config(tmpdir):
    cache_dir = os.path.join(str(tmpdir), "no_eviction_cache")
    return CacheConfig(
        size="3M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="NO_EVICTION"),
    )


@pytest.fixture
def purge_factor_cache_config(tmpdir, request):
    """Parameterized cache config fixture for testing different purge_factor values."""
    purge_factor = request.param
    cache_dir = os.path.join(str(tmpdir), f"purge_{purge_factor}_cache")
    return CacheConfig(
        size="10M",
        cache_line_size="64M",
        check_source_version=False,
        location=cache_dir,
        eviction_policy=EvictionPolicyConfig(policy="LRU", purge_factor=purge_factor),
    )


def test_no_eviction_policy(profile_name, no_eviction_cache_config):
    """Test the NO_EVICTION eviction policy of the cache manager.

    This test verifies that when NO_EVICTION eviction policy is set:
    1. No files are evicted even when cache size limit is exceeded
    2. All files remain in cache regardless of size
    3. Cache refresh does not trigger eviction
    4. No eviction thread is created
    5. No lock file is created

    :param profile_name: The name of the cache profile to use
    :param no_eviction_cache_config: Cache configuration with NO_EVICTION eviction policy
    """
    # Clean the entire cache directory
    cache_dir = no_eviction_cache_config.location
    if os.path.exists(cache_dir):
        shutil.rmtree(cache_dir)
    os.makedirs(cache_dir)

    # Create the CacheManager with the provided no_eviction_cache_config
    cache_manager = CacheManager(profile=profile_name, cache_config=no_eviction_cache_config)

    # Verify no eviction thread is created
    assert not hasattr(cache_manager, "_eviction_thread"), "No eviction thread should be created for NONE policy"
    assert not hasattr(cache_manager, "_eviction_thread_running"), (
        "No eviction thread running flag should exist for NO_EVICTION policy"
    )

    test_uuid = str(uuid.uuid4())
    # Add first 3 files to the cache (each file is 1 MB)
    cache_manager.set(f"{test_uuid}/file1", b"a" * 1 * 1024 * 1024)  # 1 MB
    cache_manager.set(f"{test_uuid}/file2", b"b" * 1 * 1024 * 1024)  # 1 MB
    cache_manager.set(f"{test_uuid}/file3", b"c" * 1 * 1024 * 1024)  # 1 MB

    # Verify first 3 files are in cache
    for i in range(1, 4):
        assert cache_manager.contains(f"{test_uuid}/file{i}"), f"File {i} should be in cache"

    # Add 2 more files to exceed cache size limit
    cache_manager.set(f"{test_uuid}/file4", b"d" * 1 * 1024 * 1024)  # 1 MB
    cache_manager.set(f"{test_uuid}/file5", b"e" * 1 * 1024 * 1024)  # 1 MB

    # Verify no lock file is created
    lock_file_path = os.path.join(cache_dir, ".cache_refresh.lock")
    assert not os.path.exists(lock_file_path), "No lock file should be created for NONE policy"

    # Force refresh to trigger eviction by setting last refresh time to the past
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()

    # Verify all 5 files are still in cache after refresh
    for i in range(1, 6):
        assert cache_manager.contains(f"{test_uuid}/file{i}"), f"File {i} should not be evicted"

    # Verify total cache size exceeds the limit
    total_size = 0
    for i in range(1, 6):
        data = cache_manager.read(f"{test_uuid}/file{i}")
        if data is not None:
            total_size += len(data)
    assert total_size > 3 * 1024 * 1024, "Total cache size should exceed 3MB limit with NONE policy"

    # Verify no eviction thread was created during the test
    assert not hasattr(cache_manager, "_eviction_thread"), "No eviction thread should be created during test"
    assert not hasattr(cache_manager, "_eviction_thread_running"), (
        "No eviction thread running flag should exist during test"
    )


def test_purge_factor_default(profile_name, lru_cache_config):
    """Test that purge_factor defaults to 0 (minimal cleanup).

    With purge_factor=0, cache should delete files until just under max size (current behavior).
    """
    cache_manager = CacheManager(profile=profile_name, cache_config=lru_cache_config)

    test_uuid = str(uuid.uuid4())
    # Add 4 files (3MB each = 12MB total, exceeds 10MB limit)
    for i in range(1, 5):
        cache_manager.set(f"{test_uuid}/file{i}", b"x" * 3 * 1024 * 1024)
        time.sleep(0.1)

    # Force eviction
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()

    # With purge_factor=0, cache should be just under 10MB
    final_size = cache_manager.cache_size()
    assert final_size <= 10 * 1024 * 1024, "Cache should be under max size"
    assert final_size >= 9 * 1024 * 1024, "Cache should be close to max (minimal cleanup)"


@pytest.mark.parametrize(
    "purge_factor_cache_config,expected_target_pct,expected_max_files",
    [
        (20, 0.80, 3),  # 20% purge → 80% kept (8MB) → max 2-3 files
        (50, 0.50, 2),  # 50% purge → 50% kept (5MB) → max 1-2 files
        (100, 0.00, 0),  # 100% purge → 0% kept (0MB) → 0 files
    ],
    indirect=["purge_factor_cache_config"],
    ids=["20_percent", "50_percent", "100_percent"],
)
def test_purge_factor_values(profile_name, purge_factor_cache_config, expected_target_pct, expected_max_files):
    """Test various purge_factor values (20%, 50%, 100%).

    Verifies that cache is evicted down to the correct target size based on purge_factor.
    """
    cache_manager = CacheManager(profile=profile_name, cache_config=purge_factor_cache_config)
    purge_factor = purge_factor_cache_config.eviction_policy.purge_factor

    test_uuid = str(uuid.uuid4())
    # Add 4 files (3MB each = 12MB total, exceeds 10MB limit)
    for i in range(1, 5):
        cache_manager.set(f"{test_uuid}/file{i}", b"x" * 3 * 1024 * 1024)
        time.sleep(0.1)

    # Force eviction
    cache_manager._last_refresh_time = datetime.now(tz=UTC).replace(year=2000)
    cache_manager.refresh_cache()

    # Calculate expected target size
    max_cache_size = 10 * 1024 * 1024  # 10MB
    expected_target_size = max_cache_size * expected_target_pct

    # Verify cache size is at or below target
    final_size = cache_manager.cache_size()
    assert final_size <= expected_target_size, (
        f"Cache should be under target size {expected_target_size} with purge_factor={purge_factor}, got {final_size}"
    )

    # Verify file count matches expectation
    remaining_files = sum(1 for i in range(1, 5) if cache_manager.contains(f"{test_uuid}/file{i}"))
    assert remaining_files <= expected_max_files, (
        f"Should have at most {expected_max_files} files remaining with purge_factor={purge_factor}, got {remaining_files}"
    )


def test_concurrent_chunk_creation_with_locking():
    """Test that per-chunk locking prevents race conditions when multiple threads create the same chunk.

    This test verifies:
    1. Two threads can simultaneously request the same byte range
    2. Only one thread successfully creates the chunk file
    3. The other thread either waits for the lock or uses the existing chunk
    4. No file corruption or duplicate chunks occur
    """

    with tempdatastore.TemporaryAWSS3Bucket() as origin_store, tempfile.TemporaryDirectory() as cache_location:
        # Create configuration with partial file caching enabled
        config = {
            "profiles": {
                "origin": origin_store.profile_config_dict() | {"caching_enabled": True},
            },
            "cache": {
                "size": "10M",
                "location": cache_location,
                "cache_line_size": "1M",  # 1MB cache lines for testing
                "check_source_version": True,
                "eviction_policy": {
                    "policy": "lru",
                    "refresh_interval": 300,
                },
            },
        }

        client = StorageClient(config=StorageClientConfig.from_dict(config, profile="origin"))

        # Create a test file
        file_path = f"test-data-{uuid.uuid4()}/concurrent_test.bin"
        test_content = create_test_data(5)  # 5MB file
        client.write(file_path, test_content)

        # Create two separate clients to test concurrent access
        client1 = StorageClient(config=StorageClientConfig.from_dict(config, profile="origin"))
        client2 = StorageClient(config=StorageClientConfig.from_dict(config, profile="origin"))

        # Ensure the cache directory structure exists and has proper permissions
        cache_dir = os.path.join(config["cache"]["location"], "origin")
        os.makedirs(cache_dir, exist_ok=True)

        # Test data
        byte_range = Range(offset=0, size=16 * 1024)  # 16KB starting at beginning

        # Shared variables to track thread execution
        thread_results = []
        thread_errors = []

        def read_range_thread(client_id, client):
            """Thread function that reads a byte range using the client."""
            try:
                # Read the byte range - this may trigger chunk creation
                result = client.read(file_path, byte_range=byte_range)
                thread_results.append((client_id, len(result), "success"))

            except Exception as e:
                thread_errors.append((client_id, str(e)))

        # Create and start two threads simultaneously, each with its own client
        thread1 = threading.Thread(target=read_range_thread, args=(1, client1))
        thread2 = threading.Thread(target=read_range_thread, args=(2, client2))

        # Start both threads at nearly the same time
        thread1.start()
        thread2.start()

        # Wait for both threads to complete
        thread1.join()
        thread2.join()

        # Verify both threads succeeded
        assert len(thread_errors) == 0, f"Threads encountered errors: {thread_errors}"
        assert len(thread_results) == 2, f"Expected 2 thread results, got {len(thread_results)}"

        # Verify both threads got the same result
        result1 = thread_results[0]
        result2 = thread_results[1]
        assert result1[1] == result2[1], f"Thread results differ: {result1} vs {result2}"
        assert result1[1] == byte_range.size, f"Expected {byte_range.size} bytes, got {result1[1]}"

        # Verify chunk files were created and are valid
        cache_dir = os.path.join(config["cache"]["location"], "origin")
        file_dir = os.path.join(cache_dir, os.path.dirname(file_path))
        base_name = os.path.basename(file_path)

        # Check that chunk 0 exists (since we read from offset 0)
        chunk0_path = os.path.join(file_dir, f".{base_name}#chunk-1048576-0")
        assert os.path.exists(chunk0_path), "Chunk 0 should exist after range read"

        # Check that the chunk file is valid (not corrupted)
        with open(chunk0_path, "rb") as f:
            chunk_data = f.read()
        assert len(chunk_data) > 0, "Chunk file should contain data"

        etag = _xattr.getxattr(chunk0_path, "user.etag").decode("utf-8")
        assert etag, "Chunk should have etag metadata"
        chunk_size = int(_xattr.getxattr(chunk0_path, "user.cache_line_size").decode("utf-8"))
        assert chunk_size == 1024 * 1024, f"Expected chunk size 1MB, got {chunk_size}"

        # Verify only one chunk0 exists (no duplicates from race conditions)
        chunk_files = [
            f for f in os.listdir(file_dir) if f.startswith(f".{base_name}#chunk-1048576-0") and not f.endswith(".lock")
        ]
        assert len(chunk_files) == 1, f"Expected 1 chunk0 file, found {len(chunk_files)}"


@pytest.mark.parametrize(
    ("cached_version", "source_version", "cached_file_exists", "check_source_version", "expected_get_calls"),
    [
        (None, None, True, SourceVersionCheckMode.INHERIT, 0),
        ("etag-1", None, True, SourceVersionCheckMode.INHERIT, 0),
        ("etag-1", "etag-1", True, SourceVersionCheckMode.INHERIT, 0),
        ("etag-1", "etag-2", True, SourceVersionCheckMode.INHERIT, 1),
        (None, "etag-1", True, SourceVersionCheckMode.INHERIT, 1),
        (None, None, False, SourceVersionCheckMode.INHERIT, 1),
        (None, None, True, SourceVersionCheckMode.ENABLE, 1),
        ("etag-1", None, True, SourceVersionCheckMode.ENABLE, 1),
    ],
)
def test_range_read_reuses_valid_full_cached_file(
    cache_manager, cached_version, source_version, cached_file_exists, check_source_version, expected_get_calls
):
    key = "data/ranges.bin"
    cached_content = b"cached file contents"
    remote_content = b"remote file contents"
    provider = RangeAwareStorageProvider(remote_content)
    if cached_file_exists:
        cache_manager.set(key, cached_content, source_version=cached_version)
    byte_range = Range(offset=2, size=7)

    with patch.object(_xattr, "getxattr", wraps=_xattr.getxattr) as getxattr:
        result = cache_manager.read(
            key,
            source_version=source_version,
            byte_range=byte_range,
            storage_provider=provider,
            source_size=len(remote_content),
            check_source_version=check_source_version,
        )
        if source_version is None and not expected_get_calls:
            getxattr.assert_not_called()

    expected_content = remote_content if expected_get_calls else cached_content
    assert result == expected_content[2:9]
    assert provider.call_count == expected_get_calls


@pytest.mark.parametrize(
    ("check_source_version", "read_check_mode"),
    [(False, SourceVersionCheckMode.INHERIT), (True, SourceVersionCheckMode.DISABLE)],
)
def test_cached_range_read_without_version_check_avoids_remote_requests(tmpdir, check_source_version, read_check_mode):
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data"
        config_dict = {
            "profiles": {profile: temp_data_store.profile_config_dict() | {"caching_enabled": True}},
            "cache": {
                "size": "10M",
                "cache_line_size": "1M",
                "location": str(tmpdir),
                "check_source_version": check_source_version,
            },
        }
        client = SingleStorageClient(config=StorageClientConfig.from_dict(config_dict, profile=profile))
        key = "data/ranges.bin"
        content = b"complete cached file contents"
        client.write(key, content)
        client._is_posix_file_storage_provider = lambda: False
        cache_manager = client._cache_manager
        assert cache_manager is not None
        assert client.read(key, check_source_version=read_check_mode) == content
        with pytest.raises(OSError):
            _xattr.getxattr(cache_manager._get_cache_file_path(key), "user.etag")

        provider = client._storage_provider
        with (
            patch.object(provider, "get_object", wraps=provider.get_object) as get_object,
            patch.object(provider, "get_object_metadata", wraps=provider.get_object_metadata) as get_metadata,
            patch.object(cache_manager, "_read_range", wraps=cache_manager._read_range) as read_chunks,
        ):
            for byte_range in [Range(offset=3, size=7), Range(offset=len(content) - 2, size=7)]:
                assert (
                    client.read(key, byte_range=byte_range, check_source_version=read_check_mode)
                    == content[byte_range.offset : byte_range.offset + byte_range.size]
                )
            get_object.assert_not_called()
            get_metadata.assert_not_called()
            read_chunks.assert_not_called()


def test_full_file_byte_range_read_is_served_from_cache(tmpdir):
    """A full-file byte_range read must hit the cache on repeat instead of re-downloading the object."""
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data"
        config_dict = {
            "profiles": {profile: temp_data_store.profile_config_dict() | {"caching_enabled": True}},
            "cache": {
                "size": "50M",
                "cache_line_size": "1M",
                "location": str(tmpdir),
                "check_source_version": True,
            },
        }
        storage_client = SingleStorageClient(config=StorageClientConfig.from_dict(config_dict, profile=profile))
        provider = storage_client._storage_provider
        content = b"x" * (3 * 1024 * 1024)
        storage_client.write("data/x.bin", content)

        # Exercise the remote cache path with a stable source version.
        storage_client._is_posix_file_storage_provider = lambda: False
        original_get_object_metadata = provider.get_object_metadata

        def get_object_metadata_with_etag(path: str, strict: bool = True):
            metadata = original_get_object_metadata(path, strict=strict)
            metadata.etag = "etag-1"
            return metadata

        provider.get_object_metadata = get_object_metadata_with_etag
        get_object_calls = 0
        original_get_object = provider.get_object

        def counting_get_object(path: str, byte_range: Range | None = None):
            nonlocal get_object_calls
            get_object_calls += 1
            return original_get_object(path, byte_range=byte_range)

        provider.get_object = counting_get_object
        cache_manager = storage_client._cache_manager
        assert cache_manager is not None
        cache_set_calls = 0
        original_cache_set = cache_manager.set

        def counting_cache_set(*args, **kwargs):
            nonlocal cache_set_calls
            cache_set_calls += 1
            return original_cache_set(*args, **kwargs)

        cache_manager.set = counting_cache_set

        for _ in range(3):
            assert storage_client.read("data/x.bin", byte_range=Range(offset=0, size=len(content))) == content

        # One download and one cache write on the miss; the two repeats are served from the cache.
        assert get_object_calls == 1
        assert cache_set_calls == 1


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_cache_first_no_head_request_on_hit(temp_data_store_type, tmpdir):
    """
    Test that cache-first approach avoids HEAD requests on cache hit.

    When check_source_version=False and the file is in cache, open() should
    retrieve the file from cache without making any HEAD requests to the remote
    storage. This optimization is critical for data loaders that frequently
    access cached files.
    """
    with temp_data_store_type() as temp_data_store:
        profile = "data"
        file_path = "test_file.txt"
        file_content = b"test data for cache-first optimization"

        profile_config = temp_data_store.profile_config_dict()
        profile_config["caching_enabled"] = True

        config_dict = {
            "profiles": {profile: profile_config},
            "cache": {
                "size": "10M",
                "cache_line_size": "1M",
                "location": str(tmpdir),
                "check_source_version": False,
            },
        }

        storage_client = StorageClient(config=StorageClientConfig.from_dict(config_dict, profile=profile))

        head_call_count = 0
        original_get_metadata = storage_client._storage_provider.get_object_metadata  # type: ignore

        def counting_get_object_metadata(path: str, strict: bool = True):
            nonlocal head_call_count
            head_call_count += 1
            return original_get_metadata(path, strict=strict)

        storage_client._storage_provider.get_object_metadata = counting_get_object_metadata  # type: ignore

        # Upload a file
        with storage_client.open(path=file_path, mode="wb") as f:
            f.write(file_content)

        # First read - populates cache (will do HEAD request for metadata)
        with storage_client.open(path=file_path, mode="rb") as f:
            content = f.read()
            assert content == file_content

        assert head_call_count == 1, "First read should trigger exactly one HEAD request"

        # Verify file is in cache
        assert storage_client._cache_manager is not None
        assert storage_client._cache_manager.contains(file_path, check_source_version=SourceVersionCheckMode.DISABLE)

        # Second read from cache - with check_source_version=False, this should
        # use cache-first approach and avoid HEAD request
        with storage_client.open(path=file_path, mode="rb", check_source_version=SourceVersionCheckMode.DISABLE) as f:
            content = f.read()
            assert content == file_content

        # Also test read() method for both full and range reads
        content = storage_client.read(file_path, check_source_version=SourceVersionCheckMode.DISABLE)
        assert content == file_content

        # Test range read
        range_content = storage_client.read(
            file_path, byte_range=Range(0, 10), check_source_version=SourceVersionCheckMode.DISABLE
        )
        assert range_content == file_content[:10]

        assert head_call_count == 1, (
            f"No additional HEAD requests should be made for cache-first reads; expected 1 total, got {head_call_count}"
        )


def test_cache_first_open_honors_text_mode(tmpdir):
    """Opening a cached object in text mode must return str on a cache hit, not bytes."""
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data"
        config_dict = {
            "profiles": {profile: temp_data_store.profile_config_dict() | {"caching_enabled": True}},
            "cache": {
                "size": "10M",
                "cache_line_size": "1M",
                "location": str(tmpdir),
                "check_source_version": False,
            },
        }
        storage_client = SingleStorageClient(config=StorageClientConfig.from_dict(config_dict, profile=profile))
        storage_client.write("text.txt", b"hello\nworld\n")
        # Exercise the ObjectFile cache path rather than the POSIX passthrough.
        storage_client._is_posix_file_storage_provider = lambda: False

        # First open populates the cache, the second one takes the cache-first fast path.
        for _ in range(2):
            with storage_client.open("text.txt", mode="r") as f:
                content = f.read()
                assert isinstance(content, str)
                assert content == "hello\nworld\n"
            with storage_client.open("text.txt", mode="rb") as f:
                assert f.read() == b"hello\nworld\n"

        assert storage_client._cache_manager is not None
        assert storage_client._cache_manager.contains("text.txt", check_source_version=SourceVersionCheckMode.DISABLE)


def test_cached_text_open_honors_encoding(tmpdir):
    """Cached opens in text mode must decode with the requested encoding on both cache miss and cache hit."""
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        profile = "data"
        config_dict = {
            "profiles": {profile: temp_data_store.profile_config_dict() | {"caching_enabled": True}},
            "cache": {
                "size": "10M",
                "cache_line_size": "1M",
                "location": str(tmpdir),
                "check_source_version": False,
            },
        }
        storage_client = SingleStorageClient(config=StorageClientConfig.from_dict(config_dict, profile=profile))
        text = "h\u00e9llo w\u00f6rld\n"
        storage_client.write("latin1.txt", text.encode("latin-1"))
        # Exercise the ObjectFile cache path rather than the POSIX passthrough.
        storage_client._is_posix_file_storage_provider = lambda: False

        # First open is a cache miss, the second one takes the cache-first fast path.
        for _ in range(2):
            with storage_client.open("latin1.txt", mode="r", encoding="latin-1") as f:
                assert f.read() == text
