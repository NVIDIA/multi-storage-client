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

import atexit
import contextlib
import logging
import os
import threading
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from io import BytesIO
from pathlib import PurePosixPath
from typing import IO, Any, cast

from ..cache import CacheManager
from ..caching.read_result import CacheReadResult
from ..config import StorageClientConfig
from ..constants import DEFAULT_SYNC_BATCH_SIZE, MEMORY_LOAD_LIMIT
from ..file import ObjectFile, PosixFile
from ..providers.base import BaseStorageProvider
from ..providers.posix_file import PosixFileStorageProvider
from ..replica_manager import ReplicaManager
from ..retry import batch_retry, retry
from ..sync import SyncManager
from ..types import (
    AWARE_DATETIME_MIN,
    BatchTransferCallback,
    ExecutionMode,
    ObjectMetadata,
    PatternList,
    Range,
    Replica,
    ResolvedPathState,
    SignerType,
    SourceVersionCheckMode,
    StorageProvider,
    StreamingObjectWriter,
    StreamingWriterOptions,
    SuffixRange,
    SymlinkHandling,
    SyncResult,
)
from ..utils import (
    NullStorageClient,
    PatternMatcher,
    _invoke_batch_transfer,
    _transfer_notification,
    create_attribute_filter_evaluator,
    matches_attribute_filter_expression,
)
from .types import AbstractStorageClient

logger = logging.getLogger(__name__)


class _RegisteringWriter(StreamingObjectWriter):
    """
    Registers the object with the metadata provider after the wrapped writer publishes it.

    Unlike upload failures, a close that fails in registration can be retried: it registers without publishing
    again. Abort after publication does nothing.
    """

    def __init__(
        self, inner: StreamingObjectWriter, register: Callable[[], None], check_before_publish: Callable[[], Any]
    ):
        self._inner = inner
        self._register = register
        self._check_before_publish = check_before_publish
        self._size: int | None = None
        self._registered = False

    def write(self, data: Any) -> int:
        return self._inner.write(data)

    def tell(self) -> int:
        return self._inner.tell()

    def flush(self) -> None:
        self._inner.flush()

    def sync(self) -> None:
        self._inner.sync()

    def close(self) -> int:
        if self._size is None:
            # Re-check the overwrite policy just before publishing, as buffered writes do at upload time.
            try:
                self._check_before_publish()
            except Exception:
                self._inner.abort()
                raise
            self._size = self._inner.close()
        if not self._registered:
            self._register()
            self._registered = True
        return self._size

    def abort(self) -> None:
        if self._size is None:
            self._inner.abort()


class SingleStorageClient(AbstractStorageClient):
    """
    Storage client for single-backend configurations.

    Supports full read and write operations against a single storage provider.
    """

    _config: StorageClientConfig
    _storage_provider: StorageProvider  # type: ignore[ty:incompatible-mutable-override]
    _replicas: list[AbstractStorageClient]
    _writable_replicas: list[AbstractStorageClient]
    _metadata_provider_lock: "threading.Lock | None" = None
    _stop_event: threading.Event | None = None
    _replica_manager: ReplicaManager | None = None

    def __init__(self, config: StorageClientConfig):
        """
        Initialize the :py:class:`SingleStorageClient` with the given configuration.

        :param config: Storage client configuration with storage_provider set
        :raises ValueError: If config has storage_provider_profiles (multi-backend)
        """
        config = config._current_process_config()
        self._initialize_providers(config)
        self._initialize_replicas(config.replicas)

    def _ensure_current_process(self) -> None:
        if self._config._inherited_reference:
            config = self._config._current_process_config()
            fresh = SingleStorageClient(config)
            if self._replica_manager is None:
                fresh._replica_manager = None
            object.__setattr__(self, "__dict__", vars(fresh))

    def _initialize_providers(self, config: StorageClientConfig) -> None:
        if config.storage_provider_profiles:
            raise ValueError(
                "SingleStorageClient requires storage_provider, not storage_provider_profiles. "
                "Use CompositeStorageClient for multi-backend configurations."
            )

        if config.storage_provider is None:
            raise ValueError("SingleStorageClient requires storage_provider to be set.")

        self._config = config
        self._credentials_provider = self._config.credentials_provider
        self._storage_provider = cast(StorageProvider, self._config.storage_provider)
        self._metadata_provider = self._config.metadata_provider
        self._cache_config = self._config.cache_config
        self._retry_config = self._config.retry_config
        self._cache_manager = self._config.cache_manager
        if config.read_only and isinstance(self._storage_provider, PosixFileStorageProvider):
            self._storage_provider._restrict_to_base_path = True
        self._autocommit_config = self._config.autocommit_config

        if self._autocommit_config:
            if self._metadata_provider:
                logger.debug("Creating auto-commiter thread")

                if self._autocommit_config.interval_minutes:
                    self._stop_event = threading.Event()
                    self._commit_thread = threading.Thread(
                        target=self._committer_thread,
                        daemon=True,
                        args=(self._autocommit_config.interval_minutes, self._stop_event),
                    )
                    self._commit_thread.start()

                if self._autocommit_config.at_exit:
                    atexit.register(self._commit_on_exit)

                self._metadata_provider_lock = threading.Lock()
            else:
                logger.debug("No metadata provider configured, auto-commit will not be enabled")

    def _initialize_replicas(self, replicas: list[Replica]) -> None:
        """Initialize replica StorageClient instances (facade)."""
        # Import here to avoid circular dependency
        from .client import StorageClient as StorageClientFacade

        # Sort replicas by read_priority, the first one is the primary replica.
        sorted_replicas = sorted(replicas, key=lambda r: r.read_priority)

        replica_clients: list[AbstractStorageClient] = []
        writable_replica_clients: list[AbstractStorageClient] = []
        for replica in sorted_replicas:
            replica_config = self._config._related_config(replica.replica_profile)

            storage_client = StorageClientFacade(config=replica_config)
            replica_clients.append(storage_client)
            if not replica.read_only:
                writable_replica_clients.append(storage_client)

        self._replicas = replica_clients
        self._writable_replicas = writable_replica_clients
        self._replica_manager = ReplicaManager(self) if len(self._replicas) > 0 else None

    def _committer_thread(self, commit_interval_minutes: float, stop_event: threading.Event):
        if not stop_event:
            raise RuntimeError("Stop event not set")

        while not stop_event.is_set():
            # Wait with the ability to exit early
            if stop_event.wait(timeout=commit_interval_minutes * 60):
                break
            logger.debug("Auto-committing to metadata provider")
            self.commit_metadata()

    def _commit_on_exit(self):
        logger.debug("Shutting down, committing metadata one last time...")
        self.commit_metadata()

    def _get_source_version(self, path: str) -> str | None:
        """
        Get etag from metadata provider or storage provider.
        """
        if self._metadata_provider:
            metadata = self._metadata_provider.get_object_metadata(path)
        else:
            metadata = self._storage_provider.get_object_metadata(path)
        return metadata.etag

    def _is_cache_enabled(self) -> bool:
        enabled = self._cache_manager is not None and not self._is_posix_file_storage_provider()
        return enabled

    def _is_posix_file_storage_provider(self) -> bool:
        """
        :return: ``True`` if the storage client is using a POSIX file storage provider, ``False`` otherwise.
        """
        return isinstance(self._storage_provider, PosixFileStorageProvider)

    def _is_rust_client_enabled(self) -> bool:
        """
        :return: ``True`` if the storage provider is using the Rust client, ``False`` otherwise.
        """
        return getattr(self._storage_provider, "_rust_client", None) is not None

    def _get_suffix_object_size(self, physical_path: str) -> int:
        """
        :return: The size of the object at a physical path, following symlinks of the storage provider.
        """
        if isinstance(self._storage_provider, BaseStorageProvider):
            provider = self._storage_provider
            _, metadata = provider._resolve_symlink_path(provider._prepend_base_path(physical_path))
            return metadata.content_length
        return self._storage_provider.get_object_metadata(physical_path).content_length

    def _can_read_suffix_range(self) -> bool:
        """
        :return: ``True`` if a suffix range can be passed to the storage provider without knowing the object size.
        """
        return (
            isinstance(self._storage_provider, BaseStorageProvider)
            and not (self._is_cache_enabled() and self._cache_manager)
            and not self._replica_manager
        )

    def _read_from_replica_or_primary(self, path: str) -> bytes:
        """
        Read from replica or primary storage provider. Use BytesIO to avoid creating temporary files.
        """
        if self._replica_manager is None:
            raise RuntimeError("Replica manager is not initialized")
        file_obj = BytesIO()
        self._replica_manager.download_from_replica_or_primary(path, file_obj, self._storage_provider)
        return file_obj.getvalue()

    def __del__(self):
        if self._stop_event:
            self._stop_event.set()
            if self._commit_thread.is_alive():
                self._commit_thread.join(timeout=5.0)

    def __getstate__(self) -> dict[str, Any]:
        # Replica manager could be disabled if it's set to None in the state.
        state: dict[str, Any] = {"_config": self._config}
        if self._replica_manager is None:
            state["_replica_manager"] = None
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        config = state["_config"]
        self._initialize_providers(config)

        # Sync disables replica reads on the source client before dispatching workers.
        if "_replica_manager" in state and state["_replica_manager"] is None:
            self._replicas = []
            self._writable_replicas = []
            self._replica_manager = None
        else:
            self._initialize_replicas(config.replicas)

        if self._metadata_provider:
            self._metadata_provider_lock = threading.Lock()

    @property
    def profile(self) -> str:
        """
        :return: The profile name of the storage client.
        """
        return self._config.profile

    def is_default_profile(self) -> bool:
        """
        :return: ``True`` if the storage client is using the reserved POSIX profile, ``False`` otherwise.
        """
        return self._config.profile == "__filesystem__"

    @property
    def replicas(self) -> list[AbstractStorageClient]:
        """
        :return: List of replica storage clients, sorted by read priority.
        """
        # Replica clients accept physical paths that bypass a bound reference's metadata inventory.
        return [] if self._config.read_only else self._replicas

    @property
    def writable_replicas(self) -> list[AbstractStorageClient]:
        """:return: Writable replica storage clients, sorted by read priority."""
        return self._writable_replicas

    # -- Metadata resolution helpers --

    def _resolve_read_path(self, logical_path: str) -> str:
        """
        Resolve a logical path to its physical storage path for read operations.

        :param logical_path: The user-facing logical path.
        :return: The physical storage path.
        :raises FileNotFoundError: If the file does not exist in the metadata provider.
        """
        if self._metadata_provider is None:
            raise RuntimeError("Metadata provider is not configured")
        resolved = self._metadata_provider.realpath(logical_path)
        if not resolved.exists:
            raise FileNotFoundError(f"The file at path '{logical_path}' was not found by metadata provider.")
        return resolved.physical_path

    def _resolve_write_path(self, logical_path: str) -> str:
        """
        Resolve a logical path to its physical storage path for write operations.

        Checks overwrite policy and generates the physical path via the metadata provider.

        :param logical_path: The user-facing logical path.
        :return: The physical storage path to write to.
        :raises FileExistsError: If the file exists and overwrites are not allowed.
        """
        if self._metadata_provider is None:
            raise RuntimeError("Metadata provider is not configured")
        resolved = self._metadata_provider.realpath(logical_path)
        if resolved.state in (ResolvedPathState.EXISTS, ResolvedPathState.DELETED):
            if not self._metadata_provider.allow_overwrites():
                raise FileExistsError(
                    f"The file at path '{logical_path}' already exists; "
                    f"overwriting is not allowed when using a metadata provider."
                )
            return self._metadata_provider.generate_physical_path(logical_path, for_overwrite=True).physical_path
        return self._metadata_provider.generate_physical_path(logical_path, for_overwrite=False).physical_path

    def _register_written_file(
        self, virtual_path: str, physical_path: str, attributes: dict[str, Any] | None = None
    ) -> None:
        """
        Register a written file with the metadata provider.

        Fetches metadata from the storage provider, optionally merges custom attributes,
        and registers the file with the metadata provider.

        Protects metadata provider mutation with ``_metadata_provider_lock`` when configured.

        .. note::
            TODO(NGCDP-3016): Handle eventual consistency of Swiftstack, without wait.
        """
        if self._metadata_provider is None:
            raise RuntimeError("Metadata provider is not configured")
        obj_metadata = self._storage_provider.get_object_metadata(physical_path)
        if attributes:
            obj_metadata.metadata = (obj_metadata.metadata or {}) | attributes
        with self._metadata_provider_lock or contextlib.nullcontext():
            self._metadata_provider.add_file(virtual_path, obj_metadata)

    def _open_streaming_writer(
        self, path: str, attributes: dict[str, Any] | None, options: StreamingWriterOptions
    ) -> StreamingObjectWriter:
        """
        Open a streaming writer through the storage provider.

        With a metadata provider, the object is written to its physical path and registered after it is published.

        :param path: The logical path of the object to write.
        :param attributes: The attributes to add to the object.
        :param options: The streaming writer options.
        :return: A writer that publishes (and registers) the object on close.
        :raises NotImplementedError: If the storage provider does not support streaming writes.
        """
        provider = self._storage_provider
        if self._metadata_provider:
            physical_path = self._resolve_write_path(path)
            # Attributes belong to logical metadata, so physical writes get none and registration stores them.
            writer = provider.open_streaming_writer(physical_path, None, options)
            return _RegisteringWriter(
                writer,
                register=lambda: self._register_written_file(path, physical_path, attributes),
                check_before_publish=lambda: self._resolve_write_path(path),
            )
        return provider.open_streaming_writer(path, attributes, options)

    def _register_written_files(
        self,
        virtual_paths: Sequence[str],
        physical_paths: Sequence[str],
        attributes: Sequence[dict[str, Any] | None] | None = None,
        max_workers: int = 16,
    ) -> None:
        """Register multiple written files with the metadata provider concurrently."""
        if not virtual_paths:
            return

        def _register_one(index: int, virtual_path: str, physical_path: str) -> None:
            file_attrs = attributes[index] if attributes is not None else None
            self._register_written_file(virtual_path, physical_path, file_attrs)

        worker_count = max(1, min(len(virtual_paths), max_workers))
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            future_to_virtual_path = {
                executor.submit(_register_one, i, virtual_path, physical_path): virtual_path
                for i, (virtual_path, physical_path) in enumerate(zip(virtual_paths, physical_paths))
            }
            for future in as_completed(future_to_virtual_path):
                future.result()

    @batch_retry(operation_name="download_files")
    def _download_files_batch(
        self,
        indices: list[int],
        remote_paths: Sequence[str],
        local_paths: Sequence[str],
        metadata: Sequence[ObjectMetadata | None] | None,
        max_workers: int,
        transfer_callback: BatchTransferCallback | None = None,
    ) -> None:
        """
        Execute one provider batch download attempt for the selected item indices.

        The ``@batch_retry`` decorator retries this method with only failed
        indices when the provider reports item-level retryable failures.

        :param indices: Original batch indices to include in this attempt.
        :param remote_paths: Remote paths for the full original batch.
        :param local_paths: Local destination paths for the full original batch.
        :param metadata: Optional per-file metadata for the full original batch.
        :param max_workers: Maximum provider workers for this attempt.
        :param transfer_callback: Optional observer called with source path, destination path, and "started",
            "completed", or "failed" for each executing attempt. Remote paths may be resolved physical paths.
            Calls may be concurrent; callback exceptions are logged.
        """
        provider_remote_paths = [remote_paths[index] for index in indices]
        provider_local_paths = [local_paths[index] for index in indices]
        provider_metadata = [metadata[index] for index in indices] if metadata is not None else None

        _invoke_batch_transfer(
            self._storage_provider.download_files,
            provider_remote_paths,
            provider_local_paths,
            provider_metadata,
            max_workers,
            transfer_callback=transfer_callback,
        )

    @batch_retry(operation_name="upload_files")
    def _upload_files_batch(
        self,
        indices: list[int],
        local_paths: Sequence[str],
        remote_paths: Sequence[str],
        attributes: Sequence[dict[str, Any] | None] | None,
        max_workers: int,
        transfer_callback: BatchTransferCallback | None = None,
    ) -> None:
        """
        Execute one provider batch upload attempt for the selected item indices.

        The ``@batch_retry`` decorator retries this method with only failed
        indices when the provider reports item-level retryable failures.

        :param indices: Original batch indices to include in this attempt.
        :param local_paths: Local source paths for the full original batch.
        :param remote_paths: Provider destination paths for the full original batch.
        :param attributes: Optional per-file attributes for the full original batch.
        :param max_workers: Maximum provider workers for this attempt.
        :param transfer_callback: Optional observer called with source path, destination path, and "started",
            "completed", or "failed" for each executing attempt. Remote paths may be resolved physical paths.
            Calls may be concurrent; callback exceptions are logged.
        """
        provider_local_paths = [local_paths[index] for index in indices]
        provider_remote_paths = [remote_paths[index] for index in indices]
        provider_attributes = [attributes[index] for index in indices] if attributes is not None else None

        _invoke_batch_transfer(
            self._storage_provider.upload_files,
            provider_local_paths,
            provider_remote_paths,
            provider_attributes,
            max_workers,
            transfer_callback=transfer_callback,
        )

    def read(
        self,
        path: str,
        byte_range: Range | SuffixRange | None = None,
        check_source_version: SourceVersionCheckMode = SourceVersionCheckMode.INHERIT,
    ) -> bytes:
        """
        Read bytes from a file at the specified logical path.

        With the Rust client enabled, the result may be a Rust buffer exposing Python's buffer protocol
        rather than a Python ``bytes`` instance. Keeping this buffer avoids an additional copy for callers
        that can consume it directly. Use ``bytes(result)`` when a Python ``bytes`` object is required,
        or ``str(result, "utf-8")`` to decode text directly from the buffer.

        :param path: The logical path of the object to read.
        :param byte_range: Optional byte range to read (offset and length), or a suffix range to read the last bytes.
        :param check_source_version: Whether to check the source version of cached objects.
        :return: The object content as Python bytes or, with Rust enabled, a buffer supporting Python's buffer protocol.
        :raises FileNotFoundError: If the file at the specified path does not exist.
        """
        result = self._read_with_source(path, byte_range, check_source_version)
        cache_bytes = result.cached_bytes()
        provider = self._storage_provider
        if cache_bytes and isinstance(provider, BaseStorageProvider):
            provider._record_cache_read(cache_bytes)
        return result.data

    @retry
    def _read_with_source(
        self,
        path: str,
        byte_range: Range | SuffixRange | None,
        check_source_version: SourceVersionCheckMode,
    ) -> CacheReadResult:
        self._ensure_current_process()
        logical_path = path
        if self._metadata_provider:
            path = self._resolve_read_path(path)

        if isinstance(byte_range, SuffixRange):
            if self._can_read_suffix_range():
                return CacheReadResult(
                    cast(BaseStorageProvider, self._storage_provider).get_object(path, byte_range=byte_range)
                )

            # (the size of the physical object: the path is resolved, symlinks of the storage provider are followed)
            content_length = self._get_suffix_object_size(path)
            offset = max(content_length - byte_range.size, 0)
            if offset >= content_length:
                return CacheReadResult(b"")
            byte_range = Range(offset=offset, size=content_length - offset)

        if self._is_cache_enabled() and self._cache_manager:
            return self._read_with_cache(self._cache_manager, path, logical_path, byte_range, check_source_version)
        elif self._replica_manager:
            # No cache, but replicas available
            data = self._read_from_replica_or_primary(path)
            if byte_range is not None:
                data = data[byte_range.offset : byte_range.offset + byte_range.size]
            return CacheReadResult(data)
        else:
            # No cache, no replicas - direct storage provider read
            return CacheReadResult(self._storage_provider.get_object(path, byte_range=byte_range))

    def _read_with_cache(
        self,
        cache: CacheManager,
        path: str,
        logical_path: str,
        byte_range: Range | None,
        check_source_version: SourceVersionCheckMode,
    ) -> CacheReadResult:
        check_version = check_source_version == SourceVersionCheckMode.ENABLE or (
            check_source_version == SourceVersionCheckMode.INHERIT and cache.check_source_version()
        )
        if byte_range is None:
            source_version = self._get_source_version(logical_path) if check_version else None
            return self._read_whole_file_with_cache(cache, path, source_version)

        try:
            metadata = self._storage_provider.get_object_metadata(path) if check_version else None
            source_version = metadata.etag if metadata else None
            # Reuse metadata from version checking to cache whole-object ranges as a single file.
            if byte_range.offset == 0 and metadata and byte_range.size >= metadata.content_length:
                result = self._read_whole_file_with_cache(cache, path, source_version)
                return CacheReadResult(result.data[: metadata.content_length], result.cached_ranges)

            return cache._read_range_with_source(
                key=path,
                byte_range=byte_range,
                storage_provider=self._storage_provider,
                source_version=source_version,
                source_size=metadata.content_length if metadata else None,
                check_source_version=check_source_version,
            )
        except Exception:
            return CacheReadResult(self._storage_provider.get_object(path, byte_range=byte_range))

    def _read_whole_file_with_cache(
        self,
        cache: CacheManager,
        path: str,
        source_version: str | None,
    ) -> CacheReadResult:
        data = cache.read(path, source_version)
        if data is not None:
            return CacheReadResult.from_cache(data)
        data = (
            self._read_from_replica_or_primary(path)
            if self._replica_manager
            else self._storage_provider.get_object(path)
        )
        cache.set(path, data, source_version)
        return CacheReadResult(data)

    def info(self, path: str, strict: bool = True) -> ObjectMetadata:
        """
        Get metadata for a file at the specified path.

        :param path: The logical path of the object.
        :param strict: When ``True``, only return committed metadata. When ``False``, include pending changes.
        :return: ObjectMetadata containing file information (size, last modified, etc.).
        :raises FileNotFoundError: If the file at the specified path does not exist.
        """
        self._ensure_current_process()
        if self._config.read_only and self._metadata_provider:
            return self._metadata_provider.get_object_metadata(path, include_pending=not strict)

        if not path or (path == "." and not self._config.read_only):  # empty path or '.' provided by the user
            if self._is_posix_file_storage_provider():
                root = cast(PosixFileStorageProvider, self._storage_provider)._prepend_base_path("")
                last_modified = datetime.fromtimestamp(os.path.getmtime(root), tz=UTC)
            else:
                last_modified = AWARE_DATETIME_MIN
            return ObjectMetadata(key="", type="directory", content_length=0, last_modified=last_modified)

        if not self._metadata_provider:
            return self._storage_provider.get_object_metadata(path, strict=strict)

        return self._metadata_provider.get_object_metadata(path, include_pending=not strict)

    @retry
    def download_file(self, remote_path: str, local_path: str | IO, metadata: ObjectMetadata | None = None) -> None:
        """
        Download a remote file to a local path or file-like object.

        :param remote_path: The logical path of the remote file to download.
        :param local_path: The local file path or file-like object to write to.
        :param metadata: Optional metadata for this object, as returned by :py:meth:`info`, to avoid a provider lookup.
        :raises FileNotFoundError: If the remote file does not exist.
        """
        self._ensure_current_process()
        if self._metadata_provider:
            physical_path = self._resolve_read_path(remote_path)
            metadata = self._metadata_provider.get_object_metadata(remote_path)
            self._storage_provider.download_file(physical_path, local_path, metadata)
        elif self._replica_manager:
            self._replica_manager.download_from_replica_or_primary(remote_path, local_path, self._storage_provider)
        else:
            self._storage_provider.download_file(remote_path, local_path, metadata)

    def download_files(
        self,
        remote_paths: Sequence[str],
        local_paths: Sequence[str],
        metadata: Sequence[ObjectMetadata | None] | None = None,
        max_workers: int = 16,
        transfer_callback: BatchTransferCallback | None = None,
    ) -> None:
        """
        Download multiple remote files to local paths.

        :param remote_paths: List of logical paths of remote files to download.
        :param local_paths: List of local file paths to save the downloaded files to.
        :param metadata: Optional per-file metadata used to decide between regular and multipart download.
        :param max_workers: Maximum number of concurrent download workers (default: 16).
        :param transfer_callback: Optional observer called with source path, destination path, and "started",
            "completed", or "failed" for each executing attempt. Remote paths may be resolved physical paths.
            Calls may be concurrent; callback exceptions are logged.
        :raises ValueError: If remote_paths and local_paths have different lengths.
        :raises FileNotFoundError: If any remote file does not exist.
        """
        self._ensure_current_process()
        if len(remote_paths) != len(local_paths):
            raise ValueError("remote_paths and local_paths must have the same length")

        if metadata is not None and len(metadata) != len(remote_paths):
            raise ValueError("metadata must have the same length as remote_paths and local_paths")

        if self._metadata_provider:
            physical_paths = [self._resolve_read_path(rp) for rp in remote_paths]
            self._download_files_batch(
                list(range(len(remote_paths))), physical_paths, local_paths, metadata, max_workers, transfer_callback
            )
        elif self._replica_manager:
            for remote_path, local_path in zip(remote_paths, local_paths):
                with _transfer_notification(transfer_callback, remote_path, local_path):
                    self.download_file(remote_path, local_path)
        else:
            self._download_files_batch(
                list(range(len(remote_paths))), remote_paths, local_paths, metadata, max_workers, transfer_callback
            )

    @retry
    def upload_file(self, remote_path: str, local_path: str | IO, attributes: dict[str, Any] | None = None) -> None:
        """
        Uploads a file from the local file system to the storage provider.

        :param remote_path: The path where the object will be stored.
        :param local_path: The source file to upload. This can either be a string representing the local
            file path, or a file-like object (e.g., an open file handle).
        :param attributes: The attributes to add to the file if a new file is created.
        """
        self._ensure_writable()
        virtual_path = remote_path
        if self._metadata_provider:
            physical_path = self._resolve_write_path(remote_path)
            # Attributes belong to logical metadata, so physical writes get none and registration stores them.
            self._storage_provider.upload_file(physical_path, local_path, attributes=None)
            self._register_written_file(virtual_path, physical_path, attributes)
        else:
            self._storage_provider.upload_file(remote_path, local_path, attributes)

    def upload_files(
        self,
        remote_paths: Sequence[str],
        local_paths: Sequence[str],
        attributes: Sequence[dict[str, Any] | None] | None = None,
        max_workers: int = 16,
        transfer_callback: BatchTransferCallback | None = None,
    ) -> None:
        """
        Upload multiple local files to remote storage.

        :param remote_paths: List of logical paths where the files will be uploaded.
        :param local_paths: List of local file paths to upload.
        :param attributes: Optional list of per-file attributes to add. When provided, must have the same length
            as remote_paths/local_paths. Each element may be ``None`` for files that need no attributes.
        :param max_workers: Maximum number of concurrent upload workers (default: 16).
        :param transfer_callback: Optional observer called with source path, destination path, and "started",
            "completed", or "failed" for each executing attempt. Remote paths may be resolved physical paths.
            Calls may be concurrent; callback exceptions are logged.
        :raises ValueError: If remote_paths and local_paths have different lengths.
        :raises ValueError: If attributes is provided and has a different length than remote_paths.
        """
        self._ensure_writable()
        if len(remote_paths) != len(local_paths):
            raise ValueError("remote_paths and local_paths must have the same length")

        if attributes is not None and len(attributes) != len(remote_paths):
            raise ValueError("attributes must have the same length as remote_paths and local_paths")

        if self._metadata_provider:
            physical_paths = [self._resolve_write_path(rp) for rp in remote_paths]

            # Attributes belong to logical metadata, so physical writes get none and registration stores them.
            self._upload_files_batch(
                list(range(len(remote_paths))),
                local_paths,
                physical_paths,
                None,
                max_workers,
                transfer_callback,
            )

            self._register_written_files(remote_paths, physical_paths, attributes, max_workers)
        else:
            self._upload_files_batch(
                list(range(len(remote_paths))), local_paths, remote_paths, attributes, max_workers, transfer_callback
            )

    @retry
    def write(self, path: str, body: bytes, attributes: dict[str, Any] | None = None) -> None:
        """
        Write bytes to a file at the specified path.

        :param path: The logical path where the object will be written.
        :param body: The content to write as bytes.
        :param attributes: Optional attributes to add to the file.
        """
        self._ensure_writable()
        virtual_path = path
        if self._metadata_provider:
            physical_path = self._resolve_write_path(path)
            # Attributes belong to logical metadata, so physical writes get none and registration stores them.
            self._storage_provider.put_object(physical_path, body, attributes=None)
            self._register_written_file(virtual_path, physical_path, attributes)
        else:
            self._storage_provider.put_object(path, body, attributes=attributes)

    def copy(self, src_path: str, dest_path: str) -> None:
        """
        Copy a file from source path to destination path.

        :param src_path: The logical path of the source object.
        :param dest_path: The logical path where the object will be copied to.
        :raises FileNotFoundError: If the source file does not exist.
        """
        self._ensure_writable()
        virtual_dest_path = dest_path
        if self._metadata_provider:
            src_path = self._resolve_read_path(src_path)
            dest_path = self._resolve_write_path(dest_path)
            self._storage_provider.copy_object(src_path, dest_path)
            self._register_written_file(virtual_dest_path, dest_path)
        else:
            self._storage_provider.copy_object(src_path, dest_path)

    def make_symlink(self, path: str, target: str) -> None:
        """
        Creates a symbolic link at ``path`` pointing to ``target``.

        :param path: The logical path where the symlink will be created.
        :param target: The logical key that the symlink points to.
        """
        self._ensure_writable()
        if self._metadata_provider:
            try:
                self._metadata_provider.get_object_metadata(path)
                if not self._metadata_provider.allow_overwrites():
                    raise FileExistsError(
                        f"The file at path '{path}' already exists; "
                        f"overwriting is not allowed when using a metadata provider."
                    )
            except FileNotFoundError:
                pass
            obj_metadata = ObjectMetadata(
                key=path,
                content_length=0,
                last_modified=datetime.now(tz=UTC),
                symlink_target=ObjectMetadata.encode_symlink_target(path, target),
            )
            with self._metadata_provider_lock or contextlib.nullcontext():
                self._metadata_provider.add_file(path, obj_metadata)
        else:
            self._storage_provider.make_symlink(path, target)

    def delete(self, path: str, recursive: bool = False) -> None:
        """
        Deletes an object at the specified path.

        :param path: The logical path of the object or directory to delete.
        :param recursive: Whether to delete objects in the path recursively. On POSIX profiles without a metadata
            provider, symlinks are removed and not followed. Their copies in writable replicas are deleted.
        """
        self._ensure_writable()
        try:
            obj_metadata = self.info(path)
        except FileNotFoundError:
            # Replicas can hold copies of the files behind the link, which cannot be listed anymore.
            if self._replica_manager or not self._is_broken_symlink(path):
                raise
            cast(PosixFileStorageProvider, self._storage_provider).rmtree(path)
            return
        is_dir = obj_metadata and obj_metadata.type == "directory"
        is_file = obj_metadata and obj_metadata.type == "file"
        if recursive and is_dir:
            skipped = self._list_skipped_by_delete(path) if self._replica_manager else {}
            try:
                self.sync_from(
                    cast(AbstractStorageClient, NullStorageClient()),
                    path,
                    path,
                    delete_unmatched_files=True,
                    ignore_hidden=False,
                    num_worker_processes=1,
                    description="Deleting",
                    symlink_handling=SymlinkHandling.SKIP,
                )
                # If this is a posix storage provider, we need to also delete remaining directory stubs.
                # TODO: Notify metadata provider of the changes.
                if self._is_posix_file_storage_provider():
                    cast(PosixFileStorageProvider, self._storage_provider).rmtree(path)
            finally:
                if self._replica_manager:
                    # The sync above skips symlinks, but replicas can hold them or copies of the files behind them.
                    # If the delete failed, a symlink that is still there keeps its copies until the next try.
                    for key, physical_path in skipped.items():
                        if not os.path.lexists(physical_path):
                            self._replica_manager.delete_from_replicas(key, recursive=True)
            return
        else:
            # 1) If path is a file: delete the file
            # 2) If path is a directory: raise an error to prompt the user to use the recursive flag
            if is_file:
                virtual_path = path
                if self._metadata_provider:
                    resolved = self._metadata_provider.realpath(path)
                    if not resolved.exists:
                        raise FileNotFoundError(f"The file at path '{virtual_path}' was not found.")

                    # Check if soft-delete is enabled
                    if not self._metadata_provider.should_use_soft_delete():
                        # Hard delete: remove both physical file and metadata
                        if obj_metadata.symlink_target:
                            with contextlib.suppress(FileNotFoundError):
                                self._storage_provider.delete_object(
                                    getattr(obj_metadata, "physical_path", None) or path
                                )
                        else:
                            self._storage_provider.delete_object(resolved.physical_path)

                    with self._metadata_provider_lock or contextlib.nullcontext():
                        self._metadata_provider.remove_file(virtual_path)
                else:
                    self._storage_provider.delete_object(path)

                # Delete the cached file if it exists
                if self._is_cache_enabled():
                    if self._cache_manager is None:
                        raise RuntimeError("Cache manager is not initialized")
                    self._cache_manager.delete(virtual_path)

                # Delete from replicas if replica manager exists
                if self._replica_manager:
                    self._replica_manager.delete_from_replicas(virtual_path)
            elif is_dir:
                raise ValueError(f"'{path}' is a directory. Set recursive=True to delete entire directory.")
            else:
                raise FileNotFoundError(f"The file at '{path}' was not found.")

    @retry
    def delete_many(self, paths: Sequence[str]) -> None:
        """
        Delete multiple files at the specified paths. Only files are supported; directories are not deleted.

        :param paths: List of logical paths of the files to delete.
        """
        self._ensure_writable()
        physical_paths_to_delete: list[str] = []
        metadata_paths_to_remove: set[str] = set()
        for path in paths:
            if self._metadata_provider:
                resolved = self._metadata_provider.realpath(path)
                if not resolved.exists:
                    continue
                metadata_paths_to_remove.add(path)
                if not self._metadata_provider.should_use_soft_delete():
                    obj_metadata = self._metadata_provider.get_object_metadata(path)
                    if obj_metadata.symlink_target:
                        physical_paths_to_delete.append(getattr(obj_metadata, "physical_path", None) or path)
                    else:
                        physical_paths_to_delete.append(resolved.physical_path)
            else:
                physical_paths_to_delete.append(path)

        if physical_paths_to_delete:
            self._storage_provider.delete_objects(physical_paths_to_delete)

        for path in paths:
            virtual_path = path
            if self._metadata_provider and virtual_path in metadata_paths_to_remove:
                with self._metadata_provider_lock or contextlib.nullcontext():
                    self._metadata_provider.remove_file(virtual_path)
            if self._is_cache_enabled():
                if self._cache_manager is None:
                    raise RuntimeError("Cache manager is not initialized")
                self._cache_manager.delete(virtual_path)
            if self._replica_manager:
                self._replica_manager.delete_from_replicas(virtual_path)

    def glob(
        self,
        pattern: str,
        include_url_prefix: bool = False,
        attribute_filter_expression: str | None = None,
    ) -> list[str]:
        """
        Matches and retrieves a list of object keys in the storage provider that match the specified pattern.

        :param pattern: The pattern to match object keys against, supporting wildcards (e.g., ``*.txt``).
        :param include_url_prefix: Whether to include the URL prefix ``msc://profile`` in the result.
        :param attribute_filter_expression: The attribute filter expression to apply to the result.
        :return: A list of object paths that match the specified pattern.
        """
        self._ensure_current_process()
        if self._metadata_provider:
            results = self._metadata_provider.glob(pattern, attribute_filter_expression)
        else:
            results = self._storage_provider.glob(pattern, attribute_filter_expression)

        if include_url_prefix:
            results = [self.url(path) for path in results]

        return results

    def _resolve_single_file(
        self,
        path: str,
        start_after: str | None,
        end_at: str | None,
        include_url_prefix: bool,
        pattern_matcher: PatternMatcher | None,
    ) -> tuple[ObjectMetadata | None, str | None]:
        """
        Resolve whether ``path`` should be handled as a single-file listing result.

        :param path: Candidate file path or directory prefix to resolve.
        :param start_after: Exclusive lower bound for file key filtering.
        :param end_at: Inclusive upper bound for file key filtering.
        :param include_url_prefix: Whether to prefix returned keys with ``msc://profile``.
        :param pattern_matcher: Optional include/exclude matcher for file keys.
        :return: A tuple of ``(single_file, normalized_path)``. Returns file metadata and
                 the original path when ``path`` resolves to a file that passes filters;
                 returns ``(None, normalized_directory_path)`` when the caller should
                 continue with directory listing; returns ``(None, None)`` when filtering
                 excludes the single-file candidate and listing should stop.
        """
        if not path:
            return None, path

        if self._is_posix_file_storage_provider() and not self._metadata_provider:
            provider = cast(PosixFileStorageProvider, self._storage_provider)
            normalized_path = path.rstrip("/") or path
            physical_path = provider._prepend_base_path(normalized_path)
            if os.path.islink(physical_path):
                return None, normalized_path

        if self.is_file(path):
            if pattern_matcher and not pattern_matcher.should_include_file(path):
                return None, None

            try:
                object_metadata = self.info(path)
                if start_after and object_metadata.key <= start_after:
                    return None, None
                if end_at and object_metadata.key > end_at:
                    return None, None
                if include_url_prefix:
                    object_metadata = self._with_url_prefix(object_metadata)
                return object_metadata, path
            except FileNotFoundError:
                pass
        if self._config.read_only and path.endswith("/"):
            return None, path
        return None, path.rstrip("/") + "/"

    def _with_url_prefix(self, obj: ObjectMetadata) -> ObjectMetadata:
        # Return a copy: listed objects may be owned by the metadata provider and must not be mutated.
        if self.is_default_profile():
            return obj.replace(key=str(PurePosixPath("/") / obj.key))
        return obj.replace(key=self.url(obj.key))

    def _filter_and_decorate(
        self,
        objects: Iterator[ObjectMetadata],
        include_url_prefix: bool,
        pattern_matcher: PatternMatcher | None,
    ) -> Iterator[ObjectMetadata]:
        for obj in self._process_local_listing(objects):
            if pattern_matcher and not pattern_matcher.should_include_file(obj.key):
                continue
            if include_url_prefix:
                obj = self._with_url_prefix(obj)
            yield obj

    def list_recursive(
        self,
        path: str = "",
        start_after: str | None = None,
        end_at: str | None = None,
        max_workers: int = 32,
        look_ahead: int = 2,
        include_url_prefix: bool = False,
        patterns: PatternList | None = None,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
    ) -> Iterator[ObjectMetadata]:
        """
        List files recursively in the storage provider under the specified path.

        :param path: The directory or file path to list objects under. This should be a
                    complete filesystem path (e.g., "my-bucket/documents/" or "data/2024/").
        :param start_after: The key to start after (i.e. exclusive). An object with this key doesn't have to exist.
        :param end_at: The key to end at (i.e. inclusive). An object with this key doesn't have to exist.
        :param max_workers: Maximum concurrent workers for provider-level recursive listing.
        :param look_ahead: Prefixes to buffer per worker for provider-level recursive listing.
        :param include_url_prefix: Whether to include the URL prefix ``msc://profile`` in the result.
        :param patterns: PatternList for include/exclude filtering. If None, all files are included.
        :param symlink_handling: How to handle symbolic links during listing. Only applicable for POSIX file storage providers.
        :return: An iterator over ObjectMetadata for matching files.
        """
        self._ensure_current_process()
        pattern_matcher = PatternMatcher(patterns) if patterns else None

        single_file, effective_path = self._resolve_single_file(
            path, start_after, end_at, include_url_prefix, pattern_matcher
        )
        if single_file is not None:
            yield single_file
            return
        if effective_path is None:
            return

        if self._metadata_provider:
            objects = self._metadata_provider.list_objects(
                effective_path,
                start_after=start_after,
                end_at=end_at,
                include_directories=False,
            )
        else:
            objects = self._storage_provider.list_objects_recursive(
                effective_path,
                start_after=start_after,
                end_at=end_at,
                max_workers=max_workers,
                look_ahead=look_ahead,
                symlink_handling=symlink_handling,
            )

        yield from self._filter_and_decorate(objects, include_url_prefix, pattern_matcher)

    def open(
        self,
        path: str,
        mode: str = "rb",
        buffering: int = -1,
        encoding: str | None = None,
        disable_read_cache: bool = False,
        memory_load_limit: int = MEMORY_LOAD_LIMIT,
        atomic: bool = True,
        check_source_version: SourceVersionCheckMode = SourceVersionCheckMode.INHERIT,
        attributes: dict[str, Any] | None = None,
        prefetch_file: bool | None = None,
        writer_options: StreamingWriterOptions | None = None,
        *,
        errors: str | None = None,
        newline: str | None = None,
    ) -> PosixFile | ObjectFile:
        """
        Open a file for reading or writing.

        :param path: The logical path of the object to open.
        :param mode: The file mode. Supported modes: "r", "rb", "w", "wb", "a", "ab".
        :param buffering: The buffering mode. Only applies to PosixFile.
        :param encoding: The encoding to use for text files.
        :param disable_read_cache: When set to ``True``, disables caching for file content.
            This parameter is only applicable to ObjectFile when the mode is "r" or "rb".
        :param memory_load_limit: Size limit in bytes for loading files into memory. Defaults to 512MB.
            This parameter is only applicable to ObjectFile when the mode is "r" or "rb". Defaults to 512MB.
        :param atomic: When set to ``True``, file will be written atomically (rename upon close).
            This parameter is only applicable to PosixFile in write mode.
        :param check_source_version: Whether to check the source version of cached objects.
        :param attributes: Attributes to add to the file.
            This parameter is only applicable when the mode is "w" or "wb" or "a" or "ab". Defaults to None.
        :param prefetch_file: Whether to prefetch the file content.
            This parameter is only applicable to ObjectFile when the mode is "r" or "rb".
            If None, inherits from cache configuration.
        :param writer_options: Stream the object through a bounded multipart upload instead of buffering it in memory.
            Only valid with mode ``"wb"`` on a storage provider that supports streaming writes.
        :param errors: How to handle encoding and decoding errors in text mode.
        :param newline: Controls line endings when reading and writing text, as in Python's ``open``.
        :return: A file-like object (PosixFile or ObjectFile) for the specified path.
        :raises FileNotFoundError: If the file does not exist (read mode).
        :raises ValueError: If ``writer_options`` is set with a mode other than ``"wb"``.
        :raises NotImplementedError: If ``writer_options`` is set and the storage provider does not support streaming writes.
        """
        self._ensure_open_mode(mode)
        if "b" in mode and (errors is not None or newline is not None):
            raise ValueError("Binary mode does not accept errors or newline.")
        if newline not in (None, "", "\n", "\r", "\r\n"):
            raise ValueError(f"Invalid newline value {newline!r}.")
        if writer_options is not None and mode != "wb":
            raise ValueError(f'writer_options requires mode "wb", got {mode!r}.')
        self._ensure_current_process()
        if self._is_posix_file_storage_provider():
            if writer_options is not None:
                raise NotImplementedError("Streaming writes are not supported by POSIX file storage providers.")
            return PosixFile(
                self,
                path=path,
                mode=mode,
                buffering=buffering,
                encoding=encoding,
                errors=errors,
                newline=newline,
                atomic=atomic,
                attributes=attributes,
            )
        else:
            if atomic is False:
                logger.warning("Non-atomic writes are not supported for object storage providers.")

            return ObjectFile(
                self,
                remote_path=path,
                mode=mode,
                encoding=encoding,
                errors=errors,
                newline=newline,
                disable_read_cache=disable_read_cache,
                memory_load_limit=memory_load_limit,
                check_source_version=check_source_version,
                attributes=attributes,
                prefetch_file=prefetch_file,
                streaming_writer=(
                    self._open_streaming_writer(path, attributes, writer_options)
                    if writer_options is not None
                    else None
                ),
            )

    def get_posix_path(self, path: str) -> str | None:
        """
        Returns the physical POSIX filesystem path for POSIX storage providers.

        :param path: The path to resolve (may be a symlink or virtual path).
        :return: Physical POSIX filesystem path if POSIX storage, None otherwise.
        """
        self._ensure_current_process()
        if not self._is_posix_file_storage_provider():
            return None

        self._ensure_path_export_allowed()
        realpath = self._metadata_provider.realpath(path).physical_path if self._metadata_provider else path
        return cast(PosixFileStorageProvider, self._storage_provider)._prepend_base_path(realpath)

    def _list_skipped_by_delete(self, path: str) -> dict[str, str]:
        """
        Map the keys that a listing with ``SymlinkHandling.SKIP`` leaves out to their physical paths.

        These are the symlinks, also broken ones, and all files if the path is a base path that is a symlink.
        Empty for storage other than POSIX and with a metadata provider.
        """
        if self._metadata_provider or not self._is_posix_file_storage_provider():
            return {}
        provider = cast(PosixFileStorageProvider, self._storage_provider)
        root = provider._prepend_base_path(path).rstrip("/")
        base_path = provider._prepend_base_path("")
        root_is_symlink = os.path.islink(root)
        if root_is_symlink and root != base_path.rstrip("/"):
            return {path.rstrip("/"): root}
        return {
            os.path.relpath(full_path, base_path): full_path
            for directory, directories, files in os.walk(root)
            for full_path in (os.path.join(directory, name) for name in directories + files)
            if os.path.islink(full_path) or (root_is_symlink and not os.path.isdir(full_path))
        }

    def _is_broken_symlink(self, path: str) -> bool:
        """Whether the path is a symlink to a missing target, on POSIX storage without a metadata provider."""
        if self._metadata_provider or not self._is_posix_file_storage_provider():
            return False
        physical_path = cast(PosixFileStorageProvider, self._storage_provider)._prepend_base_path(path)
        return os.path.islink(physical_path) and not os.path.exists(physical_path)

    def is_file(self, path: str) -> bool:
        """
        Checks whether the specified path points to a file (rather than a folder or directory).

        :param path: The logical path to check.
        :return: ``True`` if the key points to a file, ``False`` otherwise.
        """
        self._ensure_current_process()
        if self._metadata_provider:
            resolved = self._metadata_provider.realpath(path)
            return resolved.exists

        return self._storage_provider.is_file(path)

    def commit_metadata(self, prefix: str | None = None) -> None:
        """
        Commits any pending updates to the metadata provider. No-op if not using a metadata provider.

        :param prefix: If provided, scans the prefix to find files to commit.
        """
        self._ensure_writable()
        if self._metadata_provider:
            with self._metadata_provider_lock or contextlib.nullcontext():
                if prefix:
                    base_resolved = self._metadata_provider.generate_physical_path("")
                    physical_base = base_resolved.physical_path

                    prefix_resolved = self._metadata_provider.generate_physical_path(prefix)
                    physical_prefix = prefix_resolved.physical_path

                    for obj in self._storage_provider.list_objects(physical_prefix):
                        virtual_path = obj.key[len(physical_base) :].lstrip("/")
                        self._metadata_provider.add_file(virtual_path, obj)
                self._metadata_provider.commit_updates()

    def is_empty(self, path: str) -> bool:
        """
        Check whether the specified path is empty. A path is considered empty if there are no
        objects whose keys start with the given path as a prefix.

        :param path: The logical path to check (typically a directory or folder prefix).
        :return: ``True`` if no objects exist under the specified path prefix, ``False`` otherwise.
        """
        self._ensure_current_process()
        if self._metadata_provider:
            objects = self._metadata_provider.list_objects(path)
        else:
            objects = self._storage_provider.list_objects(path)

        try:
            return next(objects) is None
        except StopIteration:
            pass

        return True

    def sync_from(
        self,
        source_client: AbstractStorageClient,
        source_path: str = "",
        target_path: str = "",
        delete_unmatched_files: bool = False,
        description: str = "Syncing",
        num_worker_processes: int | None = None,
        execution_mode: ExecutionMode = ExecutionMode.LOCAL,
        patterns: PatternList | None = None,
        preserve_source_attributes: bool = False,
        source_files: list[str] | None = None,
        ignore_hidden: bool = True,
        commit_metadata: bool = True,
        dryrun: bool = False,
        dryrun_output_path: str | None = None,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
    ) -> SyncResult:
        """
        Syncs files from the source storage client to "path/".

        :param source_client: The source storage client.
        :param source_path: The logical path to sync from.
        :param target_path: The logical path to sync to.
        :param delete_unmatched_files: Whether to delete files at the target that are not present at the source.
        :param description: Description of sync process for logging purposes.
        :param num_worker_processes: The number of worker processes to use.
        :param execution_mode: The execution mode to use. Currently supports "local" and "ray".
        :param patterns: PatternList for include/exclude filtering. If None, all files are included.
            Cannot be used together with source_files.
        :param preserve_source_attributes: Whether to preserve source file metadata attributes during synchronization.
            When ``False`` (default), only file content is copied. When ``True``, custom metadata attributes are also preserved.

            .. warning::
                **Performance Impact**: When enabled without a ``metadata_provider`` configured, this will make a HEAD
                request for each object to retrieve attributes, which can significantly impact performance on large-scale
                sync operations. For production use at scale, configure a ``metadata_provider`` in your storage profile.

        :param source_files: Optional list of file paths (relative to source_path) to sync. When provided, only these
            specific files will be synced, skipping enumeration of the source path. Cannot be used together with patterns.
        :param ignore_hidden: Whether to ignore hidden files and directories. Default is ``True``.
        :param commit_metadata: When ``True`` (default), calls :py:meth:`StorageClient.commit_metadata` after sync completes.
            Set to ``False`` to skip the commit, allowing batching of multiple sync operations before committing manually.
        :param dryrun: If ``True``, only enumerate and compare objects without performing any copy/delete operations.
            The returned :py:class:`SyncResult` will include a :py:class:`DryrunResult` with paths to JSONL files.
        :param dryrun_output_path: Directory to write dryrun JSONL files into. If ``None`` (default), a temporary
            directory is created automatically. Ignored when ``dryrun`` is ``False``.
        :param symlink_handling: How to handle symbolic links during sync.
            :py:attr:`SymlinkHandling.FOLLOW` (default) dereferences symlinks and copies the target's bytes.
            :py:attr:`SymlinkHandling.SKIP` excludes symlinks from the sync.
            :py:attr:`SymlinkHandling.PRESERVE` recreates symlinks on the target via :py:meth:`make_symlink`
            instead of copying bytes (required for round-trip preservation of symlinks).
        :raises ValueError: If both source_files and patterns are provided.
        :raises RuntimeError: If errors occur during sync operations. The sync will stop on first error (fail-fast).
        """
        self._ensure_writable()
        if source_files and patterns:
            raise ValueError("Cannot specify both 'source_files' and 'patterns'. Please use only one filtering method.")

        pattern_matcher = PatternMatcher(patterns) if patterns else None

        # Disable the replica manager during sync
        if not isinstance(source_client, NullStorageClient) and source_client._replica_manager:
            # Import here to avoid circular dependency
            from .client import StorageClient as StorageClientFacade

            source_client = StorageClientFacade(source_client._config)
            source_client._replica_manager = None

        m = SyncManager(source_client, source_path, self, target_path)
        batch_size = int(os.environ.get("MSC_SYNC_BATCH_SIZE", DEFAULT_SYNC_BATCH_SIZE))

        return m.sync_objects(
            execution_mode=execution_mode,
            description=description,
            num_worker_processes=num_worker_processes,
            delete_unmatched_files=delete_unmatched_files,
            pattern_matcher=pattern_matcher,
            preserve_source_attributes=preserve_source_attributes,
            symlink_handling=symlink_handling,
            source_files=source_files,
            ignore_hidden=ignore_hidden,
            commit_metadata=commit_metadata,
            batch_size=batch_size,
            dryrun=dryrun,
            dryrun_output_path=dryrun_output_path,
        )

    def sync_replicas(
        self,
        source_path: str,
        replica_indices: Sequence[int] | None = None,
        delete_unmatched_files: bool = False,
        description: str = "Syncing replica",
        num_worker_processes: int | None = None,
        execution_mode: ExecutionMode = ExecutionMode.LOCAL,
        patterns: PatternList | None = None,
        ignore_hidden: bool = True,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
    ) -> None:
        """
        Sync files from this client to its replica storage clients.

        :param source_path: The logical path to sync from.
        :param replica_indices: Specific replica indices to sync to (0-indexed). If None, syncs to all writable replicas.
            Read-only replicas are skipped by default; explicitly selecting one raises ``ValueError``.
        :param delete_unmatched_files: When set to ``True``, delete files in replicas that don't exist in source.
        :param description: Description of sync process for logging purposes.
        :param num_worker_processes: Number of worker processes for parallel sync.
        :param execution_mode: Execution mode (LOCAL or REMOTE).
        :param patterns: PatternList for include/exclude filtering. If None, all files are included.
        :param ignore_hidden: When set to ``True``, ignore hidden files (starting with '.'). Defaults to ``True``.
        :param symlink_handling: How to handle symbolic links during sync.
            :py:attr:`SymlinkHandling.FOLLOW` (default) dereferences symlinks and copies the target's bytes.
            :py:attr:`SymlinkHandling.SKIP` excludes symlinks from the sync.
            :py:attr:`SymlinkHandling.PRESERVE` recreates symlinks on each replica via
            :py:meth:`make_symlink` instead of copying bytes.
        """
        self._ensure_writable()
        if not self._replicas:
            logger.warning(
                "No replicas found in profile '%s'. Add a 'replicas' section to your profile configuration to enable "
                "secondary storage locations for redundancy and performance.",
                self._config.profile,
            )
            return

        if replica_indices:
            try:
                replicas = [self._replicas[i] for i in replica_indices]
            except IndexError as e:
                raise ValueError(f"Replica index out of range: {replica_indices}") from e
            for index, replica in zip(replica_indices, replicas):
                if replica not in self._writable_replicas:
                    raise ValueError(f"Replica index {index} ('{replica.profile}') is read-only and cannot be synced")
        else:
            replicas = self._writable_replicas

        if not replicas:
            logger.warning("No writable replicas configured for profile '%s'; sync skipped", self._config.profile)
            return

        # Disable the replica manager during sync
        if self._replica_manager:
            # Import here to avoid circular dependency
            from .client import StorageClient as StorageClientFacade

            source_client = StorageClientFacade(self._config)
            source_client._replica_manager = None
        else:
            source_client = self

        for replica in replicas:
            replica.sync_from(
                source_client,
                source_path,
                source_path,
                delete_unmatched_files=delete_unmatched_files,
                description=f"{description} ({replica.profile})",
                num_worker_processes=num_worker_processes,
                execution_mode=execution_mode,
                patterns=patterns,
                ignore_hidden=ignore_hidden,
                symlink_handling=symlink_handling,
            )

    def list(
        self,
        path: str = "",
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        include_url_prefix: bool = False,
        attribute_filter_expression: str | None = None,
        show_attributes: bool = False,
        patterns: PatternList | None = None,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
    ) -> Iterator[ObjectMetadata]:
        """
        List objects in the storage provider under the specified path.

        :param path: The directory or file path to list objects under. This should be a
                    complete filesystem path (e.g., "my-bucket/documents/" or "data/2024/").
        :param start_after: The key to start after (i.e. exclusive). An object with this key doesn't have to exist.
        :param end_at: The key to end at (i.e. inclusive). An object with this key doesn't have to exist.
        :param include_directories: Whether to include directories in the result. When ``True``, directories are returned alongside objects.
        :param include_url_prefix: Whether to include the URL prefix ``msc://profile`` in the result.
        :param attribute_filter_expression: The attribute filter expression to apply to the result.
        :param show_attributes: Whether to return attributes in the result. WARNING: Depending on implementation, there may be a performance impact if this is set to ``True``.
        :param patterns: PatternList for include/exclude filtering. If None, all files are included.
        :param symlink_handling: How to handle symbolic links during listing. Only applicable for POSIX file storage providers.
        :return: An iterator over ObjectMetadata for matching objects.
        """
        self._ensure_current_process()
        pattern_matcher = PatternMatcher(patterns) if patterns else None

        single_file, effective_path = self._resolve_single_file(
            path, start_after, end_at, include_url_prefix, pattern_matcher
        )
        if single_file is not None:
            evaluator = (
                create_attribute_filter_evaluator(attribute_filter_expression) if attribute_filter_expression else None
            )
            if matches_attribute_filter_expression(single_file, evaluator):
                yield single_file
            return
        if effective_path is None:
            return

        if self._metadata_provider:
            objects = self._metadata_provider.list_objects(
                effective_path,
                start_after=start_after,
                end_at=end_at,
                include_directories=include_directories,
                attribute_filter_expression=attribute_filter_expression,
                show_attributes=show_attributes,
            )
        else:
            objects = self._storage_provider.list_objects(
                effective_path,
                start_after=start_after,
                end_at=end_at,
                include_directories=include_directories,
                attribute_filter_expression=attribute_filter_expression,
                show_attributes=show_attributes,
                symlink_handling=symlink_handling,
            )

        yield from self._filter_and_decorate(objects, include_url_prefix, pattern_matcher)

    def generate_presigned_url(
        self,
        path: str,
        *,
        method: str = "GET",
        signer_type: SignerType | None = None,
        signer_options: dict[str, Any] | None = None,
    ) -> str:
        self._ensure_signing_method(method)
        self._ensure_current_process()
        if self._metadata_provider:
            if method.upper() not in ("GET", "HEAD"):
                raise ValueError(
                    f"Presigned {method.upper()} URLs are not supported when a metadata provider is configured; "
                    "uploads through such a URL would bypass the metadata provider."
                )
            path = self._resolve_read_path(path)
        return self._storage_provider.generate_presigned_url(
            path, method=method, signer_type=signer_type, signer_options=signer_options
        )
