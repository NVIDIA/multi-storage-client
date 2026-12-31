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

import logging
from collections.abc import Iterator, Sequence
from typing import IO, Any

from ..config import StorageClientConfig
from ..constants import MEMORY_LOAD_LIMIT
from ..file import ObjectFile, PosixFile
from ..types import (
    BatchTransferCallback,
    ExecutionMode,
    MetadataProvider,
    ObjectMetadata,
    PatternList,
    Range,
    SignerType,
    SourceVersionCheckMode,
    StorageProvider,
    StreamingWriterOptions,
    SuffixRange,
    SymlinkHandling,
    SyncResult,
)
from ..utils import _invoke_batch_transfer
from .composite import CompositeStorageClient
from .single import SingleStorageClient
from .types import AbstractStorageClient

logger = logging.getLogger(__name__)


class StorageClient(AbstractStorageClient):
    """
    Unified storage client facade.

    Automatically delegates to:
    - SingleStorageClient: For single-backend configurations (full read/write)
    - CompositeStorageClient: For multi-backend configurations (read-only)
    """

    _delegate: SingleStorageClient | CompositeStorageClient

    def __init__(self, config: StorageClientConfig):
        if config.storage_provider_profiles:
            self._delegate = CompositeStorageClient(config)
            logger.debug(f"StorageClient '{config.profile}' using CompositeStorageClient (read-only)")
        else:
            self._delegate = SingleStorageClient(config)
            logger.debug(f"StorageClient '{config.profile}' using SingleStorageClient")

        usage_config = config._usage_config
        if usage_config and (endpoint := usage_config.get("endpoint")):
            from ..telemetry.usage import usage_reporter

            usage_reporter.schedule(endpoint=endpoint, labels=usage_config.get("labels"))

    def _ensure_current_process(self) -> None:
        self._delegate._ensure_current_process()

    @property
    def delegate(self) -> SingleStorageClient | CompositeStorageClient:
        """
        Access to underlying delegate storage client.

        :return: SingleStorageClient or CompositeStorageClient.
        """
        self._ensure_current_process()
        return self._delegate

    @property
    def _config(self) -> StorageClientConfig:  # type: ignore[ty:incompatible-property-override]
        """
        :return: The configuration for the underlying storage client.
        """
        return self._delegate._config

    @property
    def _storage_provider(self) -> StorageProvider | None:
        """
        :return: The storage provider for the underlying storage client. None for CompositeStorageClient.
        """
        return self._delegate._storage_provider

    @_storage_provider.setter
    def _storage_provider(self, value: StorageProvider | None) -> None:
        """Allow mutation of storage provider for testing purposes."""
        if isinstance(self._delegate, SingleStorageClient) and value is not None:
            self._delegate._storage_provider = value

    @property
    def _metadata_provider(self) -> MetadataProvider | None:
        """
        :return: The metadata provider for the underlying storage client.
        """
        return self._delegate._metadata_provider

    @_metadata_provider.setter
    def _metadata_provider(self, value: MetadataProvider | None) -> None:
        """Allow mutation of metadata provider for DSS compatibility."""
        if isinstance(self._delegate, CompositeStorageClient):
            if value is None:
                raise ValueError("CompositeStorageClient requires a metadata_provider for routing decisions.")
            self._delegate._metadata_provider = value
        else:
            self._delegate._metadata_provider = value

    @property
    def _metadata_provider_lock(self):
        """
        Access to metadata provider lock for DSS compatibility.

        :return: The lock for the metadata provider.
        """
        return self._delegate._metadata_provider_lock

    @_metadata_provider_lock.setter
    def _metadata_provider_lock(self, value):
        """Allow mutation of metadata provider lock for DSS compatibility."""
        self._delegate._metadata_provider_lock = value

    @property
    def _credentials_provider(self):  # type: ignore[ty:incompatible-property-override]
        """
        :return: The credentials provider for the underlying storage client.
        """
        return self._delegate._credentials_provider

    @property
    def _retry_config(self):  # type: ignore[ty:incompatible-property-override]
        """
        :return: The retry configuration for the underlying storage client.
        """
        return self._delegate._retry_config

    @property
    def _cache_manager(self):  # type: ignore[ty:incompatible-property-override]
        """
        :return: The cache manager for the underlying storage client.
        """
        return self._delegate._cache_manager

    @property
    def _replica_manager(self):
        """
        :return: The replica manager for the underlying storage client.
        """
        return self._delegate._replica_manager

    @_replica_manager.setter
    def _replica_manager(self, value):
        """
        Allow mutation of replica manager for testing purposes.

        :param value: The new replica manager.
        """
        if isinstance(self._delegate, SingleStorageClient):
            self._delegate._replica_manager = value

    @property
    def profile(self) -> str:
        """
        :return: The profile name of the storage client.
        """
        return self._delegate.profile

    @property
    def replicas(self) -> list[AbstractStorageClient]:
        """
        Resolver-backed clients read replicas through their logical inventory and keep the backend handles private.

        :return: List of exposed replica storage clients, sorted by read priority.
        """
        return self._delegate.replicas

    def is_default_profile(self) -> bool:
        """
        :return: ``True`` if the storage client is using the default profile, ``False`` otherwise.
        """
        return self._delegate.is_default_profile()

    def _is_rust_client_enabled(self) -> bool:
        """
        :return: ``True`` if the storage provider is using the Rust client, ``False`` otherwise.
        """
        return self._delegate._is_rust_client_enabled()

    def _is_posix_file_storage_provider(self) -> bool:
        """
        :return: ``True`` if the storage client is using a POSIX file storage provider, ``False`` otherwise.
        """
        return self._delegate._is_posix_file_storage_provider()

    def get_posix_path(self, path: str) -> str | None:
        """
        Returns the physical POSIX filesystem path for POSIX storage providers.

        :param path: The path to resolve (may be a symlink or virtual path).
        :return: Physical POSIX filesystem path if POSIX storage, None otherwise.
        :raises PermissionError: If a read-only reference uses POSIX storage.
        """
        return self._delegate.get_posix_path(path)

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
        return self._delegate.read(path, byte_range, check_source_version)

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
        :raises NotImplementedError: If the operation is not supported (e.g., write on CompositeStorageClient).
        """
        return self._delegate.open(
            path,
            mode=mode,
            buffering=buffering,
            encoding=encoding,
            errors=errors,
            newline=newline,
            disable_read_cache=disable_read_cache,
            memory_load_limit=memory_load_limit,
            atomic=atomic,
            check_source_version=check_source_version,
            attributes=attributes,
            prefetch_file=prefetch_file,
            writer_options=writer_options,
        )

    def download_file(self, remote_path: str, local_path: str | IO, metadata: ObjectMetadata | None = None) -> None:
        """
        Download a remote file to a local path or file-like object.

        :param remote_path: The logical path of the remote file to download.
        :param local_path: The local file path or file-like object to write to.
        :param metadata: Optional metadata for this object, as returned by :py:meth:`info`, to avoid a provider lookup.
        :raises FileNotFoundError: If the remote file does not exist.
        :raises PermissionError: If the provider reports denied read access.
        :raises multistorageclient.types.RetryableError: If a retryable transfer failure remains after configured retries.
        """
        return self._delegate.download_file(remote_path, local_path, metadata)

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
        return _invoke_batch_transfer(
            self._delegate.download_files,
            remote_paths,
            local_paths,
            metadata,
            max_workers,
            transfer_callback=transfer_callback,
        )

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
        return self._delegate.glob(pattern, include_url_prefix, attribute_filter_expression)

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
        return self._delegate.list_recursive(
            path=path,
            start_after=start_after,
            end_at=end_at,
            max_workers=max_workers,
            look_ahead=look_ahead,
            include_url_prefix=include_url_prefix,
            patterns=patterns,
            symlink_handling=symlink_handling,
        )

    def is_file(self, path: str) -> bool:
        """
        Checks whether the specified path points to a file (rather than a folder or directory).

        :param path: The logical path to check.
        :return: ``True`` if the key points to a file, ``False`` otherwise.
        """
        return self._delegate.is_file(path)

    def is_empty(self, path: str) -> bool:
        """
        Check whether the specified path is empty. A path is considered empty if there are no
        objects whose keys start with the given path as a prefix.

        :param path: The logical path to check (typically a directory or folder prefix).
        :return: ``True`` if no objects exist under the specified path prefix, ``False`` otherwise.
        """
        return self._delegate.is_empty(path)

    def info(self, path: str, strict: bool = True) -> ObjectMetadata:
        """
        Get metadata for a file at the specified path.

        :param path: The logical path of the object.
        :param strict: When ``True``, only return committed metadata. When ``False``, include pending changes.
        :return: ObjectMetadata containing file information (size, last modified, etc.).
        :raises FileNotFoundError: If the file at the specified path does not exist.
        """
        return self._delegate.info(path, strict)

    def write(
        self,
        path: str,
        body: bytes,
        attributes: dict[str, Any] | None = None,
    ) -> None:
        """
        Write bytes to a file at the specified path.

        :param path: The logical path where the object will be written.
        :param body: The content to write as bytes.
        :param attributes: Optional attributes to add to the file.
        :raises NotImplementedError: If write operations are not supported (e.g., CompositeStorageClient).
        """
        return self._delegate.write(path, body, attributes)

    def delete(self, path: str, recursive: bool = False) -> None:
        """
        Delete a file or directory at the specified path.

        :param path: The logical path of the object to delete.
        :param recursive: When True, delete directory and all its contents recursively.
        :raises FileNotFoundError: If the file or directory does not exist.
        :raises NotImplementedError: If delete operations are not supported (e.g., CompositeStorageClient).
        """
        return self._delegate.delete(path, recursive)

    def delete_many(self, paths: Sequence[str]) -> None:
        """
        Delete multiple files at the specified paths. Only files are supported; directories are not deleted.
        Paths that do not exist are treated as successful no-ops.

        :param paths: List of logical paths of the files to delete.
        :raises NotImplementedError: If delete operations are not supported (e.g., CompositeStorageClient).
        """
        return self._delegate.delete_many(paths)

    def copy(self, src_path: str, dest_path: str) -> None:
        """
        Copy a file from source path to destination path.

        :param src_path: The logical path of the source object.
        :param dest_path: The logical path where the object will be copied to.
        :raises FileNotFoundError: If the source file does not exist.
        :raises NotImplementedError: If copy operations are not supported (e.g., CompositeStorageClient).
        """
        return self._delegate.copy(src_path, dest_path)

    def make_symlink(self, path: str, target: str) -> None:
        """
        Creates a symbolic link at ``path`` pointing to ``target``.

        On POSIX backends this creates a native OS symlink with a relative target path.
        On object-store backends this creates a zero-byte marker object with the target
        stored in user metadata.

        :param path: The logical path where the symlink will be created.
        :param target: The logical key that the symlink points to.
        :raises NotImplementedError: If symlink creation is not supported.
        """
        return self._delegate.make_symlink(path, target)

    def upload_file(
        self,
        remote_path: str,
        local_path: str | IO,
        attributes: dict[str, Any] | None = None,
    ) -> None:
        """
        Upload a local file to remote storage.

        :param remote_path: The logical path where the file will be uploaded.
        :param local_path: The local file path or file-like object to upload.
        :param attributes: Optional attributes to add to the file.
        :raises FileNotFoundError: If the local file does not exist.
        :raises NotImplementedError: If upload operations are not supported (e.g., CompositeStorageClient).
        """
        return self._delegate.upload_file(remote_path, local_path, attributes)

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
        :raises NotImplementedError: If upload operations are not supported (e.g., CompositeStorageClient).
        """
        return _invoke_batch_transfer(
            self._delegate.upload_files,
            remote_paths,
            local_paths,
            attributes,
            max_workers,
            transfer_callback=transfer_callback,
        )

    def commit_metadata(self, prefix: str | None = None) -> None:
        """
        Commits any pending updates to the metadata provider. No-op if not using a metadata provider.

        :param prefix: If provided, scans the prefix to find files to commit.
        """
        return self._delegate.commit_metadata(prefix)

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
        fail_fast: bool = False,
    ) -> SyncResult:
        """
        Syncs files from the source storage client to "path/".

        :param source_client: The source storage client.
        :param source_path: The logical path to sync from.
        :param target_path: The logical path to sync to.
        :param delete_unmatched_files: Whether to delete files at the target that are not present at the source.
        :param fail_fast: Raise recoverable POSIX source listing errors. Always enabled for ``delete_unmatched_files``.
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
        :raises NotImplementedError: If sync operations are not supported (e.g., CompositeStorageClient as target).
        """
        return self._delegate.sync_from(
            source_client,
            source_path,
            target_path,
            delete_unmatched_files,
            description,
            num_worker_processes,
            execution_mode,
            patterns,
            preserve_source_attributes,
            source_files,
            ignore_hidden,
            commit_metadata,
            dryrun,
            dryrun_output_path,
            symlink_handling,
            fail_fast=fail_fast,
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
        fail_fast: bool = False,
    ) -> None:
        """
        Sync files from this client to its replica storage clients.

        :param source_path: The logical path to sync from.
        :param replica_indices: Specific replica indices to sync to (0-indexed). If None, syncs to all replicas.
        :param delete_unmatched_files: When set to ``True``, delete files in replicas that don't exist in source.
        :param fail_fast: Raise recoverable POSIX source listing errors. Always enabled for ``delete_unmatched_files``.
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
        return self._delegate.sync_replicas(
            source_path,
            replica_indices,
            delete_unmatched_files,
            description,
            num_worker_processes,
            execution_mode,
            patterns,
            ignore_hidden,
            symlink_handling,
            fail_fast=fail_fast,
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
        return self._delegate.list(
            path,
            start_after,
            end_at,
            include_directories,
            include_url_prefix,
            attribute_filter_expression,
            show_attributes,
            patterns=patterns,
            symlink_handling=symlink_handling,
        )

    def generate_presigned_url(
        self,
        path: str,
        *,
        method: str = "GET",
        signer_type: SignerType | None = None,
        signer_options: dict[str, Any] | None = None,
    ) -> str:
        """
        Generate a pre-signed URL granting temporary access to the object at *path*.

        :param path: The logical path of the object.
        :param method: The HTTP method the URL should authorise (e.g. ``"GET"``, ``"PUT"``).
        :param signer_type: The signing backend to use. ``None`` means the provider's native signer.
        :param signer_options: Backend-specific options forwarded to the signer.
        :return: A pre-signed URL string.
        :raises NotImplementedError: If the underlying storage provider does not support presigned URLs.
        """
        return self._delegate.generate_presigned_url(
            path, method=method, signer_type=signer_type, signer_options=signer_options
        )

    def __getstate__(self) -> dict[str, Any]:
        """Support for pickling (forward to delegate)."""
        return self._delegate.__getstate__()

    def __setstate__(self, state: dict[str, Any]) -> None:
        """Support for unpickling - reconstruct the delegate."""
        config = state["_config"]

        if config.storage_provider_profiles:
            self._delegate = CompositeStorageClient.__new__(CompositeStorageClient)
            self._delegate.__setstate__(state)
        else:
            self._delegate = SingleStorageClient.__new__(SingleStorageClient)
            self._delegate.__setstate__(state)
