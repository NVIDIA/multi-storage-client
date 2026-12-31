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

"""Internal types for storage client implementations."""

from __future__ import annotations

import builtins
import os
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from typing import IO, TYPE_CHECKING, Any
from urllib.parse import quote

from ..constants import MEMORY_LOAD_LIMIT
from ..types import MSC_PROTOCOL, ExecutionMode, SignerType, SourceVersionCheckMode, SymlinkHandling, SyncResult
from ..utils import join_paths

if TYPE_CHECKING:
    from ..cache import CacheManager
    from ..config import StorageClientConfig
    from ..file import ObjectFile, PosixFile
    from ..types import (
        BatchTransferCallback,
        CredentialsProvider,
        MetadataProvider,
        ObjectMetadata,
        PatternList,
        Range,
        RetryConfig,
        StorageProvider,
        StreamingWriterOptions,
        SuffixRange,
    )


class AbstractStorageClient(ABC):
    """
    Abstract base class for all storage client implementations.

    Defines the contract for storage operations, supporting both single-backend
    (SingleStorageClient) and multi-backend (CompositeStorageClient) configurations.
    """

    _config: StorageClientConfig
    _storage_provider: StorageProvider | None
    _metadata_provider: MetadataProvider | None
    _metadata_provider_lock: Any | None  # threading.Lock
    _credentials_provider: CredentialsProvider | None
    _retry_config: RetryConfig | None
    _cache_manager: CacheManager | None
    _replica_manager: Any | None  # ReplicaManager

    def url(self, path: str = "") -> str:
        """Format a logical key as a reopenable URL, pinned for resolver-created clients."""
        root = self._config.canonical_root_url
        if root is not None:
            return root + quote(path, safe="/")
        return join_paths(f"{MSC_PROTOCOL}{self.profile}", path)

    def _ensure_current_process(self) -> None:
        """Refresh a resolver binding before using providers inherited across fork."""

    def _process_local_listing(self, objects: Iterator[ObjectMetadata]) -> Iterator[ObjectMetadata]:
        owner = self._config._reference_pid
        if owner is None:
            yield from objects
            return
        while owner == os.getpid():
            item = next(objects, None)
            if item is None:
                return
            yield item
        raise PermissionError("A reference listing opened before fork must be restarted in the child.")

    def _ensure_writable(self) -> None:
        if self._config.read_only:
            raise PermissionError("The bound reference is read-only.")

    def _ensure_path_export_allowed(self) -> None:
        if self._config.read_only is True:
            raise PermissionError(
                "A read-only reference cannot expose its backing filesystem path. "
                "Read the open stream or use download_file() to create a local copy."
            )

    def _ensure_open_mode(self, mode: str) -> None:
        if mode not in ("r", "rb", "rt"):
            self._ensure_writable()

    def _ensure_signing_method(self, method: str) -> None:
        if method.upper() not in ("GET", "HEAD"):
            self._ensure_writable()

    @property
    @abstractmethod
    def profile(self) -> str:
        """
        :return: The profile name of the storage client.
        """

    @property
    @abstractmethod
    def replicas(self) -> builtins.list[AbstractStorageClient]:
        """
        :return: List of replica storage clients, sorted by read priority.
        """

    @abstractmethod
    def is_default_profile(self) -> bool:
        """
        :return: ``True`` if the storage client is using the default profile, ``False`` otherwise.
        """

    @abstractmethod
    def _is_rust_client_enabled(self) -> bool:
        """
        :return: ``True`` if the storage provider is using the Rust client, ``False`` otherwise.
        """

    @abstractmethod
    def _is_posix_file_storage_provider(self) -> bool:
        """
        :return: ``True`` if the storage client is using a POSIX file storage provider, ``False`` otherwise.
        """

    @abstractmethod
    def get_posix_path(self, path: str) -> str | None:
        """
        Returns the physical POSIX filesystem path for POSIX storage providers.

        :param path: The path to resolve (may be a symlink or virtual path).
        :return: Physical POSIX filesystem path if POSIX storage, None otherwise.
        """

    @abstractmethod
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

    @abstractmethod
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

    @abstractmethod
    def download_file(self, remote_path: str, local_path: str | IO, metadata: ObjectMetadata | None = None) -> None:
        """
        Download a remote file to a local path or file-like object.

        :param remote_path: The logical path of the remote file to download.
        :param local_path: The local file path or file-like object to write to.
        :param metadata: Optional metadata for this object, as returned by :py:meth:`info`, to avoid a provider lookup.
        :raises FileNotFoundError: If the remote file does not exist.
        """

    @abstractmethod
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

    @abstractmethod
    def glob(
        self,
        pattern: str,
        include_url_prefix: bool = False,
        attribute_filter_expression: str | None = None,
    ) -> builtins.list[str]:
        """
        Matches and retrieves a list of object keys in the storage provider that match the specified pattern.

        :param pattern: The pattern to match object keys against, supporting wildcards (e.g., ``*.txt``).
        :param include_url_prefix: Whether to include the URL prefix ``msc://profile`` in the result.
        :param attribute_filter_expression: The attribute filter expression to apply to the result.
        :return: A list of object paths that match the specified pattern.
        """

    @abstractmethod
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
        List files recursively under the specified path.

        :param path: The directory or file path to list objects under.
        :param start_after: The key to start after (i.e. exclusive). An object with this key doesn't have to exist.
        :param end_at: The key to end at (i.e. inclusive). An object with this key doesn't have to exist.
        :param max_workers: Maximum concurrent workers for provider-level recursive listing.
        :param look_ahead: Prefixes to buffer per worker for provider-level recursive listing.
        :param include_url_prefix: Whether to include the URL prefix ``msc://profile`` in the result.
        :param patterns: PatternList for include/exclude filtering. If None, all files are included.
        :param symlink_handling: How to handle symbolic links during listing.
        :return: An iterator over ObjectMetadata for matching files.
        """

    @abstractmethod
    def is_file(self, path: str) -> bool:
        """
        Checks whether the specified path points to a file (rather than a folder or directory).

        :param path: The logical path to check.
        :return: ``True`` if the key points to a file, ``False`` otherwise.
        """

    @abstractmethod
    def is_empty(self, path: str) -> bool:
        """
        Check whether the specified path is empty. A path is considered empty if there are no
        objects whose keys start with the given path as a prefix.

        :param path: The logical path to check (typically a directory or folder prefix).
        :return: ``True`` if no objects exist under the specified path prefix, ``False`` otherwise.
        """

    @abstractmethod
    def info(self, path: str, strict: bool = True) -> ObjectMetadata:
        """
        Get metadata for a file at the specified path.

        :param path: The logical path of the object.
        :param strict: When ``True``, only return committed metadata. When ``False``, include pending changes.
        :return: ObjectMetadata containing file information (size, last modified, etc.).
        :raises FileNotFoundError: If the file at the specified path does not exist.
        """

    @abstractmethod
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

    @abstractmethod
    def delete(self, path: str, recursive: bool = False) -> None:
        """
        Delete a file or directory at the specified path.

        :param path: The logical path of the object to delete.
        :param recursive: When True, delete directory and all its contents recursively.
        :raises FileNotFoundError: If the file or directory does not exist.
        :raises NotImplementedError: If delete operations are not supported (e.g., CompositeStorageClient).
        """

    @abstractmethod
    def delete_many(self, paths: Sequence[str]) -> None:
        """
        Delete multiple files at the specified paths. Only files are supported; directories are not deleted.
        Paths that do not exist are treated as successful no-ops.

        :param paths: List of logical paths of the files to delete.
        :raises NotImplementedError: If delete operations are not supported (e.g., CompositeStorageClient).
        """

    @abstractmethod
    def copy(self, src_path: str, dest_path: str) -> None:
        """
        Copy a file from source path to destination path.

        :param src_path: The logical path of the source object.
        :param dest_path: The logical path where the object will be copied to.
        :raises FileNotFoundError: If the source file does not exist.
        :raises NotImplementedError: If copy operations are not supported (e.g., CompositeStorageClient).
        """

    @abstractmethod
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

    @abstractmethod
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

    @abstractmethod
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

    @abstractmethod
    def commit_metadata(self, prefix: str | None = None) -> None:
        """
        Commits any pending updates to the metadata provider. No-op if not using a metadata provider.

        :param prefix: If provided, scans the prefix to find files to commit.
        """

    @abstractmethod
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
        source_files: builtins.list[str] | None = None,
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

    @abstractmethod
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

    @abstractmethod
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
        :param symlink_handling: How symbolic links should be handled during listing.
            ``SymlinkHandling.FOLLOW`` (default) resolves symlinks and returns the target file's
            metadata. ``SymlinkHandling.SKIP`` omits symlinks entirely. ``SymlinkHandling.PRESERVE``
            emits symlinks as zero-byte entries with ``symlink_target`` populated so they can be
            reproduced on a compatible destination.
        :return: An iterator over ObjectMetadata for matching objects.
        """

    @abstractmethod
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
