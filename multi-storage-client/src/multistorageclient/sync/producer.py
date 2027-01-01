# SPDX-FileCopyrightText: Copyright (c) 2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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
import os
import threading
from collections.abc import Iterator
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

from ..constants import DEFAULT_SYNC_BATCH_SIZE
from ..providers.posix_file import PosixFileStorageProvider
from ..types import ObjectMetadata, SymlinkHandling
from ..utils import NullStorageClient, PatternMatcher
from .progress_bar import ProgressBar
from .types import BatchOperation, EventLike, OperationBatch, OperationType, QueueLike

if TYPE_CHECKING:
    from ..client.types import AbstractStorageClient

logger = logging.getLogger(__name__)

MIN_BATCH_SIZE = 10
MAX_BATCH_SIZE = 1000
MSC_SYNC_DISABLE_PARALLEL_LISTING_ENV = "MSC_SYNC_DISABLE_PARALLEL_LISTING"

# Size bucket thresholds for batching optimization
SIZE_SMALL_THRESHOLD = 1 * 1024 * 1024  # 1 MB
SIZE_MEDIUM_THRESHOLD = 64 * 1024 * 1024  # 64 MB
SIZE_LARGE_THRESHOLD = 1024 * 1024 * 1024  # 1 GB


class SizeBucket(Enum):
    """File size categories for batching optimization."""

    SMALL = "small"  # 0 - 1MB
    MEDIUM = "medium"  # 1MB - 64MB
    LARGE = "large"  # 64MB - 1GB
    VERY_LARGE = "very_large"  # > 1GB


class ProducerThread(threading.Thread):
    """
    A producer thread that compares source and target file listings to determine sync operations.

    This thread is responsible for iterating through both source and target storage locations,
    comparing their file listings, and queuing appropriate sync operations (ADD, DELETE, or STOP)
    for worker threads to process. It performs efficient merge-style iteration through sorted
    file listings to determine what files need to be synchronized.

    The thread compares files by their relative paths and metadata (content length,
    last modified time) to determine if files need to be copied, deleted, or can be skipped.

    Operations are batched together by type and file size for optimal load balancing.
    The thread will put OperationBatch objects into the file_queue, with each batch containing
    up to batch_size operations of the same type and similar size. Files are grouped into
    size buckets (small: <1MB, medium: 1-64MB, large: 64MB-1GB, very large: >1GB) to ensure
    workers receive similarly-sized workloads. Batches are flushed when the batch size is reached,
    when the operation type changes, when the size bucket changes, or when iteration completes.
    """

    def __init__(
        self,
        source_client: "AbstractStorageClient",
        source_path: str,
        target_client: "AbstractStorageClient",
        target_path: str,
        progress: ProgressBar,
        file_queue: QueueLike[OperationBatch],
        num_workers: int,
        shutdown_event: EventLike,
        delete_unmatched_files: bool = False,
        pattern_matcher: PatternMatcher | None = None,
        preserve_source_attributes: bool = False,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        source_files: list[str] | None = None,
        ignore_hidden: bool = True,
        batch_size: int = DEFAULT_SYNC_BATCH_SIZE,
    ):
        super().__init__(daemon=True)
        if batch_size < MIN_BATCH_SIZE or batch_size > MAX_BATCH_SIZE:
            raise ValueError(f"batch_size must be between {MIN_BATCH_SIZE} and {MAX_BATCH_SIZE}, got {batch_size}")
        self.source_client = source_client
        self.target_client = target_client
        self.source_path = source_path
        self.target_path = target_path
        self.progress = progress
        self.file_queue = file_queue
        self.num_workers = num_workers
        self.shutdown_event = shutdown_event
        self.delete_unmatched_files = delete_unmatched_files
        self.pattern_matcher = pattern_matcher
        self.preserve_source_attributes = preserve_source_attributes
        self.symlink_handling = symlink_handling
        self.source_files = source_files
        self.ignore_hidden = ignore_hidden
        self.batch_size = batch_size
        self.error = None
        self.total_work_units = 0
        self._current_batch: list[tuple[ObjectMetadata, ObjectMetadata | None]] = []
        self._current_batch_type: BatchOperation | None = None
        self._current_batch_size_bucket: SizeBucket | None = None

    def _get_size_bucket(self, content_length: int) -> SizeBucket:
        """Determine the size bucket for a file based on its content length."""
        if content_length <= SIZE_SMALL_THRESHOLD:
            return SizeBucket.SMALL
        elif content_length <= SIZE_MEDIUM_THRESHOLD:
            return SizeBucket.MEDIUM
        elif content_length <= SIZE_LARGE_THRESHOLD:
            return SizeBucket.LARGE
        else:
            return SizeBucket.VERY_LARGE

    def _flush_batch(self) -> None:
        """Flush the current batch to the queue."""
        if self._current_batch and self._current_batch_type is not None:
            batch = OperationBatch(operation=self._current_batch_type, items=self._current_batch)
            self.file_queue.put(batch)
            self._current_batch = []
            self._current_batch_type = None
            self._current_batch_size_bucket = None

    def _enqueue_operation(
        self,
        operation: BatchOperation,
        source_metadata: ObjectMetadata,
        target_metadata: ObjectMetadata | None = None,
    ) -> None:
        """
        Add an operation to the current batch, flushing if necessary.

        Batches are flushed when:
        - Operation type changes (ADD vs DELETE vs SYMLINK)
        - File size bucket changes (small vs medium vs large vs very large)
        - Batch size limit is reached

        When *source_metadata* carries a ``symlink_target`` (PRESERVE mode), the
        enqueued operation is promoted to :py:attr:`OperationType.SYMLINK` and
        forced into :py:attr:`SizeBucket.SMALL`. ``make_symlink`` is an ``O(1)``
        metadata write regardless of the target file's size, so bucketing by
        ``content_length`` would misleadingly queue a symlink-to-10GB-file
        behind real byte transfers.
        """
        if operation == OperationType.ADD and source_metadata.symlink_target is not None:
            operation = OperationType.SYMLINK
            size_bucket = SizeBucket.SMALL
        else:
            size_bucket = self._get_size_bucket(source_metadata.content_length)

        if self._current_batch_type != operation or self._current_batch_size_bucket != size_bucket:
            self._flush_batch()
            self._current_batch_type = operation
            self._current_batch_size_bucket = size_bucket

        self._current_batch.append((source_metadata, target_metadata))

        if len(self._current_batch) >= self.batch_size:
            self._flush_batch()

    def _match_file_metadata(self, source_info: ObjectMetadata, target_info: ObjectMetadata) -> bool:
        # Symlink entries need a dedicated comparison because
        # ``content_length`` alone cannot distinguish two symlinks pointing
        # at different targets that happen to share the same size. Compare
        # symlink targets directly instead.
        if source_info.symlink_target is not None or target_info.symlink_target is not None:
            return source_info.symlink_target == target_info.symlink_target

        # Check file size is the same and the target's last_modified is not older than the source.
        # Compare timestamps at seconds resolution to avoid spurious mismatches from sub-second differences.
        source_sec = source_info.last_modified.replace(microsecond=0)
        target_sec = target_info.last_modified.replace(microsecond=0)

        if source_info.content_length != target_info.content_length or source_sec > target_sec:
            return False

        if self.preserve_source_attributes and getattr(self.target_client, "_metadata_provider", None):
            return (source_info.metadata or {}) == (target_info.metadata or {})

        return True

    def _is_hidden(self, path: str) -> bool:
        """Check if a path contains any hidden components (starting with dot)."""
        if not self.ignore_hidden:
            return False
        parts = path.split("/")
        return any(part.startswith(".") for part in parts)

    def _create_listing_iterator(
        self,
        client: "AbstractStorageClient",
        path: str,
        *,
        show_attributes: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """Use existing listing APIs, then filter reserved POSIX staging paths.

        Prefer recursive listing unless attributes or settings require ``list``.
        Staging entries are filtered after traversal, without reading markers.
        """
        if show_attributes or os.getenv(MSC_SYNC_DISABLE_PARALLEL_LISTING_ENV) is not None:
            listing = client.list(
                path=path,
                show_attributes=show_attributes,
                symlink_handling=self.symlink_handling,
            )
        else:
            listing = client.list_recursive(
                path=path,
                symlink_handling=self.symlink_handling,
            )
        return self._exclude_download_staging(listing) if client._is_posix_file_storage_provider() else listing

    @staticmethod
    def _is_download_staging_path(path: str, *, directory: bool = False) -> bool:
        """Check path names for MSC download staging, without resolving the path.

        Match dot-prefixed directories ending in ``.msc-dl``. Callers apply this
        only to automatic POSIX sync paths; explicit ``source_files`` bypass it.
        No metadata lookup, marker read, or symlink resolution is needed.

        :param path: Sync path whose directory components should be checked.
        :param directory: Include the final component when it denotes a directory.
            Otherwise check only parents, keeping standalone files such as
            ``.model.msc-dl`` eligible for sync.
        :return: Whether a checked directory name starts with ``.`` and ends with
            ``.msc-dl``.
        """
        parts = Path(path).parts if directory else Path(path).parts[:-1]
        return any(part.startswith(".") and part.endswith(".msc-dl") for part in parts)

    def _exclude_download_staging(self, listing: Iterator[ObjectMetadata]) -> Iterator[ObjectMetadata]:
        """Filter staging paths from an automatic POSIX listing, preserving order.

        Callers restrict this filter to POSIX clients. Explicit ``source_files``
        bypass it; marker contents and hidden-file settings do not affect it.

        :param listing: Metadata whose keys are checked by path name only.
        :return: Entries outside reserved staging directories.
        """
        for metadata in listing:
            if not self._is_download_staging_path(metadata.key, directory=metadata.type == "directory"):
                yield metadata

    def _list_posix_sync_source(self) -> Iterator[ObjectMetadata] | None:
        from ..client.client import StorageClient
        from ..client.single import SingleStorageClient

        client = self.source_client
        source = client.delegate if type(client) is StorageClient else client
        if type(source) is not SingleStorageClient:
            return None
        source._ensure_current_process()
        provider = source._storage_provider
        if type(provider) is not PosixFileStorageProvider or source._metadata_provider is not None:
            return None

        parallel = not self.preserve_source_attributes and os.getenv(MSC_SYNC_DISABLE_PARALLEL_LISTING_ENV) is None
        method = "list_recursive" if parallel else "list"
        if method in vars(client) or method in vars(source):
            return None
        listing = provider._list_sync_source(
            self.source_path, self.symlink_handling, parallel, self.preserve_source_attributes
        )
        return self._exclude_download_staging(source._process_local_listing(listing))

    def _create_source_iterator(self):
        """Create source iterator, honoring explicit files without staging exclusion.

        Apply the preserve_source_attributes and symlink policies to both explicit
        files and automatic listings.
        """
        if self.source_files is not None:
            # The merge loop in run() requires both iterators to be sorted by key, so the
            # caller-supplied list must be sorted (and de-duplicated) before being resolved.
            for rel_file_path in sorted({p.lstrip("/") for p in self.source_files}):
                source_file_path = os.path.join(self.source_path, rel_file_path).lstrip("/")
                try:
                    source_metadata = self.source_client.info(
                        source_file_path, strict=False
                    )  # don't check if the path is a directory
                    if (
                        source_metadata.symlink_target is not None
                        and self.source_client._is_posix_file_storage_provider()
                    ):
                        # POSIX listing owns symlink validation and dereferencing; info() reports the link itself.
                        link_metadata = next(
                            self.source_client.list(path=source_file_path, symlink_handling=self.symlink_handling),
                            None,
                        )
                        if link_metadata is None:
                            continue
                        source_metadata = link_metadata.replace(metadata=source_metadata.metadata)
                    if not self.preserve_source_attributes:
                        source_metadata.metadata = None
                    yield source_metadata
                except FileNotFoundError:
                    logger.warning(f"File in source_files not found at source: {source_file_path}")
                    continue
            return

        listing = self._list_posix_sync_source() if self.delete_unmatched_files else None
        if listing is None:
            listing = self._create_listing_iterator(
                self.source_client,
                self.source_path,
                show_attributes=self.preserve_source_attributes,
            )
        for source_metadata in listing:
            if not self.preserve_source_attributes:
                source_metadata.metadata = None
            yield source_metadata

    def _delete_unmatched(self, target: ObjectMetadata, key: str) -> None:
        if (
            self.delete_unmatched_files
            and not self._is_hidden(key)
            and (not self.pattern_matcher or self.pattern_matcher.should_include_file(key))
        ):
            self._enqueue_operation(OperationType.DELETE, target)
            self.total_work_units += 1

    def run(self):
        try:
            source_iter = (
                metadata
                for metadata in self._create_source_iterator()
                if self.source_files is not None
                or isinstance(self.target_client, NullStorageClient)
                or not self.target_client._is_posix_file_storage_provider()
                or not self._is_download_staging_path(
                    os.path.join(self.target_path, metadata.key[len(self.source_path) :].lstrip("/")),
                    directory=metadata.type == "directory",
                )
            )

            target_show_attributes = bool(
                self.preserve_source_attributes and getattr(self.target_client, "_metadata_provider", None)
            )
            target_iter = (
                metadata
                for metadata in self._create_listing_iterator(
                    self.target_client,
                    self.target_path,
                    show_attributes=target_show_attributes,
                )
                if not metadata.unreadable
            )

            source_file = next(source_iter, None)
            target_file = next(target_iter, None)

            while source_file or target_file:
                if self.shutdown_event.is_set():
                    logger.info("ProducerThread: Shutdown event detected, stopping file enumeration")
                    break

                if source_file is not None and source_file.unreadable:
                    if not self.delete_unmatched_files:
                        source_file = next(source_iter, None)
                        continue
                    source_root = os.path.normpath(self.source_path)
                    source_prefix = source_file.key.removeprefix(source_root + "/")
                    target_prefix = os.path.join(self.target_path.rstrip("/"), source_prefix)
                    if self.target_client._is_posix_file_storage_provider():
                        target_prefix = os.path.normpath(target_prefix) + "/"
                    if target_file is None:
                        source_file = next(source_iter, None)
                    elif target_file.key.startswith(target_prefix):
                        target_file = next(target_iter, None)
                    elif target_file.key < target_prefix:
                        self._delete_unmatched(target_file, target_file.key[len(self.target_path) :].lstrip("/"))
                        target_file = next(target_iter, None)
                    else:
                        source_file = next(source_iter, None)
                    continue

                # Update progress and count each pair (or single) considered for syncing
                self.progress.update_total(self.total_work_units)

                if source_file and target_file:
                    source_key = source_file.key[len(self.source_path) :].lstrip("/")
                    target_key = target_file.key[len(self.target_path) :].lstrip("/")

                    # Skip hidden files and directories
                    if self._is_hidden(source_key):
                        source_file = next(source_iter, None)
                        continue

                    if self._is_hidden(target_key):
                        target_file = next(target_iter, None)
                        continue

                    if source_key < target_key:
                        # Check if file should be included based on patterns
                        if not self.pattern_matcher or self.pattern_matcher.should_include_file(source_key):
                            self._enqueue_operation(OperationType.ADD, source_file)
                            self.total_work_units += 1
                        source_file = next(source_iter, None)
                    elif source_key > target_key:
                        self._delete_unmatched(target_file, target_key)
                        target_file = next(target_iter, None)  # Skip unmatched target file
                    else:
                        # Both exist, compare metadata
                        if not self._match_file_metadata(source_file, target_file):
                            # Check if file should be included based on patterns
                            if not self.pattern_matcher or self.pattern_matcher.should_include_file(source_key):
                                self._enqueue_operation(OperationType.ADD, source_file, target_file)
                                self.total_work_units += 1
                        else:
                            self.progress.update_progress()
                            self.total_work_units += 1

                        source_file = next(source_iter, None)
                        target_file = next(target_iter, None)
                elif source_file:
                    source_key = source_file.key[len(self.source_path) :].lstrip("/")

                    # Skip hidden files and directories
                    if self._is_hidden(source_key):
                        source_file = next(source_iter, None)
                        continue

                    # Check if file should be included based on patterns
                    if not self.pattern_matcher or self.pattern_matcher.should_include_file(source_key):
                        self._enqueue_operation(OperationType.ADD, source_file)
                        self.total_work_units += 1
                    source_file = next(source_iter, None)
                elif target_file:
                    target_key = target_file.key[len(self.target_path) :].lstrip("/")

                    # Skip hidden files and directories
                    self._delete_unmatched(target_file, target_key)
                    target_file = next(target_iter, None)

            self.progress.update_total(self.total_work_units)
        except Exception as e:
            self.error = e
        finally:
            self._flush_batch()
            self.progress.set_phase(None)
            for _ in range(self.num_workers):
                self.file_queue.put(OperationBatch(operation=OperationType.STOP, items=[]))
