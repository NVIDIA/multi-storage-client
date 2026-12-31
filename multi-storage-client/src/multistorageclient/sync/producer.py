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
import pickle
import stat
import tempfile
import threading
import unicodedata
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from enum import Enum
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from ..constants import DEFAULT_SYNC_BATCH_SIZE
from ..providers.posix_file import PosixFileStorageProvider, _is_download_staging_name
from ..types import ObjectMetadata, SymlinkHandling
from ..utils import NullStorageClient, PatternMatcher
from .progress_bar import ProgressBar
from .types import BatchOperation, EventLike, OperationBatch, OperationType, QueueLike
from .worker import _is_reference_source, build_target_file_path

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


def _posix_entry_id(path: str, entry: os.stat_result) -> tuple[int, int, int, int, str]:
    parent, name = os.path.split(path)
    directory = os.stat(parent)
    return directory.st_dev, directory.st_ino, entry.st_dev, entry.st_ino, unicodedata.normalize("NFD", name).casefold()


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
        fail_fast: bool = False,
        posix_deletions: BinaryIO | None = None,
        delete_posix_batch: Callable[[list[ObjectMetadata]], None] | None = None,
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
        self.fail_fast = fail_fast or delete_unmatched_files
        self._posix_deletions = posix_deletions
        self._delete_posix_batch = delete_posix_batch
        self._posix_deletion_count = 0
        self._posix_blockers: set[str] = set()
        self.copies_before_cleanup = 0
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
        fail_fast: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """Use existing listing APIs, then filter reserved POSIX staging paths.

        Prefer recursive listing unless attributes or settings require ``list``.
        Staging entries are filtered after traversal, without reading markers.
        """
        parallel = not show_attributes and os.getenv(MSC_SYNC_DISABLE_PARALLEL_LISTING_ENV) is None
        listing = (
            self._list_posix_strict(client, path, parallel, show_attributes, skip_staging=True) if fail_fast else None
        )
        if listing is None:
            if parallel:
                listing = client.list_recursive(path=path, symlink_handling=self.symlink_handling)
            else:
                listing = client.list(
                    path=path, show_attributes=show_attributes, symlink_handling=self.symlink_handling
                )
        return self._exclude_download_staging(listing) if client._is_posix_file_storage_provider() else listing

    def _list_posix_strict(
        self,
        client: "AbstractStorageClient",
        path: str,
        parallel: bool,
        show_attributes: bool,
        skip_staging: bool = False,
    ) -> Iterator[ObjectMetadata] | None:
        """Request strict enumeration only when the source lists directly from POSIX."""
        if not client._is_posix_file_storage_provider():
            return None

        from ..client.client import StorageClient
        from ..client.single import SingleStorageClient

        source = client.delegate if isinstance(client, StorageClient) else client
        if not isinstance(source, SingleStorageClient):
            return None
        source._ensure_current_process()
        provider = source._storage_provider
        if source._metadata_provider is not None or not isinstance(provider, PosixFileStorageProvider):
            return None

        parallel = parallel and provider.supports_parallel_listing
        method = "list_recursive" if parallel else "list"
        if (
            method in vars(client)
            or method in vars(source)
            or (
                isinstance(client, StorageClient)
                and getattr(type(client), method) is not getattr(StorageClient, method)
            )
            or getattr(type(source), method) is not getattr(SingleStorageClient, method)
            or not provider._supports_strict_listing(parallel)
        ):
            raise NotImplementedError("Custom POSIX listing does not support strict source enumeration.")

        single_file, effective_path = source._resolve_single_file(path, None, None, False, None, fail_fast=True)
        if single_file is not None:
            return iter((single_file,))
        if effective_path is None:
            return iter(())

        if parallel:
            objects = provider._list_objects_recursive_strict(
                effective_path, symlink_handling=self.symlink_handling, skip_staging=skip_staging
            )
        else:
            objects = provider._list_objects_strict(
                effective_path,
                show_attributes=show_attributes,
                symlink_handling=self.symlink_handling,
                skip_staging=skip_staging,
            )
        return source._filter_and_decorate(objects, include_url_prefix=False, pattern_matcher=None)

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
        return any(_is_download_staging_name(part) for part in parts)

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

    def _create_source_iterator(self):
        """Create source iterator, honoring explicit files without staging exclusion.

        Apply the preserve_source_attributes and symlink policies to both explicit
        files and automatic listings.
        """
        if self.source_files is not None:
            if (
                self.delete_unmatched_files
                and not isinstance(self.source_client, NullStorageClient)
                and self.source_client._is_posix_file_storage_provider()
                and getattr(self.source_client, "_metadata_provider", None) is None
            ):
                self.source_client.info(self.source_path, strict=False)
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
                        listing = (
                            self._list_posix_strict(self.source_client, source_file_path, False, False)
                            if self.fail_fast
                            else None
                        )
                        if listing is None:
                            listing = self.source_client.list(
                                path=source_file_path, symlink_handling=self.symlink_handling
                            )
                        link_metadata = next(listing, None)
                        if link_metadata is None:
                            continue
                        source_metadata = link_metadata.replace(metadata=source_metadata.metadata)
                    if not self.preserve_source_attributes:
                        source_metadata.metadata = None
                    yield source_metadata
                except FileNotFoundError:
                    if self.delete_unmatched_files or (
                        self.fail_fast and self.source_client._is_posix_file_storage_provider()
                    ):
                        raise
                    logger.warning(f"File in source_files not found at source: {source_file_path}")
                    continue
            return

        for source_metadata in self._create_listing_iterator(
            self.source_client,
            self.source_path,
            show_attributes=self.preserve_source_attributes,
            fail_fast=self.fail_fast,
        ):
            if not self.preserve_source_attributes:
                source_metadata.metadata = None
            yield source_metadata

    def posix_cleanup(self) -> Iterator[ObjectMetadata]:
        """Yield unmatched target files that were not removed before the copies."""
        if self._posix_deletions is not None and self._posix_deletion_count:
            self._posix_deletions.seek(0)
            for _ in range(self._posix_deletion_count):
                entry = pickle.load(self._posix_deletions)
                if entry.key not in self._posix_blockers:
                    yield entry

    def _remove_copy_blockers(self, copies: BinaryIO, num_copies: int) -> None:
        destinations = set()
        copies.seek(0)
        for _ in range(num_copies):
            source, _target = pickle.load(copies)
            key = build_target_file_path(self.source_path, self.target_path, source)
            path = self.target_client.get_posix_path(key)
            while path:
                try:
                    entry = os.lstat(path)
                except NotADirectoryError:
                    path = os.path.dirname(path)
                    continue
                except FileNotFoundError:
                    break
                if not stat.S_ISDIR(entry.st_mode):
                    destinations.add(_posix_entry_id(path, entry))
                    if source.symlink_target is None and stat.S_ISLNK(entry.st_mode):
                        resolved = os.path.realpath(path)
                        if os.path.isfile(resolved):
                            destinations.add(_posix_entry_id(resolved, os.lstat(resolved)))
                break

        blockers = []
        blocker_files = set()
        if destinations:
            for entry in self.posix_cleanup():
                path = self.target_client.get_posix_path(entry.key)
                if path is None:
                    continue
                try:
                    identity = _posix_entry_id(path, os.lstat(path))
                except FileNotFoundError:
                    continue
                if identity in destinations:
                    blockers.append(entry)
                    resolved = os.path.realpath(path)
                    blocker_files.add(_posix_entry_id(resolved, os.stat(resolved)))

        if blockers and self.source_client._is_posix_file_storage_provider():
            copies.seek(0)
            for _ in range(num_copies):
                source, _target = pickle.load(copies)
                if source.symlink_target is not None:
                    continue
                source_path = (
                    source.key
                    if _is_reference_source(self.source_client)
                    else self.source_client.get_posix_path(source.key)
                )
                if source_path is None:
                    continue
                resolved = os.path.realpath(source_path)
                if _posix_entry_id(resolved, os.stat(resolved)) in blocker_files:
                    raise ValueError(f"Cannot delete a POSIX copy destination blocker used by source {source.key!r}")

        if self._delete_posix_batch is not None:
            entries = iter(blockers)
            while batch := list(islice(entries, self.batch_size)):
                if self.shutdown_event.is_set():
                    return
                self._delete_posix_batch(batch)
                self._posix_blockers.update(entry.key for entry in batch)

    def _compare_listings(self, deletions: BinaryIO | None, copies: BinaryIO | None) -> None:
        """Compare source and target, staging operations that need a complete source listing."""
        num_deletions = 0
        num_copies = 0

        def queue_copy(source: ObjectMetadata, target: ObjectMetadata | None = None) -> None:
            nonlocal num_copies
            if copies is None:
                self._enqueue_operation(OperationType.ADD, source, target)
            else:
                pickle.dump((source, target), copies)
                num_copies += 1
            self.total_work_units += 1

        def queue_delete(target: ObjectMetadata) -> None:
            nonlocal num_deletions
            if deletions is None:
                self._enqueue_operation(OperationType.DELETE, target)
                self.total_work_units += 1
            else:
                pickle.dump(target, deletions)
                num_deletions += 1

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
        target_iter = iter(
            self._create_listing_iterator(
                self.target_client,
                self.target_path,
                show_attributes=target_show_attributes,
            )
        )

        source_file = next(source_iter, None)
        target_file = next(target_iter, None)
        if target_file is None:
            copies = None
        while source_file or target_file:
            if self.shutdown_event.is_set():
                logger.info("ProducerThread: Shutdown event detected, stopping file enumeration")
                break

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
                        queue_copy(source_file)
                    source_file = next(source_iter, None)
                elif source_key > target_key:
                    if self.delete_unmatched_files and (
                        not self.pattern_matcher or self.pattern_matcher.should_include_file(target_key)
                    ):
                        queue_delete(target_file)
                    target_file = next(target_iter, None)  # Skip unmatched target file
                else:
                    # Both exist, compare metadata
                    if not self._match_file_metadata(source_file, target_file):
                        # Check if file should be included based on patterns
                        if not self.pattern_matcher or self.pattern_matcher.should_include_file(source_key):
                            queue_copy(source_file, target_file)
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
                    queue_copy(source_file)
                source_file = next(source_iter, None)
            elif target_file:
                target_key = target_file.key[len(self.target_path) :].lstrip("/")

                # Skip hidden files and directories
                if self._is_hidden(target_key):
                    target_file = next(target_iter, None)
                    continue

                if self.delete_unmatched_files and (
                    not self.pattern_matcher or self.pattern_matcher.should_include_file(target_key)
                ):
                    queue_delete(target_file)
                target_file = next(target_iter, None)

        if deletions is not None and num_deletions and not self.shutdown_event.is_set():
            self.progress.update_total(self.total_work_units + num_deletions)
            if copies is not None and num_copies:
                self._posix_deletion_count = num_deletions
                self.copies_before_cleanup = num_copies
                self.total_work_units += num_deletions
                self._remove_copy_blockers(copies, num_copies)
            else:
                self._flush_batch()
                deletions.seek(0)
                for _ in range(num_deletions):
                    if self.shutdown_event.is_set():
                        break
                    self._enqueue_operation(OperationType.DELETE, pickle.load(deletions))
                    self.total_work_units += 1

        if copies is not None and num_copies and not self.shutdown_event.is_set():
            copies.seek(0)
            for _ in range(num_copies):
                if self.shutdown_event.is_set():
                    break
                source, target = pickle.load(copies)
                self._enqueue_operation(OperationType.ADD, source, target)

        self.progress.update_total(self.total_work_units)

    def run(self):
        try:
            with ExitStack() as stack:
                deletions, copies = None, None
                if self.delete_unmatched_files and not isinstance(self.source_client, NullStorageClient):
                    deletions = self._posix_deletions
                    if deletions is None:
                        deletions = stack.enter_context(tempfile.TemporaryFile())
                    else:
                        copies = stack.enter_context(tempfile.TemporaryFile())
                self._compare_listings(deletions, copies)
        except Exception as e:
            self.error = e
        finally:
            self._flush_batch()
            self.progress.set_phase(None)
            for _ in range(self.num_workers):
                self.file_queue.put(OperationBatch(operation=OperationType.STOP, items=[]))
