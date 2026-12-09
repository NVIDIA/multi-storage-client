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

import contextlib
import json
import logging
import os
import shutil
import tempfile
import threading
import time
import traceback
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import xattr

from ..retry import use_circuit_breaker
from ..types import BatchTransferCallback, ObjectMetadata
from ..utils import _invoke_batch_transfer, _transfer_notification, safe_makedirs
from .circuit_breaker import SyncCircuitBreaker
from .metadata_proxy import QueueBackedMetadataProvider
from .transfer_progress import TransferProgress
from .types import ErrorInfo, EventLike, OperationBatch, OperationType, QueueLike

if TYPE_CHECKING:
    from ..client.types import AbstractStorageClient

logger = logging.getLogger(__name__)

METADATA_LOOKUP_MIN_CONTENT_LENGTH = 16 * 1024 * 1024


# ---------------------------------------------------------------------------
# Public utility functions
# ---------------------------------------------------------------------------


def build_target_file_path(source_path: str, target_path: str, file_metadata: ObjectMetadata) -> str:
    source_key = file_metadata.key[len(source_path) :].lstrip("/")

    # Special case for single file sync: target file path is the target path + the source key.
    target_file_path = (
        os.path.join(target_path, source_key)
        if source_key
        else os.path.join(target_path, os.path.basename(file_metadata.key))
    )

    return target_file_path


def check_skip_and_track_with_metadata_provider(
    target_client: "AbstractStorageClient",
    target_file_path: str,
    file_metadata: ObjectMetadata,
    preserve_source_attributes: bool,
) -> bool:
    """Check if target is already up-to-date when a metadata provider is present.

    Resolves the physical path via the metadata provider, fetches target metadata
    from the storage provider, and tracks the file if up-to-date.

    Returns True (skip) if up-to-date, False if transfer is needed.
    Raises FileExistsError if the file needs updating but overwrites are disallowed.
    """
    if not target_client._storage_provider:
        raise RuntimeError("Invalid state, no storage provider configured.")

    if not target_client._metadata_provider:
        raise RuntimeError("Invalid state, no metadata provider configured.")

    # Small files are not worth the I/O of a metadata lookup
    if (
        file_metadata.content_length <= METADATA_LOOKUP_MIN_CONTENT_LENGTH
        and target_client._metadata_provider.allow_overwrites()
    ):
        return False

    target_metadata = None
    try:
        resolved = target_client._metadata_provider.realpath(target_file_path)
        if resolved.exists:
            physical_path = resolved.physical_path
        else:
            physical_path = target_client._metadata_provider.generate_physical_path(
                target_file_path, for_overwrite=False
            ).physical_path

        target_metadata = target_client._storage_provider.get_object_metadata(physical_path, strict=False)
    except FileNotFoundError:
        pass

    if target_metadata is None:
        return False

    if (
        target_metadata.content_length == file_metadata.content_length
        and target_metadata.last_modified >= file_metadata.last_modified
    ):
        logger.debug(f"File {target_file_path} already exists and is up-to-date, skipping copy")

        source_attrs = (
            (dict(file_metadata.metadata) if file_metadata.metadata else None) if preserve_source_attributes else None
        )
        metadata_for_tracking = (
            target_metadata.replace(metadata=source_attrs) if preserve_source_attributes else target_metadata
        )
        logger.debug(f"Adding existing file {target_file_path} to metadata provider for tracking")
        with target_client._metadata_provider_lock or contextlib.nullcontext():
            target_client._metadata_provider.add_file(target_file_path, metadata_for_tracking)

        return True

    if not target_client._metadata_provider.allow_overwrites():
        raise FileExistsError(
            f"Cannot sync '{file_metadata.key}' to '{target_file_path}': "
            f"file exists and needs updating, but overwrites are not allowed. "
            f"Enable overwrites in metadata provider configuration or remove the existing file."
        )

    return False


def update_posix_metadata(
    target_client: "AbstractStorageClient",
    target_physical_path: str | int,
    target_file_path: str,
    file_metadata: ObjectMetadata,
) -> None:
    """Update metadata for POSIX target (metadata provider or xattr)."""
    if target_client._metadata_provider:
        metadata_copy = dict(file_metadata.metadata) if file_metadata.metadata else None
        target_stat = os.stat(target_physical_path)
        physical_metadata = ObjectMetadata(
            key=target_file_path,
            content_length=target_stat.st_size,
            last_modified=datetime.fromtimestamp(target_stat.st_mtime, tz=UTC),
            metadata=metadata_copy,
        )
        with target_client._metadata_provider_lock or contextlib.nullcontext():
            target_client._metadata_provider.add_file(target_file_path, physical_metadata)
    else:
        if file_metadata.metadata:
            # Update metadata for POSIX target (xattr).
            try:
                xattr.setxattr(
                    target_physical_path,
                    "user.json",
                    json.dumps(file_metadata.metadata).encode("utf-8"),
                )
            except OSError as e:
                logger.debug(f"Failed to set extended attributes on {target_physical_path}: {e}")

        # Update (atime, mtime) for POSIX target.
        try:
            last_modified = file_metadata.last_modified.timestamp()
            os.utime(target_physical_path, (last_modified, last_modified))
        except OSError as e:
            logger.debug(f"Failed to update (atime, mtime) on {target_physical_path}: {e}")


# ---------------------------------------------------------------------------
# BatchSyncHandler class hierarchy
# ---------------------------------------------------------------------------


def _is_reference_source(client: "AbstractStorageClient") -> bool:
    config = getattr(client, "_config", None)
    return config is not None and config.read_only is True


class BatchSyncHandler(ABC):
    """Abstract base for batch sync operations between source and target storage.

    Subclasses implement ``_execute_batch_transfer`` for the specific
    source/target combination (POSIX-to-POSIX, POSIX-to-remote, etc.).
    The base class provides the common filtering, delete handling, and
    error/result reporting logic.
    """

    def __init__(
        self,
        source_client: "AbstractStorageClient",
        source_path: str,
        target_client: "AbstractStorageClient",
        target_path: str,
        preserve_source_attributes: bool,
        result_queue: QueueLike,
        error_queue: QueueLike,
        temp_dir: str | None = None,
        progress: TransferProgress | None = None,
    ):
        self.source_client = source_client
        self.source_path = source_path
        self.target_client = target_client
        self.target_path = target_path
        self.preserve_source_attributes = preserve_source_attributes
        self.result_queue = result_queue
        self.error_queue = error_queue
        self.temp_dir = temp_dir
        self.progress = progress
        self._reference_target_root: str | None = None
        if _is_reference_source(source_client) and target_client._is_posix_file_storage_provider():
            physical_root = target_client.get_posix_path(target_path)
            if physical_root is None:
                raise ValueError(f"POSIX sync destination has no physical path: {target_path!r}")
            self._reference_target_root = os.path.realpath(physical_root)

    def _check_reference_target(self, operation: OperationType, item: ObjectMetadata) -> None:
        """Confine catalog keys and preserved links to the selected POSIX destination."""
        root = self._reference_target_root
        if root is None:
            return
        key = (
            item.key
            if operation == OperationType.DELETE
            else build_target_file_path(self.source_path, self.target_path, item)
        )
        relative_key = key.removeprefix(self.target_path.rstrip("/") + "/")
        if ".." in relative_key.split("/"):
            raise ValueError(f"Unsafe catalog sync path {key!r} for POSIX destination {root!r}")
        physical = self.target_client.get_posix_path(key)
        if physical is None:
            raise ValueError(f"POSIX sync destination has no physical path: {key!r}")

        parent = os.path.dirname(physical)
        destinations = [os.path.realpath(physical), os.path.realpath(parent)]
        if operation == OperationType.SYMLINK and item.symlink_target is not None:
            target = ObjectMetadata.resolve_symlink_target(key, item.symlink_target)
            link = ObjectMetadata.encode_symlink_target(key, target)
            destinations.append(os.path.realpath(os.path.join(parent, link)))
        if any(os.path.commonpath((root, path)) != root for path in destinations) or destinations[0] == root:
            raise ValueError(f"Catalog sync path {key!r} escapes POSIX destination {root!r}")
        if operation == OperationType.ADD and os.path.isdir(physical):
            raise IsADirectoryError(f"Cannot write catalog file {key!r} over a POSIX directory")
        if operation == OperationType.SYMLINK and self.target_client._metadata_provider is None:
            # Establish the link's real parent before encoding a parent-relative target there.
            safe_makedirs(parent)
            if os.path.realpath(parent) != os.path.normpath(os.path.join(root, os.path.dirname(relative_key))):
                raise ValueError(f"Cannot preserve catalog symlink {key!r} through a symlinked POSIX directory")

    def _validate_reference_batch(self, worker_id: str, batch: OperationBatch) -> bool:
        if self._reference_target_root is not None:
            for item, _ in batch.items:
                try:
                    self._check_reference_target(batch.operation, item)
                except Exception as error:
                    self._report_error(worker_id, error, item.key, batch.operation)
                    return False
        return True

    def _transfer_callback(
        self,
        transfer_items: list[tuple[ObjectMetadata, str]],
        local_paths: Sequence[str],
        *,
        local_source: bool = False,
    ) -> BatchTransferCallback | None:
        if self.progress is None:
            return None
        display_paths = {
            local_path: build_target_file_path(self.source_path, "", metadata)
            for local_path, (metadata, _) in zip(local_paths, transfer_items)
        }
        return self.progress.callback(display_paths, local_source=local_source)

    def process_add_batch(
        self,
        worker_id: str,
        batch: OperationBatch,
    ) -> None:
        """Process an ADD batch: filter items via skip/track, then transfer."""
        if not self._validate_reference_batch(worker_id, batch):
            return
        transfer_items: list[tuple[ObjectMetadata, str]] = []

        if self.target_client._metadata_provider:
            # TODO: Avoid the HEAD-before-PUT by using conditional PUT.
            transfer_items = self._filter_with_metadata_provider(worker_id, batch)
        else:
            for file_metadata, _ in batch.items:
                target_file_path = build_target_file_path(self.source_path, self.target_path, file_metadata)
                transfer_items.append((file_metadata, target_file_path))

        if not transfer_items:
            return

        try:
            self._execute_batch_transfer(worker_id, transfer_items)
            for file_metadata, target_file_path in transfer_items:
                self._report_result(file_metadata, target_file_path)
        except Exception as e:
            self._report_error(worker_id, e, transfer_items[0][0].key, batch.operation)

    def _filter_with_metadata_provider(
        self,
        worker_id: str,
        batch: OperationBatch,
    ) -> list[tuple[ObjectMetadata, str]]:
        """Check items against the metadata provider concurrently.

        Each item performs I/O (realpath, get_object_metadata) that benefits
        from parallelism. Thread safety is guaranteed by the existing
        ``_metadata_provider_lock`` around ``add_file`` calls.
        """
        transfer_items: list[tuple[ObjectMetadata, str]] = []

        def _check_item(
            file_metadata: ObjectMetadata,
        ) -> tuple[ObjectMetadata, str, bool]:
            target_file_path = build_target_file_path(self.source_path, self.target_path, file_metadata)
            skip = check_skip_and_track_with_metadata_provider(
                self.target_client, target_file_path, file_metadata, self.preserve_source_attributes
            )
            return file_metadata, target_file_path, skip

        max_workers = min(len(batch.items), 16)
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_metadata = {
                executor.submit(_check_item, file_metadata): file_metadata
                for file_metadata, _target_metadata in batch.items
            }
            for future in as_completed(future_to_metadata):
                file_metadata = future_to_metadata[future]
                try:
                    fm, target_file_path, skip = future.result()
                    if not skip:
                        transfer_items.append((fm, target_file_path))
                except Exception as e:
                    self._report_error(worker_id, e, file_metadata.key, batch.operation)

        return transfer_items

    def process_delete_batch(self, worker_id: str, batch: OperationBatch) -> None:
        """Process a DELETE batch."""
        if not self._validate_reference_batch(worker_id, batch):
            return
        keys = [file_metadata.key for file_metadata, _ in batch.items]
        try:
            self.target_client.delete_many(keys)
        except Exception as e:
            self._report_error(worker_id, e, keys[0], batch.operation)
            return
        for file_metadata, _ in batch.items:
            # DELETE items come from the *target* listing, so the key is already the
            # target logical path; do not map it through build_target_file_path.
            self.result_queue.put((OperationType.DELETE, file_metadata.key, file_metadata))

    def process_symlink_batch(self, worker_id: str, batch: OperationBatch) -> None:
        """Process a SYMLINK batch: recreate each symlink on the target via ``make_symlink``.

        No bytes are transferred. The parent-relative ``symlink_target`` is
        preserved verbatim — it is resolved against the *target-side* symlink
        key only to obtain the logical key ``make_symlink`` expects; each
        backend re-encodes it back to the same parent-relative bytes. Results
        are reported as :py:attr:`OperationType.ADD` so the
        :class:`ResultMonitorThread` counts them alongside regular file adds.
        """
        for file_metadata, _target_metadata in batch.items:
            try:
                if file_metadata.symlink_target is None:
                    raise RuntimeError(f"SYMLINK batch item has no symlink_target: {file_metadata.key}")

                self._check_reference_target(batch.operation, file_metadata)
                target_file_path = build_target_file_path(self.source_path, self.target_path, file_metadata)
                translated_target = ObjectMetadata.resolve_symlink_target(
                    target_file_path, file_metadata.symlink_target
                )

                self.target_client.make_symlink(target_file_path, translated_target)

                if not self.target_client._metadata_provider:
                    physical_metadata = ObjectMetadata(
                        key=target_file_path,
                        content_length=0,
                        last_modified=file_metadata.last_modified,
                        type=file_metadata.type,
                        metadata=file_metadata.metadata,
                        symlink_target=file_metadata.symlink_target,
                    )
                    self.result_queue.put((OperationType.ADD, target_file_path, physical_metadata))
            except Exception as e:
                self._report_error(worker_id, e, file_metadata.key, batch.operation)

    def _report_result(self, file_metadata: ObjectMetadata, target_file_path: str) -> None:
        """Report a successful ADD to result_queue when there is no metadata provider.

        When a metadata provider is present the ``QueueBackedMetadataProvider``
        (or ``update_posix_metadata``) already enqueues results.
        """
        if not self.target_client._metadata_provider:
            physical_metadata = ObjectMetadata(
                key=target_file_path,
                content_length=file_metadata.content_length,
                last_modified=file_metadata.last_modified,
                metadata=file_metadata.metadata,
            )
            self.result_queue.put((OperationType.ADD, target_file_path, physical_metadata))

    def _report_error(
        self,
        worker_id: str,
        exception: Exception,
        file_key: str | None,
        operation: OperationType,
    ) -> None:
        """Report an error to the error queue."""
        if self.error_queue:
            error_info = ErrorInfo(
                worker_id=worker_id,
                exception_type=type(exception).__name__,
                exception_message=str(exception),
                traceback_str=traceback.format_exc(),
                file_key=file_key,
                operation=operation.value if operation else "unknown",
            )
            self.error_queue.put(error_info)
        else:
            logger.exception(f"Worker {worker_id}: Exception during {operation} on {file_key}: {exception}")
            raise exception

    @abstractmethod
    def _execute_batch_transfer(
        self,
        worker_id: str,
        transfer_items: list[tuple[ObjectMetadata, str]],
    ) -> None:
        """Execute the batch transfer for items that passed filtering."""


class PosixToPosixHandler(BatchSyncHandler):
    """Handles sync from POSIX source to POSIX target using shutil.copy2.

    Individual copies are sequential within a batch; the worker-level thread
    pool provides concurrency across batches.
    """

    @staticmethod
    def _copy_to_posix_target(source_physical_path: str, target_physical_path: str) -> None:
        safe_makedirs(os.path.dirname(target_physical_path))
        shutil.copy2(source_physical_path, target_physical_path)

    @contextlib.contextmanager
    def _reference_target_directory(self, target_path: str) -> Iterator[int]:
        parent = os.path.realpath(os.path.dirname(target_path))
        root = self._reference_target_root
        if root is None or os.path.commonpath((root, parent)) != root:
            raise ValueError(f"Catalog sync path {target_path!r} escapes POSIX destination {root!r}")

        # Pin the checked directory so a replaced path component cannot redirect the copy.
        flags = getattr(os, "O_SEARCH", getattr(os, "O_PATH", os.O_RDONLY)) | os.O_DIRECTORY | os.O_NOFOLLOW
        directory = os.open("/", flags)
        try:
            for part in filter(None, parent.split("/")):
                for attempt in range(6):
                    try:
                        child = os.open(part, flags, dir_fd=directory)
                        break
                    except FileNotFoundError:
                        if attempt == 5:
                            raise
                        with contextlib.suppress(FileExistsError, FileNotFoundError):
                            os.mkdir(part, dir_fd=directory)
                        if attempt:
                            time.sleep(0.01 * 2 ** (attempt - 1) + time.time() % 0.01)
                os.close(directory)
                directory = child
            yield directory
        finally:
            os.close(directory)

    def _copy_reference_to_posix_target(self, file_metadata: ObjectMetadata, target_key: str, target_path: str) -> None:
        key = file_metadata.key
        name = os.path.basename(target_path)
        with self.source_client.open(key, "rb") as source, self._reference_target_directory(target_path) as directory:
            with contextlib.suppress(FileNotFoundError):
                if os.path.samestat(os.fstat(source.fileno()), os.stat(name, dir_fd=directory)):
                    raise shutil.SameFileError(f"Reference key {key!r} and {target_path!r} refer to the same file")

            staging = f".msc-{uuid4().hex}"
            fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            with contextlib.ExitStack() as handles:
                set_flags = getattr(os, "chflags", None)
                flags_fd = None
                try:
                    with os.fdopen(fd, "wb") as target:
                        shutil.copyfileobj(source, target)
                        target.flush()
                        # BSD chflags needs a path. /dev/fd addresses the open staging inode.
                        metadata_target = f"/dev/fd/{fd}" if set_flags is not None else fd
                        shutil.copystat(source.fileno(), metadata_target)  # type: ignore[arg-type]
                        if set_flags is not None and (flags := getattr(os.fstat(fd), "st_flags", 0)):
                            # Immutable and append-only files cannot be renamed with their flags set.
                            set_flags(f"/dev/fd/{fd}", 0)
                            flags_fd = os.dup(fd)
                            handles.callback(os.close, flags_fd)
                        if not self.target_client._metadata_provider:
                            update_posix_metadata(self.target_client, fd, target_key, file_metadata)
                    os.replace(staging, name, src_dir_fd=directory, dst_dir_fd=directory)
                except BaseException:
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(staging, dir_fd=directory)
                    raise
                if set_flags is not None and flags_fd is not None:
                    set_flags(f"/dev/fd/{flags_fd}", flags)

    def _execute_batch_transfer(
        self,
        worker_id: str,
        transfer_items: list[tuple[ObjectMetadata, str]],
    ) -> None:
        for file_metadata, target_file_path in transfer_items:
            source_path = (
                file_metadata.key
                if self._reference_target_root is not None
                else self.source_client.get_posix_path(file_metadata.key)
            )
            target_physical_path = self.target_client.get_posix_path(target_file_path)
            if source_path is None:
                raise ValueError(f"Source key '{file_metadata.key}' has no POSIX path")
            if target_physical_path is None:
                raise ValueError(f"Target path '{target_file_path}' has no POSIX path")
            transfer_callback = self._transfer_callback(
                [(file_metadata, target_file_path)], [source_path], local_source=True
            )
            with _transfer_notification(transfer_callback, source_path, target_physical_path):
                if self._reference_target_root is None:
                    self._copy_to_posix_target(source_path, target_physical_path)
                else:
                    self._copy_reference_to_posix_target(file_metadata, target_file_path, target_physical_path)
            if self._reference_target_root is None or self.target_client._metadata_provider:
                update_posix_metadata(self.target_client, target_physical_path, target_file_path, file_metadata)


class PosixToRemoteHandler(BatchSyncHandler):
    """Handles sync from POSIX source to remote target using the upload_files batch API."""

    def _execute_batch_transfer(
        self,
        worker_id: str,
        transfer_items: list[tuple[ObjectMetadata, str]],
    ) -> None:
        source_local_paths: list[str] = []
        target_remote_paths: list[str] = []
        attributes: list[dict[str, Any] | None] = []

        for file_metadata, target_file_path in transfer_items:
            source_physical_path = self.source_client.get_posix_path(file_metadata.key)
            if source_physical_path is None:
                raise ValueError(f"Source key '{file_metadata.key}' has no POSIX path")
            source_local_paths.append(source_physical_path)
            target_remote_paths.append(target_file_path)
            attributes.append(file_metadata.metadata)

        _invoke_batch_transfer(
            self.target_client.upload_files,
            target_remote_paths,
            source_local_paths,
            attributes,
            transfer_callback=self._transfer_callback(transfer_items, source_local_paths, local_source=True),
        )


class RemoteToPosixHandler(BatchSyncHandler):
    """Handles sync from remote source to POSIX target using the download_files batch API."""

    def _execute_batch_transfer(
        self,
        worker_id: str,
        transfer_items: list[tuple[ObjectMetadata, str]],
    ) -> None:
        source_remote_paths: list[str] = []
        target_local_paths: list[str] = []
        source_metadata: list[ObjectMetadata] = []
        items_with_physical: list[tuple[ObjectMetadata, str, str]] = []

        for file_metadata, target_file_path in transfer_items:
            target_physical_path = self.target_client.get_posix_path(target_file_path)
            if target_physical_path is None:
                raise ValueError(f"Target path '{target_file_path}' has no POSIX path")
            safe_makedirs(os.path.dirname(target_physical_path))
            source_remote_paths.append(file_metadata.key)
            target_local_paths.append(target_physical_path)
            source_metadata.append(file_metadata)
            items_with_physical.append((file_metadata, target_file_path, target_physical_path))

        _invoke_batch_transfer(
            self.source_client.download_files,
            source_remote_paths,
            target_local_paths,
            source_metadata,
            transfer_callback=self._transfer_callback(transfer_items, target_local_paths),
        )

        for file_metadata, target_file_path, target_physical_path in items_with_physical:
            update_posix_metadata(self.target_client, target_physical_path, target_file_path, file_metadata)


class RemoteToRemoteHandler(BatchSyncHandler):
    """Handles sync between two remote storages using download_files + upload_files."""

    def _execute_batch_transfer(
        self,
        worker_id: str,
        transfer_items: list[tuple[ObjectMetadata, str]],
    ) -> None:
        temp_dir = tempfile.mkdtemp(dir=self.temp_dir)
        try:
            source_remote_paths: list[str] = []
            target_remote_paths: list[str] = []
            temp_local_paths: list[str] = []
            source_metadata: list[ObjectMetadata] = []
            attributes: list[dict[str, Any] | None] = []

            for i, (file_metadata, target_file_path) in enumerate(transfer_items):
                source_remote_paths.append(file_metadata.key)
                target_remote_paths.append(target_file_path)
                temp_local_paths.append(os.path.join(temp_dir, str(i)))
                source_metadata.append(file_metadata)
                attributes.append(file_metadata.metadata)

            _invoke_batch_transfer(
                self.source_client.download_files,
                source_remote_paths,
                temp_local_paths,
                source_metadata,
                transfer_callback=self._transfer_callback(transfer_items, temp_local_paths),
            )
            _invoke_batch_transfer(
                self.target_client.upload_files,
                target_remote_paths,
                temp_local_paths,
                attributes,
                transfer_callback=self._transfer_callback(transfer_items, temp_local_paths, local_source=True),
            )
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def create_sync_handler(
    source_client: "AbstractStorageClient",
    source_path: str,
    target_client: "AbstractStorageClient",
    target_path: str,
    preserve_source_attributes: bool,
    result_queue: QueueLike,
    error_queue: QueueLike,
    temp_dir: str | None = None,
    progress: TransferProgress | None = None,
) -> BatchSyncHandler:
    """Create the appropriate sync handler based on source/target storage types."""
    source_is_posix = source_client._is_posix_file_storage_provider()
    target_is_posix = target_client._is_posix_file_storage_provider()

    handler_class: type[BatchSyncHandler]
    if source_is_posix and target_is_posix:
        handler_class = PosixToPosixHandler
    elif source_is_posix and not _is_reference_source(source_client):
        # Bound sources need a confined download before passing local paths to a remote uploader.
        handler_class = PosixToRemoteHandler
    elif target_is_posix:
        handler_class = RemoteToPosixHandler
    else:
        handler_class = RemoteToRemoteHandler

    return handler_class(
        source_client,
        source_path,
        target_client,
        target_path,
        preserve_source_attributes,
        result_queue,
        error_queue,
        temp_dir,
        progress,
    )


# ---------------------------------------------------------------------------
# Worker process entry point
# ---------------------------------------------------------------------------


def sync_worker_process(
    source_client: "AbstractStorageClient",
    source_path: str,
    target_client: "AbstractStorageClient",
    target_path: str,
    num_worker_threads: int,
    preserve_source_attributes: bool,
    file_queue: QueueLike,
    result_queue: QueueLike,
    error_queue: QueueLike,
    shutdown_event: EventLike,
    temp_dir: str | None = None,
    track_transfers: bool = False,
    circuit_breaker: SyncCircuitBreaker | None = None,
):
    """Worker process that handles file synchronization operations.

    Consumes ``OperationBatch`` items from *file_queue* and delegates to the
    appropriate :class:`BatchSyncHandler` based on source/target storage types.
    The handler selection (POSIX-to-POSIX, POSIX-to-remote, remote-to-POSIX,
    remote-to-remote) is done once at startup, and batch APIs
    (``download_files``, ``upload_files``) are used for efficient bulk
    transfers.

    Worker threads pull directly from the shared queue for minimal dispatch
    overhead. A STOP sentinel is re-enqueued so sibling threads can also exit.
    Local worker processes stage remote-to-remote transfers under the parent-owned
    *temp_dir* so the parent can clean up after terminating them. In-process
    worker threads manage their own per-batch staging directories.
    Every worker thread's transfers consult *circuit_breaker*, which the sync's
    worker threads and processes share.
    """
    worker_id = f"process-{os.getpid()}"
    progress = (
        TransferProgress(lambda snapshot: result_queue.put((OperationType.PROGRESS, worker_id, snapshot)))
        if track_transfers
        else None
    )

    original_metadata_provider = getattr(target_client, "_metadata_provider", None)
    if original_metadata_provider:
        target_client._metadata_provider = QueueBackedMetadataProvider(original_metadata_provider, result_queue)

    try:
        handler = create_sync_handler(
            source_client,
            source_path,
            target_client,
            target_path,
            preserve_source_attributes,
            result_queue,
            error_queue,
            temp_dir,
            progress,
        )

        def _worker_loop(thread_id: str) -> None:
            scope = circuit_breaker.scope(shutdown_event) if circuit_breaker is not None else None
            with use_circuit_breaker(scope):
                _process_batches(thread_id)

        def _process_batches(thread_id: str) -> None:
            while not shutdown_event.is_set():
                batch = file_queue.get()

                if batch.operation == OperationType.STOP:
                    file_queue.put(batch)
                    break

                if batch.operation == OperationType.DELETE:
                    handler.process_delete_batch(thread_id, batch)
                elif batch.operation == OperationType.ADD:
                    handler.process_add_batch(thread_id, batch)
                elif batch.operation == OperationType.SYMLINK:
                    handler.process_symlink_batch(thread_id, batch)

        if progress is not None:
            progress.start()
        if num_worker_threads <= 1:
            _worker_loop(worker_id)
        else:
            threads: list[threading.Thread] = []
            for i in range(num_worker_threads):
                t = threading.Thread(target=_worker_loop, args=(f"{worker_id}-thread-{i}",), daemon=True)
                t.start()
                threads.append(t)
            for t in threads:
                t.join()
    finally:
        if progress is not None:
            progress.close()
        if original_metadata_provider:
            target_client._metadata_provider = original_metadata_provider
