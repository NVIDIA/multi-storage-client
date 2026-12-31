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

from __future__ import annotations  # Enables forward references in type hints

import contextlib
import io
import json
import logging
import operator
import os
import shutil
import tempfile
import threading
import time
import types
import weakref
from collections.abc import Callable, Iterator
from io import BytesIO, IOBase, StringIO
from typing import IO, TYPE_CHECKING, Any, cast
from uuid import uuid4

import xattr

from .cache import CacheManager
from .caching.read_result import CacheReadResult
from .constants import MEMORY_LOAD_LIMIT
from .instrumentation.utils import file_metrics
from .providers.base import BaseStorageProvider
from .providers.posix_file import PosixFileStorageProvider
from .types import Range, SourceVersionCheckMode, StreamingObjectWriter
from .utils import _ensure_bytes, safe_makedirs, validate_attributes

if TYPE_CHECKING:
    from .client.types import AbstractStorageClient

logger = logging.getLogger(__name__)

_DEFAULT_REMOTE_READ_BUFFER_SIZE = 8 * 1024 * 1024


class RemoteFileReader(IOBase, IO[bytes]):
    """
    A file-like object for reading large files from a remote storage provider using range requests.

    This class provides a readable and seekable interface to a file stored remotely, allowing for efficient
    range-based reading of large files without needing to load the entire file into memory.
    """

    def __init__(
        self,
        remote_path: str,
        file_size: int,
        storage_client: AbstractStorageClient,
        check_source_version: SourceVersionCheckMode = SourceVersionCheckMode.INHERIT,
    ):
        self._remote_path = remote_path
        self._file_size = file_size
        self._pos = 0
        self._storage_client = storage_client
        self._check_source_version = check_source_version
        self._buffer = CacheReadResult(b"")
        self._buffer_start = 0
        self._buffer_size = 0
        self._read_with_source: Callable[[str, Range, SourceVersionCheckMode], CacheReadResult] | None = None
        self._cache_bytes_read = 0
        configured_size = os.environ.get("MSC_REMOTE_READ_BUFFER_SIZE", str(_DEFAULT_REMOTE_READ_BUFFER_SIZE))
        if (
            configured_size != "0"
            and storage_client._cache_manager is None
            and storage_client._replica_manager is None
            and check_source_version != SourceVersionCheckMode.ENABLE
        ):
            if not configured_size.isdecimal():
                raise ValueError("MSC_REMOTE_READ_BUFFER_SIZE must be a non-negative integer in bytes.")
            self._buffer_size = int(configured_size)

    @property
    def name(self) -> str:
        return self._remote_path

    def _check_open(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed file.")

    def readable(self) -> bool:
        self._check_open()
        return True

    def writable(self) -> bool:
        self._check_open()
        return False

    def seekable(self) -> bool:
        self._check_open()
        return True

    def seek(self, position: int, whence: int = os.SEEK_SET) -> int:
        self._check_open()
        position = operator.index(position)
        whence = operator.index(whence)
        if whence == os.SEEK_SET:
            if position < 0:
                raise ValueError(f"negative seek value {position}")
        elif whence == os.SEEK_CUR:
            position = max(0, self._pos + position)
        elif whence == os.SEEK_END:
            position = max(0, self._file_size + position)
        else:
            raise ValueError(f"invalid whence ({whence}, should be 0, 1 or 2)")
        self._pos = position
        if not self._buffer_size:
            self._buffer = CacheReadResult(b"")
        return self._pos

    def tell(self) -> int:
        self._check_open()
        return self._pos

    def _read_range(self, offset: int, size: int) -> CacheReadResult:
        byte_range = Range(offset=offset, size=size)
        if self._read_with_source is not None:
            result = self._read_with_source(self._remote_path, byte_range, self._check_source_version)
        else:
            result = CacheReadResult(
                self._storage_client.read(
                    self._remote_path, byte_range=byte_range, check_source_version=self._check_source_version
                )
            )
        # Convert bytes-like buffers to Python bytes to support operations like startswith().
        if isinstance(result.data, bytes):
            return result
        return CacheReadResult(_ensure_bytes(result.data), result.cached_ranges)

    def _buffered_data(self, size: int) -> bytes:
        start = self._pos - self._buffer_start
        return self._buffer.data[start : start + size] if start >= 0 else b""

    def _fill_buffer(self, offset: int, size: int) -> CacheReadResult:
        self._buffer = self._read_range(offset, min(size, self._file_size - offset))
        self._buffer_start = offset
        return self._buffer

    def _account_slice(self, result: CacheReadResult, start: int, size: int) -> None:
        if self._read_with_source is not None:
            self._cache_bytes_read += result.cached_bytes(start, size)

    def read(self, size: int | None = -1) -> bytes:
        """Read up to ``size`` bytes from the current position."""
        self._check_open()
        size = -1 if size is None else operator.index(size)
        available = self._file_size - self._pos
        if size == 0 or available <= 0:
            return b""
        length = available if size < 0 else min(size, available)
        data = self._buffered_data(length)
        if data:
            self._account_slice(self._buffer, self._pos - self._buffer_start, len(data))
        remaining = length - len(data)
        if remaining:
            offset = self._pos + len(data)
            if size >= 0 and length < self._buffer_size:
                result = self._fill_buffer(offset, self._buffer_size)
                tail = result.data[:remaining]
            else:
                result = self._read_range(offset, remaining)
                tail = result.data
            self._account_slice(result, 0, len(tail))
            data += tail
        self._pos += len(data)
        return data

    def readinto(self, b: Any) -> int:
        """Read bytes into a writable buffer and return the number of bytes read."""
        with memoryview(b).cast("B") as buffer:
            if buffer.readonly:
                raise TypeError("readinto() requires a writable buffer")
            data = self.read(len(buffer))
            buffer[: len(data)] = data
            return len(data)

    def readline(self, size: int | None = -1) -> bytes:
        """Read one line, limited to ``size`` bytes when non-negative."""
        self._check_open()
        size = -1 if size is None else operator.index(size)
        remaining = self._file_size - self._pos
        if size >= 0:
            remaining = min(remaining, size)
        chunks = []
        while remaining > 0:
            start = 0
            if self._check_source_version == SourceVersionCheckMode.ENABLE:
                result = self._read_range(self._pos, min(remaining, io.DEFAULT_BUFFER_SIZE))
            else:
                result = self._buffer
                start = self._pos - self._buffer_start
                if not 0 <= start < len(result.data):
                    result = self._fill_buffer(self._pos, self._buffer_size or io.DEFAULT_BUFFER_SIZE)
                    start = 0
            data = result.data
            if not data:
                break
            end = min(start + remaining, len(data))
            newline = data.find(b"\n", start, end)
            if newline >= 0:
                end = newline + 1
            chunks.append(data[start:end])
            count = end - start
            self._account_slice(result, start, count)
            self._pos += count
            if newline >= 0:
                break
            remaining -= count
        return b"".join(chunks)

    def peek(self, size: int = 0) -> bytes:
        """Return read-ahead bytes without advancing the position."""
        self._check_open()
        available = self._file_size - self._pos
        if available <= 0:
            return b""
        if self._check_source_version == SourceVersionCheckMode.ENABLE:
            length = min(size, io.DEFAULT_BUFFER_SIZE) if size > 0 else io.DEFAULT_BUFFER_SIZE
            return self._read_range(self._pos, min(available, length)).data
        data = self._buffered_data(available)
        return data or self._fill_buffer(self._pos, self._buffer_size or io.DEFAULT_BUFFER_SIZE).data

    @property
    def mode(self) -> str:
        return "rb"

    def fileno(self) -> int:
        self._check_open()
        # Remote file readers don't have real file descriptors, but some libraries (like energon)
        # expect fileno() to work for operations like os.posix_fadvise().
        # Return a temporary file descriptor to avoid UnsupportedOperation errors.
        if not hasattr(self, "_temp_fd_holder"):
            self._temp_fd_holder = tempfile.TemporaryFile()  # noqa: SIM115
        return self._temp_fd_holder.fileno()

    def write(self, b: Any) -> int:
        raise io.UnsupportedOperation("write operation is not supported on this file")

    def writelines(self, lines: Any) -> None:
        raise io.UnsupportedOperation("writelines operation is not supported on this file")

    def truncate(self, size: int | None = None) -> int:
        raise io.UnsupportedOperation("truncate operation is not supported on this file")

    def close(self) -> None:
        """Close the reader and release its temporary file descriptor."""
        super().close()
        self._buffer = CacheReadResult(b"")
        # Clean up temporary file descriptor if it was created
        if hasattr(self, "_temp_fd_holder"):
            self._temp_fd_holder.close()
            delattr(self, "_temp_fd_holder")


# pylint: disable=abstract-method
class _StreamingFile(IOBase):
    """
    Forward-only binary file backed by a :py:class:`StreamingObjectWriter`.

    Close publishes the object; a failed close keeps raising. The finalizer aborts instead of publishing.
    """

    def __init__(self, writer: StreamingObjectWriter, name: str):
        self._writer = writer
        self._name = name
        self._published = False
        self._aborted = False
        self._placeholder: IO | None = None

    @property
    def closed(self) -> bool:
        return self._published or self._aborted

    @property
    def mode(self) -> str:
        return "wb"

    def readable(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def write(self, b: Any) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        return self._writer.write(b)

    def tell(self) -> int:
        return self._writer.tell()

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        position = self._writer.tell()
        if (whence == os.SEEK_SET and offset == position) or (whence in (os.SEEK_CUR, os.SEEK_END) and offset == 0):
            return position
        raise io.UnsupportedOperation(f"Streaming writes to {self._name} are forward-only; seek is not supported.")

    def truncate(self, size: int | None = None) -> int:
        raise io.UnsupportedOperation(f"Streaming writes to {self._name} do not support truncate.")

    def fileno(self) -> int:
        """
        Return a placeholder descriptor, as buffered files do, so ``os.fsync(f.fileno())`` succeeds cheaply.

        It is not the object: bytes written to it are lost and syncing it does not wait for parts (use :py:meth:`sync`).
        """
        if self._placeholder is None:
            self._placeholder = tempfile.TemporaryFile()  # noqa: SIM115
        return self._placeholder.fileno()

    def _release_placeholder(self) -> None:
        if self._placeholder is not None:
            self._placeholder.close()
            self._placeholder = None

    def flush(self) -> None:
        if not self.closed:
            self._writer.flush()

    def sync(self) -> None:
        if not self.closed:
            self._writer.sync()

    def close(self) -> None:
        if self.closed:
            return
        self._writer.close()
        self._published = True
        self._release_placeholder()

    def abort(self) -> None:
        if self.closed:
            return
        self._release_placeholder()
        # Closed only once the abort succeeds, so a failed abort is not reported as cleaned up.
        self._writer.abort()
        self._aborted = True

    def __del__(self) -> None:
        if self.closed:
            return
        logger.warning(
            "Streaming write to %s was not closed successfully; aborting any unpublished upload.", self._name
        )
        try:
            self.abort()
        except Exception:
            logger.warning("Failed to abort the streaming upload to %s.", self._name, exc_info=True)


_reference_descriptors: weakref.WeakSet[io.FileIO] = weakref.WeakSet()


def _close_reference_descriptors() -> None:
    # Closing the raw FD avoids inherited buffered-I/O locks.
    for raw in list(_reference_descriptors):
        raw.close()
    _reference_descriptors.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_close_reference_descriptors)


class _ProcessLocalStream:
    _open_pid: int | None = None
    _stream: IO

    def _check_reference_open(self, client: AbstractStorageClient, mode: str) -> None:
        if client._config.read_only is True:
            client._ensure_open_mode(mode)
            client._ensure_current_process()
            self._open_pid = os.getpid()

    def _inherited_stream(self) -> bool:
        return self._open_pid is not None and self._open_pid != os.getpid()

    def _check_stream_process(self) -> None:
        if self._inherited_stream():
            raise PermissionError("An open reference stream cannot be used after fork. Reopen the file in the child.")

    @property
    def _file(self) -> IO:
        self._check_stream_process()
        return self._stream

    def _track_descriptor(self, stream: IO) -> None:
        if self._open_pid is not None:
            buffer = getattr(stream, "buffer", stream)
            raw = getattr(buffer, "raw", buffer)
            if isinstance(raw, io.FileIO):
                _reference_descriptors.add(raw)

    @_file.setter
    def _file(self, value: IO) -> None:
        self._track_descriptor(value)
        self._stream = value


class ObjectFile(_ProcessLocalStream, IOBase, IO):
    """
    A file-like object that handles remote file access with asynchronous downloads.

    This class provides a non-blocking way to open a remote file via a specified `StorageProvider`, allowing
    operations such as reading or writing to be performed as if the file was local. When a file is prefetched,
    the download runs in the background, and operations such as `read`, `seek`, or `tell` wait for it to complete.
    Binary files can also be read on demand through range requests.

    For files opened in write mode ('wb'), the class writes locally to a specified path and uploads the file
    to the remote storage when the file is closed. A 'wb' file opened with ``writer_options`` is forward-only
    instead: parts upload while data is written, close publishes the object, and leaving a ``with`` block by an
    exception (or calling :py:meth:`discard`) aborts the upload without publishing.
    """

    _mode: str
    _remote_path: str
    _storage_client: AbstractStorageClient
    _cache_manager: CacheManager | None = None
    _cache_bytes_provider: BaseStorageProvider | None = None

    _local_path: str | None = None
    _attributes: dict[str, Any] | None = None
    _streaming_writer: StreamingObjectWriter | None = None

    def __init__(
        self,
        storage_client: AbstractStorageClient,
        remote_path: str,
        mode: str = "rb",
        encoding: str | None = None,
        disable_read_cache: bool = False,
        memory_load_limit: int = MEMORY_LOAD_LIMIT,
        check_source_version: SourceVersionCheckMode = SourceVersionCheckMode.INHERIT,
        attributes: dict[str, Any] | None = None,
        prefetch_file: bool | None = None,
        streaming_writer: StreamingObjectWriter | None = None,
        *,
        errors: str | None = None,
        newline: str | None = None,
    ):
        """
        Initialize the ObjectFile instance.

        :param storage_client: The storage client responsible for handling the remote file.
        :param remote_path: The path to the remote file.
        :param mode: The file mode ('r', 'w', 'rb' or 'wb'). Defaults to 'rb'.
        :param encoding: The encoding to use for text mode. Defaults to None.
        :param disable_read_cache: When set to True, disables caching for the file content. This parameter is only applicable when the mode is "r" or "rb".
        :param memory_load_limit: Size limit in bytes for loading files into memory. Defaults to 512MB. This parameter is only applicable when the mode is "r" or "rb".
        :param check_source_version: Whether to check the source version of cached objects.
        :param attributes: The attributes to add to the file if a new file is created.
        :param prefetch_file: If False, binary reads fetch ranges on demand, including for uncached files within
            ``memory_load_limit``. If None, inherits from the cache configuration or defaults to True without a cache.
        :param streaming_writer: A writer that publishes the object on close. Only valid with mode 'wb', which then
            streams the object instead of buffering it until close.
        :param errors: How to handle encoding and decoding errors in text mode.
        :param newline: Controls line endings in text mode.
        """
        self._check_reference_open(storage_client, mode)
        if mode not in ("r", "w", "rb", "wb", "a", "ab"):
            raise ValueError(f'Invalid mode "{mode}", only "w", "r", "a", "wb", "rb" and "ab" are supported.')

        if not remote_path:
            raise ValueError('Missing parameter "remote_path"')

        if streaming_writer is not None and mode != "wb":
            raise ValueError(f'Streaming writes require mode "wb", got "{mode}".')

        self._mode = mode
        self._storage_client = storage_client
        self._remote_path = remote_path
        self._encoding = encoding
        self._errors = errors
        self._newline = newline
        self._text_buffer: BytesIO | None = None
        self._cache_manager = storage_client._cache_manager
        self._memory_load_limit = memory_load_limit
        self._open_files = []
        self._download_error: Exception | None = None
        self._check_source_version = check_source_version
        self._streaming_writer = streaming_writer

        if disable_read_cache:
            self._cache_manager = None

        if prefetch_file is not None:
            self._prefetch_file = prefetch_file
        elif self._cache_manager:
            self._prefetch_file = self._cache_manager.prefetch_file()
        else:
            self._prefetch_file = True

        if self._cache_manager:
            # Use local file as the fileobj
            if self._mode in ("r", "rb"):
                self._download_complete = threading.Event()

                # Cache-first optimization: if version checking is disabled and file is cached,
                # open directly from cache without HEAD request
                need_version_check = self._check_source_version == SourceVersionCheckMode.ENABLE or (
                    self._check_source_version == SourceVersionCheckMode.INHERIT
                    and self._cache_manager.check_source_version()
                )

                cached_file = None
                if not need_version_check:
                    cached_file = self._cache_manager.open(
                        self._remote_path,
                        mode=self._mode,
                        check_source_version=SourceVersionCheckMode.DISABLE,
                        encoding=self._text_encoding(),
                        errors=self._errors,
                        newline=self._newline,
                    )
                if cached_file is not None:
                    self._file = cached_file
                    self._open_files.append(self._file)
                    self._track_cached_file_reads()
                    self._download_complete.set()
                else:
                    # Cache miss or version check needed - fetch metadata and proceed with download
                    self._object_metadata = self._storage_client.info(self._remote_path)

                    # RemoteFileReader only supports binary mode, so force prefetch for text mode
                    if self._prefetch_file or self._mode == "r":
                        # Use threaded download for prefetch
                        self._download_thread = threading.Thread(target=self._download_file)
                        self._download_thread.start()
                    else:
                        # Use RemoteFileReader directly for non-prefetch (binary mode only)
                        self._open_large_file()
            else:
                # Write or append
                self._create_fileobj()
        else:
            if self._mode in ("r", "rb"):
                self._object_metadata = self._storage_client.info(self._remote_path)
                self._download_complete = threading.Event()
                # Range reads can still use a configured cache when this open disables read caching.
                if (
                    self._mode == "rb"
                    and not self._prefetch_file
                    and storage_client._cache_manager is None
                    and storage_client._replica_manager is None
                    and self._object_metadata.type == "file"
                    and self._object_metadata.symlink_target is None
                ):
                    if self._object_metadata.content_length:
                        self._open_large_file()
                    else:
                        self._create_fileobj()
                        self._download_complete.set()
                else:
                    self._download_thread = threading.Thread(target=self._download_fileobj)
                    self._download_thread.start()
            else:
                # Write or append
                self._create_fileobj()

        if attributes:
            self._attributes = attributes

    @property
    def _streaming(self) -> bool:
        return self._streaming_writer is not None

    def _create_fileobj(self) -> None:
        """
        Create a file-like object depends on the mode.
        """
        if self._streaming_writer is not None:
            self._file = cast(IO, _StreamingFile(self._streaming_writer, self._remote_path))
            return

        if self._mode in ("rb", "wb", "ab"):
            self._file = BytesIO()
        elif self._mode in ("r", "w") and (
            self._encoding is not None or self._errors is not None or self._newline is not None
        ):
            # Providers encode and decode StringIO themselves. Transfer bytes and apply the requested options here.
            self._text_buffer = BytesIO()
            self._file = io.TextIOWrapper(
                self._text_buffer,
                encoding=self._encoding if self._encoding is not None else "utf-8",
                errors=self._errors,
                # With only an encoding, leave line endings as they are, like StringIO does.
                newline="" if self._errors is None and self._newline is None else self._newline,
            )
        else:
            self._file = StringIO()

        self._open_files.append(self._file)

    def _text_encoding(self) -> str | None:
        """
        Return the encoding to pass to the builtin ``open`` for the file's mode.

        :return: The configured encoding for text modes, or ``None`` for binary modes
            (``open`` rejects a non-``None`` encoding for binary modes).
        """
        return self._encoding if "b" not in self._mode else None

    def _download_file(self) -> None:
        """
        Download the file to the cache directory.
        """
        try:
            if not self._cache_manager:
                raise ValueError(f"Cannot download file {self._remote_path}, cache is not configured.")

            # Check if the file can be put into the cache
            if self._object_metadata.content_length >= self._cache_manager.get_max_cache_size():
                logger.warning(
                    f'The object "{self._remote_path}" is not cached because the file size ({self._object_metadata.content_length}) '
                    f"exceeds the cache size ({self._cache_manager.get_max_cache_size()}). Please increase the cache size "
                    f"in the config file to cache the file."
                )

                return self._open_large_file()

            if self._check_source_version == SourceVersionCheckMode.INHERIT:
                if self._cache_manager.check_source_version():
                    source_version = self._object_metadata.etag
                else:
                    source_version = None
            elif self._check_source_version == SourceVersionCheckMode.ENABLE:
                source_version = self._object_metadata.etag
            else:
                source_version = None

            cached = True
            if not self._cache_manager.contains(
                key=self._remote_path, check_source_version=self._check_source_version, source_version=source_version
            ):
                # Download file and put it into the cache
                file_lock = self._cache_manager.acquire_lock(self._remote_path)
                with file_lock:
                    if not self._cache_manager.contains(
                        key=self._remote_path,
                        check_source_version=self._check_source_version,
                        source_version=source_version,
                    ):
                        cached = False
                        # The process writes the file to a temporary file and move it to the cache directory.
                        temp_file_path = self._generate_temp_file_path()
                        try:
                            self._storage_client.download_file(self._remote_path, temp_file_path, self._object_metadata)
                            self._cache_manager.set(self._remote_path, temp_file_path, source_version)
                        finally:
                            self._cleanup_temp_file(temp_file_path)

            file_object = self._cache_manager.open(
                self._remote_path,
                self._mode,
                source_version,
                self._check_source_version,
                encoding=self._text_encoding(),
                errors=self._errors,
                newline=self._newline,
            )
            if file_object is None:
                raise FileNotFoundError(f"Unexpected error, file not found at {self._remote_path}")

            self._file = file_object
            self._open_files.append(self._file)
            if cached:
                self._track_cached_file_reads()
        except Exception as error:
            self._download_error = error
        finally:
            self._download_complete.set()

    def _track_cached_file_reads(self) -> None:
        provider = self._storage_client._storage_provider
        if self._mode == "rb" and isinstance(provider, BaseStorageProvider) and provider._cache_read_metrics_enabled():
            self._cache_bytes_provider = provider

    def _generate_temp_file_path(self) -> str:
        """
        Generate a temporary file path. If the cache is enabled, the file will be stored in the cache directory.
        """
        if self._cache_manager:
            return self._cache_manager.generate_temp_file_path()

        with tempfile.NamedTemporaryFile(mode=self._mode) as temp_file:
            return temp_file.name

    @staticmethod
    def _cleanup_temp_file(path: str) -> None:
        """Remove disposable cache/append staging after its transfer has stopped.

        This operation owns the temporary path and will not reuse it in a later
        call. Remove the file and its entire adjacent download-state directory
        regardless of marker contents. Call only after download retries finish.
        Log cleanup errors without replacing the transfer's original error.

        :param path: Temporary local destination owned by this file operation.
        """
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError as error:
            logger.warning("Could not remove temporary file %s: %s", path, error)

        state_dir = os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".msc-dl")
        try:
            shutil.rmtree(state_dir)
        except FileNotFoundError:
            pass
        except OSError as error:
            logger.warning("Could not remove temporary download state %s: %s", state_dir, error)

    def _download_fileobj(self) -> None:
        """
        Download the file to a file-like object.
        """
        try:
            file_size = self._object_metadata.content_length

            if file_size > self._memory_load_limit:
                return self._open_large_file()

            self._create_fileobj()
            self._storage_client.download_file(
                self._remote_path, self._text_buffer or self._file, self._object_metadata
            )
            self._file.seek(0)
        except Exception as error:
            self._download_error = error
        finally:
            self._download_complete.set()

    def _open_large_file(self) -> None:
        """
        Use RemoteFileReader to open the file without keeping the data in memory.
        """
        file_size = self._object_metadata.content_length

        # Only support binary mode in reading large files
        if self._mode == "r":
            raise ValueError(
                f"Failed to open large file {self._remote_path} in text mode; "
                f'use mode "rb" to open files larger than {self._memory_load_limit}.'
            )
        reader = RemoteFileReader(
            self._remote_path,
            file_size,
            self._storage_client,
            check_source_version=self._check_source_version,
        )
        provider = self._storage_client._storage_provider
        if (
            self._storage_client._cache_manager
            and isinstance(provider, BaseStorageProvider)
            and provider._cache_read_metrics_enabled()
        ):
            from .client.client import StorageClient
            from .client.single import SingleStorageClient

            client = self._storage_client
            if isinstance(client, StorageClient):
                client = client.delegate
            if isinstance(client, SingleStorageClient):
                reader._read_with_source = client._read_with_source
                self._cache_bytes_provider = provider
        self._file = reader
        self._open_files.append(self._file)
        self._download_complete.set()

    @property
    def name(self) -> str:
        return self._remote_path

    def _wait_for_download(self) -> None:
        self._check_stream_process()
        self._download_complete.wait()
        if self._download_error is not None:
            raise OSError(f"Failed to download file {self._remote_path}") from self._download_error

    @property
    def closed(self) -> bool:
        """Return whether the local file is unavailable or closed."""
        if self._inherited_stream():
            return True
        if self.readable() and hasattr(self, "_download_thread") and self._download_thread.is_alive():
            self._download_complete.wait()
        return not hasattr(self, "_file") or self._file.closed

    def read(self, size: int | None = -1) -> Any:
        """Read and return up to ``size`` bytes or characters."""
        if self.readable():
            self._wait_for_download()
        return self._deliver_read(self._file.read, -1 if size is None else size)

    def _deliver_read(self, read: Callable[..., Any], *args: Any, byte_count: Callable[[Any], int] = len) -> Any:
        provider = self._cache_bytes_provider
        if provider is None:
            return read(*args)

        stream = self._file
        if isinstance(stream, RemoteFileReader):
            # A single delivery can consume multiple ranges, including buffered data from earlier calls.
            cache_before = stream._cache_bytes_read
            result = read(*args)
            cache_bytes = stream._cache_bytes_read - cache_before
        else:
            result = read(*args)
            cache_bytes = byte_count(result)
        provider._record_cache_read(cache_bytes)
        return result

    def readable(self) -> bool:
        return self._mode in ("r", "rb")

    def writable(self) -> bool:
        return self._mode in ("w", "wb", "a", "ab")

    def seekable(self) -> bool:
        """Return whether the underlying file supports seeking."""
        if self.readable():
            self._wait_for_download()
        return self._file.seekable()

    def seek(self, position: int, whence: int = 0) -> int:
        """Change the stream position and return the new position."""
        if self.readable():
            self._wait_for_download()
        return self._file.seek(position, whence)

    def tell(self) -> int:
        """Return the current stream position."""
        if self.readable():
            self._wait_for_download()
        return self._file.tell()

    def readline(self, size: int | None = -1) -> Any:
        """Read and return one line, limited to ``size`` when non-negative."""
        if self.readable():
            self._wait_for_download()
        return self._deliver_read(self._file.readline, -1 if size is None else size)

    def readlines(self, hint: int = -1) -> list[Any]:
        """Read and return all remaining lines."""
        if self.readable():
            self._wait_for_download()
        return self._deliver_read(self._file.readlines, byte_count=lambda lines: sum(map(len, lines)))

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        if self.readable():
            self._wait_for_download()
        return self._deliver_read(next, self._file)

    def __enter__(self) -> ObjectFile:  # noqa: PYI034
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> None:
        if exc_type is not None and self._streaming:
            try:
                self.discard()
            except Exception:
                logger.warning("Failed to abort the streaming upload to %s.", self._remote_path, exc_info=True)
            return
        self.close()

    def __del__(self) -> None:
        if self._streaming:
            # The streaming file's own finalizer aborts; never publish from garbage collection.
            return
        super().__del__()

    @property
    def mode(self) -> str:
        return self._file.mode

    def isatty(self) -> bool:
        """Return whether the underlying file is connected to a terminal."""
        if self.readable():
            self._wait_for_download()
        return self._file.isatty()

    def fileno(self) -> int:
        """
        Return a file descriptor for the underlying file.

        In-memory files (``StringIO``/``BytesIO``) have no descriptor, so a single temporary file is created on
        first use and its descriptor is returned on every call; it is released by :py:meth:`close`.
        """
        if self.readable():
            self._wait_for_download()

        if self._text_buffer is not None or isinstance(self._file, (StringIO, BytesIO)):
            # In-memory file objects (StringIO/BytesIO) don't have real file descriptors.
            # Create a temporary file once and return its file descriptor when needed for operations that require one.
            if not hasattr(self, "_temp_fd_holder"):
                self._temp_fd_holder = tempfile.TemporaryFile()  # noqa: SIM115
                self._track_descriptor(self._temp_fd_holder)
                self._open_files.append(self._temp_fd_holder)
            return self._temp_fd_holder.fileno()

        return self._file.fileno()

    def write(self, b: Any) -> int:
        if self._open_pid is not None:
            self._storage_client._ensure_writable()
        return self._file.write(b)

    def writelines(self, lines: Any) -> None:
        if self._open_pid is not None:
            self._storage_client._ensure_writable()
        self._file.writelines(lines)

    def truncate(self, size: int | None = None) -> int:
        if self._open_pid is not None:
            self._storage_client._ensure_writable()
        return self._file.truncate(size)

    def flush(self) -> None:
        """Raise errors from streaming parts that already finished, without waiting. Does nothing for buffered writes."""
        if self._streaming:
            self._file.flush()

    def readinto(self, b: Any) -> int:
        """Read bytes into ``b`` and return the number of bytes read."""
        if self.readable():
            self._wait_for_download()
        readinto = getattr(self._file, "readinto", None)
        if readinto is not None:
            return self._deliver_read(readinto, b, byte_count=int)
        raise io.UnsupportedOperation(f"readinto operation is not supported on file {self._remote_path}")

    def readall(self) -> Any:
        return self.read(-1)

    def close(self) -> None:
        """
        Close the file, uploading its content first in write or append mode.

        Local temporary files, including the descriptor placeholder created by :py:meth:`fileno`, are released
        even if the upload raises.
        """
        # If the file is already closed, return immediately.
        if self.closed:
            return

        try:
            if self.readable():
                # Ensure the download thread finishes (if it exists)
                if hasattr(self, "_download_thread") and self._download_thread.is_alive():
                    self._download_thread.join()
            else:
                self._upload_file()
        finally:
            # Release local files and the fileno() placeholder even when the upload fails.
            for fp in self._open_files:
                fp.close()

    def _upload_file(self) -> None:
        """
        Upload the file to object store.
        """
        if self._streaming:
            self._file.close()
        elif self._mode in ("w", "wb"):
            self._file.seek(0)
            self._storage_client.upload_file(
                self._remote_path, self._text_buffer or self._file, attributes=self._attributes
            )
        elif self._mode in ("a", "ab"):
            # The append mode downloads the file first (if applicable), then upload it again with the appended content.
            temp_file_path = self._generate_temp_file_path()
            try:
                try:
                    self._storage_client.download_file(self._remote_path, temp_file_path)
                    if os.path.getsize(temp_file_path) > self._memory_load_limit:
                        logger.warning(
                            "The append mode ('a' or 'ab') is not suitable for appending to large files. "
                            "The file at '%s' exceeds the recommended size threshold "
                            "(%d bytes). This operation will result in poor performance "
                            "due to the need to download and re-upload the entire file.",
                            self._remote_path,
                            self._memory_load_limit,
                        )
                except FileNotFoundError:
                    pass

                # Append the content to the downloaded file
                with open(
                    temp_file_path, self._mode, encoding=self._encoding, errors=self._errors, newline=self._newline
                ) as fp:
                    self._file.seek(0)
                    fp.write(self._file.read())

                self._storage_client.upload_file(self._remote_path, temp_file_path, attributes=self._attributes)
            finally:
                # Remove the staging file even if the download, append or upload failed.
                self._cleanup_temp_file(temp_file_path)

    def resolve_filesystem_path(self) -> str:
        """
        Get filesystem path for the file content. Only available in read modes.

        With cache manager: Returns path to cached file after download completes.
        Without cache manager: Creates and returns path to temporary file with copied content.

        :return: Path to local file in read mode, raises a ValueError in write mode
        """
        self._storage_client._ensure_path_export_allowed()
        if self.readable():
            self._wait_for_download()
            if self._cache_manager:
                # Get the cached path of the file
                return self._file.name
            else:
                logger.warning(
                    f"Creating temporary file for {self._remote_path}. For better performance, please enable cache in the MSC config file."
                )
                # Create a temporary file and write the original bytes to it, whatever encoding they are in
                temp_file = tempfile.NamedTemporaryFile(mode="wb", prefix=".msc_", delete=False)  # noqa: SIM115
                try:
                    self._file.seek(0)  # raises if this file is closed
                    if isinstance(self._file, RemoteFileReader):
                        # The object was not downloaded when it was opened, so download it to the file, by its current
                        # size. A replica upload may still read the file under this name after the download returns.
                        self._storage_client.download_file(self._remote_path, temp_file.name)
                    else:
                        if self._text_buffer is not None:
                            content = self._text_buffer.getvalue()
                        else:
                            content = self._file.read()
                            if isinstance(content, str):
                                # Storage providers decode StringIO destinations as UTF-8.
                                content = content.encode("utf-8")
                        temp_file.write(content)
                        # The caller opens the file by its path.
                        temp_file.flush()
                except BaseException:
                    # After a failed write, close() tries to write the rest again and can fail too.
                    with contextlib.suppress(OSError):
                        temp_file.close()
                    self._cleanup_temp_file(temp_file.name)
                    raise
                self._open_files.append(temp_file)
                return temp_file.name
        else:
            raise ValueError("resolve_filesystem_path operation not supported in write mode")

    def fsync(self) -> None:
        """Wait for submitted streaming parts. The object is published only by :py:meth:`close`."""
        if self._streaming:
            cast(_StreamingFile, self._file).sync()

    def discard(self) -> None:
        """Abort a streaming upload without publishing it. Does nothing for buffered writes."""
        if self._streaming:
            cast(_StreamingFile, self._file).abort()


class PosixFile(_ProcessLocalStream, IOBase, IO):
    """
    A file-like object that wraps a POSIX file.

    This class provides a standardized interface to interact with local files, integrating features
    such as tracing file operations with OpenTelemetry spans.

    The class implements atomic write semantics by writing to a temporary file and then renaming it
    to the target file upon close. This ensures that other processes reading the file will either
    see the old content or the new content, but never partial content.
    """

    _storage_client: AbstractStorageClient
    _attributes: dict[str, Any] | None = None

    def __init__(
        self,
        storage_client: AbstractStorageClient,
        path: str,
        mode: str = "rb",
        buffering: int = -1,
        encoding: str | None = None,
        atomic: bool = True,
        attributes: dict[str, Any] | None = None,
        *,
        errors: str | None = None,
        newline: str | None = None,
    ):
        self._check_reference_open(storage_client, mode)
        self._storage_client = storage_client

        # If metadata provider is enabled, resolve the logical path to physical path.
        if storage_client._metadata_provider:
            resolved = storage_client._metadata_provider.realpath(path)
            if not resolved.exists:
                raise FileNotFoundError(f"The file at path '{path}' was not found.")
            realpath = resolved.physical_path
        else:
            realpath = path

        # Required to get the absolute POSIX path.
        storage_provider = cast(PosixFileStorageProvider, storage_client._storage_provider)
        self._real_path = storage_provider._prepend_base_path(realpath)

        self._path = path
        self._mode = mode
        self._atomic = atomic

        # Ensure the parent directory exists only for write/append modes
        if "w" in mode or "a" in mode:
            safe_makedirs(os.path.dirname(self._real_path))

        if "w" in mode and self._atomic:
            # Create a temporary file in the same directory as the target file
            temp_path = os.path.join(os.path.dirname(self._real_path), f".msc-{uuid4().hex}.tmp")
            try:
                self._file = open(  # noqa: SIM115
                    temp_path, mode=mode, buffering=buffering, encoding=encoding, opener=self._open_temp_file
                )
            except BaseException:
                self._cleanup_failed_write()
                raise
        else:
            self._file = storage_provider._open_file(self._real_path, mode=mode, buffering=buffering, encoding=encoding)

        if errors is not None or newline is not None:
            cast(io.TextIOWrapper, self._file).reconfigure(errors=errors, newline=newline)

        self._file_descriptor_open_time = time.perf_counter()
        self._file_descriptor_close_callback: Callable[[float], None] | None = None
        try:
            self._file_descriptor_close_callback = storage_provider._record_file_descriptor_open(mode=self._mode)
        except Exception as error:
            logger.warning("Failed to initialize file descriptor metrics: %s", error, exc_info=True)

        self._attributes = attributes

    def _open_temp_file(self, path: str, flags: int) -> int:
        fd = os.open(path, flags | os.O_EXCL, 0o666)
        self._temp_path = path
        return fd

    def _cleanup_failed_write(self) -> None:
        if not hasattr(self, "_temp_path"):
            return
        try:
            os.unlink(self._temp_path)
        except FileNotFoundError:
            pass
        except OSError as error:
            logger.warning("Could not remove temporary file %s: %s", self._temp_path, error)

    @property
    def name(self) -> str:
        return self._path

    @property
    def closed(self) -> bool:
        return self._inherited_stream() or self._file.closed

    @file_metrics(operation=BaseStorageProvider._Operation.READ)
    def read(self, size: int = -1) -> Any:
        return self._file.read(size)

    def readable(self) -> bool:
        return self._file.readable()

    def writable(self) -> bool:
        return self._file.writable()

    def seekable(self) -> bool:
        return self._file.seekable()

    def seek(self, position: int, whence: int = 0) -> int:
        return self._file.seek(position, whence)

    def tell(self) -> int:
        return self._file.tell()

    @file_metrics(operation=BaseStorageProvider._Operation.READ)
    def readline(self, size: int = -1) -> Any:
        return self._file.readline(size)

    @file_metrics(operation=BaseStorageProvider._Operation.READ)
    def readlines(self, hint: int = -1) -> list[Any]:
        return self._file.readlines()

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        return next(self._file)

    def __enter__(self) -> PosixFile:  # noqa: PYI034
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> None:
        self.close()

    @property
    def mode(self) -> str:
        return self._file.mode

    def isatty(self) -> bool:
        return self._file.isatty()

    def fileno(self) -> int:
        return self._file.fileno()

    @file_metrics(operation=BaseStorageProvider._Operation.WRITE)
    def write(self, b: Any) -> int:
        return self._file.write(b)

    @file_metrics(operation=BaseStorageProvider._Operation.WRITE)
    def writelines(self, lines: Any) -> None:
        self._file.writelines(lines)

    @file_metrics(operation=BaseStorageProvider._Operation.WRITE)
    def truncate(self, size: int | None = None) -> int:
        return self._file.truncate(size)

    def flush(self) -> None:
        self._file.flush()

    @file_metrics(operation=BaseStorageProvider._Operation.READ)
    def readinto(self, b: Any) -> int:
        if hasattr(self._file, "readinto"):
            return self._file.readinto(b)  # type: ignore
        raise io.UnsupportedOperation(f"readinto operation is not supported on file {self._file.name}")

    @file_metrics(operation=BaseStorageProvider._Operation.READ)
    def readall(self) -> Any:
        """Read and return all remaining data from the file."""
        # Call the underlying file directly; going through the decorated read() would emit READ metrics twice.
        return self._file.read(-1)

    def close(self) -> None:
        """
        Close the file and rename the temporary file to the target file if atomic write is enabled.
        """
        # If the file is already closed, return immediately.
        if self.closed:
            return

        self._close_descriptor()
        if self._atomic and "w" in self._mode:
            try:
                self._set_attributes(self._temp_path)
                # Rename the temporary file to the target file
                os.rename(self._temp_path, self._real_path)
            except BaseException:
                self._cleanup_failed_write()
                raise
        elif "w" in self._mode or "a" in self._mode:
            self._set_attributes(self._real_path)

    def _close_descriptor(self) -> None:
        try:
            self._file.close()
        except BaseException:
            self._cleanup_failed_write()
            raise
        finally:
            if self._file.closed:
                self._record_file_descriptor_release()

    def _set_attributes(self, path: str) -> None:
        validated_attributes = validate_attributes(self._attributes)
        if validated_attributes:
            try:
                xattr.setxattr(path, "user.json", json.dumps(validated_attributes).encode("utf-8"))
            except OSError as e:
                logger.warning("Failed to set extended attributes on %s: %s", self._real_path, e)

    def resolve_filesystem_path(self) -> str:
        """Return the local filename for an ordinary POSIX profile."""
        self._storage_client._ensure_path_export_allowed()
        return self._file.name

    def fsync(self) -> None:
        os.fsync(self.fileno())

    def discard(self) -> None:
        """
        Discard the temporary file if it exists.
        """
        # If the file is already closed, return immediately.
        if self.closed:
            return

        if self._atomic and "w" in self._mode:
            self._close_descriptor()
            os.unlink(self._temp_path)

    def _record_file_descriptor_release(self) -> None:
        if self._file_descriptor_close_callback is None:
            return

        duration = time.perf_counter() - self._file_descriptor_open_time
        try:
            self._file_descriptor_close_callback(duration)
        except Exception as error:
            logger.warning("Failed to finalize file descriptor metrics: %s", error, exc_info=True)
