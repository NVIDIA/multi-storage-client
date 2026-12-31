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
import glob
import json
import logging
import os
import shutil
import stat
import tempfile
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from enum import Enum
from functools import partial
from io import BytesIO, StringIO
from typing import IO, Any, TypeVar

import xattr

from .. import _xattr
from ..telemetry import Telemetry
from ..types import AWARE_DATETIME_MIN, ObjectMetadata, Range, SuffixRange, SymlinkHandling
from ..utils import (
    create_attribute_filter_evaluator,
    matches_attribute_filter_expression,
    safe_makedirs,
    validate_attributes,
)
from .base import BaseStorageProvider

_T = TypeVar("_T")

PROVIDER = "file"
READ_CHUNK_SIZE = 8192

logger = logging.getLogger(__name__)


def _is_download_staging_name(name: str) -> bool:
    """Check whether a directory name is reserved for download staging."""
    return name.startswith(".") and name.endswith(".msc-dl")


class _EntryType(Enum):
    """
    An enum representing the type of an entry in a directory.
    """

    FILE = 1
    DIRECTORY = 2
    DIRECTORY_TO_EXPLORE = 3
    SYMLINK = 4


def atomic_write(source: str | IO, destination: str, attributes: dict[str, str] | None = None):
    """
    Writes the contents of a file to the specified destination path.

    This function ensures that the file write operation is atomic, meaning the output file is either fully written or not modified at all.
    This is achieved by writing to a temporary file first and then renaming it to the destination path.

    :param source: The input file to read from. It can be a string representing the path to a file, or an open file-like object (IO).
    :param destination: The path to the destination file where the contents should be written.
    :param attributes: The attributes to set on the file.
    """

    with tempfile.NamedTemporaryFile(mode="wb", delete=False, dir=os.path.dirname(destination), prefix=".") as fp:
        temp_file_path = fp.name
        if isinstance(source, str):
            with open(source, mode="rb") as src:
                while chunk := src.read(READ_CHUNK_SIZE):
                    fp.write(chunk)
        else:
            while chunk := source.read(READ_CHUNK_SIZE):
                fp.write(chunk)

        # Set attributes on temp file if provided
        validated_attributes = validate_attributes(attributes)
        if validated_attributes:
            try:
                xattr.setxattr(temp_file_path, "user.json", json.dumps(validated_attributes).encode("utf-8"))
            except OSError as e:
                logger.debug(f"Failed to set extended attributes on temp file {temp_file_path}: {e}")

    os.rename(src=temp_file_path, dst=destination)


class PosixFileStorageProvider(BaseStorageProvider):
    """
    A concrete implementation of the :py:class:`multistorageclient.types.StorageProvider` for interacting with POSIX file systems.
    """

    _restrict_to_base_path: bool = False

    def __init__(
        self,
        base_path: str,
        config_dict: dict[str, Any] | None = None,
        telemetry_provider: Callable[[], Telemetry] | None = None,
        **kwargs: Any,
    ) -> None:
        """
        :param base_path: The root prefix path within the POSIX file system where all operations will be scoped.
        :param config_dict: Resolved MSC config.
        :param telemetry_provider: A function that provides a telemetry instance.
        """

        # Validate POSIX path
        if base_path == "":
            base_path = "/"

        if not base_path.startswith("/"):
            raise ValueError(f"The base_path {base_path} must be an absolute path.")

        super().__init__(
            base_path=base_path,
            provider_name=PROVIDER,
            config_dict=config_dict,
            telemetry_provider=telemetry_provider,
        )
        self._real_base_path = os.path.realpath(base_path)

    def _prepend_base_path(self, path: str) -> str:
        full_path = super()._prepend_base_path(path)
        if self._restrict_to_base_path and self._symlink_target_is_external(os.path.realpath(full_path)):
            raise PermissionError(f"Reference path outside the bound storage directory: {path!r}")
        return full_path

    def _open_reference_fd(self, path: str, flags: int) -> int:
        resolved = os.path.realpath(path, strict=True)
        if self._symlink_target_is_external(resolved):
            raise PermissionError(f"Reference path outside the bound storage directory: {path!r}")

        # Walk the checked components from / so a replacement symlink, even above the base, cannot redirect the open.
        directory_flags = getattr(os, "O_SEARCH", getattr(os, "O_PATH", os.O_RDONLY)) | os.O_DIRECTORY | os.O_NOFOLLOW
        components = resolved.lstrip("/").split("/")
        parent_fd = os.open("/", directory_flags)
        try:
            for component in components[:-1]:
                child_fd = os.open(component, directory_flags, dir_fd=parent_fd)
                os.close(parent_fd)
                parent_fd = child_fd
            return os.open(components[-1] or ".", flags | os.O_NOFOLLOW, dir_fd=parent_fd)
        finally:
            os.close(parent_fd)

    def _open_file(self, path: str, mode: str, buffering: int = -1, encoding: str | None = None) -> IO:
        opener = self._open_reference_fd if self._restrict_to_base_path else None
        return open(path, mode=mode, buffering=buffering, encoding=encoding, opener=opener)

    def _translate_errors(
        self,
        func: Callable[[], _T],
        operation: str,
        path: str,
    ) -> _T:
        """
        Translates errors like timeouts and client errors.

        :param func: The function that performs the actual file operation.
        :param operation: The type of operation being performed (e.g., "PUT", "GET", "DELETE").
        :param path: The path to the object.

        :return: The result of the file operation, typically the return value of the `func` callable.
        """
        try:
            return func()
        except FileNotFoundError:
            raise
        except Exception as error:
            raise RuntimeError(f"Failed to {operation} object(s) at {path}, error: {error}") from error

    def _put_object(
        self,
        path: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        attributes: dict[str, str] | None = None,
    ) -> int:
        def _invoke_api() -> int:
            safe_makedirs(os.path.dirname(path))
            atomic_write(source=BytesIO(body), destination=path, attributes=attributes)
            return len(body)

        return self._translate_errors(_invoke_api, operation="PUT", path=path)

    def _supports_suffix_range(self) -> bool:
        return True

    def _get_object(self, path: str, byte_range: Range | SuffixRange | None = None) -> bytes:
        def _invoke_api() -> bytes:
            with self._open_file(path, "rb") as f:
                if isinstance(byte_range, SuffixRange):
                    f.seek(max(os.fstat(f.fileno()).st_size - byte_range.size, 0))
                elif byte_range:
                    f.seek(byte_range.offset)
                    return f.read(byte_range.size)
                return f.read()

        return self._translate_errors(_invoke_api, operation="GET", path=path)

    def _copy_object(self, src_path: str, dest_path: str) -> int:
        src_object = self._get_object_metadata(src_path)

        def _invoke_api() -> int:
            safe_makedirs(os.path.dirname(dest_path))
            atomic_write(source=src_path, destination=dest_path, attributes=src_object.metadata)

            return src_object.content_length

        return self._translate_errors(_invoke_api, operation="COPY", path=src_path)

    def _delete_object(self, path: str, if_match: str | None = None) -> None:
        def _invoke_api() -> None:
            if os.path.exists(path) and os.path.isfile(path):
                os.remove(path)

        return self._translate_errors(_invoke_api, operation="DELETE", path=path)

    def _make_symlink(self, path: str, target: str) -> None:
        def _invoke_api() -> None:
            safe_makedirs(os.path.dirname(path))
            relative_target = ObjectMetadata.encode_symlink_target(path, target)
            if os.path.lexists(path):
                os.remove(path)
            os.symlink(relative_target, path)

        self._translate_errors(_invoke_api, operation="SYMLINK", path=path)

    def _get_object_metadata(self, path: str, strict: bool = True) -> ObjectMetadata:
        is_dir = os.path.isdir(path)
        if is_dir:
            path = self._append_delimiter(path)

        def _invoke_api() -> ObjectMetadata:
            metadata_dict = {}
            try:
                json_bytes = _xattr.getxattr(path, "user.json")
                metadata_dict = json.loads(json_bytes.decode("utf-8"))
            except (OSError, KeyError, json.JSONDecodeError, AttributeError) as e:
                logger.debug(f"Failed to read extended attributes from {path}: {e}")

            # ``os.readlink`` may return an absolute path; normalise to the
            # parent-relative form used by every backend.
            symlink_target: str | None = None
            if os.path.islink(path):
                raw = os.readlink(path)
                symlink_target = ObjectMetadata.encode_symlink_target(path, raw) if os.path.isabs(raw) else raw

            return ObjectMetadata(
                key=path,
                type="directory" if is_dir else "file",
                content_length=0 if is_dir else os.path.getsize(path),
                last_modified=datetime.fromtimestamp(os.path.getmtime(path), tz=UTC),
                metadata=metadata_dict if metadata_dict else None,
                symlink_target=symlink_target,
            )

        return self._translate_errors(_invoke_api, operation="HEAD", path=path)

    def list_objects(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        attribute_filter_expression: str | None = None,
        show_attributes: bool = False,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        fail_fast: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """List POSIX entries. See :meth:`BaseStorageProvider.list_objects` for filtering options.

        :param fail_fast: Raise listing and metadata lookup errors that can otherwise be skipped.
        """
        if not fail_fast:
            return super().list_objects(
                path,
                start_after,
                end_at,
                include_directories,
                attribute_filter_expression,
                show_attributes,
                symlink_handling,
            )
        return self._list_objects_strict(
            path,
            start_after,
            end_at,
            include_directories,
            attribute_filter_expression,
            show_attributes,
            symlink_handling,
        )

    def _list_objects_strict(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        attribute_filter_expression: str | None = None,
        show_attributes: bool = False,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        skip_staging: bool = False,
    ) -> Iterator[ObjectMetadata]:
        list_objects = partial(
            self._list_objects,
            include_directories=include_directories,
            symlink_handling=symlink_handling,
            fail_fast=True,
        )
        if skip_staging:
            list_objects = partial(list_objects, skip_staging=True)
        evaluator = (
            create_attribute_filter_evaluator(attribute_filter_expression) if attribute_filter_expression else None
        )
        for obj in self._list_strict(path, start_after, end_at, list_objects):
            if show_attributes or attribute_filter_expression:
                obj = self.get_object_metadata(obj.key)
            if matches_attribute_filter_expression(obj, evaluator):
                yield obj

    def list_objects_recursive(
        self,
        path: str = "",
        start_after: str | None = None,
        end_at: str | None = None,
        max_workers: int = 32,
        look_ahead: int = 2,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        fail_fast: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """List POSIX files recursively. See :meth:`BaseStorageProvider.list_objects_recursive`.

        :param fail_fast: Raise listing errors that can otherwise be skipped.
        """
        if not fail_fast:
            return super().list_objects_recursive(path, start_after, end_at, max_workers, look_ahead, symlink_handling)
        return self._list_objects_recursive_strict(path, start_after, end_at, max_workers, look_ahead, symlink_handling)

    def _list_objects_recursive_strict(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        max_workers: int = 32,
        look_ahead: int = 2,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        skip_staging: bool = False,
    ) -> Iterator[ObjectMetadata]:
        if not self.supports_parallel_listing:
            return self._list_objects_strict(
                path, start_after, end_at, symlink_handling=symlink_handling, skip_staging=skip_staging
            )

        shallow_list = partial(self._shallow_list, symlink_handling=symlink_handling, fail_fast=True)
        if skip_staging:
            shallow_list = partial(shallow_list, skip_staging=True)

        def list_objects(full_path: str, start: str | None, end: str | None) -> Iterator[ObjectMetadata]:
            return self._list_objects_recursive_impl(
                full_path,
                max_workers,
                look_ahead,
                start,
                end,
                symlink_handling,
                shallow_list=shallow_list,
            )

        return self._list_strict(path, start_after, end_at, list_objects)

    def _list_strict(
        self,
        path: str,
        start_after: str | None,
        end_at: str | None,
        list_objects: Callable[[str, str | None, str | None], Iterator[ObjectMetadata]],
    ) -> Iterator[ObjectMetadata]:
        if start_after is not None and end_at is not None and start_after >= end_at:
            raise ValueError(f"start_after ({start_after}) must be before end_at ({end_at})!")

        path = self._prepend_base_path(path)
        start_after = self._prepend_base_path(start_after) if start_after else None
        end_at = self._prepend_base_path(end_at) if end_at else None
        for obj in self._emit_metrics(
            operation=BaseStorageProvider._Operation.LIST,
            f=lambda: list_objects(path, start_after, end_at),
        ):
            obj.key = obj.key.removeprefix(self._base_path).lstrip("/")
            yield obj

    def _supports_strict_listing(self, parallel: bool) -> bool:
        """The built-in walker can guarantee that source listing errors propagate."""
        methods = (
            ("list_objects_recursive", "_list_objects_recursive_impl", "_shallow_list")
            if parallel
            else ("list_objects",)
        )
        return all(
            name not in vars(self) and getattr(type(self), name) is getattr(PosixFileStorageProvider, name)
            for name in (*methods, "_list_objects", "_explore_directory")
        )

    def _list_objects(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        fail_fast: bool = False,
        skip_staging: bool = False,
    ) -> Iterator[ObjectMetadata]:
        start_after = os.path.relpath(start_after, self._base_path) if start_after else None
        end_at = os.path.relpath(end_at, self._base_path) if end_at else None

        def _invoke_api() -> Iterator[ObjectMetadata]:
            symlink_path = path.rstrip("/") or path
            is_link = stat.S_ISLNK(os.lstat(symlink_path).st_mode) if fail_fast else os.path.islink(symlink_path)
            if is_link:
                if symlink_handling == SymlinkHandling.SKIP:
                    if fail_fast:
                        os.stat(symlink_path)
                    return

                relative_path = self._validate_symlink_target(symlink_path, symlink_handling)
                if relative_path is None:
                    return

                if (start_after is not None and relative_path <= start_after) or (
                    end_at is not None and relative_path > end_at
                ):
                    return

                if symlink_handling in (SymlinkHandling.PRESERVE, SymlinkHandling.PRESERVE_STRICT):
                    relative_target, target_type = self._get_symlink_target_info(symlink_path)
                    yield ObjectMetadata(
                        key=relative_path,
                        content_length=0,
                        last_modified=datetime.fromtimestamp(os.path.getmtime(symlink_path), tz=UTC),
                        type=target_type,
                        symlink_target=relative_target,
                    )
                    return

            mode = os.stat(path).st_mode if fail_fast else None
            is_file = stat.S_ISREG(mode) if mode is not None else os.path.isfile(path)
            if is_file:
                relative_path = os.path.relpath(path, self._base_path)
                if (start_after is None or relative_path > start_after) and (end_at is None or relative_path <= end_at):
                    yield ObjectMetadata(
                        key=relative_path,
                        content_length=os.path.getsize(path),
                        last_modified=datetime.fromtimestamp(os.path.getmtime(path), tz=UTC),
                    )
            dir_path = path.rstrip("/") + "/"
            is_dir = stat.S_ISDIR(mode) if mode is not None else os.path.isdir(dir_path)
            if not is_dir:
                if fail_fast and not is_file:
                    raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), path)
                return

            explore = self._explore_directory
            if fail_fast:
                explore = partial(explore, fail_fast=True)
            if skip_staging:
                explore = partial(explore, skip_staging=True)
            yield from explore(dir_path, start_after, end_at, include_directories, symlink_handling)

        return self._translate_errors(_invoke_api, operation="LIST", path=path)

    @property
    def supports_parallel_listing(self) -> bool:
        """
        Whether this provider supports heap-based parallel recursive listing.

        :return: ``True`` for POSIX file storage.
        """
        return True

    def _list_objects_recursive_impl(
        self,
        path: str,
        max_workers: int,
        look_ahead: int,
        start_after: str | None,
        end_at: str | None,
        symlink_handling: SymlinkHandling,
        *,
        shallow_list: Callable[[str], tuple[list[str], list[ObjectMetadata]]] | None = None,
    ) -> Iterator[ObjectMetadata]:
        if shallow_list is None:

            def expand_prefix(prefix: str) -> tuple[list[str], list[ObjectMetadata]]:
                try:
                    return self._shallow_list(prefix, symlink_handling)
                except OSError as error:
                    if prefix == path or isinstance(error, FileNotFoundError):
                        raise
                    logger.warning("Failed to list contents of %s: %s", prefix, error)
                    return [], []

            shallow_list = expand_prefix

        return super()._list_objects_recursive_impl(
            path,
            max_workers,
            look_ahead,
            start_after,
            end_at,
            symlink_handling,
            shallow_list=shallow_list,
        )

    def _shallow_list(
        self, path: str, symlink_handling: SymlinkHandling, fail_fast: bool = False, skip_staging: bool = False
    ) -> tuple[list[str], list[ObjectMetadata]]:
        """
        Adapt POSIX relative listing keys to the full-key contract expected by the recursive listing heap.
        """
        prefixes: list[str] = []
        objects: list[ObjectMetadata] = []

        list_objects = self._list_objects
        if fail_fast:
            list_objects = partial(list_objects, fail_fast=True)
        if skip_staging:
            list_objects = partial(list_objects, skip_staging=True)
        for item in list_objects(path, include_directories=True, symlink_handling=symlink_handling):
            full_key = self._prepend_base_path(item.key)
            if item.type == "directory" and item.symlink_target is None:
                child_prefix = full_key + "/"
                if child_prefix != path.rstrip("/") + "/":
                    prefixes.append(child_prefix)
            else:
                item.key = full_key
                objects.append(item)

        return prefixes, objects

    def _symlink_target_is_external(self, real_target: str) -> bool:
        """
        Return True when ``real_target`` resolves outside ``base_path``.

        Uses the pre-computed ``_real_base_path`` so intermediate directory
        symlinks do not make an in-tree target look external.
        """
        try:
            return os.path.commonpath((self._real_base_path, real_target)) != self._real_base_path
        except ValueError:
            return True

    def _validate_symlink_target(
        self,
        full_path: str,
        symlink_handling: SymlinkHandling,
    ) -> str | None:
        """
        Validate a symlink target and return its path relative to ``base_path``.

        Non-strict modes return ``None`` for external targets, while strict
        modes raise. Broken symlinks always raise unless the caller skipped
        validation through ``SymlinkHandling.SKIP``.
        """
        relative_path = os.path.relpath(full_path, self._base_path)
        real_target = os.path.realpath(full_path)
        if not os.path.exists(real_target):
            raise FileNotFoundError(
                f"Broken symlink '{relative_path}' points to a missing target "
                f"({full_path} -> {real_target}). Use symlink_handling=SKIP to ignore."
            )

        if not self._symlink_target_is_external(real_target):
            return relative_path

        if symlink_handling in (SymlinkHandling.FOLLOW_STRICT, SymlinkHandling.PRESERVE_STRICT):
            raise ValueError(
                f"Symlink '{relative_path}' points outside the base directory "
                f"({full_path} -> {real_target}). Use symlink_handling=SKIP to ignore."
            )
        return None

    @staticmethod
    def _get_symlink_target_info(full_path: str) -> tuple[str, str]:
        """Return the encoded immediate target and resolved target type."""
        raw_link = os.readlink(full_path)
        immediate_target = (
            raw_link
            if os.path.isabs(raw_link)
            else os.path.normpath(os.path.join(os.path.dirname(full_path), raw_link))
        )
        relative_target = ObjectMetadata.encode_symlink_target(full_path, immediate_target)
        target_type = "directory" if os.path.isdir(full_path) else "file"
        return relative_target, target_type

    def _explore_directory(
        self,
        dir_path: str,
        start_after: str | None,
        end_at: str | None,
        include_directories: bool,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
        fail_fast: bool = False,
        skip_staging: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """
        Recursively explore a directory and yield objects in lexicographical order.

        :param dir_path: The directory path to explore
        :param start_after: The key to start after
        :param end_at: The key to end at
        :param include_directories: Whether to include directories in the result
        :param symlink_handling: How to handle symbolic links during listing.
        """
        dir_entries = os.listdir(dir_path)
        dir_entries.sort()
        try:
            entries: list[tuple[str, str, _EntryType, os.stat_result]] = []
            symlink_info: dict[str, tuple[str, str]] = {}

            for entry in dir_entries:
                full_path = os.path.join(dir_path, entry)
                staging_name = skip_staging and _is_download_staging_name(entry)
                try:
                    entry_stat = os.lstat(full_path)
                except OSError as error:
                    if staging_name and isinstance(error, FileNotFoundError):
                        continue
                    if fail_fast:
                        raise
                    logger.warning("Failed to stat %s while listing: %s", full_path, error)
                    continue
                is_link = stat.S_ISLNK(entry_stat.st_mode)

                if is_link and symlink_handling == SymlinkHandling.SKIP:
                    continue

                if is_link and symlink_handling in (SymlinkHandling.PRESERVE, SymlinkHandling.PRESERVE_STRICT):
                    relative_path = self._validate_symlink_target(full_path, symlink_handling)
                    if relative_path is None:
                        continue

                    relative_target, target_type = self._get_symlink_target_info(full_path)

                    if (start_after is None or start_after < relative_path) and (
                        end_at is None or relative_path <= end_at
                    ):
                        try:
                            target_stat = os.stat(full_path)
                        except OSError as error:
                            if fail_fast:
                                raise
                            logger.warning("Failed to stat %s while listing: %s", full_path, error)
                            continue
                        entries.append((relative_path, full_path, _EntryType.SYMLINK, target_stat))
                        symlink_info[relative_path] = (relative_target, target_type)
                    continue

                if is_link and symlink_handling in (SymlinkHandling.FOLLOW, SymlinkHandling.FOLLOW_STRICT):
                    relative_path = self._validate_symlink_target(full_path, symlink_handling)
                    if relative_path is None:
                        continue
                    try:
                        entry_stat = os.stat(full_path)
                    except OSError as error:
                        if fail_fast:
                            raise
                        logger.warning("Failed to stat %s while listing: %s", full_path, error)
                        continue

                relative_path = os.path.relpath(full_path, self._base_path)

                if end_at is not None and relative_path > end_at:
                    continue
                if start_after is None or relative_path > start_after:
                    if stat.S_ISREG(entry_stat.st_mode):
                        entries.append((relative_path, full_path, _EntryType.FILE, entry_stat))
                        continue
                elif include_directories:
                    continue
                else:
                    descendant_prefix = relative_path + "/"
                    if descendant_prefix < start_after and not start_after.startswith(descendant_prefix):
                        continue

                if stat.S_ISDIR(entry_stat.st_mode):
                    if staging_name:
                        continue
                    entry_type = _EntryType.DIRECTORY if include_directories else _EntryType.DIRECTORY_TO_EXPLORE
                    entries.append((relative_path, full_path, entry_type, entry_stat))

            # Sort keys must mirror the keys S3 ``list_objects_v2`` would return so POSIX
            # listings stay in the same raw-UTF-8-byte order. For directories (expanded or
            # returned as-is) the emitted keys live under ``<name>/``, so the trailing
            # delimiter must be part of the sort key. Otherwise the bare name ``a`` sorts
            # before sibling file ``a.txt`` (since ``""`` < ``".txt"``), but S3 orders the
            # nested key ``a/b.txt`` *after* ``a.txt`` because ``.`` (0x2E) < ``/`` (0x2F).
            def _sort_key(entry: tuple[str, str, _EntryType, os.stat_result]) -> str:
                relative, _, entry_type, _ = entry
                if entry_type in (_EntryType.DIRECTORY, _EntryType.DIRECTORY_TO_EXPLORE):
                    return relative + "/"
                return relative

            entries.sort(key=_sort_key)

            explore = self._explore_directory
            if fail_fast:
                explore = partial(explore, fail_fast=True)
            if skip_staging:
                explore = partial(explore, skip_staging=True)
            for relative_path, full_path, entry_type, entry_stat in entries:
                if entry_type == _EntryType.FILE:
                    yield ObjectMetadata(
                        key=relative_path,
                        content_length=entry_stat.st_size,
                        last_modified=datetime.fromtimestamp(entry_stat.st_mtime, tz=UTC),
                    )
                elif entry_type == _EntryType.DIRECTORY:
                    yield ObjectMetadata(
                        key=relative_path,
                        content_length=0,
                        type="directory",
                        last_modified=AWARE_DATETIME_MIN,
                    )
                elif entry_type == _EntryType.DIRECTORY_TO_EXPLORE:
                    try:
                        yield from explore(full_path, start_after, end_at, include_directories, symlink_handling)
                    except OSError as error:
                        if fail_fast or isinstance(error, FileNotFoundError):
                            raise
                        logger.warning("Failed to list contents of %s: %s", full_path, error)
                elif entry_type == _EntryType.SYMLINK:
                    relative_target, target_type = symlink_info[relative_path]
                    yield ObjectMetadata(
                        key=relative_path,
                        content_length=0,
                        last_modified=datetime.fromtimestamp(entry_stat.st_mtime, tz=UTC),
                        type=target_type,
                        symlink_target=relative_target,
                    )

        except OSError as e:
            if fail_fast or isinstance(e, FileNotFoundError):
                raise
            logger.warning(f"Failed to list contents of {dir_path}, caused by: {e}")
            return

    def _upload_file(self, remote_path: str, f: str | IO, attributes: dict[str, str] | None = None) -> int:
        safe_makedirs(os.path.dirname(remote_path))

        filesize: int = 0
        if isinstance(f, str):
            filesize = os.path.getsize(f)
        elif isinstance(f, StringIO):
            # atomic_write writes the source in binary mode; a StringIO would yield
            # str from read() and raise TypeError on the binary write, so materialize
            # the text as a bytes buffer here.
            data = f.getvalue().encode("utf-8")
            filesize = len(data)
            f = BytesIO(data)
        else:
            filesize = len(f.getvalue())  # type: ignore

        def _invoke_api() -> int:
            atomic_write(source=f, destination=remote_path, attributes=attributes)

            return filesize

        return self._translate_errors(_invoke_api, operation="PUT", path=remote_path)

    def _download_file(self, remote_path: str, f: str | IO, metadata: ObjectMetadata | None = None) -> int:
        def _invoke_api() -> int:
            text = isinstance(f, StringIO)
            with self._open_file(remote_path, "r" if text else "rb", encoding="utf-8" if text else None) as src:
                filesize = metadata.content_length if metadata else os.fstat(src.fileno()).st_size
                if isinstance(f, str):
                    if os.path.dirname(f):
                        safe_makedirs(os.path.dirname(f))
                    atomic_write(source=src, destination=f)
                else:
                    shutil.copyfileobj(src, f, READ_CHUNK_SIZE)
                return filesize

        return self._translate_errors(_invoke_api, operation="GET", path=remote_path)

    def glob(self, pattern: str, attribute_filter_expression: str | None = None) -> list[str]:
        if self._restrict_to_base_path:
            # Inventory traversal checks directory symlinks before descending into them.
            return super().glob(pattern, attribute_filter_expression)
        pattern = os.path.join(glob.escape(self._base_path), pattern.lstrip("/"))
        keys = list(glob.glob(pattern, recursive=True))
        if attribute_filter_expression:
            filtered_keys = []
            evaluator = create_attribute_filter_evaluator(attribute_filter_expression)
            for key in keys:
                obj_metadata = self._get_object_metadata(key)
                if matches_attribute_filter_expression(obj_metadata, evaluator):
                    filtered_keys.append(key)
            keys = filtered_keys
        if self._base_path == "/":
            return keys
        else:
            # NOTE: PosixStorageProvider does not have the concept of bucket and prefix.
            # So we drop the base_path from it.
            return [key.replace(self._base_path, "", 1).lstrip("/") for key in keys]

    def is_file(self, path: str) -> bool:
        path = self._prepend_base_path(path)
        return os.path.isfile(path)

    def rmtree(self, path: str) -> None:
        path = self._prepend_base_path(path)
        shutil.rmtree(path)
