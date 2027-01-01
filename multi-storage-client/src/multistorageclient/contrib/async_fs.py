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

import asyncio
import atexit
import os
import posixpath
import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from glob import has_magic
from typing import Any

from fsspec.asyn import AsyncFileSystem, _run_coros_in_chunks
from fsspec.utils import glob_translate, other_paths

from ..client import StorageClient
from ..file import ObjectFile, PosixFile
from ..shortcuts import resolve_storage_client
from ..types import MSC_PROTOCOL_NAME, Range, SuffixRange
from ..utils import _ensure_bytes

_GLOBAL_THREAD_POOL = ThreadPoolExecutor(max_workers=int(os.getenv("MSC_MAX_WORKERS", "8")))

atexit.register(lambda: _GLOBAL_THREAD_POOL.shutdown(wait=False))


# pyright: reportIncompatibleMethodOverride=false
class MultiStorageAsyncFileSystem(AsyncFileSystem):
    """
    Custom :py:class:`fsspec.asyn.AsyncFileSystem` implementation for MSC protocol (``msc://``).
    Uses :py:class:`multistorageclient.StorageClient` for backend operations.
    """

    protocol = MSC_PROTOCOL_NAME

    def __init__(self, **kwargs: Any) -> None:
        """
        Initializes the :py:class:`MultiStorageAsyncFileSystem`.

        :param kwargs: Additional arguments for the :py:class:`fsspec.asyn.AsyncFileSystem`.
        """
        super().__init__(**kwargs)

    def resolve_path_and_storage_client(self, path: str | os.PathLike) -> tuple[StorageClient, str]:
        """
        Resolves the path and retrieves the associated :py:class:`multistorageclient.StorageClient`.

        :param path: The file path to resolve.

        :return: A tuple containing the :py:class:`multistorageclient.StorageClient` and the resolved path.
        """
        # Use unstrip_protocol to prepend our 'msc://' protocol only if it wasn't given in "path".
        return resolve_storage_client(self.unstrip_protocol(str(path).lstrip("/")))

    @staticmethod
    def asynchronize_sync(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """
        Runs a synchronous function asynchronously using asyncio.

        :param func: The synchronous function to be executed asynchronously.
        :param args: Positional arguments to pass to the function.
        :param kwargs: Keyword arguments to pass to the function.

        :return: The result of the asynchronous execution of the function.
        """
        loop = asyncio.get_event_loop()
        return loop.run_in_executor(_GLOBAL_THREAD_POOL, partial(func, *args, **kwargs))

    def ls(self, path: str, detail: bool = True, **kwargs: Any) -> list[dict[str, Any]] | list[str]:
        """
        Lists the contents of a directory.

        :param path: The directory path to list.
        :param detail: Whether to return detailed information for each file.
        :param kwargs: Additional arguments for list functionality.

        :return: A list of file names or detailed information depending on the 'detail' argument.
        """
        storage_client, dir_path = self.resolve_path_and_storage_client(path)

        if dir_path and not dir_path.endswith("/"):
            dir_path += "/"

        objects = storage_client.list(path=dir_path, include_directories=True)

        if detail:
            return [
                {
                    "name": os.path.join(storage_client.profile, obj.key),
                    "ETag": obj.etag,
                    "LastModified": obj.last_modified,
                    "size": obj.content_length,
                    "ContentType": obj.content_type,
                    "type": obj.type,
                }
                for obj in objects
            ]
        else:
            return [os.path.join(storage_client.profile, obj.key) for obj in objects]

    async def _ls(self, path: str, detail: bool = True, **kwargs: Any) -> list[dict[str, Any]] | list[str]:
        """
        Asynchronously lists the contents of a directory.

        :param path: The directory path to list.
        :param detail: Whether to return detailed information for each file.
        :param kwargs: Additional arguments for list functionality.

        :return: A list of file names or detailed information depending on the 'detail' argument.
        """
        return await self.asynchronize_sync(self.ls, path, detail, **kwargs)

    def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """
        Retrieves metadata information for a file.

        :param path: The file path to retrieve information for.
        :param kwargs: Additional arguments for info functionality.

        :return: A dictionary containing file metadata such as ETag, last modified, and size.
        """
        storage_client, file_path = self.resolve_path_and_storage_client(path)
        metadata = storage_client.info(file_path)
        return {
            "name": os.path.join(storage_client.profile, metadata.key),
            "ETag": metadata.etag,
            "LastModified": metadata.last_modified,
            "size": metadata.content_length,
            "ContentType": metadata.content_type,
            "type": metadata.type,
        }

    async def _info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """
        Asynchronously retrieves metadata information for a file.

        :param path: The file path to retrieve information for.
        :param kwargs: Additional arguments for info functionality.

        :return: A dictionary containing file metadata such as ETag, last modified, and size.
        """
        return await self.asynchronize_sync(self.info, path, **kwargs)

    def rm_file(self, path: str, **kwargs: Any):
        """
        Removes a file.

        :param path: The file or directory path to remove.
        :param kwargs: Additional arguments for remove functionality.
        """
        storage_client, file_path = self.resolve_path_and_storage_client(path)
        recursive = kwargs.get("recursive", False)
        storage_client.delete(file_path, recursive=recursive)

    async def _rm_file(self, path: str, **kwargs: Any):
        """
        Asynchronously removes a file.

        :param path: The file or directory path to remove.
        :param kwargs: Additional arguments for remove functionality.
        """
        return await self.asynchronize_sync(self.rm_file, path, **kwargs)

    async def _expand_rm_path(self, path: str, recursive: bool) -> list[str]:
        """
        Expands a path to remove if it's a pattern. A path which exists as written isn't treated as a pattern.

        :param path: The path or pattern to expand.
        :param recursive: Whether the pattern can match directories.

        :return: The paths to remove. Empty if nothing matches the pattern.

        :raises ValueError: If the pattern matches a directory and ``recursive`` is false.
        """
        if not has_magic(path) or await self._exists(path):
            return [path]

        matches = await self._glob(path, detail=True)
        # Like _glob(), which matches a directory with a trailing slash.
        pattern = re.compile(glob_translate(self._strip_protocol(path) + ("/" if path.endswith("/") else "")))
        paths = []
        for name, info in matches.items():
            if info["type"] == "directory":
                if not recursive:
                    raise ValueError(f"'{name}' is a directory. Set recursive=True to delete entire directory.")
                # A match can be both a directory and an object with the same name. The trailing slash targets the
                # directory, and the name without it targets the object if the pattern also matches the bare name.
                name = name.rstrip("/")
                if pattern.match(name):
                    paths.append(name)
                name += "/"
            paths.append(name)
        return paths

    async def _rm(self, path, recursive=False, batch_size=None, maxdepth=None, **kwargs):
        """
        Asynchronously removes files or directories.
        Unlike the implementation in the parent class, directories aren't expanded into their files. The recursive value
        is passed down so the delete method in the StorageClient handles the directory deletion.

        :param path: The path or glob pattern to remove, or a list of them.
        :param recursive: Whether to recursively remove directories.
        :param batch_size: The number of paths to remove concurrently.
        :param maxdepth: Unused. Directory deletion is delegated to the StorageClient.
        :param kwargs: Additional arguments for remove functionality.

        :raises FileNotFoundError: If there is nothing to remove.
        :raises ValueError: If a directory would be removed and ``recursive`` is false.
        """
        paths = [path] if isinstance(path, (str, os.PathLike)) else path

        targets: dict[str, str] = {}
        for p in paths:
            for target in await self._expand_rm_path(str(p).lstrip("/"), recursive):
                # An object and the directory prefix with the same name can both exist.
                name = self._strip_protocol(target) + ("/" if target.endswith("/") else "")
                targets.setdefault(name, target)
        if not targets:
            raise FileNotFoundError(path)

        if recursive:
            # Removing a directory also removes everything under it. Paths are compared as written because object keys can
            # contain "." and "..".
            parents = {
                name: [name[:i] for i, character in enumerate(name.rstrip("/")) if character == "/"] for name in targets
            }
            candidates = {parent for name in targets for parent in parents[name]}
            candidates |= {name[:-1] for name in targets if name.endswith("/")}
            directories = {
                name
                for name, target in targets.items()
                if name.rstrip("/") in candidates
                and (name.endswith("/") or (await self._info(target))["type"] == "directory")
            }
            prefixes = {name.rstrip("/") for name in directories}
            targets = {
                name: target
                for name, target in targets.items()
                # A path with ".." after the directory can be outside of it.
                if not any(
                    parent in prefixes and ".." not in name[len(parent) :].split("/") for parent in parents[name]
                )
                and not (name.endswith("/") and name[:-1] in directories)
            }

        # Paths with ".." go first because they can go through a directory which is also removed.
        groups: tuple[list[str], list[str]] = ([], [])
        for name, target in targets.items():
            groups[".." not in name.split("/")].append(target)

        results = []
        for group in groups:
            results += await _run_coros_in_chunks(
                [self._rm_file(target, recursive=recursive, **kwargs) for target in group],
                batch_size=batch_size or self.batch_size,
                nofiles=True,
            )
        return results

    def _check_mv_keeps_copies(self, path1, path2, recursive: bool, maxdepth: int | None) -> None:
        """
        Checks that a move doesn't copy a file to a path which is removed afterwards.

        :param path1: The source path, or a list of them.
        :param path2: The destination path, or a list of them.
        :param recursive: Whether directories are moved recursively.
        :param maxdepth: The maximum directory depth to copy.

        :raises ValueError: If a file would be copied to a source path, or into a source directory.
        """

        def normalize(path: str) -> str:
            # Some object stores resolve "." and ".." in keys too, so paths which only differ in them count as the same.
            return posixpath.normpath(self._strip_protocol(path).lstrip("/"))

        def contains(directory: str, path: str) -> bool:
            return path == directory or path.startswith(directory + "/")

        sources = {normalize(p): p for p in ([path1] if isinstance(path1, str) else path1)}
        if isinstance(path1, list) and isinstance(path2, list):
            pairs = zip(path1, path2)
        else:
            if isinstance(path2, str):
                # Every copy is at or under the destination, so listing the sources is only needed if they overlap.
                root = normalize(path2)
                if not any(contains(root, source) or contains(source, root) for source in sources):
                    return
            # The rest matches how the parent class pairs the paths.
            paths = self.expand_path(path1, recursive=recursive, maxdepth=maxdepth)
            exists = False
            if isinstance(path1, str):
                if not recursive or maxdepth is not None:
                    paths = [p for p in paths if not self.isdir(p)]
                if not paths:
                    return
                if has_magic(path1):
                    exists = len(paths) == 1
                elif isinstance(path2, str):
                    exists = not path1.endswith("/") and (path2.endswith("/") or self.isdir(path2))
            pairs = zip(paths, other_paths(paths, path2, exists=exists, flatten=not isinstance(path1, str)))

        directories = [source for source, p in sources.items() if recursive and self.isdir(p)]
        for p, destination in pairs:
            name = normalize(destination)
            if (name in sources or any(contains(directory, name) for directory in directories)) and not self.isdir(p):
                raise ValueError(f"Cannot move '{p}' to '{destination}' because the move would delete it.")

    def mv(self, path1, path2, recursive=False, maxdepth=None, **kwargs):
        """
        Moves files or directories.

        :param path1: The source path, or a list of them. Glob patterns aren't supported, but a path with glob
            characters is if it only matches itself. If both paths are lists, they must have the same length and the
            sources must be files.
        :param path2: The destination path, or a list of them.
        :param recursive: Whether to recursively move directories.
        :param maxdepth: The maximum directory depth to copy.
        :param kwargs: Additional arguments for move functionality.

        :raises ValueError: If a source path is a glob pattern, if lists of sources and destinations differ in
            length or a source in them is a directory, or if a file would be moved onto a source path or into a
            source directory.
        """
        # The parent class expands patterns again after copying, so it could delete the copies.
        for p in [path1] if isinstance(path1, (str, os.PathLike)) else path1:
            if has_magic(str(p)) and self.glob(str(p)) != [self._strip_protocol(p)]:
                raise ValueError(f"Cannot move '{p}' because glob patterns are not supported.")
        if isinstance(path1, list) and isinstance(path2, list):
            # Paired lists are copied without being expanded, so a directory or a source without a destination would be
            # removed without being copied.
            if len(path1) != len(path2):
                raise ValueError(
                    f"Cannot move {len(path1)} paths to {len(path2)} destinations because the lists differ in length."
                )
            for p in path1:
                if self.isdir(str(p)):
                    raise ValueError(f"Cannot move directory '{p}' in a list of paths paired with destinations.")
        if path1 != path2:
            self._check_mv_keeps_copies(path1, path2, recursive, maxdepth)
        super().mv(path1, path2, recursive=recursive, maxdepth=maxdepth, **kwargs)

    def cp_file(self, path1: str, path2: str, **kwargs: Any):
        """
        Copies a file from the source path to the destination path.

        Virtual directory prefixes are skipped. Recursive fsspec moves expand those
        prefixes and ask for them to be copied, but they are not objects.

        :param path1: The source file path.
        :param path2: The destination file path.
        :param kwargs: Additional arguments for copy functionality.

        :raises AttributeError: If the source and destination paths are associated with different profiles.
        """
        src_storage_client, src_path = self.resolve_path_and_storage_client(path1)
        dest_storage_client, dest_path = self.resolve_path_and_storage_client(path2)

        if src_storage_client != dest_storage_client:
            raise AttributeError(
                f"Cannot copy file from '{path1}' to '{path2}' because the source and destination paths are associated with different profiles. Cross-profile file operations are not supported."
            )

        if src_storage_client.info(src_path).type == "directory":
            return

        src_storage_client.copy(src_path, dest_path)

    async def _cp_file(self, path1: str, path2: str, **kwargs: Any):
        """
        Asynchronously copies a file from the source path to the destination path.

        :param path1: The source file path.
        :param path2: The destination file path.
        :param kwargs: Additional arguments for copy functionality.

        :raises AttributeError: If the source and destination paths are associated with different profiles.
        """
        await self.asynchronize_sync(self.cp_file, path1, path2, **kwargs)

    def get_file(self, rpath: str, lpath: str, **kwargs: Any) -> None:  # type: ignore[ty:incompatible-method-override]
        """
        Downloads a file from the remote path to the local path.

        A directory is created at the local path instead. Recursive fsspec downloads ask for
        directories as well as files.

        :param rpath: The remote path of the file to download.
        :param lpath: The local path to store the file.
        :param kwargs: Additional arguments for file retrieval functionality.

        :raises FileNotFoundError: If the remote path does not exist.
        """
        storage_client, rpath = self.resolve_path_and_storage_client(rpath)
        metadata = storage_client.info(rpath)
        if metadata.type == "directory":
            os.makedirs(lpath, exist_ok=True)
            return
        storage_client.download_file(rpath, lpath, metadata)

    async def _get_file(self, rpath: str, lpath: str, **kwargs: Any) -> None:
        """
        Asynchronously downloads a file from the remote path to the local path.

        :param rpath: The remote path of the file to download.
        :param lpath: The local path to store the file.
        :param kwargs: Additional arguments for file retrieval functionality.
        """
        await self.asynchronize_sync(self.get_file, rpath, lpath, **kwargs)

    def put_file(self, lpath: str, rpath: str, **kwargs: Any) -> None:  # type: ignore[ty:incompatible-method-override]
        """
        Uploads a local file to the remote path.

        :param lpath: The local path of the file to upload.
        :param rpath: The remote path to store the file.
        :param kwargs: Additional arguments for file upload functionality.
        """
        attributes_dict = kwargs.pop("attributes", {})
        storage_client, rpath = self.resolve_path_and_storage_client(rpath)
        storage_client.upload_file(rpath, lpath, attributes=attributes_dict)

    async def _put_file(self, lpath: str, rpath: str, **kwargs: Any) -> None:  # type: ignore[ty:incompatible-method-override]
        """
        Asynchronously uploads a local file to the remote path.

        :param lpath: The local path of the file to upload.
        :param rpath: The remote path to store the file.
        :param kwargs: Additional arguments for file upload functionality.
        """
        await self.asynchronize_sync(self.put_file, lpath, rpath, **kwargs)

    def open(self, path: str, mode: str = "rb", **kwargs: Any) -> PosixFile | ObjectFile:  # type: ignore[ty:incompatible-method-override]
        """
        Opens a file at the given path.

        :param path: The file path to open.
        :param mode: The mode in which to open the file.
        :param kwargs: Additional arguments passed to client.open (e.g., check_source_version, prefetch_file, etc.)

        :return: A ManagedFile object representing the opened file.
        """
        storage_client, path = self.resolve_path_and_storage_client(path)
        return storage_client.open(path, mode, **kwargs)

    async def _open(self, path: str, mode: str = "rb", **kwargs: Any) -> PosixFile | ObjectFile:  # type: ignore[ty:incompatible-method-override]
        """
        Asynchronously opens a file at the given path.

        :param path: The file path to open.
        :param mode: The mode in which to open the file.
        :param kwargs: Additional arguments for file opening.

        :return: A ManagedFile object representing the opened file.
        """
        return await self.asynchronize_sync(self.open, path, mode, **kwargs)

    def pipe_file(self, path: str, value: bytes, **kwargs: Any) -> None:  # type: ignore[ty:incompatible-method-override]
        """
        Writes a value (bytes) directly to a file at the given path.

        :param path: The file path to write the value to.
        :param value: The bytes to write to the file.
        :param kwargs: Additional arguments for writing functionality (e.g., attributes dict for custom metadata).
        """
        attributes_dict = kwargs.pop("attributes", {})
        storage_client, path = self.resolve_path_and_storage_client(path)
        storage_client.write(path, value, attributes=attributes_dict)

    async def _pipe_file(self, path: str, value: bytes, **kwargs: Any) -> None:  # type: ignore[ty:incompatible-method-override]
        """
        Asynchronously writes a value (bytes) directly to a file at the given path.

        :param path: The file path to write the value to.
        :param value: The bytes to write to the file.
        :param kwargs: Additional arguments for writing functionality.
        """
        await self.asynchronize_sync(self.pipe_file, path, value, **kwargs)

    def cat_file(self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any) -> bytes:
        """
        Reads the contents of a file at the given path.

        :param path: The file path to read from.
        :param start: The offset of the first byte to read. Negative values count back from the end of the file.
            Defaults to the start of the file.
        :param end: The offset to stop reading at (exclusive). Negative values count back from the end of the file.
            Defaults to the end of the file.
        :param kwargs: Additional arguments for file reading functionality.

        :return: The contents of the file, or of the requested byte range, as bytes.
        """
        storage_client, path = self.resolve_path_and_storage_client(path)
        if start is None and end is None:
            return _ensure_bytes(storage_client.read(path))

        if start is None:
            start = 0
        if start < 0 and end is None:
            return _ensure_bytes(storage_client.read(path, byte_range=SuffixRange(size=-start)))
        if start < 0 or end is None or end < 0:
            start, end, _ = slice(start, end).indices(storage_client.info(path).content_length)
        if end <= start:
            return b""
        return _ensure_bytes(storage_client.read(path, byte_range=Range(offset=start, size=end - start)))

    async def _cat_file(self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any) -> bytes:
        """
        Asynchronously reads the contents of a file at the given path.

        :param path: The file path to read from.
        :param start: The offset of the first byte to read. Negative values count back from the end of the file.
            Defaults to the start of the file.
        :param end: The offset to stop reading at (exclusive). Negative values count back from the end of the file.
            Defaults to the end of the file.
        :param kwargs: Additional arguments for file reading functionality.

        :return: The contents of the file, or of the requested byte range, as bytes.
        """
        return await self.asynchronize_sync(self.cat_file, path, start=start, end=end, **kwargs)
