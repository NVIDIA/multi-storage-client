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

from typing import Any

import numpy as _np

from ..client.types import AbstractStorageClient
from ..file import ObjectFile, RemoteFileReader
from ..pathlib import MultiStoragePath
from ..shortcuts import open as msc_open
from ..shortcuts import resolve_storage_client

# numpy.memmap modes, including its long aliases.
_MEMMAP_MODES = {"readonly": "r", "copyonwrite": "c", "readwrite": "r+", "write": "w+"}
# The mode used to open the file before numpy maps it. numpy creates or truncates the file for "w+" itself, so it is
# opened in append mode, which keeps the content and writes to the file in place rather than to a staging file.
_MEMMAP_OPEN_MODES = {"r": "rb", "c": "rb", "r+": "r+b", "w+": "a+b"}


def _local_path(client: AbstractStorageClient, path: str, mode: str) -> tuple[str, bool]:
    """
    Returns the name of a local file that holds the object, for numpy to map, and whether it is a new temporary file.

    An object that is read on demand has no local file, and its ``resolve_filesystem_path()`` returns the object key,
    which numpy would look up in the current directory. So the object is downloaded in full: into the cache if it fits,
    otherwise into a temporary file.

    :raises OSError: If there is still no local file.
    """
    options: dict[str, Any] = {"prefetch_file": True}
    while True:
        with client.open(path, mode=mode, **options) as fp:
            local_path = fp.resolve_filesystem_path()
            if not (isinstance(fp, ObjectFile) and fp._cache_manager and isinstance(fp._file, RemoteFileReader)):
                return local_path, isinstance(fp, ObjectFile) and not fp._cache_manager
        if options.get("disable_read_cache"):
            raise OSError(f"Cannot map {path}: no local copy of the object is available.")
        options["disable_read_cache"] = True  # The object does not fit in the cache.


def memmap(*args: Any, **kwargs: Any) -> _np.memmap:
    """
    Adapt ``numpy.memmap``.

    For a ``str`` or :py:class:`multistorageclient.Path` file, unlike ``numpy.memmap``, ``mode`` defaults to ``"r"``,
    and the modes that write to the file (``"r+"`` and ``"w+"``) need a POSIX file storage profile. Other files, such
    as ``pathlib.Path`` and file objects, are passed to ``numpy.memmap`` unchanged, including its default of ``"r+"``.

    :raises ValueError: For a ``str`` or :py:class:`multistorageclient.Path`, if ``mode`` is unknown, or writes to the
        file and the profile is not a POSIX file storage one.
    :raises OSError: If the object cannot be downloaded to a local file.
    """

    if not args:
        raise TypeError("missing filename argument")
    file = args[0]

    if isinstance(file, (str, MultiStoragePath)):
        mode = kwargs.setdefault("mode", "r")
        mode = _MEMMAP_MODES.get(mode, mode)
        if mode not in _MEMMAP_OPEN_MODES:
            raise ValueError(f"mode must be one of {[*_MEMMAP_OPEN_MODES, *_MEMMAP_MODES]}, got {kwargs['mode']!r}.")
        client, path = resolve_storage_client(file) if isinstance(file, str) else (file._storage_client, file._key)
        if mode in ("r+", "w+") and not client._is_posix_file_storage_provider():
            raise ValueError(
                f'numpy.memmap mode "{mode}" needs a POSIX file storage profile: changes to a local copy of a remote '
                'object would not be uploaded. Use mode "r" or "c".'
            )
        kwargs["mode"] = mode
        local_path, is_temporary = _local_path(client, path, _MEMMAP_OPEN_MODES[mode])
        try:
            return _np.memmap(local_path, *args[1:], **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]
        except BaseException:
            if is_temporary:
                ObjectFile._cleanup_temp_file(local_path)
            raise

    return _np.memmap(*args, **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]


def load(*args: Any, **kwargs: Any) -> Any:
    """
    Adapt ``numpy.load``.
    """

    file = args[0] if args else kwargs.get("file")

    def resolve_filesystem_path(file: str | MultiStoragePath) -> str | None:
        """Helper function to get the local path from a filepath or MultiStoragePath."""
        if isinstance(file, str):
            file = MultiStoragePath(file)
        return file.as_posix()

    if isinstance(file, (str, MultiStoragePath)):
        # For .npy with memmap mode != none, _np.load() will call format.open_memmap() underneath,
        # Which require a file path string
        # Refs:
        # https://github.com/numpy/numpy/blob/main/numpy/lib/_npyio_impl.py#L477
        # https://numpy.org/doc/stable/reference/generated/numpy.lib.format.open_memmap.html
        #
        # For the simplicity of the code, we always pass the file path to _np.load and let it convert the path
        # to file-like object.

        # block until download is completed to ensure local path is available for the open() call within _np.load()
        local_path = resolve_filesystem_path(file)
        if not local_path:
            raise ValueError(f"local_path={local_path} for the downloaded file[{file}] is not valid")
        if args:
            args = (local_path,) + args[1:]
        else:
            kwargs["file"] = local_path

    return _np.load(*args, **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]


def save(*args: Any, **kwargs: Any) -> None:
    """
    Adapt ``numpy.save``.

    :param attributes: Optional dictionary of custom attributes/metadata to attach to the file.
    """
    attributes_dict = {}
    if "attributes" in kwargs:
        attributes_dict = kwargs.pop("attributes")

    file = args[0] if args else kwargs.get("file")
    if isinstance(file, str):
        with msc_open(file, mode="wb", attributes=attributes_dict) as fp:
            if args:
                args = (fp,) + args[1:]
            else:
                kwargs["file"] = fp

            _np.save(*args, **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]
    elif isinstance(file, MultiStoragePath):
        with file.open(mode="wb", attributes=attributes_dict) as fp:
            if args:
                args = (fp,) + args[1:]
            else:
                kwargs["file"] = fp

            _np.save(*args, **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]
    else:
        _np.save(*args, **kwargs)  # pyright: ignore [reportArgumentType, reportCallIssue]
