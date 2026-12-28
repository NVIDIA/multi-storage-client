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

import json
import logging
import os
import posixpath
import uuid
from collections.abc import Collection, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from ..types import (
    AWARE_DATETIME_MIN,
    MAX_SYMLINK_DEPTH,
    MetadataProvider,
    ObjectMetadata,
    ResolvedPath,
    ResolvedPathState,
    StorageProvider,
)
from ..utils import _decode_buffer, create_attribute_filter_evaluator, glob, matches_attribute_filter_expression
from .manifest_formats import ManifestFormat, get_format_handler
from .manifest_object_metadata import ManifestObjectMetadata

logger = logging.getLogger(__name__)


DEFAULT_MANIFEST_BASE_DIR = ".msc_manifests"
MANIFEST_INDEX_FILENAME = "msc_manifest_index.json"
MANIFEST_PARTS_CHILD_DIR = "parts"
MANIFEST_PART_PREFIX = "msc_manifest_part"
SEQUENCE_PADDING = 6  # Define padding for the sequence number (e.g., 6 for "000001")


@dataclass
class ManifestPartReference:
    """
    A data class representing a reference to dataset manifest part.
    """

    #: The path of the manifest part relative to the main manifest.
    path: str

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestPartReference:
        """
        Creates a ManifestPartReference instance from a dictionary.
        """
        # Validate that the required 'path' field is present
        if "path" not in data:
            raise ValueError("Missing required field: 'path'")

        return ManifestPartReference(path=data["path"])

    def to_dict(self) -> dict:
        """
        Converts ManifestPartReference instance to a dictionary.
        """
        return {
            "path": self.path,
        }


@dataclass
class Manifest:
    """
    A data class representing a dataset manifest.
    """

    #: Defines the version of the manifest schema.
    version: str
    #: References to manifest parts.
    parts: list[ManifestPartReference]
    #: Format of manifest parts (jsonl or parquet).
    format: str = "jsonl"

    @staticmethod
    def from_dict(data: dict) -> Manifest:
        """
        Creates a Manifest instance from a dictionary (parsed from JSON).
        """
        try:
            version = data["version"]
            parts = [ManifestPartReference.from_dict(part) for part in data["parts"]]
            format = data.get("format", "jsonl")
        except KeyError as e:
            raise ValueError("Invalid manifest data: Missing required field") from e

        return Manifest(version=version, parts=parts, format=format)

    def to_json(self) -> str:
        data = asdict(self)
        data["parts"] = [part.to_dict() for part in self.parts]
        return json.dumps(data)


class ManifestMetadataProvider(MetadataProvider):
    _storage_provider: StorageProvider
    _files: dict[str, ManifestObjectMetadata]
    _pending_adds: dict[str, ManifestObjectMetadata]
    _pending_removes: set[str]
    _manifest_path: str
    _writable: bool
    _allow_overwrites: bool
    _format: ManifestFormat | str

    def __init__(
        self,
        storage_provider: StorageProvider,
        manifest_path: str,
        writable: bool = False,
        allow_overwrites: bool = False,
        manifest_format: ManifestFormat | str = ManifestFormat.JSONL,
    ) -> None:
        """
        Creates a :py:class:`ManifestMetadataProvider`.

        :param storage_provider: Storage provider.
        :param manifest_path: Main manifest file path.
        :param writable: If true, allows modifications and new manifests to be written.
        :param allow_overwrites: If true, allows overwriting existing files without error.
        :param manifest_format: Format for manifest parts. Defaults to ManifestFormat.JSONL.
        """
        self._storage_provider = storage_provider
        self._files = {}
        self._pending_adds = {}
        self._pending_removes = set()
        self._manifest_path = manifest_path
        self._writable = writable
        self._allow_overwrites = allow_overwrites
        self._format = (
            manifest_format if isinstance(manifest_format, ManifestFormat) else ManifestFormat(manifest_format)
        )

        self._load_manifest(storage_provider, self._manifest_path)

    def _load_manifest(self, storage_provider: StorageProvider, manifest_path: str) -> None:
        """
        Loads manifest.

        :param storage_provider: Storage provider.
        :param manifest_path: Main manifest file path
        """

        def helper_find_manifest_file(manifest_path: str) -> str:
            if storage_provider.is_file(manifest_path):
                return manifest_path

            if storage_provider.is_file(os.path.join(manifest_path, MANIFEST_INDEX_FILENAME)):
                return os.path.join(manifest_path, MANIFEST_INDEX_FILENAME)

            # Now go looking and select newest manifest.
            if DEFAULT_MANIFEST_BASE_DIR not in manifest_path.split("/"):
                manifest_path = os.path.join(manifest_path, DEFAULT_MANIFEST_BASE_DIR)

            candidates = storage_provider.glob(os.path.join(manifest_path, "*", MANIFEST_INDEX_FILENAME))
            candidates = sorted(candidates)
            return candidates[-1] if candidates else ""

        resolved_manifest_path = helper_find_manifest_file(manifest_path)
        if not resolved_manifest_path:
            logger.warning(f"No manifest found at '{manifest_path}'.")
            return

        file_content = storage_provider.get_object(resolved_manifest_path)

        prefix = os.path.dirname(resolved_manifest_path)
        _, file_extension = os.path.splitext(resolved_manifest_path)
        self._load_manifest_file(storage_provider, file_content, prefix, file_extension[1:])

    def _load_manifest_file(
        self, storage_provider: StorageProvider, file_content: bytes, manifest_base: str, file_type: str
    ) -> None:
        """
        Loads a manifest.

        :param storage_provider: Storage provider.
        :param file_content: Manifest file content bytes.
        :param manifest_base: Manifest file base path.
        :param file_type: Manifest file type.
        """
        if file_type == "json":
            manifest_dict = json.loads(_decode_buffer(file_content))
            manifest = Manifest.from_dict(manifest_dict)

            # Check manifest version. Not needed once we make the manifest model use sum types/discriminated unions.
            if manifest.version != "1":
                raise ValueError(f"Manifest version {manifest.version} is not supported.")

            # Load manifest parts.
            for manifest_part_reference in manifest.parts:
                object_metadata_list: list[ManifestObjectMetadata] = self._load_manifest_part_file(
                    storage_provider=storage_provider,
                    manifest_base=manifest_base,
                    manifest_part_reference=manifest_part_reference,
                    manifest_format=manifest.format,
                )

                for object_metadatum in object_metadata_list:
                    self._files[object_metadatum.key] = object_metadatum
        else:
            raise NotImplementedError(f"Manifest file type {file_type} is not supported.")

    def _load_manifest_part_file(
        self,
        storage_provider: StorageProvider,
        manifest_base: str,
        manifest_part_reference: ManifestPartReference,
        manifest_format: ManifestFormat | str = ManifestFormat.JSONL,
    ) -> list[ManifestObjectMetadata]:
        """
        Loads a manifest part and converts to ManifestObjectMetadata.

        :param storage_provider: Storage provider.
        :param manifest_base: Manifest file base path. Prepend to manifest part reference paths.
        :param manifest_part_reference: Manifest part reference.
        :param manifest_format: Format of the manifest part (jsonl or parquet).
        """
        if not os.path.isabs(manifest_part_reference.path):
            remote_path = os.path.join(manifest_base, manifest_part_reference.path)
        else:
            remote_path = manifest_part_reference.path
        manifest_part_file_content = storage_provider.get_object(remote_path)

        _, ext = os.path.splitext(remote_path)
        detected_format = ext[1:] if ext else manifest_format

        format_handler = get_format_handler(detected_format)
        object_metadata_list = format_handler.read_part(manifest_part_file_content)

        # Convert ObjectMetadata to ManifestObjectMetadata
        # The format handler returns ObjectMetadata, but may have extra attributes set (like physical_path)
        return [ManifestObjectMetadata.from_object_metadata(obj) for obj in object_metadata_list]

    def _write_manifest_files(
        self,
        storage_provider: StorageProvider,
        object_metadata: Collection[ManifestObjectMetadata],
        manifest_format: ManifestFormat | str = ManifestFormat.JSONL,
    ) -> None:
        """
        Writes the main manifest and its part files.

        Accepts ManifestObjectMetadata which extends ObjectMetadata, so format handlers
        (which expect ObjectMetadata) can serialize it, preserving all fields including physical_path.

        :param storage_provider: The storage provider to use for writing.
        :param object_metadata: ManifestObjectMetadata objects to include in manifest.
        :param manifest_format: Format for manifest parts. Defaults to ManifestFormat.JSONL.
        """
        base_path = self._manifest_path
        manifest_base_path = base_path

        base_path_parts = base_path.split(os.sep)
        if DEFAULT_MANIFEST_BASE_DIR in base_path_parts:
            manifests_index = base_path_parts.index(DEFAULT_MANIFEST_BASE_DIR)
            if manifests_index > 0:
                manifest_base_path = os.path.join(*base_path_parts[:manifests_index])
            else:
                manifest_base_path = ""
            if base_path.startswith(os.sep):
                manifest_base_path = os.sep + manifest_base_path

        current_time = datetime.now(UTC)
        current_time_str = current_time.isoformat(timespec="seconds")
        manifest_folderpath = os.path.join(manifest_base_path, DEFAULT_MANIFEST_BASE_DIR, current_time_str)

        format_value = manifest_format.value if isinstance(manifest_format, ManifestFormat) else manifest_format
        manifest = Manifest(version="1", parts=[], format=format_value)
        if object_metadata:
            format_handler = get_format_handler(manifest_format)
            suffix = format_handler.get_file_suffix()

            # A published index must keep pointing to the same part even if a later
            # publication reuses the timestamped index path.
            part_sequence_number = 1
            manifest_part_file_path = os.path.join(
                MANIFEST_PARTS_CHILD_DIR,
                uuid.uuid4().hex,
                f"{MANIFEST_PART_PREFIX}{part_sequence_number:0{SEQUENCE_PADDING}}{suffix}",
            )

            manifest_part_content = format_handler.write_part(list(object_metadata))
            storage_provider.put_object(
                os.path.join(manifest_folderpath, manifest_part_file_path), manifest_part_content
            )
            manifest.parts.append(ManifestPartReference(path=manifest_part_file_path))

        manifest_file_path = os.path.join(manifest_folderpath, MANIFEST_INDEX_FILENAME)
        manifest_content = manifest.to_json()
        storage_provider.put_object(manifest_file_path, manifest_content.encode("utf-8"))

    def list_objects(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        attribute_filter_expression: str | None = None,
        show_attributes: bool = False,
    ) -> Iterator[ObjectMetadata]:
        """
        List objects in the manifest.

        :param path: The path to filter objects by.
        :param start_after: The object to start after.
        :param end_at: The object to end at.
        :param include_directories: Whether to include directories.
        :param attribute_filter_expression: The attribute filter expression to filter objects by.
        :param show_attributes: This field is not used in this implementation - It will always return attributes.  This is present merely to satisfy the interface.
        """

        if (start_after is not None) and (end_at is not None) and not (start_after < end_at):
            raise ValueError(f"start_after ({start_after}) must be before end_at ({end_at})!")

        if path and not path.endswith("/"):
            path = path + "/"

        # create evaluator for attribute filter expression if present
        evaluator = (
            create_attribute_filter_evaluator(attribute_filter_expression) if attribute_filter_expression else None
        )

        if include_directories:
            # Match delimiter-style providers such as S3: list the immediate child
            # directories first, then the immediate files. The manifest only stores
            # object keys, so this view is built on demand for the requested path.
            directories: dict[str, ObjectMetadata] = {}
            synthetic_directories: set[str] = set()
            files: list[ObjectMetadata] = []

            for key, obj_metadata in sorted(self._files.items()):
                if not key.startswith(path) or (
                    evaluator is not None and not matches_attribute_filter_expression(obj_metadata, evaluator)
                ):
                    continue

                relative = key[len(path) :].lstrip("/")

                if "/" not in relative:
                    if (start_after is not None and key <= start_after) or (end_at is not None and end_at < key):
                        continue

                    if obj_metadata.type == "directory":
                        # Prefer explicit directory entries from the manifest when present.
                        directory_key = obj_metadata.key.rstrip("/")
                        directories[directory_key] = ObjectMetadata(
                            key=directory_key,
                            type="directory",
                            last_modified=obj_metadata.last_modified,
                            content_length=0,
                            content_type=obj_metadata.content_type,
                            etag=obj_metadata.etag,
                            storage_class=obj_metadata.storage_class,
                            metadata=obj_metadata.metadata,
                            symlink_target=obj_metadata.symlink_target,
                        )
                        synthetic_directories.discard(directory_key)
                    else:
                        files.append(obj_metadata)
                    continue

                # Nested files imply an immediate child directory under the listed path.
                directory_name = f"{path}{relative.split('/', 1)[0]}"
                directory_key = directory_name.rstrip("/")
                existing_directory = directories.get(directory_key)
                if existing_directory is None:
                    directories[directory_key] = ObjectMetadata(
                        key=directory_key,
                        type="directory",
                        last_modified=obj_metadata.last_modified,
                        content_length=0,
                    )
                    synthetic_directories.add(directory_key)
                else:
                    if directory_key in synthetic_directories:
                        existing_directory.last_modified = max(
                            existing_directory.last_modified, obj_metadata.last_modified
                        )

            yield from (
                directories[key]
                for key in sorted(directories)
                if (start_after is None or start_after < key) and (end_at is None or key <= end_at)
            )
            yield from sorted(files, key=lambda obj: obj.key)
            return

        # Note that this is a generator, not a tuple (there's no tuple comprehension).
        keys = (
            key
            for key, obj_metadata in self._files.items()
            if key.startswith(path)
            and obj_metadata.type != "directory"
            and (start_after is None or start_after < key)
            and (end_at is None or key <= end_at)
            and (
                evaluator is None or matches_attribute_filter_expression(obj_metadata, evaluator)
            )  # filter by evaluator if present
        )

        for key in sorted(keys):
            yield self._files[key]

    def get_object_metadata(self, path: str, include_pending: bool = False) -> ObjectMetadata:
        """Return object or directory metadata; ``""`` and ``"/"`` identify the profile root."""
        if include_pending:
            if path in self._pending_removes:
                raise FileNotFoundError(f"Object {path} does not exist.")
            if path in self._pending_adds:
                return self._pending_adds[path]
        if path in self._files:
            # Return ManifestObjectMetadata directly (it extends ObjectMetadata)
            return self._files[path]
        return self._get_directory_metadata(path, include_pending)

    def _get_directory_metadata(self, path: str, include_pending: bool) -> ObjectMetadata:
        dir_prefix = path.rstrip("/")
        if dir_prefix:
            dir_prefix += "/"

        has_committed = any(
            k.startswith(dir_prefix) and (not include_pending or k not in self._pending_removes) for k in self._files
        )
        has_pending = include_pending and any(k.startswith(dir_prefix) for k in self._pending_adds)

        if not has_committed and not has_pending:
            raise FileNotFoundError(f"Object {path} does not exist.")

        return ObjectMetadata(
            key=dir_prefix,
            type="directory",
            content_length=0,
            last_modified=AWARE_DATETIME_MIN,
        )

    def glob(self, pattern: str, attribute_filter_expression: str | None = None) -> list[str]:
        """
        List objects in the manifest.

        :param pattern: The pattern to filter objects by.
        :param attribute_filter_expression: The attribute filter expression to filter objects by.
        """

        all_objects = [
            object.key for object in self.list_objects("", attribute_filter_expression=attribute_filter_expression)
        ]
        return [key for key in glob(all_objects, pattern)]

    def realpath(self, logical_path: str) -> ResolvedPath:
        """
        Resolves a logical path to its physical storage path if the object exists.
        Only checks committed files, not pending changes.
        Follows ``symlink_target`` chains in the manifest with depth limit and cycle detection.

        :param logical_path: The user-facing logical path

        :return: ResolvedPath with exists=True if found, exists=False otherwise
        """
        visited: set[str] = set()
        current = logical_path
        for _ in range(MAX_SYMLINK_DEPTH):
            manifest_obj = self._files.get(current)
            if not manifest_obj:
                return ResolvedPath(physical_path=current, state=ResolvedPathState.UNTRACKED, profile=None)
            if not manifest_obj.symlink_target:
                if manifest_obj.physical_path is None:
                    raise ValueError(f"Manifest entry for '{current}' has no physical path")
                return ResolvedPath(
                    physical_path=manifest_obj.physical_path, state=ResolvedPathState.EXISTS, profile=None
                )
            if current in visited:
                raise ValueError(f"Symlink cycle detected at: {current}")
            visited.add(current)
            current = ObjectMetadata.resolve_symlink_target(current, manifest_obj.symlink_target)
        raise ValueError(f"Too many levels of symlinks (>{MAX_SYMLINK_DEPTH}): {logical_path}")

    def generate_physical_path(self, logical_path: str, for_overwrite: bool = False) -> ResolvedPath:
        """
        Generates a physical storage path for a new object or for overwriting an existing object.

        For now, this simply returns the logical path (no path rewriting).
        In the future, this could generate unique paths for overwrites.

        :param logical_path: The user-facing logical path
        :param for_overwrite: When ``True``, generate a path for overwriting an existing object.

        :return: The physical storage path to use for writing
        """
        # For now, physical path = logical path
        # Future enhancement: generate unique paths for overwrites
        # if for_overwrite and self._allow_overwrites:
        #     return f"{logical_path}-{uuid.uuid4().hex}"
        return ResolvedPath(physical_path=logical_path, state=ResolvedPathState.UNTRACKED, profile=None)

    def add_file(self, path: str, metadata: ObjectMetadata) -> None:
        """
        Stages a file for the next manifest commit, preserving its storage class and symlink target.

        :param path: The logical path to register in the manifest.
        :param metadata: Object metadata whose key is the physical path, or manifest metadata with a matching logical path.
        """
        if not self.is_writable():
            raise RuntimeError(f"Manifest update support not enabled in configuration. Attempted to add {path}.")

        # Check if file already exists in committed state and overwrites are not allowed
        # Pending files can always be overwritten
        if not self._allow_overwrites and path in self._files:
            raise FileExistsError(f"File {path} already exists and overwrites are not allowed.")

        # Handle two cases:
        # 1. If metadata is already a ManifestObjectMetadata, use it directly
        # 2. Otherwise, create one assuming metadata.key contains the physical path
        if isinstance(metadata, ManifestObjectMetadata):
            # Already has proper logical/physical path separation
            manifest_metadata = metadata
            # Ensure the logical path matches what was requested
            if manifest_metadata.key != path:
                raise ValueError(f"Logical path mismatch: expected {path}, got {manifest_metadata.key}")
        else:
            # For backward compatibility, create a ManifestObjectMetadata from ObjectMetadata
            symlink_target = metadata.symlink_target
            if symlink_target and posixpath.dirname(metadata.key) != posixpath.dirname(path):
                physical_target = ObjectMetadata.resolve_symlink_target(metadata.key, symlink_target)
                logical_target = next(
                    (
                        key
                        for key, entry in {**self._files, **self._pending_adds}.items()
                        if entry.physical_path == physical_target
                    ),
                    physical_target,
                )
                symlink_target = ObjectMetadata.encode_symlink_target(path, logical_target)
            manifest_metadata = ManifestObjectMetadata(
                key=path,  # Logical path (user-facing)
                content_length=metadata.content_length,
                last_modified=metadata.last_modified,
                content_type=metadata.content_type,
                etag=metadata.etag,
                storage_class=metadata.storage_class,
                metadata=metadata.metadata,
                type=metadata.type,
                symlink_target=symlink_target,
                physical_path=metadata.key,  # Physical path (from storage provider)
            )

        # TODO: Time travel is not supported - we do not rename file paths when overwriting.
        # When a file is overwritten, the manifest points to the new version of the file at the same location
        # without maintaining history of previous versions.
        self._pending_adds[path] = manifest_metadata
        self._pending_removes.discard(path)

    def remove_file(self, path: str) -> None:
        if not self.is_writable():
            raise RuntimeError(f"Manifest update support not enabled in configuration. Attempted to remove {path}.")
        if path not in self._files:
            raise FileNotFoundError(f"Object {path} does not exist.")
        self._pending_removes.add(path)

    def _has_pending_remove(self, path: str) -> bool:
        return path in self._pending_removes

    def is_writable(self) -> bool:
        return self._writable

    def allow_overwrites(self) -> bool:
        return self._allow_overwrites

    def should_use_soft_delete(self) -> bool:
        return False

    def commit_updates(self) -> None:
        """Publish pending changes, keeping them available for retry if publication fails."""
        if not self._pending_adds and not self._pending_removes:
            return

        files = self._files | self._pending_adds
        for path in self._pending_removes:
            files.pop(path)

        # Serialize ManifestObjectMetadata directly
        # to_dict() will include all fields including physical_path
        self._write_manifest_files(self._storage_provider, files.values(), manifest_format=self._format)
        self._files = files
        self._pending_adds.clear()
        self._pending_removes.clear()
