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

import argparse
import json
import sys

from prettytable import PrettyTable

import multistorageclient as msc
from multistorageclient.types import AWARE_DATETIME_MIN, ObjectMetadata, PatternList, PatternType
from multistorageclient.utils import PatternMatcher

from .action import Action
from .utils import OrderedPatternAction


class LsAction(Action):
    """Action for listing files and directories with optional attribute filtering."""

    def name(self) -> str:
        return "ls"

    def help(self) -> str:
        return "List files and directories with optional attribute filtering"

    def setup_parser(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--attribute-filter-expression",
            "-e",
            help="Filter by attributes using a filter expression (e.g., 'model_name = \"gpt\" AND version > 1.0')",
        )
        parser.add_argument(
            "--recursive",
            action="store_true",
            help="List contents recursively (default: list only first level)",
        )
        parser.add_argument(
            "--human-readable",
            action="store_true",
            help="Displays file sizes in human readable format",
        )
        parser.add_argument(
            "--summarize",
            action="store_true",
            help="Displays summary information (number of objects, total size)",
        )
        parser.add_argument(
            "--debug",
            action="store_true",
            help="Enable debug output",
        )
        parser.add_argument(
            "--limit",
            type=int,
            help="Limit the number of results to display",
        )
        parser.add_argument(
            "--show-attributes",
            action="store_true",
            help="Display metadata attributes dictionary as an additional column",
        )
        parser.add_argument(
            "--include",
            action=OrderedPatternAction,
            pattern_type=PatternType.INCLUDE,
            help="Include only files that match the specified pattern. Can be used multiple times. Supports AWS S3 compatible glob patterns (*, ?, [sequence], [!sequence]).",
        )
        parser.add_argument(
            "--exclude",
            action=OrderedPatternAction,
            pattern_type=PatternType.EXCLUDE,
            help="Exclude files that match the specified pattern. Can be used multiple times. Supports AWS S3 compatible glob patterns (*, ?, [sequence], [!sequence]).",
        )
        parser.add_argument("path", help="The path to list (POSIX path or msc:// URL)")

        # Add examples as description
        parser.description = """List files and directories at the specified path. Supports:
  1. Simple directory listings
  2. Attribute filtering
  3. Human readable sizes
  4. Summary information
  5. Metadata attributes display
"""

        # Add examples as epilog (appears after argument help)
        parser.epilog = """examples:
  # Basic directory listing
  msc ls "msc://profile/data/"
  msc ls "/path/to/files/"

  # Human readable sizes
  msc ls "msc://profile/models/" --human-readable

  # Show summary information
  msc ls "msc://profile/data/" --summarize

  # List with attribute filtering
  msc ls "msc://profile/models/" --attribute-filter-expression 'model_name = \"gpt\"'
  msc ls "msc://profile/data/" --attribute-filter-expression 'version >= 1.0 AND environment != \"test\"'

  # Limited results
  msc ls "msc://profile/data/" --limit 10

  # List contents recursively
  msc ls "msc://profile/data/" --recursive

  # Show metadata attributes
  msc ls "msc://profile/models/" --show-attributes
  msc ls "msc://profile/data/" --show-attributes --human-readable

  # List only specific file types
  msc ls "msc://profile/data/" --include "*.jpg" --include "*.png"

  # List all files except certain types
  msc ls "msc://profile/data/" --exclude "*.tmp" --exclude "*.log"

  # List with complex patterns (exclude all, then include specific types)
  msc ls "msc://profile/data/" --exclude "*" --include "*.jpg" --include "*.png"

  # Order matters! Later patterns override earlier ones
  msc ls "msc://profile/data/" --exclude "*" --include "*.txt"  # Only .txt files
  msc ls "msc://profile/data/" --include "*.txt" --exclude "*"  # No files (exclude overrides include)

  # List with directory patterns (AWS S3 compatible)
  msc ls "msc://profile/data/" --include "images/*.jpg" --exclude "temp/*"
"""

    def _remove_path_prefix(self, path: str, metadata: ObjectMetadata) -> str:
        """
        Remove the path prefix from the metadata key to produce a relative path for display.

        Handles both POSIX-style paths (starting with '/') and object storage paths.
        The method normalizes path separators and strips the base path prefix to show
        only the relative portion of the key in the listing output.
        """
        # Object storage path
        if path == metadata.key:
            return path

        # POSIX path always starts with a slash
        if path.startswith("/"):
            if path.lstrip("/") == metadata.key:
                return path
            else:
                path = path.lstrip("/")

        key = metadata.key.removeprefix(path)

        if key.startswith("/"):
            key = key.lstrip("/")

        return key

    def _format_size(self, size_bytes: int) -> str:
        """Format file size in human-readable format."""
        float_size_bytes = float(size_bytes)
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if float_size_bytes < 1024:
                return f"{float_size_bytes:.1f}{unit}"
            float_size_bytes = float_size_bytes / 1024
        return f"{float_size_bytes:.1f}PB"

    def _format_listing(
        self, path: str, metadata: ObjectMetadata, human_readable: bool = False, show_attributes: bool = False
    ) -> list:
        """Format file information in listing format."""
        date_str = (
            metadata.last_modified.strftime("%Y-%m-%d %H:%M:%S") if metadata.last_modified > AWARE_DATETIME_MIN else ""
        )

        if metadata.type == "directory":
            size_str = ""
        else:
            size_str = (
                self._format_size(metadata.content_length or 0) if human_readable else str(metadata.content_length or 0)
            )

        key = self._remove_path_prefix(path, metadata)
        if metadata.type == "directory":
            key = key + "/"

        if show_attributes:
            # Format attributes dictionary as JSON string
            try:
                attributes_str = json.dumps(metadata.metadata) if metadata.metadata else ""
            except TypeError:
                # the dict can have None values, which can't be serialized to JSON, so we just convert to string
                attributes_str = str(metadata.metadata) if metadata.metadata else ""
            return [date_str, size_str, key, attributes_str]
        else:
            return [date_str, size_str, key]

    def run(self, args: argparse.Namespace) -> int:
        try:
            if args.debug:
                print("Arguments:", vars(args))

            client, path = msc.resolve_storage_client(args.path)

            # Match patterns against names relative to the listed path, as msc sync does.
            ordered_patterns: PatternList = getattr(args, "ordered_patterns", [])
            pattern_matcher = PatternMatcher(ordered_patterns) if ordered_patterns else None

            # Use client.list with proper parameters
            results_iter = client.list(
                path=path,
                start_after=None,  # Could be added as CLI argument in future
                end_at=None,  # Could be added as CLI argument in future
                include_directories=not args.recursive,
                attribute_filter_expression=args.attribute_filter_expression,
                show_attributes=args.show_attributes,
            )

            # Collect results
            table_data = []
            count = 0
            total_size = 0
            for obj_metadata in results_iter:
                if pattern_matcher and not pattern_matcher.should_include_file(
                    self._remove_path_prefix(path, obj_metadata)
                ):
                    continue
                row = self._format_listing(path, obj_metadata, args.human_readable, args.show_attributes)
                table_data.append(row)
                count += 1
                total_size += obj_metadata.content_length or 0
                if args.limit and count == args.limit:
                    break

            # Pretty print results
            if table_data:
                if args.show_attributes:
                    field_names = ["Last Modified", "Size", "Name", "Attributes"]
                    table = PrettyTable(field_names=field_names, max_width=100, valign="t")
                    for field_name, alignment in zip(field_names, ["l", "r", "l", "l"]):
                        table.align[field_name] = alignment
                    table.add_rows(table_data)
                    print(table)
                else:
                    field_names = ["Last Modified", "Size", "Name"]
                    table = PrettyTable(field_names=field_names, max_width=100, valign="t")
                    for field_name, alignment in zip(field_names, ["l", "r", "l"]):
                        table.align[field_name] = alignment
                    table.add_rows(table_data)
                    print(table)

            if args.limit and count == args.limit:
                print(f"\n(Output limited to {args.limit} results)")
            elif count == 0:
                print("No files found matching the specified criteria.")
                return 0

            # Show summary if requested
            if args.summarize:
                print("\nSummary:")
                print(f"Total Objects: {count}")
                if args.human_readable:
                    print(f"Total Size: {self._format_size(total_size)}")
                else:
                    print(f"Total Size: {total_size} bytes")

            return 0

        except ValueError as e:
            print(f"Error in command arguments: {e!s}", file=sys.stderr)
            return 1
        except Exception as e:
            print(f"Error during file listing: {e!s}", file=sys.stderr)
            return 1
