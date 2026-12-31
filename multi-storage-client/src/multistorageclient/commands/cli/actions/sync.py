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
import os
import sys
from multiprocessing.util import _run_finalizers  # type: ignore[ty:missing-module-member]

import multistorageclient as msc
from multistorageclient.types import ExecutionMode, PatternList, PatternType, SymlinkHandling

from .action import Action
from .utils import OrderedPatternAction


class SyncAction(Action):
    """Action for synchronizing files to a storage location."""

    def name(self) -> str:
        return "sync"

    def help(self) -> str:
        return "Synchronize files from the source storage to the target storage"

    def setup_parser(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--delete-unmatched-files",
            action="store_true",
            help="Delete files at the target that are not present at the source",
        )
        parser.add_argument(
            "--fail-fast",
            action="store_true",
            help="Stop on POSIX source listing errors that sync would otherwise skip",
        )
        parser.add_argument(
            "--verbose",
            action="store_true",
            help="Enable verbose logging",
        )
        parser.add_argument(
            "--ray-cluster",
            help="Ray cluster address (e.g. 'ray://<ip>:<port>')",
        )
        parser.add_argument(
            "--target-url",
            help="The path or URL for the target storage (POSIX path or msc:// URL). If not provided, will sync to all the replicas if configured.",
        )
        parser.add_argument(
            "--replica-indices",
            help="The indices (comma separated list) of the replicas to sync to. If not provided, will sync to all the replicas. Index starts from 0.",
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
        parser.add_argument(
            "--no-ignore-hidden",
            action="store_true",
            help="Do not ignore hidden files and directories (those starting with a dot). By default, hidden files are ignored.",
        )
        parser.add_argument(
            "--symlink-handling",
            choices=["follow", "follow_strict", "skip", "preserve", "preserve_strict"],
            default="follow",
            help=(
                "How to handle symbolic links during sync. "
                "'follow' (default) dereferences internal symlinks and skips external symlinks. "
                "'follow_strict' dereferences internal symlinks and raises on external symlinks. "
                "'skip' excludes symlinks. "
                "'preserve' recreates internal symlinks on the target via make_symlink and skips external symlinks. "
                "'preserve_strict' recreates internal symlinks and raises on external symlinks. "
                "These modes apply only to POSIX sources; object-storage providers ignore this option."
            ),
        )
        parser.add_argument(
            "--dryrun",
            action="store_true",
            help="Only enumerate and compare objects without performing any copy/delete. Results are written to JSONL files.",
        )
        parser.add_argument(
            "--dryrun-output-path",
            help="Directory to write dryrun JSONL files into. Defaults to a temporary directory. Only used with --dryrun.",
        )
        parser.add_argument("source_url", help="The path or URL for the source storage (POSIX path or msc:// URL)")

        # Add examples as description
        parser.description = """Synchronize files between storage locations. Can be used to:
  1. Upload files from filesystem to object stores
  2. Download files from object stores to filesystem
  3. Transfer files between different object stores
  4. Synchronize files to all the replicas
"""

        # Add examples as epilog (appears after argument help)
        parser.epilog = """examples:
  # Upload: filesystem to object store
  msc sync /path/to/dataset --target-url msc://profile/prefix

  # Download: object store to filesystem
  msc sync msc://profile/prefix --target-url /path/to/dataset

  # Transfer: between object stores
  msc sync msc://profile1/prefix --target-url msc://profile2/prefix

  # Sync with cleanup (removes files in target not in source)
  msc sync msc://source-profile/data --delete-unmatched-files --target-url msc://target-profile/data

  # Sync with Ray (requires Ray to be installed)
  msc sync msc://source-profile/data --ray-cluster 127.0.0.1:6379 --target-url msc://target-profile/data

  # Sync to all the replicas
  msc sync msc://source-profile/data

  # Sync to specific replicas, index starts from 0
  msc sync msc://source-profile/data --replica-indices "0,1"

  # Sync only specific file types
  msc sync msc://source-profile/data --include "*.jpg" --include "*.png" --target-url msc://target-profile/data

  # Sync all files except certain types
  msc sync msc://source-profile/data --exclude "*.tmp" --exclude "*.log" --target-url msc://target-profile/data

  # Sync with complex patterns (exclude all, then include specific types)
  msc sync msc://source-profile/data --exclude "*" --include "*.jpg" --include "*.png" --target-url msc://target-profile/data

  # Order matters! Later patterns override earlier ones
  msc sync msc://source-profile/data --exclude "*" --include "*.txt" --target-url msc://target-profile/data  # Only .txt files
  msc sync msc://source-profile/data --include "*.txt" --exclude "*" --target-url msc://target-profile/data  # No files (exclude overrides include)

  # Sync with directory patterns (AWS S3 compatible)
  msc sync msc://source-profile/data --include "images/*.jpg" --exclude "temp/*" --target-url msc://target-profile/data

  # Include hidden files in sync (by default they are ignored)
  msc sync /path/to/dataset --no-ignore-hidden --target-url msc://profile/prefix

  # Preserve symlinks when syncing from a local filesystem (round-trip fidelity)
  msc sync /path/to/dataset --symlink-handling preserve --target-url msc://profile/prefix

  # Skip symlinks entirely
  msc sync /path/to/dataset --symlink-handling skip --target-url msc://profile/prefix

  # Dryrun: see what would be synced without actually copying/deleting
  msc sync msc://source-profile/data --dryrun --target-url msc://target-profile/data

  # Dryrun with custom output directory
  msc sync msc://source-profile/data --dryrun --dryrun-output-path /tmp/my_dryrun --target-url msc://target-profile/data
"""

    def run(self, args: argparse.Namespace) -> int:
        if args.verbose:
            if args.target_url:
                print(f"Synchronizing files from {args.source_url} to {args.target_url} ...")
            else:
                print(f"Synchronizing files from {args.source_url} to replicas ...")

        if args.ray_cluster:
            try:
                import ray

                ray.init(address=args.ray_cluster)
                execution_mode = ExecutionMode.RAY
            except ImportError:
                print("Ray is not installed. Please install it with 'pip install ray'.")
                return 1
        else:
            execution_mode = ExecutionMode.LOCAL

        try:
            # Create ordered pattern list if patterns are provided
            ordered_patterns = getattr(args, "ordered_patterns", [])
            patterns: PatternList | None = ordered_patterns if ordered_patterns else None

            # Convert --no-ignore-hidden flag to ignore_hidden parameter (inverted logic)
            ignore_hidden = not args.no_ignore_hidden

            symlink_handling = SymlinkHandling(args.symlink_handling)

            if args.target_url:
                result = msc.sync(
                    args.source_url,
                    args.target_url,
                    args.delete_unmatched_files,
                    execution_mode=execution_mode,
                    patterns=patterns,
                    ignore_hidden=ignore_hidden,
                    dryrun=args.dryrun,
                    dryrun_output_path=args.dryrun_output_path,
                    symlink_handling=symlink_handling,
                    fail_fast=args.fail_fast,
                )
                if args.dryrun:
                    print(result)
            else:
                try:
                    replica_indices = (
                        [int(i) for i in args.replica_indices.split(",")] if args.replica_indices else None
                    )
                except ValueError:
                    print(
                        'Invalid --replica-indices value. Use a comma-separated list of integers, e.g. "0,2".',
                        file=sys.stderr,
                    )
                    return 1
                msc.sync_replicas(
                    args.source_url,
                    replica_indices=replica_indices,
                    delete_unmatched_files=args.delete_unmatched_files,
                    execution_mode=execution_mode,
                    patterns=patterns,
                    ignore_hidden=ignore_hidden,
                    symlink_handling=symlink_handling,
                    fail_fast=args.fail_fast,
                )
            if args.verbose:
                print("Synchronization completed successfully")
            return 0
        except KeyboardInterrupt:
            if execution_mode == ExecutionMode.LOCAL:
                print("Synchronization interrupted.", file=sys.stderr, flush=True)
                # Release multiprocessing resources without waiting for transfer pools at interpreter exit.
                _run_finalizers(0)
                os._exit(130)
            raise
        except Exception as e:
            print(f"Error during synchronization: {e!s}", file=sys.stderr)
            return 1
        finally:
            if args.ray_cluster:
                try:
                    import ray

                    ray.shutdown()
                except Exception as e:
                    print(f"Error shutting down Ray: {e!s}", file=sys.stderr)
