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


import glob
import os
import tempfile
from io import StringIO
from unittest.mock import patch

import pytest

from multistorageclient.providers.posix_file import PosixFileStorageProvider
from multistorageclient.types import ObjectMetadata


def test_sync_listing_marks_directory_that_disappears_during_parallel_expansion(tmp_path, monkeypatch):
    missing = tmp_path / "b"
    missing.mkdir()
    (tmp_path / "z").mkdir()
    (tmp_path / "z/keep").write_text("reachable")
    stat = os.stat

    def stat_after_discovery(path, *args, **kwargs):
        if path == f"{missing}/":
            raise FileNotFoundError(path)
        return stat(path, *args, **kwargs)

    monkeypatch.setattr(os, "stat", stat_after_discovery)
    provider = PosixFileStorageProvider(base_path=str(tmp_path))
    entries = list(provider.list_objects_recursive())

    assert [entry.key for entry in entries] == ["b/", "z/keep"]
    assert entries[0].unreadable


def test_list_objects_with_ascending_order():
    with tempfile.TemporaryDirectory() as temp_dir:
        # Create a directory structure with gaps (skipping some directories) to test edge cases
        # This tests how the BFS walk handles missing directories and mixed depths

        # Create directories with gaps - only create some at each level
        # Level 1: create dirs 0, 2, 4, 6, 8 (skip 1, 3, 5, 7, 9)
        # Level 2: create dirs 1, 3, 5, 7, 9 (skip 0, 2, 4, 6, 8)
        # Level 3: create dirs 0, 2, 4, 6, 8 (skip 1, 3, 5, 7, 9)

        file_count = 0
        for level1 in [0, 2, 4, 6, 8]:  # Skip odd numbers
            level1_path = os.path.join(temp_dir, f"level1_{level1:02d}")
            os.makedirs(level1_path, exist_ok=True)

            for level2 in [1, 3, 5, 7, 9]:  # Skip even numbers
                level2_path = os.path.join(level1_path, f"level2_{level2:02d}")
                os.makedirs(level2_path, exist_ok=True)

                for level3 in [0, 2, 4, 6, 8]:  # Skip odd numbers
                    file_path = os.path.join(level2_path, f"file_{level3:02d}.txt")
                    with open(file_path, "w") as f:
                        f.write(f"content_{level1:02d}_{level2:02d}_{level3:02d}")
                    file_count += 1

        # Add some edge case files at different levels
        edge_case_files = [
            ("root_file.txt", "root content"),
            ("level1_00/standalone_file.txt", "standalone content"),
            ("level1_02/level2_01/extra_file.jpg", "extra content"),
            ("level1_04/level2_03/level3_02/special_file.dat", "special content"),
        ]

        for file_path, content in edge_case_files:
            full_path = os.path.join(temp_dir, file_path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            with open(full_path, "w") as f:
                f.write(content)
            file_count += 1

        provider = PosixFileStorageProvider(base_path=temp_dir)
        objects = list(provider.list_objects(path=""))

        # Verify we have the expected number of files
        expected_file_count = file_count
        assert len(objects) == expected_file_count, f"Expected {expected_file_count} files, got {len(objects)}"

        # Verify files are in ascending order
        file_keys = [o.key for o in objects]
        glob_file_keys = [
            f.removeprefix(temp_dir + "/")
            for f in glob.glob(os.path.join(temp_dir, "**", "*"), recursive=True)
            if os.path.isfile(f)
        ]
        glob_file_keys.sort()
        assert file_keys == glob_file_keys, "Files not sorted"


def test_upload_file_from_stringio_writes_utf8_bytes():
    # atomic_write opens the destination in binary mode and writes source.read()
    # chunks. A StringIO yields str from read(), so without materializing it to a
    # bytes buffer first the binary write raises
    # "TypeError: a bytes-like object is required, not 'str'".
    with tempfile.TemporaryDirectory() as temp_dir:
        provider = PosixFileStorageProvider(base_path=temp_dir)

        text = "héllo, wörld"  # non-ASCII to also pin UTF-8 encoding
        provider.upload_file("notes.txt", StringIO(text))

        dest = os.path.join(temp_dir, "notes.txt")
        with open(dest, "rb") as fp:
            assert fp.read() == text.encode("utf-8")


def test_make_symlink_creates_relative_symlink():
    with tempfile.TemporaryDirectory() as temp_dir:
        target_path = os.path.join(temp_dir, "dir1", "target.txt")
        os.makedirs(os.path.dirname(target_path))
        with open(target_path, "w") as f:
            f.write("target content")

        provider = PosixFileStorageProvider(base_path=temp_dir)
        provider.make_symlink("link.txt", "dir1/target.txt")

        link_path = os.path.join(temp_dir, "link.txt")
        assert os.path.islink(link_path)
        assert os.path.isfile(link_path)
        assert os.readlink(link_path) == os.path.relpath(target_path, temp_dir)
        with open(link_path) as f:
            assert f.read() == "target content"

        metadata = provider.get_object_metadata("link.txt")
        assert metadata.symlink_target == "dir1/target.txt"
        assert metadata.type == "file"


def test_make_symlink_creates_parent_directories():
    with tempfile.TemporaryDirectory() as temp_dir:
        target_path = os.path.join(temp_dir, "target.txt")
        with open(target_path, "w") as f:
            f.write("content")

        provider = PosixFileStorageProvider(base_path=temp_dir)
        provider.make_symlink("sub/dir/link.txt", "target.txt")

        link_path = os.path.join(temp_dir, "sub", "dir", "link.txt")
        assert os.path.islink(link_path)
        assert os.path.isfile(link_path)

        # Stored target is relative to the symlink's parent directory (sub/dir/),
        # so reaching target.txt at the base requires two "../" hops.
        metadata = provider.get_object_metadata("sub/dir/link.txt")
        assert metadata.symlink_target == "../../target.txt"
        assert metadata.type == "file"


def test_make_symlink_overwrites_existing():
    with tempfile.TemporaryDirectory() as temp_dir:
        target1 = os.path.join(temp_dir, "target1.txt")
        target2 = os.path.join(temp_dir, "target2.txt")
        with open(target1, "w") as f:
            f.write("first")
        with open(target2, "w") as f:
            f.write("second")

        provider = PosixFileStorageProvider(base_path=temp_dir)

        provider.make_symlink("link.txt", "target1.txt")
        link_path = os.path.join(temp_dir, "link.txt")
        with open(link_path) as f:
            assert f.read() == "first"
        assert provider.get_object_metadata("link.txt").symlink_target == "target1.txt"

        provider.make_symlink("link.txt", "target2.txt")
        assert os.path.islink(link_path)
        with open(link_path) as f:
            assert f.read() == "second"
        assert provider.get_object_metadata("link.txt").symlink_target == "target2.txt"


def test_make_symlink_directory_target():
    with tempfile.TemporaryDirectory() as temp_dir:
        target_dir = os.path.join(temp_dir, "dir1")
        os.makedirs(target_dir)
        with open(os.path.join(target_dir, "a.txt"), "w") as f:
            f.write("content")

        provider = PosixFileStorageProvider(base_path=temp_dir)
        provider.make_symlink("link_dir", "dir1")

        link_path = os.path.join(temp_dir, "link_dir")
        assert os.path.islink(link_path)
        assert os.path.isdir(link_path)
        assert os.path.isfile(os.path.join(link_path, "a.txt"))

        # The symlink on disk does hold the relative target ("dir1").
        assert os.readlink(link_path) == "dir1"

        # However, get_object_metadata() currently reports symlink_target=None for
        # symlinks whose target is a directory: _get_object_metadata appends a "/"
        # to the path when it resolves to a directory, and os.path.islink("…/")
        # returns False, so the os.readlink branch is skipped. This pins that
        # existing behavior; if the provider is fixed to preserve the target,
        # update this expectation to "dir1".
        metadata = provider.get_object_metadata("link_dir")
        assert metadata.type == "directory"
        assert metadata.symlink_target is None


def test_list_objects_with_paths():
    with tempfile.TemporaryDirectory() as temp_dir:
        # Create a test directory structure
        test_files = [
            "root_file.txt",
            "docs/readme.md",
            "docs/guide.md",
            "data/2024/report.json",
            "data/archive/old_data.csv",
        ]

        # Create all test files
        for file_path in test_files:
            full_path = os.path.join(temp_dir, file_path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            with open(full_path, "w") as f:
                f.write(f"content for {file_path}")

        provider = PosixFileStorageProvider(base_path=temp_dir)

        # test case 1: empty path
        results = list(provider.list_objects(path=""))
        assert len(results) == len(test_files), "Empty path should list all files"
        result_keys = [obj.key for obj in results]
        for expected_file in test_files:
            assert expected_file in result_keys, f"Should find {expected_file} with empty path"

        # test case 2: root directory path
        results = list(provider.list_objects(path="docs/"))
        result_keys = [obj.key for obj in results]
        expected_docs_files = ["docs/readme.md", "docs/guide.md"]
        assert len(result_keys) == len(expected_docs_files), "Root directory path should list directory contents"
        for expected_file in expected_docs_files:
            assert expected_file in result_keys, f"Should find {expected_file} in docs directory"

        # test case 3: full file path
        results = list(provider.list_objects(path="docs/readme.md"))
        result_keys = [obj.key for obj in results]
        assert len(result_keys) == 1, "Full file path should return single file"
        assert "docs/readme.md" in result_keys, "Should find the specific file"

        # test case 4: partial path (should fail)
        # Test with a partial path that doesn't correspond to a complete directory or file
        results = list(provider.list_objects(path="doc"))
        assert len(results) == 0, "Partial path that doesn't exist should return empty results"


def test_posix_listing_returns_unreadable_directory_metadata():
    with tempfile.TemporaryDirectory() as temp_dir:
        ok_dir = os.path.join(temp_dir, "ok")
        os.makedirs(ok_dir)
        with open(os.path.join(ok_dir, "a.txt"), "w") as f:
            f.write("content")

        blocked_dir = os.path.join(temp_dir, "blocked")
        os.makedirs(blocked_dir)
        with open(os.path.join(blocked_dir, "hidden.txt"), "w") as f:
            f.write("hidden")

        original_listdir = os.listdir

        def listdir_with_blocked_dir(path):
            if os.path.realpath(path.rstrip("/")) == os.path.realpath(blocked_dir):
                raise PermissionError("blocked")
            return original_listdir(path)

        provider = PosixFileStorageProvider(base_path=temp_dir)
        with patch("os.listdir", side_effect=listdir_with_blocked_dir):
            sequential = list(provider.list_objects(path="", show_attributes=True))
            recursive = list(provider.list_objects_recursive())
            direct = list(provider.list_objects(path="blocked"))

        for listing in (sequential, recursive):
            directory, file = listing
            assert directory.key == "blocked/"
            assert directory.type == "directory"
            assert directory.unreadable
            assert ObjectMetadata.from_dict(directory.to_dict()) == directory
            assert file.key == "ok/a.txt"
            assert not file.unreadable
            assert "unreadable" not in file.to_dict()
        assert direct == [sequential[0]]


def test_posix_list_objects_matches_s3_lexicographic_order_when_directory_prefix_collides_with_file():
    """
    Directory ``a/`` and file ``a.txt`` at the same level: S3 ``list_objects_v2`` orders keys by
    raw UTF-8 bytes, so ``a.txt`` (``.``) comes before ``a/b.txt`` (``/``). POSIX must match.
    """
    expected_relative_order = ["a.txt", "a/b.txt"]

    with tempfile.TemporaryDirectory() as temp_dir:
        os.makedirs(os.path.join(temp_dir, "a"))
        open(os.path.join(temp_dir, "a", "b.txt"), "w").close()
        open(os.path.join(temp_dir, "a.txt"), "w").close()

        provider = PosixFileStorageProvider(base_path=temp_dir)
        posix_keys = [obj.key for obj in provider.list_objects(path="")]
        recursive_keys = [obj.key for obj in provider.list_objects_recursive(path="")]

    assert posix_keys == expected_relative_order, (
        "POSIX list_objects must match S3 list_objects for the same tree layout (relative keys); "
        f"posix={posix_keys!r}, expected={expected_relative_order!r}"
    )
    assert recursive_keys == expected_relative_order, (
        "POSIX list_objects_recursive must match S3 list_objects for the same tree layout (relative keys); "
        f"posix={recursive_keys!r}, expected={expected_relative_order!r}"
    )


@pytest.mark.parametrize(
    ("start_after", "end_at", "expected"),
    [
        ("dir/001", None, ["dir/002", "z"]),
        ("dir.txt", None, ["dir/001", "dir/002", "z"]),
        ("dir/001", "dir/002", ["dir/002"]),
    ],
)
def test_list_objects_resumes_within_directory(tmp_path, start_after, end_at, expected):
    (tmp_path / "dir").mkdir()
    for key in ("dir.txt", "dir/001", "dir/002", "z"):
        (tmp_path / key).touch()

    provider = PosixFileStorageProvider(base_path=str(tmp_path))
    keys = [obj.key for obj in provider.list_objects(path="", start_after=start_after, end_at=end_at)]

    assert keys == expected


@pytest.mark.parametrize(
    ("directory", "sibling"),
    [("run[1]", "run1"), ("run?", "runs"), ("run*", "runs")],
)
def test_glob_treats_base_path_literally(tmp_path, directory, sibling):
    for name, key in ((directory, "a.txt"), (sibling, "other.txt")):
        (tmp_path / name).mkdir()
        PosixFileStorageProvider(base_path=str(tmp_path / name)).put_object(key, b"", attributes={"split": "train"})

    provider = PosixFileStorageProvider(base_path=str(tmp_path / directory))

    assert provider.glob("*.txt") == ["a.txt"]
    assert provider.glob("**/*.txt") == ["a.txt"]
    assert provider.glob("*.txt", 'split = "train"') == ["a.txt"]
