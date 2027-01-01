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
import uuid
from pathlib import Path
from unittest.mock import ANY, patch

import pytest

import multistorageclient as msc
from multistorageclient import StorageClient
from test_multistorageclient.unit.utils import config, tempdatastore


def generate_file(fs, path):
    with fs.open(path, "w") as fp:
        fp.write(str(uuid.uuid4()))


def verify_fsspec_implementation(profile: str):
    fs = msc.async_fs.MultiStorageAsyncFileSystem()

    # Create 15 files in total
    generate_file(fs, f"{profile}/f1.txt")
    generate_file(fs, f"{profile}/f2.txt")
    generate_file(fs, f"{profile}/f3.txt")
    generate_file(fs, f"{profile}/a/f1.txt")
    generate_file(fs, f"{profile}/a/f2.txt")
    generate_file(fs, f"{profile}/b/f3.txt")
    generate_file(fs, f"{profile}/b/f4.txt")
    generate_file(fs, f"{profile}/c/f5.txt")
    generate_file(fs, f"{profile}/c/f6.txt")
    generate_file(fs, f"{profile}/a/0001/f1.txt")
    generate_file(fs, f"{profile}/a/0001/f2.txt")
    generate_file(fs, f"{profile}/a/b/0002/f1.txt")
    generate_file(fs, f"{profile}/a/b/0002/f2.txt")
    generate_file(fs, f"{profile}/a/b/c/0003/f1.txt")
    generate_file(fs, f"{profile}/a/b/c/0003/f2.txt")

    # List files
    assert len(fs.ls(f"{profile}/")) == 6
    assert len(fs.ls(f"{profile}/a")) == 4
    assert len(fs.find(f"{profile}/")) == 15
    assert len(fs.glob(f"{profile}/*")) == 6
    assert len(fs.glob(f"{profile}/**")) == 24
    assert len(fs.glob(f"{profile}/**/*")) == 23

    # Get and Put
    with tempfile.TemporaryDirectory() as tmpdir:
        fs.get(f"{profile}/f1.txt", os.path.join(tmpdir, "f1.txt"))
        assert os.path.exists(os.path.join(tmpdir, "f1.txt"))
        fs.put(os.path.join(tmpdir, "f1.txt"), f"{profile}/f1.txt")

        fs.get(f"{profile}/a", os.path.join(tmpdir, "a"), recursive=True)
        remote_files = fs.find(f"{profile}/a")
        assert sorted(os.path.relpath(path, tmpdir) for path in glob.glob(f"{tmpdir}/a/**", recursive=True)) == [
            "a",
            "a/0001",
            "a/0001/f1.txt",
            "a/0001/f2.txt",
            "a/b",
            "a/b/0002",
            "a/b/0002/f1.txt",
            "a/b/0002/f2.txt",
            "a/b/c",
            "a/b/c/0003",
            "a/b/c/0003/f1.txt",
            "a/b/c/0003/f2.txt",
            "a/f1.txt",
            "a/f2.txt",
        ]
        downloaded = {path: Path(tmpdir, os.path.relpath(path, profile)).read_bytes() for path in remote_files}
        assert downloaded == fs.cat(remote_files)

    # Cat
    assert len(fs.cat_file(f"{profile}/a/0001/f1.txt")) == 36

    # Info
    fileinfo = fs.info(f"{profile}/f1.txt")
    assert fileinfo["size"] == 36

    # Exists
    assert fs.exists(f"{profile}/a/b/c/0003/f2.txt")
    assert not fs.exists(f"{profile}/a/b/c/0003/f3.txt")

    # mkdir is no-op for object store
    fs.mkdir(f"{profile}/a/b/c/d/e/")
    with pytest.raises(FileNotFoundError):
        fs.info(f"{profile}/a/b/c/d/e/")

    # Pipe and Delete
    fs.pipe_file(f"{profile}/pipe_file.txt", uuid.uuid4().bytes)
    assert fs.exists(f"{profile}/pipe_file.txt")
    fs.rm(f"{profile}/pipe_file.txt")
    assert not fs.exists(f"{profile}/pipe_file.txt")

    # Move a single file
    fs.pipe_file(f"{profile}/pipe_file.txt", uuid.uuid4().bytes)
    fs.mv(f"{profile}/pipe_file.txt", f"{profile}/pipe_file_rename.txt")
    assert not fs.exists(f"{profile}/pipe_file.txt")
    assert fs.exists(f"{profile}/pipe_file_rename.txt")
    fs.rm(f"{profile}/pipe_file_rename.txt")

    fs.pipe({f"{profile}/rm/{name}": b"x" for name in ["1.txt", "2.txt", "3.txt", "4.bin"]})
    fs.rm([f"{profile}/rm/1.txt", f"msc://{profile}/rm/2.txt"])
    assert fs.find(f"{profile}/rm") == [f"{profile}/rm/3.txt", f"{profile}/rm/4.bin"]

    fs.rm(f"msc://{profile}/rm/*.txt")
    assert fs.find(f"{profile}/rm") == [f"{profile}/rm/4.bin"]
    fs.rm(f"{profile}/rm/4.bin")

    # Delete a directory
    fs.rm(f"{profile}/a/b/c", recursive=True)
    assert len(fs.glob(f"{profile}/a/b/c")) == 0

    # Move a directory
    fs.mv(f"{profile}/a/b", f"{profile}/dir1", recursive=True)
    assert len(fs.find(f"{profile}/a/b")) == 0
    assert len(fs.find(f"{profile}/dir1")) == 2
    assert len(fs.glob(f"{profile}/dir1/*")) == 1
    assert len(fs.glob(f"{profile}/dir1/**/*")) == 3


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_fsspec_implementation(temp_data_store_type: type[tempdatastore.TemporaryDataStore]) -> None:
    with temp_data_store_type() as temp_data_store:
        profile = "data"
        config.setup_msc_config(
            config_dict={
                "profiles": {
                    profile: temp_data_store.profile_config_dict(),
                }
            }
        )

        verify_fsspec_implementation(profile=profile)


@pytest.fixture
def posix_fs():
    """A filesystem with a POSIX profile named ``data``."""
    with tempdatastore.TemporaryPOSIXDirectory() as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"data": temp_data_store.profile_config_dict()}})
        yield msc.async_fs.MultiStorageAsyncFileSystem()


@pytest.mark.parametrize(
    argnames=["path", "recursive", "remaining"],
    argvalues=[
        # Paths can mix files and patterns, and can repeat.
        [["data/a.txt", "msc://data/a.txt", "/data/d/*.txt"], False, ["data/b.txt", "data/d/e/2.txt"]],
        # Patterns without a match are ignored if another path matches.
        [["data/*.missing", "data/a.txt"], False, ["data/b.txt", "data/d/1.txt", "data/d/e/2.txt"]],
        # Matches can be nested in other matches.
        ["data/**", True, []],
        [["data/d", "data/d/e", "data/d/1.txt"], True, ["data/a.txt", "data/b.txt"]],
        [["data/d", "data/d/"], True, ["data/a.txt", "data/b.txt"]],
        [Path("data/a.txt"), False, ["data/b.txt", "data/d/1.txt", "data/d/e/2.txt"]],
    ],
)
def test_fsspec_rm_expands_paths(posix_fs, path, recursive, remaining):
    """rm() removes every listed path and every pattern match."""
    posix_fs.pipe({f"data/{name}": b"x" for name in ["a.txt", "b.txt", "d/1.txt", "d/e/2.txt"]})
    posix_fs.rm(path, recursive=recursive)
    assert posix_fs.find("data/") == remaining


@pytest.mark.parametrize(
    argnames=["path", "error"],
    argvalues=[
        ["data/*", ValueError],
        ["data/*.missing", FileNotFoundError],
        ["data/missing.txt", FileNotFoundError],
        [[], FileNotFoundError],
    ],
)
def test_fsspec_rm_errors_delete_nothing(posix_fs, path, error):
    """rm() raises before removing anything if a path can't be removed."""
    files = ["data/a.txt", "data/d/1.txt"]
    posix_fs.pipe(dict.fromkeys(files, b"x"))
    with pytest.raises(error):
        posix_fs.rm(path)
    assert posix_fs.find("data/") == files


def test_fsspec_rm_prefers_literal_path_over_pattern(posix_fs):
    """A path that exists as written isn't treated as a pattern."""
    posix_fs.pipe({"data/a1.txt": b"x", "data/a[1].txt": b"x"})
    posix_fs.rm("data/a[1].txt")
    assert posix_fs.find("data/") == ["data/a1.txt"]


@pytest.mark.parametrize(argnames="batch_size", argvalues=[None, 1])
@pytest.mark.parametrize(
    argnames=["path", "remaining"],
    argvalues=[
        [["data/d", "data/d/../a.txt"], ["data/b.txt"]],
        [["data/d", "data/d/../d/1.txt"], ["data/a.txt", "data/b.txt"]],
        [["data/d/../d", "data/d/../d/1.txt"], ["data/a.txt", "data/b.txt"]],
    ],
)
def test_fsspec_rm_path_through_removed_directory(posix_fs, path, remaining, batch_size):
    """rm() removes a path which goes through a directory that's also removed."""
    posix_fs.pipe({f"data/{name}": b"x" for name in ["a.txt", "b.txt", "d/1.txt", "d/2.txt"]})
    posix_fs.rm(path, recursive=True, batch_size=batch_size)
    assert posix_fs.find("data/") == remaining


def test_fsspec_rm_deletes_directory_with_one_call(posix_fs):
    """A directory is removed with one recursive delete, not file by file."""
    posix_fs.pipe({"data/d/1.txt": b"x", "data/d/2.txt": b"x"})
    with patch.object(StorageClient, "delete", autospec=True, side_effect=StorageClient.delete) as delete:
        posix_fs.rm("data/d", recursive=True)
    delete.assert_called_once_with(ANY, "d", recursive=True)
    assert posix_fs.find("data/") == []


@pytest.mark.parametrize(
    argnames="path",
    argvalues=[["data/a", "data/a/"], ["data/a", "data/a/b"], ["data/a", "data/a/", "data/a/b"]],
)
def test_fsspec_rm_object_and_prefix_with_same_name(path):
    """Removing an object doesn't skip the objects under a prefix with the same name."""
    with tempdatastore.TemporaryAzureBlobStorageContainer() as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"data": temp_data_store.profile_config_dict()}})
        fs = msc.async_fs.MultiStorageAsyncFileSystem()
        fs.pipe({"data/a": b"x", "data/a/b": b"y"})
        fs.rm(path, recursive=True)
        assert fs.find("data/") == []


@pytest.mark.parametrize(argnames="batch_size", argvalues=[None, 1])
@pytest.mark.parametrize(
    argnames=["path", "remaining"],
    argvalues=[["data/*/", ["data/a"]], ["data/*/**", ["data/a"]], ["data/*", []], ["data/**", []]],
)
def test_fsspec_rm_pattern_matching_object_and_prefix_with_same_name(path, remaining, batch_size):
    """A pattern removes the prefix it matches, and an object with the same name only if the pattern matches it."""
    with tempdatastore.TemporaryAzureBlobStorageContainer() as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"data": temp_data_store.profile_config_dict()}})
        fs = msc.async_fs.MultiStorageAsyncFileSystem()
        fs.pipe({"data/a": b"x", "data/a/b": b"y"})
        fs.rm(path, recursive=True, batch_size=batch_size)  # type: ignore[ty:unknown-argument]
        assert fs.find("data/") == remaining


def test_fsspec_rm_compares_paths_as_written(posix_fs):
    """Removing a directory with "." only skips paths which start with it, like object keys do."""
    posix_fs.pipe({"data/a/x": b"x", "data/a/y": b"y"})
    with patch.object(StorageClient, "delete", autospec=True) as delete:
        posix_fs.rm(["data/a/./", "data/a/./x", "data/a/y"], recursive=True)
    assert sorted(call.args[1] for call in delete.call_args_list) == ["a/./", "a/y"]


@pytest.mark.parametrize(argnames="path", argvalues=["data/*", ["data/a.txt", "data/*"]])
def test_fsspec_mv_rejects_patterns(posix_fs, path):
    """mv() rejects patterns before copying anything."""
    posix_fs.pipe("data/a.txt", b"x")
    with pytest.raises(ValueError, match="glob patterns are not supported"):
        posix_fs.mv(path, "data/new/", recursive=True)
    assert posix_fs.find("data/") == ["data/a.txt"]


@pytest.mark.parametrize(
    argnames=["source", "destination", "recursive", "remaining"],
    argvalues=[
        ["data/draft[.txt", "data/dest/", False, ["data/d[/1.txt", "data/dest/a.txt", "data/dest/draft[.txt"]],
        ["msc://data/draft[.txt", "data/dest/", False, ["data/d[/1.txt", "data/dest/a.txt", "data/dest/draft[.txt"]],
        ["data/d[", "data/e", True, ["data/dest/a.txt", "data/draft[.txt", "data/e/1.txt"]],
    ],
)
def test_fsspec_mv_literal_path_with_glob_characters(posix_fs, source, destination, recursive, remaining):
    """mv() moves a path with glob characters if it only matches itself."""
    posix_fs.pipe({f"data/{name}": b"x" for name in ["draft[.txt", "d[/1.txt", "dest/a.txt"]})
    posix_fs.mv(source, destination, recursive=recursive)
    assert posix_fs.find("data/") == remaining


@pytest.mark.parametrize(argnames="other", argvalues=["data/a1.txt", "data/b.txt"])
def test_fsspec_mv_rejects_literal_path_matching_other_files(posix_fs, other):
    """mv() rejects an existing path if it's also a pattern which doesn't match itself."""
    files = sorted(["data/a[1].txt", other])
    posix_fs.pipe(dict.fromkeys(files, b"x"))
    with pytest.raises(ValueError, match="glob patterns are not supported"):
        posix_fs.mv("data/a[1].txt", "data/dest/")
    assert posix_fs.find("data/") == files


def test_fsspec_mv_list(posix_fs):
    """mv() moves a list of paths to a list of destinations."""
    posix_fs.pipe({"data/a.txt": b"a", "data/b.txt": b"b"})
    posix_fs.mv(["data/a.txt", "data/b.txt"], ["data/c.txt", "data/d.txt"])
    assert posix_fs.cat(["data/c.txt", "data/d.txt"]) == {"data/c.txt": b"a", "data/d.txt": b"b"}
    assert posix_fs.find("data/") == ["data/c.txt", "data/d.txt"]


@pytest.mark.parametrize(
    argnames=["path1", "path2", "error"],
    argvalues=[
        [["data/src"], ["data/dst"], "Cannot move directory"],
        [["data/a.txt", "data/src"], ["data/b.txt", "data/dst"], "Cannot move directory"],
        [["data/a.txt", "data/b.txt"], ["data/c.txt"], "differ in length"],
        [["data/a.txt"], ["data/c.txt", "data/d.txt"], "differ in length"],
    ],
)
def test_fsspec_mv_list_rejects_unpaired_sources(posix_fs, path1, path2, error):
    """mv() rejects paired lists of different lengths, or with a directory, before changing anything."""
    files = ["data/a.txt", "data/b.txt", "data/src/file.txt"]
    posix_fs.pipe(dict.fromkeys(files, b"x"))
    with pytest.raises(ValueError, match=error):
        posix_fs.mv(path1, path2, recursive=True)
    assert posix_fs.find("data/") == files


@pytest.mark.parametrize(
    argnames=["path1", "path2", "recursive"],
    argvalues=[
        ["data/d/a.txt", "data/d/", False],
        ["data/d/a.txt", "data/d", False],
        ["data/d/a.txt", "msc://data/d/a.txt", False],
        ["data/d", "data/d/", True],
        ["data/d", "data", True],
        ["data/d", "data/d/new/", True],
        # d/d/b.txt would be copied to d/b.txt, which is in the source directory.
        ["data/d/", "data/", True],
        [["data/d/a.txt", "data/c.txt"], "data/d/", False],
        [["data/c.txt", "data/d/a.txt"], ["data/d/a.txt", "data/new.txt"], False],
        ["data/d/a.txt", ["data/d/a.txt"], False],
        ["data/d/a.txt", "data/d/./a.txt", False],
    ],
)
def test_fsspec_mv_rejects_moves_that_delete_the_copy(posix_fs, path1, path2, recursive):
    """mv() raises before changing anything if a copy would be deleted with the sources."""
    files = {f"data/{name}": name.encode() for name in ["c.txt", "d/a.txt", "d/d/b.txt"]}
    posix_fs.pipe(files)
    with pytest.raises(ValueError, match="the move would delete it"):
        posix_fs.mv(path1, path2, recursive=recursive)
    assert posix_fs.cat(posix_fs.find("data/")) == files


@pytest.mark.parametrize(
    argnames=["path1", "path2", "remaining"],
    argvalues=[
        ["data/d/a.txt", "data/", ["data/a.txt", "data/d/e/b.txt"]],
        ["data/d/", "data/", ["data/a.txt", "data/e/b.txt"]],
        ["data/d/e", "data/d/f", ["data/d/a.txt", "data/d/f/b.txt"]],
        ["data/d", "data/d2", ["data/d2/a.txt", "data/d2/e/b.txt"]],
        [["data/d/e"], "data/d/", ["data/d/a.txt", "data/d/b.txt"]],
        ["data/d/a.txt", "data/d/a.txt", ["data/d/a.txt", "data/d/e/b.txt"]],
        ["data/d/a.txt", ["data/a.txt"], ["data/a.txt", "data/d/e/b.txt"]],
    ],
)
def test_fsspec_mv_near_source(posix_fs, path1, path2, remaining):
    """mv() moves paths to a parent or sibling of the source."""
    posix_fs.pipe({"data/d/a.txt": b"a", "data/d/e/b.txt": b"b"})
    posix_fs.mv(path1, path2, recursive=True)
    assert posix_fs.find("data/") == remaining


def test_fsspec_mv_directory_with_glob_characters_to_parent(posix_fs):
    """mv() moves the contents of a directory with glob characters in its name to its parent."""
    posix_fs.pipe("data/d*/a.txt", b"x")
    posix_fs.mv("data/d*", "data", recursive=True)
    assert posix_fs.find("data/") == ["data/a.txt"]
