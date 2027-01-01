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

import os
import pickle
import shutil
import stat
import tempfile
import uuid
from pathlib import Path, PurePosixPath
from unittest.mock import patch

import pytest

import multistorageclient as msc
from multistorageclient.cache import CacheManager
from multistorageclient.caching.cache_config import CacheConfig
from multistorageclient.providers.posix_file import PosixFileStorageProvider
from test_multistorageclient.unit.utils import config, tempdatastore

MB = 1024 * 1024


def test_path_basic():
    with tempfile.TemporaryDirectory() as temp_dir:
        os.makedirs(f"{temp_dir}/dir1")

        # create a file in the temporary directory
        with open(f"{temp_dir}/dir1/testfile.txt", "w") as f:
            f.write("1.1.1.1")

        path1 = msc.Path(f"{temp_dir}/dir1/testfile.txt")
        assert path1.exists()
        assert path1.is_file()
        assert not path1.is_dir()
        assert path1.suffix == ".txt"
        assert path1.stem == "testfile"
        assert path1.name == "testfile.txt"
        assert path1.parts[-2:] == ("dir1", "testfile.txt")
        assert path1.as_posix() == f"{temp_dir}/dir1/testfile.txt"
        assert path1.is_absolute()
        assert path1.absolute() == path1
        assert not path1.is_reserved()
        assert path1.match("*.txt")
        assert not path1.match("*.bin")
        assert path1.with_suffix(".bin").suffix == ".bin"
        assert path1.with_stem("testfile2").stem == "testfile2"
        assert isinstance(path1.resolve(), msc.Path)
        assert not path1.is_symlink()
        assert not path1.is_block_device()
        assert not path1.is_char_device()
        assert not path1.is_fifo()
        assert not path1.is_socket()
        assert not path1.is_mount()
        assert path1.samefile(path1)
        assert path1.resolve() == msc.Path(f"{Path(temp_dir).resolve()}/dir1/testfile.txt")
        assert path1.absolute() == path1

        path2 = msc.Path(f"{temp_dir}/dir1/")
        assert path2.exists()
        assert path2.is_dir()
        assert not path2.is_file()

        path3 = msc.Path(f"{temp_dir}/dir1") / "testfile.txt"
        assert path3.exists()
        assert path1 == path3

        path4 = msc.Path(f"{temp_dir}/dir1") / Path("testfile.txt")
        assert path4.exists()
        assert path1 == path4

        path5 = msc.Path(f"{temp_dir}/dir2/doesnotexist")
        assert not path5.exists()

        path6 = msc.Path(f"/{uuid.uuid4()}/")
        assert not path6.exists()

        with pytest.raises(FileNotFoundError):
            list(path6.iterdir())

        path7 = path1.rename(f"{temp_dir}/dir1/testfile-1.txt")
        assert not path1.exists()
        assert path7.exists()

        path8 = msc.Path(f"{temp_dir}/dir1/testfile-3.txt")
        assert path8.as_posix() == f"{temp_dir}/dir1/testfile-3.txt"

        path9 = msc.Path(f"{temp_dir}/dir1/testfile-4.txt")
        assert not path9.exists()
        path9.touch()
        assert path9.exists()
        assert path9.is_file()
        assert path9.stat().st_size == 0


def test_path_hierarchy(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = msc.Path(f"{temp_dir}/dir1/dir2/dir3/testfile.txt")
        assert path.parent == msc.Path(f"{temp_dir}/dir1/dir2/dir3")
        assert list(path.parents[:4]) == [
            msc.Path(f"{temp_dir}/dir1/dir2/dir3"),
            msc.Path(f"{temp_dir}/dir1/dir2"),
            msc.Path(f"{temp_dir}/dir1"),
            msc.Path(temp_dir),
        ]


def test_path_iterdir(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        os.makedirs(f"{temp_dir}/dir1/dir2/dir3")

        path = msc.Path(f"{temp_dir}/")
        assert list(path.iterdir()) == [msc.Path(f"{temp_dir}/dir1")]


def test_path_open(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = msc.Path(f"{temp_dir}/dir1/testfile.txt")
        create_file(path)
        with path.open("r") as f:
            assert f.read() == "1.1.1.1"


@pytest.fixture(params=["posix", "object", "cached"])
def text_path(request, file_storage_config, tmp_path, monkeypatch):
    path = msc.Path(tmp_path / "text.txt")
    client = path._storage_client.delegate
    if request.param != "posix":
        monkeypatch.setattr(client, "_is_posix_file_storage_provider", lambda: False)
    if request.param == "cached":
        cache = CacheManager(
            profile="data",
            cache_config=CacheConfig(
                location=str(tmp_path / "cache"), size="10M", cache_line_size="1M", check_source_version=False
            ),
        )
        monkeypatch.setattr(client, "_cache_manager", cache)
    return path


def test_path_open_text_read_options(text_path):
    text_path.write_bytes(b"a\xff\r\nb\rc\n")
    with text_path.open("r", encoding="ascii", errors="replace", newline="") as f:
        assert f.readlines() == ["a\ufffd\r\n", "b\r", "c\n"]
    with text_path.open("r", encoding="ascii", errors="ignore", newline="\r") as f:
        assert f.readlines() == ["a\r", "\nb\r", "c\n"]
    with text_path.open("r", encoding="ascii", errors="ignore") as f:
        assert f.read() == "a\nb\nc\n"
    with text_path.open("r", encoding="latin-1", newline="") as f:
        assert f.read() == "a\u00ff\r\nb\rc\n"


@pytest.mark.parametrize("mode", ["w", "a"])
def test_path_open_text_write_options(text_path, mode):
    text_path.write_bytes(b"start\n")
    with text_path.open(mode, encoding="ascii", errors="replace", newline="\r\n") as f:
        f.write("caf\u00e9\n")
    assert text_path.read_bytes() == (b"start\n" if mode == "a" else b"") + b"caf?\r\n"


@pytest.mark.parametrize(
    "mode,options", [("w", {"newline": "invalid"}), ("wb", {"newline": ""}), ("wb", {"errors": "ignore"})]
)
def test_path_open_rejects_invalid_text_options_before_creating_file(tmp_path, mode, options):
    path = msc.Path(tmp_path / "output.txt")
    with pytest.raises(ValueError), path.open(mode, **options):
        pass
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("buffer_type", [bytes, memoryview])
@pytest.mark.parametrize(
    "encoding,content,replacement",
    [
        ("utf-8", b"abc\xff", "abc\ufffd"),
        ("ascii", b"abc\xc3\xa9", "abc\ufffd\ufffd"),
        ("utf-16-le", b"a\x00b\x00c\x00\xff", "abc\ufffd"),
    ],
)
def test_path_read_text_honors_errors(file_storage_config, buffer_type, encoding, content, replacement):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = msc.Path(f"{temp_dir}/invalid-utf8.txt")
        with path.open("wb") as f:
            f.write(content)

        with patch.object(path._storage_client, "read", return_value=buffer_type(content)):
            assert path.read_text(encoding=encoding, errors="ignore") == "abc"
            assert path.read_text(encoding=encoding, errors="replace") == replacement
            with pytest.raises(UnicodeDecodeError):
                path.read_text(encoding=encoding)


@pytest.mark.parametrize("buffer_type", [bytes, bytearray, memoryview])
@pytest.mark.parametrize("content", [b"", b"abc"])
def test_path_read_bytes_returns_bytes(file_storage_config, tmp_path, buffer_type, content):
    path = msc.Path(tmp_path / "file.bin")
    with patch.object(path._storage_client, "read", return_value=buffer_type(content)) as read:
        result = path.read_bytes()
    assert isinstance(result, bytes)
    assert result == content
    if buffer_type is bytes:
        assert result is read.return_value


def test_path_write_text_honors_errors(file_storage_config, tmp_path):
    path = msc.Path(tmp_path / "ascii.txt")

    path.write_text("caf\u00e9", encoding="ascii", errors="ignore")
    assert path.read_bytes() == b"caf"
    path.write_text("caf\u00e9", encoding="ascii", errors="replace")
    assert path.read_bytes() == b"caf?"
    with pytest.raises(UnicodeEncodeError):
        path.write_text("caf\u00e9", encoding="ascii")


def test_path_mkdir_rmdir(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = msc.Path(f"{temp_dir}/dir1/dir2/dir3")
        path.mkdir(parents=True, exist_ok=True)
        assert path.exists()
        assert path.is_dir()
        path.rmdir()


def test_path_glob(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        create_file(msc.Path(f"{temp_dir}/dir1/testfile.txt"))
        create_file(msc.Path(f"{temp_dir}/dir1/dir2/testfile.txt"))
        create_file(msc.Path(f"{temp_dir}/dir1/dir3/testfile.txt"))

        path = msc.Path(f"{temp_dir}/")
        assert set(path.glob("*")) == {msc.Path(f"{temp_dir}/dir1")}
        assert set(path.glob("dir1/*")) == {
            msc.Path(f"{temp_dir}/dir1/dir2"),
            msc.Path(f"{temp_dir}/dir1/dir3"),
            msc.Path(f"{temp_dir}/dir1/testfile.txt"),
        }
        assert set(path.glob("dir1/dir2/*")) == {msc.Path(f"{temp_dir}/dir1/dir2/testfile.txt")}
        assert set(path.glob("**/*.txt")) == {
            msc.Path(f"{temp_dir}/dir1/testfile.txt"),
            msc.Path(f"{temp_dir}/dir1/dir2/testfile.txt"),
            msc.Path(f"{temp_dir}/dir1/dir3/testfile.txt"),
        }
        assert set(path.rglob("*.txt")) == {
            msc.Path(f"{temp_dir}/dir1/testfile.txt"),
            msc.Path(f"{temp_dir}/dir1/dir2/testfile.txt"),
            msc.Path(f"{temp_dir}/dir1/dir3/testfile.txt"),
        }


def test_shutil_rmtree(file_storage_config):
    with tempfile.TemporaryDirectory() as temp_dir:
        create_file(msc.Path(f"{temp_dir}/dir1/dir2/testfile.txt"))
        create_file(msc.Path(f"{temp_dir}/dir1/dir3/testfile.txt"))

        path = msc.Path(f"{temp_dir}/")
        shutil.rmtree(path)
        assert not path.exists()


def test_relative_path():
    path = msc.Path("./workspace/datasets/file.txt")
    assert path.as_posix() == os.path.abspath("./workspace/datasets/file.txt")


@pytest.mark.parametrize(
    ("path", "other", "expected"),
    [
        ("msc://a/data/file.txt", "msc://a/data", True),
        ("msc://a/data", "msc://a/data", True),
        ("msc://a/data", "msc://a/data/file.txt", False),
        ("msc://a/datasets/file.txt", "msc://a/data", False),
        ("msc://a/data/file.txt", "msc://b/data", False),
        ("msc://a/data", "msc://b/data", False),
        ("/data/file.txt", "msc://__filesystem__/data", True),
        ("msc://__filesystem__/data/file.txt", "/data", True),
    ],
)
def test_is_relative_to(path: str, other: str, expected: bool, tmp_path):
    """Containment uses both the resolved profile and the path components."""
    config.setup_msc_config(
        config_dict={
            "profiles": {
                profile: {"storage_provider": {"type": "file", "options": {"base_path": str(tmp_path)}}}
                for profile in ("a", "b")
            }
        }
    )

    assert msc.Path(path).is_relative_to(msc.Path(other)) is expected


@pytest.mark.parametrize("other", ["/data", Path("/data"), None])
def test_is_relative_to_unsupported_type(other):
    """An unsupported base still returns False without raising an exception."""
    assert msc.Path("/data/file.txt").is_relative_to(other) is False


def test_relative_to():
    """Test the relative_to method of MultiStoragePath."""
    # Test 1: Basic cases - multi-level and single-level paths
    path1 = msc.Path("/home/user/documents/projects/myproject/src/main.py")
    path2 = msc.Path("/home/user/documents/projects")
    assert str(path1.relative_to(path2)) == "myproject/src/main.py"
    assert isinstance(path1.relative_to(path2), PurePosixPath)

    # Single-level relative path
    path3 = msc.Path("/home/user/documents/file.txt")
    assert str(path3.relative_to(path3.parent)) == "file.txt"

    # Same path returns "."
    assert str(path1.relative_to(path1)) == "."

    # Test 2: ValueError cases
    # Unrelated paths
    with pytest.raises(ValueError, match="is not in the subpath of"):
        msc.Path("/home/user/documents").relative_to(msc.Path("/home/other/files"))

    # Parent relative to child
    with pytest.raises(ValueError, match="is not in the subpath of"):
        msc.Path("/home/user").relative_to(msc.Path("/home/user/documents"))

    # Test 3: TypeError when other is not MultiStoragePath
    path = msc.Path("/home/user/documents")
    with pytest.raises(TypeError, match="object cannot be used as relative base"):
        path.relative_to("/home/user")  # type: ignore[ty:invalid-argument-type]
    with pytest.raises(TypeError, match="object cannot be used as relative base"):
        path.relative_to(Path("/home/user"))  # type: ignore[ty:invalid-argument-type]


def test_relative_to_remote_storage(file_storage_config):
    """Test relative_to method with remote storage paths."""
    # Test 1: MSC protocol paths and deep nesting
    # Standard multi-level path
    path1 = msc.Path("msc://__filesystem__/data/reports/2024/january/sales.csv")
    path2 = msc.Path("msc://__filesystem__/data/reports")
    assert str(path1.relative_to(path2)) == "2024/january/sales.csv"
    assert isinstance(path1.relative_to(path2), PurePosixPath)

    # Deep nesting stress test
    deep_path = msc.Path("msc://__filesystem__/a/b/c/d/e/f/g/h/file.txt")
    base_path = msc.Path("msc://__filesystem__/a/b")
    assert str(deep_path.relative_to(base_path)) == "c/d/e/f/g/h/file.txt"

    # Test 2: Cross-profile errors
    # Different storage profiles
    with pytest.raises(ValueError, match="Cannot compute relative path between different storage profiles"):
        msc.Path("s3://bucket1/data/file.txt").relative_to(msc.Path("s3://bucket2/data"))

    # Local vs remote with different profiles
    with pytest.raises(ValueError, match="Cannot compute relative path between different storage profiles"):
        msc.Path("/local/path/file.txt").relative_to(msc.Path("s3://bucket/path"))

    # Test 3: Local and msc://__filesystem__ compatibility (same profile)
    local_path = msc.Path("/home/user/documents/file.txt")
    msc_filesystem = msc.Path("msc://__filesystem__/home/user/documents")
    assert str(local_path.relative_to(msc_filesystem)) == "file.txt"


@pytest.fixture
def two_profiles(tmp_path, monkeypatch):
    """Configure profiles ``a`` and ``b`` in separate directories and run from a third one."""
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()
    for name in ("a", "b", "cwd"):
        (tmp_path / name).mkdir()
    monkeypatch.chdir(tmp_path / "cwd")
    config.setup_msc_config(
        config_dict={
            "profiles": {
                profile: {"storage_provider": {"type": "file", "options": {"base_path": str(tmp_path / profile)}}}
                for profile in ("a", "b")
            }
        }
    )
    return tmp_path


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("msc://a/file.bin", "msc://b/renamed.bin"),
        ("msc://a/file.bin", "msc://b/file.bin"),
        ("msc://a/file.bin", "{root}/renamed.bin"),
        ("{root}/file.bin", "msc://b/renamed.bin"),
    ],
)
@pytest.mark.parametrize("target_type", [str, msc.Path])
def test_rename_rejects_different_profiles(two_profiles, source, target, target_type):
    """A rejected rename leaves the source in place and writes nothing."""
    path = msc.Path(source.format(root=two_profiles))
    path.write_bytes(b"content")
    files = sorted(p for p in two_profiles.rglob("*") if p.is_file())

    with pytest.raises(ValueError, match="between different storage profiles"):
        path.rename(target_type(target.format(root=two_profiles)))

    assert path.read_bytes() == b"content"
    assert sorted(p for p in two_profiles.rglob("*") if p.is_file()) == files


@pytest.mark.parametrize("path", ["msc://a/file.bin", "{root}/file.bin"])
def test_rename_to_itself(two_profiles, path):
    """Renaming a path to itself keeps the file, and still requires it to exist."""
    path = msc.Path(path.format(root=two_profiles))
    with pytest.raises(FileNotFoundError):
        path.rename(path)

    path.write_bytes(b"content")
    assert path.rename(str(path)) == path
    assert path.read_bytes() == b"content"


@pytest.mark.parametrize("name", ["run[1]", "run?", "run*", "run\\*", "run\\"])
@pytest.mark.parametrize("restricted", [False, True], ids=["glob", "wcmatch"])
def test_glob_treats_directory_name_literally(two_profiles, monkeypatch, restricted, name):
    """Only the pattern is matched as a glob, not the directory it is applied to."""
    # A restricted provider matches keys with wcmatch, like the object stores do.
    monkeypatch.setattr(PosixFileStorageProvider, "_restrict_to_base_path", restricted)
    directory = msc.Path(f"msc://a/{name}")
    for path in (directory / "a.txt", directory / "sub/b.txt", msc.Path("msc://a/run1/unrelated.txt")):
        path.write_bytes(b"content")

    assert directory.glob("*.txt") == [directory / "a.txt"]
    assert directory.rglob("*.txt") == [directory / "a.txt", directory / "sub/b.txt"]


def test_hashable_path():
    path1 = msc.Path("/tmp/testfile")
    path2 = msc.Path("msc://__filesystem__/tmp/testfile")
    assert hash(path1) == hash(path2)
    assert path1 == path2

    paths = {path1, path2}
    assert len(paths) == 1


def test_path_ordering():
    config.setup_msc_config(
        config_dict={
            "profiles": {
                "test": {
                    "storage_provider": {
                        "type": "file",
                        "options": {"base_path": tempfile.gettempdir()},
                    }
                }
            }
        }
    )

    local_path = msc.Path("/tmp/testfile")
    filesystem_path = msc.Path("msc://__filesystem__/tmp/testfile")

    paths = [
        msc.Path("msc://test/datasets/b.parquet"),
        local_path,
        msc.Path("msc://test/datasets/a.parquet"),
        filesystem_path,
    ]

    assert sorted(paths) == [
        local_path,
        filesystem_path,
        msc.Path("msc://test/datasets/a.parquet"),
        msc.Path("msc://test/datasets/b.parquet"),
    ]
    assert min(paths) == local_path
    assert max(paths) == msc.Path("msc://test/datasets/b.parquet")
    assert local_path == filesystem_path
    assert not (local_path < filesystem_path)
    assert not (filesystem_path < local_path)
    assert local_path != Path("/tmp/testfile")
    for path_type in (Path, PurePosixPath):
        equal_path = path_type("/tmp/testfile")
        assert local_path <= equal_path
        assert equal_path <= local_path
        assert local_path >= equal_path
        assert equal_path >= local_path
        assert not local_path < equal_path
        assert not equal_path < local_path
        assert not local_path > equal_path
        assert not equal_path > local_path
    assert [str(path) for path in sorted([Path("/tmp/z"), msc.Path("/tmp/a"), PurePosixPath("/tmp/m")])] == [
        "/tmp/a",
        "/tmp/m",
        "/tmp/z",
    ]
    with pytest.raises(TypeError):
        _ = msc.Path("/tmp/testfile") < "/tmp/other"


def test_pickable_path():
    local_path = msc.Path("/tmp/test/file.txt")
    pickled = pickle.dumps(local_path)
    unpickled = pickle.loads(pickled)

    assert local_path == unpickled
    assert str(local_path) == str(unpickled)
    assert unpickled._storage_client


def create_file(path: msc.Path):
    with path.open("w") as f:
        f.write("1.1.1.1")


def verify_pathlib(profile: str, prefix: str):
    body = b"A" * (4 * MB)

    # open files
    for i in range(10):
        with msc.Path(f"msc://{profile}/{prefix}/data-{i}.bin").open("wb") as fp:
            fp.write(body)

    # glob, rglob
    assert len(list(msc.Path(f"msc://{profile}/{prefix}").glob("**/*.bin"))) == 10
    assert len(list(msc.Path(f"msc://{profile}/{prefix}").rglob("*.bin"))) == 10
    assert len(list(msc.Path(f"msc://{profile}/{prefix}/").iterdir())) == 10

    # match
    assert msc.Path(f"msc://{profile}/{prefix}/data-0.bin").match("data-*.bin")

    # stat and lstat
    assert msc.Path(f"msc://{profile}/{prefix}/data-0.bin").stat().st_size == 4 * MB
    assert msc.Path(f"msc://{profile}/{prefix}/data-0.bin").lstat().st_size == 4 * MB
    assert msc.Path(f"msc://{profile}/{prefix}/data-0.bin").stat().st_mtime > 0
    assert (
        msc.Path(f"msc://{profile}/{prefix}/data-0.bin").stat().st_mtime
        == msc.Path(f"msc://{profile}/{prefix}/data-0.bin").lstat().st_mtime
    )
    assert msc.Path(f"msc://{profile}/{prefix}/data-0.bin").stat().st_mode == stat.S_IFREG | 0o644

    # Path operations
    path = msc.Path(f"msc://{profile}/{prefix}/data-0.bin")
    assert str(path) == f"msc://{profile}/{prefix}/data-0.bin"
    assert path.exists()
    assert path.resolve() == path
    assert path.absolute() == path
    assert path.parent == msc.Path(f"msc://{profile}/{prefix}")
    assert path.parents == [msc.Path(f"msc://{profile}/{prefix}"), msc.Path(f"msc://{profile}")]
    assert path.is_file()
    assert path.read_bytes() == body
    assert path.read_text() == body.decode()
    with path.open("rb") as fp:
        assert fp.read() == body
    path.unlink()
    assert not path.exists()
    assert len(list(msc.Path(f"msc://{profile}/{prefix}").iterdir())) == 9

    path2 = msc.Path(f"msc://{profile}/{prefix}/data-99")
    assert not path2.exists()
    assert not path2.is_dir()
    assert path2.with_name("data-22.bin") == msc.Path(f"msc://{profile}/{prefix}/data-22.bin")
    assert path2.with_suffix(".bin") == msc.Path(f"msc://{profile}/{prefix}/data-99.bin")
    assert path2.with_stem("data-66") == msc.Path(f"msc://{profile}/{prefix}/data-66")
    assert path2.samefile(msc.Path(f"msc://{profile}/{prefix}/data-99"))

    path3 = msc.Path(f"msc://{profile}/{uuid.uuid4()}/")
    assert not path3.exists()
    assert not path3.is_file()
    assert list(path3.iterdir()) == []

    path4 = msc.Path(f"msc://{profile}/{prefix}/data-#!-_.*'()&$@=;/:+,?\\{{}}%`]<>~|#.bin")
    assert str(path4) == f"msc://{profile}/{prefix}/data-#!-_.*'()&$@=;/:+,?\\{{}}%`]<>~|#.bin"

    # rename
    path5 = msc.Path(f"msc://{profile}/{prefix}/data-2.bin")
    path6 = path5.rename(f"msc://{profile}/{prefix}/data-3.bin")
    assert not path5.exists()
    assert path6 == msc.Path(f"msc://{profile}/{prefix}/data-3.bin")
    with path6.open("rb") as fp:
        assert fp.read() == body

    # filesystem path
    path7 = msc.Path(f"msc://{profile}/{prefix}/data-4.bin")
    path7.as_posix().startswith(tempfile.gettempdir())
    assert Path(path7.as_posix()).exists()

    # touch
    path8 = msc.Path(f"msc://{profile}/{prefix}/data-1.bin")
    path8.touch()
    assert path8.exists()
    path9 = msc.Path(f"msc://{profile}/{prefix}/data-99.bin")
    assert not path9.exists()
    path9.touch()
    assert path9.exists()
    assert path9.stat().st_size == 0


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryPOSIXDirectory],
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_pathlib_local_and_remote(temp_data_store_type: type[tempdatastore.TemporaryDataStore]) -> None:
    # Clear the instance cache to ensure that the config is not reused from the previous test
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with temp_data_store_type() as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}})
        verify_pathlib(profile="test", prefix="files")


@pytest.mark.parametrize(
    argnames=["temp_data_store_type"],
    argvalues=[
        [tempdatastore.TemporaryAWSS3Bucket],
    ],
)
def test_pathlib_local_and_remote_with_rust_client(
    temp_data_store_type: type[tempdatastore.TemporaryAWSS3Bucket],
) -> None:
    # Clear the instance cache to ensure that the config is not reused from the previous test
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with temp_data_store_type(enable_rust_client=True) as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}})
        verify_pathlib(profile="test", prefix="files")


@pytest.mark.parametrize(
    "temp_data_store_type", [tempdatastore.TemporaryPOSIXDirectory, tempdatastore.TemporaryAWSS3Bucket]
)
@pytest.mark.parametrize(
    "get_root",
    [
        lambda: msc.Path("msc://test"),
        lambda: msc.Path("msc://test/"),
        lambda: msc.Path("msc://test/file.txt").parent,
        lambda: pickle.loads(pickle.dumps(msc.Path("msc://test"))),
    ],
    ids=["no-slash", "slash", "parent", "pickled"],
)
def test_profile_root(temp_data_store_type, get_root):
    msc.shortcuts._STORAGE_CLIENT_CACHE.clear()

    with temp_data_store_type() as temp_data_store:
        config.setup_msc_config(config_dict={"profiles": {"test": temp_data_store.profile_config_dict()}})
        file = msc.Path("msc://test/file.txt")
        directory = msc.Path("msc://test/dir")
        file.write_bytes(b"a")
        (directory / "nested.txt").write_bytes(b"b")

        root = get_root()
        assert sorted(root.iterdir()) == [directory, file]
        assert root.glob("*.txt") == [file]
        assert root.exists()
        assert root.is_dir()
        assert not root.is_file()
        assert str(root) == "msc://test/"
        assert msc.open(f"{root}/file.txt").read() == b"a"


@pytest.fixture
def reference_resolver(tmp_path, catalog_config):
    from test_multistorageclient.unit.utils.catalog import CatalogResolver

    catalog_config(options={"profile": {"storage_provider": {"type": "file", "options": {"base_path": str(tmp_path)}}}})
    return CatalogResolver


def test_reference_path_preserves_keys_and_binding(reference_resolver, monkeypatch):
    monkeypatch.setenv("MSC_TEST_SCOPE", "")
    root = msc.Path("catalog://alias/latest/files/")
    directory = root / "dir/./.."
    key = "dir/./../café%2F?#.txt//"
    file = directory / "café%2F?#.txt//"

    assert str(file) == "catalog://ns/r1/files/dir/./../caf%C3%A9%252F%3F%23.txt//"
    assert file.name == "café%2F?#.txt"
    assert file.parts == ("dir", ".", "..", "café%2F?#.txt", "", "")
    assert str(file.with_name(".")) == "catalog://ns/r1/files/dir/./.././/"
    assert str(file.with_suffix(".md")) == "catalog://ns/r1/files/dir/./../caf%C3%A9%252F%3F%23.md//"
    assert file.with_stem("new") == directory / "new.txt//"
    assert file.parent == directory
    assert file.parents == [directory, root / "dir/.", root / "dir", root]
    assert root.parent == root
    assert root.parents == []
    nested = root / "dir///file"
    assert str(nested.parent) == "catalog://ns/r1/files/dir///"
    assert nested.parent / nested.name == nested
    assert file.is_relative_to(directory)
    assert not file.is_relative_to(root / "dir/..")
    assert file.match("dir/./../*.txt//")
    assert not file.match("dir/../*.txt//")

    assert len({file, root / key, msc.Path(file), file.resolve()}) == 1
    assert len({file, root / key.rstrip("/"), root / key.replace("/./", "/")}) == 3
    assert len(reference_resolver.binds) == 1
    with patch.object(file._storage_client, "read", return_value=b"data") as read:
        assert file.read_bytes() == b"data"
        read.assert_called_once_with(key)

    reopened = msc.Path(str(file))
    assert len(reference_resolver.binds) == 2
    assert str(reopened) == str(file)
    assert len({file, reopened}) == 2
    assert not file.is_relative_to(reopened.parent)


@pytest.mark.parametrize("revision", ["r1", "r2"])
def test_join_bound_reference_path_uses_operand_binding(reference_resolver, monkeypatch, tmp_path, revision):
    monkeypatch.setenv("MSC_TEST_SCOPE", "")
    root = msc.Path("catalog://ns/r1/files/")
    child = msc.Path(f"catalog://ns/{revision}/files/a//./%252F%23/")

    assert root / child == child
    assert msc.Path(tmp_path) / child == child
    joined = root.joinpath("ignored", root, child, "..", "leaf//")
    assert joined._storage_client is child._storage_client
    assert str(joined) == f"catalog://ns/{revision}/files/a//./%252F%23/../leaf//"
    assert len(reference_resolver.binds) == 2


@pytest.mark.parametrize("scope", ["alice", ""])
def test_reference_path_traversal_reuses_parent(scope, reference_resolver, monkeypatch, tmp_path):
    monkeypatch.setenv("MSC_TEST_SCOPE", scope)
    for name in ["dir?/a.txt", "dir?/sub/b.txt", "dirX/unrelated.txt"]:
        backing = tmp_path / name
        backing.parent.mkdir(exist_ok=True, parents=True)
        backing.write_text(name)

    root = msc.Path("catalog://ns/r1/files/")
    directory = root / "dir?"
    files = [directory / "a.txt", directory / "sub/b.txt"]
    assert {item.name for item in directory.iterdir()} == {"a.txt", "sub"}
    assert list(directory.glob("*.txt")) == files[:1]
    assert sorted(directory.rglob("*.txt")) == files
    assert sorted(item.read_text() for item in directory.rglob("*.txt")) == ["dir?/a.txt", "dir?/sub/b.txt"]
    assert len(reference_resolver.binds) == 1


def test_reference_path_pickle_reopens_pinned_revision(reference_resolver, monkeypatch):
    file = msc.Path("catalog://alias/latest/files/dir/./%252F%23/")
    state = file.__getstate__()
    state["root_url"] = "catalog://other/r1/files/"
    with pytest.raises(ValueError, match="canonical root"):
        msc.Path.__new__(msc.Path).__setstate__(state)
    assert len(reference_resolver.binds) == 1

    saved = pickle.dumps(file)
    assert str(file).encode() in saved
    assert b"latest" not in saved
    monkeypatch.setenv("MSC_TEST_SCOPE", "bob")
    monkeypatch.setenv("MSC_TEST_REVISION", "r2")
    reopened = pickle.loads(saved)
    assert str(reopened) == str(file) == "catalog://ns/r1/files/dir/./%252F%23/"
    assert reopened != file
    assert [(ref.root_url, ref.access_scope) for ref in reference_resolver.binds] == [
        ("catalog://alias/latest/files/", "alice"),
        ("catalog://ns/r1/files/", "bob"),
    ]
    monkeypatch.setenv("MSC_TEST_SCOPE", "denied")
    with pytest.raises(PermissionError):
        pickle.loads(saved)


def test_reference_path_read_only_before_side_effects(reference_resolver, tmp_path):
    local_file = tmp_path / "file"
    local_file.write_bytes(b"original")
    file = msc.Path("catalog://ns/r1/files/file")
    for mutate in [file.touch, file.mkdir, file.unlink, lambda: file.open("r+"), lambda: file.rename(local_file)]:
        with pytest.raises(PermissionError):
            mutate()
    with pytest.raises(PermissionError):
        msc.Path(local_file).rename(file)
    assert local_file.read_bytes() == b"original"
