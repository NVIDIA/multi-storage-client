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

import contextlib
import json
import os
import random
import string
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

import multistorageclient as msc
from multistorageclient.commands.cli.actions.ls import LsAction
from multistorageclient.types import AWARE_DATETIME_MIN, ObjectMetadata


@pytest.mark.parametrize("replicas", [False, True])
def test_sync_interrupt_exits_without_waiting_for_transfer_pool(replicas):
    script = """
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import multistorageclient as msc
from multistorageclient.commands.cli.main import main

pool = ThreadPoolExecutor(max_workers=1)
pool.submit(time.sleep, 60)
msc.sync = Mock(side_effect=KeyboardInterrupt)
msc.sync_replicas = Mock(side_effect=KeyboardInterrupt)
sys.argv = ["msc", "sync", "source"] + ([] if sys.argv[1] == "replicas" else ["--target-url", "target"])
sys.exit(main())
"""
    result = subprocess.run(
        [sys.executable, "-c", script, "replicas" if replicas else "target"],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert result.returncode == 130
    assert "Synchronization interrupted." in result.stderr
    assert "Traceback" not in result.stderr


def create_test_files_with_random_structure(
    source_dir: str, num_files: int = 200, file_extensions: list[str] | None = None
) -> list[tuple[str, str, str, str]]:
    """
    Create test files with random 2-level directory structure.

    Args:
        source_dir: Base directory to create files in
        num_files: Number of files to create
        file_extensions: List of file extensions to use. If None, uses .txt

    Returns:
        List of tuples containing (level1, level2, filename, content) for each created file
    """
    if file_extensions is None:
        file_extensions = ["txt"]

    created_files = []

    for i in range(num_files):
        # Generate random 2-level directory structure
        level1 = "".join(random.choices(string.ascii_lowercase, k=5))
        level2 = "".join(random.choices(string.ascii_lowercase, k=5))

        # Create directory path
        dir_path = Path(source_dir) / level1 / level2
        dir_path.mkdir(parents=True, exist_ok=True)

        # Create file with random content
        extension = random.choice(file_extensions)
        filename = f"file_{i:03d}.{extension}"
        file_path = dir_path / filename
        content = f"Content for file {i} in {level1}/{level2}\n" + "".join(
            random.choices(string.ascii_letters + string.digits, k=100)
        )
        file_path.write_text(content)

        # Store for verification
        created_files.append((level1, level2, filename, content))

    return created_files


@pytest.fixture
def run_cli():
    """
    Run the CLI as a subprocess with the given arguments.
    """

    def _run_cli(*args, expected_return_code=0):
        cmd = [sys.executable, "-m", "multistorageclient.commands.cli.main"] + list(args)

        # Pass through existing environment variables to the subprocess
        env = os.environ.copy()

        result = subprocess.run(cmd, capture_output=True, check=False, text=True, env=env, timeout=120)

        # Print output if return code doesn't match expected
        if result.returncode != expected_return_code:
            print(f"Expected return code {expected_return_code}, got {result.returncode}")
            print(f"STDOUT: {result.stdout}")
            print(f"STDERR: {result.stderr}")

        assert result.returncode == expected_return_code
        return result.stdout, result.stderr

    return _run_cli


def test_version_command(run_cli):
    stdout, _ = run_cli("--version")
    assert f"msc-cli/{msc.__version__}" in stdout
    assert "Python" in stdout


def test_unknown_command(run_cli):
    stdout, _ = run_cli("unknown_command", expected_return_code=1)
    assert "Unknown command: unknown_command" in stdout
    assert "Run 'msc help'" in stdout


def test_help_command(run_cli):
    stdout, _ = run_cli("help")
    assert "commands:" in stdout
    assert "help" in stdout


def test_subcommand_help_without_required_args_error(run_cli):
    """Test that --help for subcommands works without showing required argument errors."""

    # Test ls --help
    _, stderr = run_cli("ls", "--help")
    # Ensure no error about required arguments
    assert "error: the following arguments are required" not in stderr

    # Test sync --help
    _, stderr = run_cli("sync", "--help")
    # Ensure no error about required arguments
    assert "error: the following arguments are required" not in stderr


def test_sync_help_command(run_cli):
    stdout, _ = run_cli("help", "sync")
    assert "Synchronize files" in stdout
    assert "--delete-unmatched-files" in stdout
    assert "--verbose" in stdout
    assert "--progress-details" not in stdout
    assert "source_url" in stdout
    assert "--target-url" in stdout
    assert "--replica-indices" in stdout
    assert "--ray-cluster" in stdout
    assert "--symlink-handling" in stdout
    assert "follow" in stdout
    assert "skip" in stdout
    assert "preserve" in stdout


def test_sync_invalid_symlink_handling(run_cli):
    _, stderr = run_cli(
        "sync",
        "/tmp/does-not-matter",
        "--target-url",
        "/tmp/also-does-not-matter",
        "--symlink-handling",
        "bogus",
        expected_return_code=2,
    )
    assert "--symlink-handling" in stderr
    assert "invalid choice" in stderr


@contextlib.contextmanager
def _symlink_workdirs():
    """
    Create a parent tmpdir (resolved through ``os.path.realpath`` to avoid
    macOS ``/var -> /private/var`` asymmetry) with ``src/`` and ``dst/``
    subdirectories. ``src/`` contains ``real.txt`` and ``link.txt`` (a relative
    symlink to ``real.txt``). Yields ``(source_dir, target_dir)``.
    """
    with tempfile.TemporaryDirectory() as parent_raw:
        parent = os.path.realpath(parent_raw)
        source_dir = os.path.join(parent, "src")
        target_dir = os.path.join(parent, "dst")
        os.makedirs(source_dir)
        os.makedirs(target_dir)
        (Path(source_dir) / "real.txt").write_text("real content")
        os.symlink("real.txt", Path(source_dir) / "link.txt")
        yield source_dir, target_dir


def test_sync_symlink_handling_skip(run_cli):
    """--symlink-handling skip excludes symlinks from the sync."""
    with _symlink_workdirs() as (source_dir, target_dir):
        run_cli(
            "sync",
            "--verbose",
            source_dir,
            "--target-url",
            target_dir,
            "--symlink-handling",
            "skip",
        )

        assert (Path(target_dir) / "real.txt").is_file()
        assert (Path(target_dir) / "real.txt").read_text() == "real content"
        assert not (Path(target_dir) / "link.txt").exists()
        assert not (Path(target_dir) / "link.txt").is_symlink()


def test_sync_symlink_handling_follow(run_cli):
    """--symlink-handling follow dereferences symlinks and copies target bytes."""
    with _symlink_workdirs() as (source_dir, target_dir):
        run_cli(
            "sync",
            "--verbose",
            source_dir,
            "--target-url",
            target_dir,
            "--symlink-handling",
            "follow",
        )

        link_copy = Path(target_dir) / "link.txt"
        assert link_copy.is_file()
        assert not link_copy.is_symlink()
        assert link_copy.read_text() == "real content"
        assert (Path(target_dir) / "real.txt").read_text() == "real content"


def test_sync_symlink_handling_preserve(run_cli):
    """--symlink-handling preserve recreates symlinks on the target via make_symlink."""
    with _symlink_workdirs() as (source_dir, target_dir):
        run_cli(
            "sync",
            "--verbose",
            source_dir,
            "--target-url",
            target_dir,
            "--symlink-handling",
            "preserve",
        )

        real_copy = Path(target_dir) / "real.txt"
        link_copy = Path(target_dir) / "link.txt"
        assert real_copy.is_file() and not real_copy.is_symlink()
        assert real_copy.read_text() == "real content"
        assert link_copy.is_symlink()
        assert link_copy.read_text() == "real content"


def test_sync_default_symlink_handling_matches_follow(run_cli):
    """Omitting --symlink-handling should behave the same as 'follow'."""
    with _symlink_workdirs() as (source_dir, target_dir):
        run_cli("sync", "--verbose", source_dir, "--target-url", target_dir)

        link_copy = Path(target_dir) / "link.txt"
        assert link_copy.is_file()
        assert not link_copy.is_symlink()
        assert link_copy.read_text() == "real content"


def test_sync_without_replicas(run_cli):
    _, stderr = run_cli("sync", "msc://__filesystem__/data")
    assert "No replicas found in profile '__filesystem__'" in stderr


def test_sync_command_with_real_files(run_cli):
    with tempfile.TemporaryDirectory() as source_dir, tempfile.TemporaryDirectory() as target_dir:
        # Create about 200 files in random 2-level directories
        created_files = create_test_files_with_random_structure(source_dir, num_files=200)

        # Run the sync command
        stdout, stderr = run_cli("sync", "--verbose", source_dir, "--target-url", target_dir)

        # Verify that files were copied (check a few random files)
        for i in range(0, 200, 20):  # Check every 20th file
            level1, level2, filename, content = created_files[i]
            target_file = Path(target_dir) / level1 / level2 / filename
            assert target_file.exists(), f"Target file {target_file} does not exist"
            assert target_file.read_text() == content, f"Content mismatch for {target_file}"

        assert "200/200" in stderr
        assert "Synchronizing files from" in stdout
        assert "Synchronization completed successfully" in stdout


def test_sync_command_with_real_files_and_patterns(run_cli):
    with tempfile.TemporaryDirectory() as source_dir, tempfile.TemporaryDirectory() as target_dir:
        # Create about 200 files in random 2-level directories with mixed extensions
        created_files = create_test_files_with_random_structure(
            source_dir, num_files=200, file_extensions=["txt", "bin"]
        )

        # Run the sync command
        stdout, stderr = run_cli("sync", "--verbose", source_dir, "--target-url", target_dir, "--include", "*.txt")

        # verify all the files that are txt are copied
        total_txt_files = 0
        for level1, level2, filename, content in created_files:
            target_file = Path(target_dir) / level1 / level2 / filename
            if filename.endswith(".txt"):
                total_txt_files += 1
                assert target_file.exists(), f"Target file {target_file} does not exist"
                assert target_file.read_text() == content, f"Content mismatch for {target_file}"
            else:
                assert not target_file.exists(), f"Target file {target_file} should not exist"

        assert f"{total_txt_files}/{total_txt_files}" in stderr
        assert "Synchronizing files from" in stdout
        assert "Synchronization completed successfully" in stdout


@pytest.mark.skipif(os.geteuid() == 0, reason="root can list directories without read permission")
@pytest.mark.parametrize("parallel", [True, False])
@pytest.mark.parametrize("dryrun", [True, False])
@pytest.mark.parametrize("permissions", [0, 0o400])
def test_sync_keeps_target_files_under_an_unreadable_source_prefix(
    run_cli, tmp_path, monkeypatch, parallel, dryrun, permissions
):
    if parallel:
        monkeypatch.delenv("MSC_SYNC_DISABLE_PARALLEL_LISTING", raising=False)
    else:
        monkeypatch.setenv("MSC_SYNC_DISABLE_PARALLEL_LISTING", "1")

    source, target = tmp_path / "source", tmp_path / "target"
    for root, keys in (
        (source, ("a/new-first", "b/same", "z/new-last")),
        (target, ("a/old-first", "b.txt", "b/same", "b/extra", "b2/old-last")),
    ):
        for key in keys:
            path = root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(key)

    output = tmp_path / "plan"
    args = ["--dryrun", "--dryrun-output-path", str(output)] if dryrun else []
    (source / "b").chmod(permissions)
    try:
        _, stderr = run_cli("sync", str(source), "--target-url", str(target), "--delete-unmatched-files", *args)
    finally:
        (source / "b").chmod(0o700)

    assert "Permission denied" in stderr
    assert (target / "b/same").read_text() == "b/same"
    assert (target / "b/extra").read_text() == "b/extra"
    if dryrun:
        additions = [json.loads(line)["key"] for line in (output / "files_to_add.jsonl").read_text().splitlines()]
        deletions = [json.loads(line)["key"] for line in (output / "files_to_delete.jsonl").read_text().splitlines()]
        assert [Path(key).name for key in additions] == ["new-first", "new-last"]
        assert [Path(key).name for key in deletions] == ["old-first", "b.txt", "old-last"]
        assert not (target / "a/new-first").exists()
    else:
        assert (target / "a/new-first").read_text() == "a/new-first"
        assert (target / "z/new-last").read_text() == "z/new-last"
        assert not (target / "a/old-first").exists()
        assert not (target / "b.txt").exists()
        assert not (target / "b2/old-last").exists()


@pytest.mark.parametrize("source_state", ["empty", "missing", "unreadable"])
def test_sync_distinguishes_unavailable_from_empty_posix_source(run_cli, tmp_path, source_state):
    if source_state == "unreadable" and os.geteuid() == 0:
        pytest.skip("root can list directories without read permission")
    source, target = tmp_path / "source", tmp_path / "target"
    target.mkdir()
    target_file = target / "keep"
    target_file.write_text("existing")
    if source_state != "missing":
        source.mkdir()
    if source_state == "unreadable":
        source.chmod(0)
    try:
        _, stderr = run_cli(
            "sync",
            str(source),
            "--target-url",
            str(target),
            "--delete-unmatched-files",
            expected_return_code=0 if source_state == "empty" else 1,
        )
    finally:
        if source_state == "unreadable":
            source.chmod(0o700)

    assert target_file.exists() is (source_state != "empty")
    if source_state != "empty":
        assert "No such file or directory" in stderr or "Permission denied" in stderr


@pytest.mark.skipif(os.geteuid() == 0, reason="root can list directories without read permission")
def test_ls_reports_unreadable_posix_directories(run_cli, tmp_path):
    blocked = tmp_path / "blocked"
    blocked.mkdir()
    (blocked / "hidden.txt").write_text("hidden")
    (tmp_path / "public.txt").write_text("public")
    blocked.chmod(0)
    try:
        stdout, stderr = run_cli("ls", "--recursive", "--show-attributes", str(tmp_path))
    finally:
        blocked.chmod(0o700)
    assert "blocked/ [unreadable]" in stdout
    assert "public.txt" in stdout
    assert "hidden.txt" not in stdout
    assert "Permission denied" in stderr


def test_ls_command_without_attribute_filter_expression(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files and subdirectory
        test_files = [
            Path(test_dir) / "dir0" / "file1.txt",
            Path(test_dir) / "file2.bin",
        ]

        for file_path in test_files:
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(f"Content of {file_path.name}")

        # Test basic ls command
        stdout, _ = run_cli("ls", test_dir)

        assert "file1.txt" not in stdout
        assert "file2.bin" in stdout

        # Test recursive ls command
        stdout, _ = run_cli("ls", "--recursive", test_dir)

        assert "file1.txt" in stdout
        assert "file2.bin" in stdout

        # Test human readable format
        stdout, _ = run_cli("ls", "--human-readable", "--recursive", test_dir)

        # Should show file details with human readable sizes
        assert "file1.txt" in stdout
        assert "file2.bin" in stdout
        assert "B" in stdout  # Should show bytes unit

        # Test summarize
        stdout, _ = run_cli("ls", "--summarize", test_dir)
        assert "Total Objects:" in stdout
        assert "Total Size:" in stdout


def test_ls_command_with_attribute_filter_expression(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files with different attributes
        files_with_attrs = [
            ("dataset1.bin", {"type": "dataset", "version": "1.5", "priority": "8"}),
            ("dataset2.bin", {"type": "dataset", "version": "0.8", "priority": "12"}),
            ("model.bin", {"type": "model", "version": "2.0", "priority": "5"}),
            ("config.txt", {"type": "config", "version": "1.0", "priority": "15"}),
        ]

        for filename, attributes in files_with_attrs:
            file_path = f"{test_dir}/{filename}"
            with msc.open(file_path, "w", attributes=attributes) as f:
                f.write(f"Content of {filename}")

        # Test comparison operator - should find files with version >= 1.0
        stdout, _ = run_cli("ls", "--recursive", "--attribute-filter-expression", "version >= 1.0", test_dir)
        assert "dataset1.bin" in stdout  # version = 1.5
        assert "model.bin" in stdout  # version = 2.0
        assert "config.txt" in stdout  # version = 1.0
        assert "dataset2.bin" not in stdout  # version = 0.8

        # Test multiple filters - type = dataset AND version <= 2.0
        stdout, _ = run_cli(
            "ls", "--recursive", "--attribute-filter-expression", 'type = "dataset" AND version <= 2.0', test_dir
        )
        assert "dataset1.bin" in stdout  # type = dataset AND version = 1.5
        assert "dataset2.bin" in stdout  # type = dataset AND version = 0.8
        assert "model.bin" not in stdout  # version = 2.0 BUT type = model
        assert "config.txt" not in stdout  # version = 1.0 BUT type = config

        # Test with human readable and summarize
        stdout, _ = run_cli(
            "ls",
            "--recursive",
            "--human-readable",
            "--summarize",
            "--attribute-filter-expression",
            'type = "dataset"',
            test_dir,
        )
        assert "dataset1.bin" in stdout
        assert "dataset2.bin" in stdout
        assert "Total Objects:" in stdout
        assert "Total Size:" in stdout
        assert "B" in stdout  # Should show bytes unit


def test_ls_command_with_show_attributes(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files with different attributes
        files_with_attrs = [
            ("dataset1.bin", {"type": "dataset", "version": "1.5", "priority": "8"}),
            ("dataset2.bin", {"type": "dataset", "version": "0.8", "priority": "12"}),
            ("model.bin", {"type": "model", "version": "2.0", "priority": "5"}),
            ("config.txt", {"type": "config", "version": "1.0", "priority": "15"}),
        ]

        for filename, attributes in files_with_attrs:
            file_path = f"{test_dir}/{filename}"
            with msc.open(file_path, "w", attributes=attributes) as f:
                f.write(f"Content of {filename}")

        # Show attributes without filters
        stdout, _ = run_cli(
            "ls",
            "--recursive",
            "--show-attributes",
            test_dir,
        )
        assert "dataset1.bin" in stdout
        assert "dataset2.bin" in stdout
        assert "model.bin" in stdout
        assert "config.txt" in stdout

        # Check that JSON attributes are displayed for dataset files
        assert '{"type": "dataset", "version": "1.5", "priority": "8"}' in stdout
        assert '{"type": "dataset", "version": "0.8", "priority": "12"}' in stdout
        assert '{"type": "model", "version": "2.0", "priority": "5"}' in stdout
        assert '{"type": "config", "version": "1.0", "priority": "15"}' in stdout

        # Show attributes with filters
        stdout, _ = run_cli(
            "ls",
            "--recursive",
            "--show-attributes",
            "--attribute-filter-expression",
            'type = "dataset"',
            test_dir,
        )
        assert "dataset1.bin" in stdout
        assert "dataset2.bin" in stdout

        # Check that JSON attributes are displayed for dataset files
        assert '{"type": "dataset", "version": "1.5", "priority": "8"}' in stdout
        assert '{"type": "dataset", "version": "0.8", "priority": "12"}' in stdout


def test_attribute_filter_expression_parsing_errors(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        test_file = Path(test_dir) / "test.txt"
        test_file.write_text("Test content")

        # Test invalid operator
        _, stderr = run_cli(
            "ls", "--attribute-filter-expression", "version ~= 1.0", f"{test_dir}/", expected_return_code=1
        )
        assert "Invalid attribute filter expression" in stderr

        # Test invalid format (missing value)
        _, stderr = run_cli("ls", "--attribute-filter-expression", "version >=", test_dir, expected_return_code=1)
        assert "Invalid attribute filter expression" in stderr


def test_rm_command(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files with different paths
        test_files = [
            Path(test_dir) / "old_file1.txt",
            Path(test_dir) / "old_file2.bin",
            Path(test_dir) / "new_file1.txt",
            Path(test_dir) / "new_file2.bin",
            Path(test_dir) / "subdir" / "old_file3.txt",
        ]

        for file_path in test_files:
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(f"Content of {file_path.name}")

        # Test dryrun
        stdout, _ = run_cli("rm", "--dryrun", f"{test_dir}/")
        assert "Files that would be deleted:" in stdout
        assert "old_file1.txt" in stdout
        assert "old_file2.bin" in stdout
        assert "new_file1.txt" in stdout
        assert "new_file2.bin" in stdout

        # Partial path is not supported
        stdout, _ = run_cli("rm", "--dryrun", f"{test_dir}/old_")
        assert "old_file1.txt" not in stdout
        assert "old_file2.bin" not in stdout

        # Test case 2: debug output
        stdout, _ = run_cli("rm", "--dryrun", "--debug", f"{test_dir}/")
        assert "Arguments:" in stdout

        # Test case 3: quiet mode
        stdout, _ = run_cli("rm", "--dryrun", "--quiet", f"{test_dir}/")
        assert "Arguments:" not in stdout

        # Test case 4: only-show-errors
        stdout, _ = run_cli("rm", "--dryrun", "--only-show-errors", f"{test_dir}/")
        assert "Successfully deleted files with path" not in stdout

        # Test case 5: delete directory without recursive will fail
        with pytest.raises(AssertionError):
            stdout, stderr = run_cli("rm", "-y", f"{test_dir}")
            assert stderr is not None
        # validate that the files still exist
        assert (Path(test_dir) / "old_file1.txt").exists()
        assert (Path(test_dir) / "old_file2.bin").exists()

        # Test case 6: delete a file with recursive can work
        stdout, _ = run_cli("rm", "-y", f"{test_dir}/old_file1.txt")
        assert not (Path(test_dir) / "old_file1.txt").exists()
        assert (Path(test_dir) / "old_file2.bin").exists()
        assert (Path(test_dir) / "new_file1.txt").exists()
        assert (Path(test_dir) / "new_file2.bin").exists()

        # Test case 7: delete a file without recursive can also work
        stdout, _ = run_cli("rm", "-y", "--recursive", f"{test_dir}/old_file2.bin")
        assert not (Path(test_dir) / "old_file2.bin").exists()
        assert (Path(test_dir) / "new_file1.txt").exists()
        assert (Path(test_dir) / "new_file2.bin").exists()

        # Test case 8: delete a directory with recursive can work
        stdout, _ = run_cli("rm", "-y", "--recursive", f"{test_dir}")
        # Verify files were actually deleted
        assert not (Path(test_dir) / "new_file1.txt").exists()
        assert not (Path(test_dir) / "new_file2.bin").exists()
        assert not (Path(test_dir) / "subdir" / "old_file3.txt").exists()


def test_rm_command_with_progress(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files with different paths
        test_files = [
            Path(test_dir) / "old_file1.txt",
            Path(test_dir) / "old_file2.bin",
            Path(test_dir) / "new_file1.txt",
            Path(test_dir) / "new_file2.bin",
            Path(test_dir) / "subdir" / "old_file3.txt",
        ]

        for file_path in test_files:
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(f"Content of {file_path.name}")

        # Test with progress
        _, stderr = run_cli("rm", "-y", "--recursive", f"{test_dir}")
        assert "5/5" in stderr


def test_config_validate_command(run_cli):
    """Test config validate command with YAML output."""
    test_config = {
        "profiles": {"test-profile": {"storage_provider": {"type": "file", "options": {"base_path": "/tmp/test"}}}},
        # A list-valued key must round-trip as a YAML sequence, not a Python tuple tag.
        "opentelemetry": {"metrics": {"attributes": [{"type": "static", "options": {"attributes": {"a": "b"}}}]}},
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml") as f:
        yaml.dump(test_config, f, default_flow_style=False)

        stdout, _ = run_cli("config", "validate", "--config-file", f.name)

        config = yaml.safe_load(stdout)
        assert "profiles" in config
        assert "test-profile" in config["profiles"]
        assert config["profiles"]["test-profile"] == test_config["profiles"]["test-profile"]
        assert config["opentelemetry"] == test_config["opentelemetry"]


def test_config_validate_command_json_format(run_cli):
    """Test config validate command with JSON output format."""
    test_config = {
        "profiles": {"json-test": {"storage_provider": {"type": "s3", "options": {"base_path": "test-bucket"}}}}
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml") as f:
        yaml.dump(test_config, f, default_flow_style=False)

        stdout, _ = run_cli("config", "validate", "--config-file", f.name, "--format", "json")

        config = json.loads(stdout)
        assert "profiles" in config
        assert "json-test" in config["profiles"]
        assert config["profiles"]["json-test"] == test_config["profiles"]["json-test"]


def test_ls_format_listing_shows_size_for_files_without_timestamp():
    """Providers such as HuggingFace or AIStore report the epoch sentinel for files; size must still be shown."""
    action = LsAction()

    file_row = action._format_listing(
        "dir", ObjectMetadata(key="dir/file.bin", type="file", last_modified=AWARE_DATETIME_MIN, content_length=123)
    )
    assert file_row[0] == ""
    assert file_row[1] == "123"
    assert file_row[2] == "file.bin"

    directory_row = action._format_listing(
        "dir", ObjectMetadata(key="dir/sub", type="directory", last_modified=AWARE_DATETIME_MIN, content_length=0)
    )
    assert directory_row[0] == ""
    assert directory_row[1] == ""
    assert directory_row[2] == "sub/"


def test_ls_command_with_path_prefix():
    action = LsAction()

    result = action._remove_path_prefix(
        "dir1/dir2",
        ObjectMetadata(key="dir1/dir2/file1.txt", type="file", last_modified=datetime.now(tz=UTC), content_length=100),
    )
    assert result == "file1.txt"

    result = action._remove_path_prefix(
        "dir1/",
        ObjectMetadata(key="dir1/dir2/file1.txt", type="file", last_modified=datetime.now(tz=UTC), content_length=100),
    )
    assert result == "dir2/file1.txt"

    result = action._remove_path_prefix(
        "/etc",
        ObjectMetadata(key="etc/hosts", type="file", last_modified=datetime.now(tz=UTC), content_length=100),
    )
    assert result == "hosts"

    result = action._remove_path_prefix(
        "/etc/hosts",
        ObjectMetadata(key="etc/hosts", type="file", last_modified=datetime.now(tz=UTC), content_length=100),
    )
    assert result == "/etc/hosts"

    result = action._remove_path_prefix(
        "dir1/dir2/file1.txt",
        ObjectMetadata(key="dir1/dir2/file1.txt", type="file", last_modified=datetime.now(tz=UTC), content_length=100),
    )
    assert result == "dir1/dir2/file1.txt"


def test_ls_command_with_include_exclude_patterns(run_cli):
    """Test ls command with --include and --exclude pattern filtering."""
    with tempfile.TemporaryDirectory() as test_dir:
        # Create test files with different extensions in root directory only
        test_files = [
            Path(test_dir) / "file1.txt",
            Path(test_dir) / "file2.txt",
            Path(test_dir) / "file3.bin",
            Path(test_dir) / "file4.log",
            Path(test_dir) / "subdir" / "file5.txt",
            Path(test_dir) / "subdir" / "file6.bin",
        ]

        for file_path in test_files:
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(f"Content of {file_path.name}")

        # Test --include: only .txt files
        stdout, _ = run_cli("ls", "--recursive", "--include", "*.txt", test_dir)
        assert "file1.txt" in stdout
        assert "file2.txt" in stdout
        assert "file3.bin" not in stdout
        assert "file4.log" not in stdout
        assert "file5.txt" in stdout
        assert "file6.bin" not in stdout

        # Test --exclude: exclude .bin files
        stdout, _ = run_cli("ls", "--recursive", "--exclude", "*.bin", test_dir)
        assert "file1.txt" in stdout
        assert "file2.txt" in stdout
        assert "file4.log" in stdout
        assert "file3.bin" not in stdout
        assert "file5.txt" in stdout
        assert "file6.bin" not in stdout

        # Test combined --exclude and --include: exclude all, then include .txt
        stdout, _ = run_cli("ls", "--recursive", "--exclude", "*", "--include", "*.txt", test_dir)
        assert "file1.txt" in stdout
        assert "file2.txt" in stdout
        assert "file3.bin" not in stdout
        assert "file4.log" not in stdout
        assert "file5.txt" in stdout
        assert "file6.bin" not in stdout

        # Test --include: *.png
        stdout, _ = run_cli("ls", "--recursive", "--include", "*.png", test_dir)
        assert "file1.txt" not in stdout
        assert "file2.txt" not in stdout
        assert "file3.bin" not in stdout
        assert "file4.log" not in stdout
        assert "file5.txt" not in stdout
        assert "file6.bin" not in stdout

        # Test single file
        stdout, _ = run_cli("ls", "--recursive", "--include", "*.png", os.path.join(test_dir, "file1.txt"))
        assert "file1.txt" not in stdout

        stdout, _ = run_cli("ls", "--recursive", "--include", "*.txt", os.path.join(test_dir, "file1.txt"))
        assert "file1.txt" in stdout
        assert "file2.txt" not in stdout


def test_ls_command_matches_patterns_relative_to_listed_path(run_cli):
    with tempfile.TemporaryDirectory() as test_dir:
        for name in ["images/a.jpg", "images/b.png", "temp/c.jpg", "top.jpg"]:
            file_path = Path(test_dir) / "data" / name
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(name)
        data_dir = os.path.join(test_dir, "data")

        stdout, _ = run_cli("ls", "--recursive", "--include", "images/*.jpg", data_dir)
        assert "images/a.jpg" in stdout
        assert "images/b.png" not in stdout
        assert "temp/c.jpg" not in stdout
        assert "top.jpg" not in stdout

        stdout, _ = run_cli("ls", "--recursive", "--include", "images/*.jpg", "--exclude", "temp/*", data_dir)
        assert "images/a.jpg" in stdout
        assert "images/b.png" in stdout
        assert "temp/c.jpg" not in stdout
        assert "top.jpg" in stdout
