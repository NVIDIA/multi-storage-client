# Agent Learnings

Mistakes and non-obvious patterns worth remembering. Any agent (any tool, any team member) reads this file at session start. Append new entries as bullet points — do not edit or remove existing ones.

- When adding a new storage provider, update both the `StorageProvider` enum and the provider factory.
- Always update `multistorageclient_rust.pyi` when changing Rust function signatures.
- Use `just prepare-toolchain` (not `pip install -e .` or `maturin develop` directly) to set up the Python+Rust dev environment.
- When `msc` is in a project venv (`.venv/bin/msc`), MCP server configs must use the absolute path — tools launch the server outside the venv.
- `git commit --no-edit` on a merge commit uses `cleanup=whitespace`, which keeps any `#`-prefixed comment lines from the auto-generated `MERGE_MSG` template. To strip those without opening an editor, pass `--cleanup=strip` explicitly (e.g. `git commit --no-edit --cleanup=strip`) or supply `-m "..."` with the final message. Fixing it after the push requires `git commit --amend --cleanup=strip --no-edit` plus `git push --force-with-lease`, so prefer to get it right the first time.
- Long-running `nix-shell` sessions set `TMPDIR` to a per-shell directory (e.g. `/tmp/nix-shell.XXXXXX`) that gets swept off disk when /tmp is cleaned or the original spawning shell exits. Fix from inside the nix-shell with `export TMPDIR=/tmp` (or `unset TMPDIR`) before re-running. If you must persist it, set it in `shellHook` in `flake.nix`.
- Before adding unit tests, check existing coverage: when modifying behavior already covered by existing tests, run those tests without adding redundant tests; extend shared suites such as `test_storage_providers.py` only for uncovered behavior.
- Every `SingleStorageClient` method that takes a user-facing path must resolve it through the metadata provider when one is configured (`_resolve_read_path` for reads, `_resolve_write_path` for writes) before handing it to the storage provider. `CompositeStorageClient` resolves on its own and then calls the child with a physical path, so a child that forwards a path verbatim looks correct in composite tests while still being wrong for direct single-client use (this is how `generate_presigned_url` shipped signing logical keys).
- For every new source or test file, copy the full license header from an existing file of the same type (including the Apache 2.0 notice after the SPDX lines in Python), use the current copyright year, and verify the header in the diff before committing.
