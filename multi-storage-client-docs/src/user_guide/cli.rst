######################
Command-Line Interface
######################

After installing the ``multi-storage-client`` package (see :doc:`installation`), you can use the ``msc`` command to interact with your storage services. The package also installs the standalone ``msc-benchmark`` command for measuring storage performance.

Below are the available sub-commands under ``msc``.

********
msc help
********

The ``msc help`` command displays general help information and available commands. It can also be used to display help for a specific command.

.. code-block:: text
   :caption: General help output

   $ msc help
   usage: msc <command> [options] [parameters]
   To see help text, you can run:

   msc help
   msc help <command>

   commands:
   config   Configuration management commands
   explorer  Start the MSC Explorer application for browsing files
   help     Display help for commands
   ls       List files and directories with optional attribute filtering
   mcp-server Start the Multi-Storage Client MCP (Model Context Protocol) server
   rm       Delete files or directories
   sync     Synchronize files from the source storage to the target storage


*************
msc-benchmark
*************

The ``msc-benchmark`` command measures upload and download throughput and response times for an MSC storage profile. It uploads generated objects, downloads them, reports total throughput plus average, 50th, 90th, and 99th percentile response times, and then deletes the test objects.

``msc-benchmark`` is a standalone command rather than an ``msc`` sub-command, so invoke it directly instead of using ``msc benchmark``.

.. code-block:: text
  :caption: msc-benchmark help output

  $ msc-benchmark --help
  usage: msc-benchmark [-h] [--prefix PREFIX] [--config CONFIG]
                       --profile PROFILE [--include-file-tests]
                       [--file-tests-dir FILE_TESTS_DIR]

  Upload/Download performance tests with Multi-Storage Client

  options:
    -h, --help            show this help message and exit
    --prefix PREFIX       The path prefix to use for the test
    --config CONFIG       Path to configuration file
    --profile PROFILE     MSC profile to use
    --include-file-tests  Include additional file-based tests (use upload_file
                          and download_file)
    --file-tests-dir FILE_TESTS_DIR
                          Directory for file-based tests (if --include-file-
                          tests is used). This directory will be deleted after
                          test finishes. Default: /tmp/msc_benchmark

Run a benchmark against a configured profile and keep its temporary objects under a dedicated prefix:

.. code-block:: shell

  $ msc-benchmark --profile s3-bucket --prefix benchmarks/run-001

By default, the benchmark uses 8 processes, 4 threads per process, 12,800 objects of 4 MB, and 800 objects of 64 MB. To compare multiple concurrency settings or run a smaller workload, provide a JSON configuration file:

.. code-block:: json
  :caption: benchmark.json

  {
    "processes": [1, 4],
    "threads": [1, 8],
    "test_object_sizes": {
      "1MB": 100,
      "16MB": 10
    }
  }

.. code-block:: shell

  $ msc-benchmark --profile s3-bucket --prefix benchmarks/run-002 --config benchmark.json

The command runs the workload for every combination in ``processes`` and ``threads``. Object sizes use an integer followed by ``KB``, ``MB``, ``GB``, ``TB``, or ``PB``.

By default, generated test payloads remain in memory while the benchmark exercises the ``write`` and ``read`` APIs. Use ``--include-file-tests`` to additionally write generated test data to a local directory and benchmark the ``upload_file`` and ``download_file`` APIs, including local file I/O:

.. code-block:: shell

  $ msc-benchmark --profile s3-bucket --prefix benchmarks/file-run --config benchmark.json --include-file-tests --file-tests-dir /tmp/msc-file-benchmark

.. warning::

  Use a dedicated, unique ``--prefix``. The benchmark deletes the objects it creates after each run, and matching pre-existing objects may be overwritten and deleted.

  The default workload transfers a substantial amount of data. Review the object counts, storage capacity, transfer costs, and request costs before running it against a cloud profile.

  When ``--include-file-tests`` is enabled, ``--file-tests-dir`` and all of its contents are recursively deleted after the test. Never point it at a directory containing important files.


******
msc ls
******

The ``msc ls`` command lists files and directories in a storage service. It supports various options for filtering and displaying the results.

.. code-block:: text
  :caption: ls command help output

  $ msc help ls
  usage: msc ls [--attribute-filter-expression ATTRIBUTE_FILTER_EXPRESSION] [--recursive] [--human-readable] [--summarize] [--debug] [--limit LIMIT] [--show-attributes] [--include PATTERN] [--exclude PATTERN] path

  List files and directories at the specified path. Supports:
    1. Simple directory listings
    2. Attribute filtering
    3. Human readable sizes
    4. Summary information
    5. Metadata attributes display
    6. Include/exclude pattern filtering (AWS S3‑compatible globs)

  positional arguments:
    path                  The path to list (POSIX path or msc:// URL)

  options:
    --attribute-filter-expression ATTRIBUTE_FILTER_EXPRESSION, -e ATTRIBUTE_FILTER_EXPRESSION
                          Filter by attributes using a filter expression (e.g., 'model_name = "gpt" AND version > 1.0')
    --recursive           List contents recursively (default: list only first level)
    --human-readable      Displays file sizes in human readable format
    --summarize           Displays summary information (number of objects, total size)
    --debug               Enable debug output
    --limit LIMIT         Limit the number of results to display
    --show-attributes     Display metadata attributes dictionary as an additional column
    --include PATTERN     Include only files that match the specified pattern. Can be used multiple times. Supports AWS S3 compatible glob patterns (*, ?, [sequence], [!sequence]).
    --exclude PATTERN     Exclude files that match the specified pattern. Can be used multiple times. Supports AWS S3 compatible glob patterns (*, ?, [sequence], [!sequence]).

.. code-block:: text
  :caption: List files

  $ msc ls msc://profile/data/ --human-readable
  +---------------------+-------+----------------+
  | Last Modified       |  Size | Name           |
  +---------------------+-------+----------------+
  | 2025-04-15 00:22:40 | 5.0MB | data-5MB.bin   |
  | 2025-04-15 00:23:36 | 1.5KB | model.pt       |
  |                     |       | subdir/        |
  +---------------------+-------+----------------+

.. code-block:: text
  :caption: List files recursively

  $ msc ls msc://profile/data/ --human-readable --recursive
  +---------------------+-------+-----------------------+
  | Last Modified       |  Size | Name                  |
  +---------------------+-------+-----------------------+
  | 2025-04-15 00:22:40 | 5.0MB | data-5MB.bin          |
  | 2025-04-15 00:23:36 | 1.5KB | model.pt              |
  | 2025-04-15 00:24:15 | 2.0KB | subdir/config.json    |
  | 2025-04-15 00:25:30 | 1.0KB | subdir/logs/error.log |
  +---------------------+-------+-----------------------+

.. code-block:: text
  :caption: List files with pattern filtering

  $ msc ls msc://profile/data/ --human-readable --include "*.pt" --include "*.bin"
  +---------------------+-------+----------------+
  | Last Modified       |  Size | Name           |
  +---------------------+-------+----------------+
  | 2025-04-15 00:22:40 | 5.0MB | data-5MB.bin   |
  | 2025-04-15 00:23:36 | 1.5KB | model.pt       |
  +---------------------+-------+----------------+

.. note::
   The ``--attribute-filter-expression`` option allows you to filter files based on their metadata attributes.
   The filter also applies when the path names a single file rather than a directory.

   **Supported Operators:**
     - Equality: ``=``, ``!=``
     - Comparison: ``>``, ``>=``, ``<``, ``<=``
     - Logical: ``AND``, ``OR``
     - Grouping: ``()``

   **Examples:**
     - ``model_name = "gpt"`` - Find files with model_name attribute equal to "gpt"
     - ``version >= 1.0`` - Find files with version 1.0 or higher
     - ``environment != "test"`` - Find files not in test environment
     - ``(model_name = "gpt" OR model_name = "bert") AND version > 1.0`` - Complex filter with logical operators

   **Operator Precedence:** ``AND`` binds tighter than ``OR``, so ``a = "1" AND b = "2" OR c = "3"`` is read as ``(a = "1" AND b = "2") OR c = "3"``. Use parentheses to group conditions differently.

   **Numeric vs String Comparison:** For comparison operators (``>``, ``>=``, ``<``, ``<=``), the system first attempts numeric comparison. If that fails, it falls back to lexicographic string comparison.

   **Performance Considerations:** When using attribute filtering, the system will make additional HEAD requests to retrieve metadata for each file if metadata provider is not provided. This can increase latency, especially when working with many files.


**********
msc config
**********

The ``msc config`` command provides configuration management utilities for MSC. Currently, it supports the ``validate`` subcommand to validate and display the resolved MSC configuration.

.. code-block:: text
  :caption: config validate command help output

  $ msc config validate --help
  usage: msc config validate [-h] [--format {json,yaml}]
                             [--config-file CONFIG_FILE_PATH]

  options:
    -h, --help            show this help message and exit
    --format {json,yaml}  Output format (default: yaml)
    --config-file CONFIG_FILE_PATH
                          Path to a specific config file (overrides default
                          search paths)

  examples:
    # Validate and print resolved MSC configuration based on default search path
    msc config validate

    # Validate and print resolved MSC configuration based on specific config file
    msc config validate --config-file /path/to/config.yaml

.. code-block:: text
  :caption: Validate and display configuration in YAML format

  $ msc config validate
  profiles:
    local:
      storage_provider:
        type: file
        options:
          base_path: /home/user/
    s3-bucket:
      storage_provider:
        type: s3
        options:
          base_path: my-bucket

************
msc explorer
************

The ``msc explorer`` command starts the MSC Explorer web application, providing a graphical user interface for browsing files across your configured storage backends.

.. code-block:: bash

  $ msc explorer

The Explorer will start on ``http://127.0.0.1:8888``. Open this URL in your browser to access the interface.

.. note::
   Requires optional dependencies: ``pip install "multi-storage-client[explorer]"``

For complete details about the MSC Explorer and its features, see :doc:`/user_guide/explorer`.

**************
msc mcp-server
**************

The ``msc mcp-server`` command starts the MSC Model Context Protocol (MCP) server for AI assistants and other MCP-compatible clients.

.. code-block:: text
  :caption: mcp-server command help output

  $ msc help mcp-server
  usage: msc mcp-server {start} ...

  Start the Multi-Storage Client MCP (Model Context Protocol) server

  positional arguments:
    {start}  MCP server commands
      start  Start the MCP server

.. code-block:: shell

  $ msc mcp-server start

.. code-block:: shell

  $ msc mcp-server start --config /path/to/config.yaml

.. note::
   Requires optional dependencies: ``pip install "multi-storage-client[mcp]"``

For complete details about configuring and using the MCP server, see :doc:`/user_guide/mcp_server`.

******
msc rm
******

The ``msc rm`` command deletes files or directories in a storage service. It supports both single file deletion and recursive directory deletion.

.. code-block:: text
  :caption: rm command help output

  $ msc help rm
  usage: msc rm [-r] [-y] [--debug] [--dryrun] [--quiet] [--only-show-errors] path

  Delete files or directories.

  positional arguments:
    path                  The file or directory path to delete (either POSIX path or MSC URL)

  options:
    -r, --recursive       Delete directories and their contents recursively (This option is needed to delete directories)
    -y, --yes             Skip confirmation prompt and proceed with deletion
    --debug               Enable debug output with deletion details
    --dryrun              Show what would be deleted without actually deleting
    --quiet               Suppress output of operations performed
    --only-show-errors    Only errors and warnings are displayed. All other output is suppressed

.. code-block:: text
  :caption: Delete a single file

  $ msc rm msc://profile/foo/file.txt
  This will delete the file: msc://profile/foo/file.txt
  Are you sure you want to continue? (y/N): y
  Deleting: msc://profile/foo/file.txt
  Successfully deleted: msc://profile/foo/file.txt

.. code-block:: text
  :caption: Delete files in dryrun mode

  $ msc rm --dryrun --recursive msc://profile/foo
  
  Files that would be deleted:
    msc://profile/foo/data-5MB.bin
    msc://profile/foo/model.pt

  Total: 2 file(s)

.. code-block:: text
  :caption: Delete directory recursively

  $ msc rm --recursive msc://profile/foo
  This will delete everything under the path: msc://profile/foo (recursively)
  Are you sure you want to continue? (y/N): y
  Deleting: msc://profile/foo
  Successfully deleted: msc://profile/foo


********
msc sync
********

The ``msc sync`` command synchronizes files between storage locations. It can be used to upload files from the filesystem to object storage, download files from object storage to the filesystem, or transfer files between different object storage locations.

The sync operation compares files between source and target locations using metadata (etag, size, modification time) to determine if files need to be copied. Files are processed in parallel using multiple worker processes and threads for optimal performance.

Automatic sync excludes files inside dot-prefixed POSIX directories ending in
``.msc-dl`` from copying and unmatched-file deletion, regardless of hidden-file
settings or download-state metadata. Explicit ``source_files`` bypass the copying
exclusion, subject to normal sync settings. Filtering checks path names, not symlink
targets; ordinary listing is unchanged. See :doc:`/user_guide/rust` for resumable
downloads.

.. code-block:: shell
  :caption: Basic sync usage

  $ msc sync msc://profile/data/ --target-url /path/to/local/dataset/

Upload files from the filesystem to object storage:

.. code-block:: shell

  $ msc sync /path/to/dataset --target-url msc://profile/prefix

Download files from object storage to the filesystem:

.. code-block:: shell

  $ msc sync msc://profile/prefix --target-url /path/to/dataset

Transfer files between different object storage locations:

.. code-block:: shell

  $ msc sync msc://profile1/prefix --target-url msc://profile2/prefix

Include and exclude files:

.. code-block:: shell

  $ msc sync msc://profile/prefix --target-url /path/to/dataset --include "*.txt" --exclude "*.bin"

Sync with cleanup (removes files in target not in source):

.. code-block:: shell

  $ msc sync msc://source-profile/data --target-url msc://target-profile/data --delete-unmatched-files

When ``--include`` or ``--exclude`` patterns are given, ``--delete-unmatched-files`` only deletes target files that the patterns include. Target files that the patterns exclude are kept.

By default, a copy-only sync can skip a POSIX source subdirectory that MSC lacks permission to list.
MSC logs the error and keeps copying files it finds elsewhere in the source.
Use ``--fail-fast`` to stop on listing errors that MSC would otherwise skip. Copies already queued can still finish.

With ``--delete-unmatched-files``, MSC must finish listing the source successfully before deleting any target files.
An unreadable subdirectory in the POSIX source stops the sync before any target deletions.
On a POSIX target, if the source contains ``a/new.txt`` and the target already has a file named ``a``, MSC deletes that file first so it can create the directory.
MSC removes other unmatched target files after the copies succeed.

Dry runs follow the same listing rules when building the lists of files to copy and delete.

The sync operation uses a parallel processing architecture with producer/consumer threads and multiple worker processes to maximize throughput. It efficiently compares files using metadata and only transfers files that have changed or are missing.

For large files, the sync operation uses temporary files to avoid loading entire files into memory. Smaller files are transferred directly in memory for better performance.

In local execution mode, an interactive terminal shows the configured description, progress bar, and percentage on the first line. The bar itself is capped at 20 character cells and shrinks in narrow terminals rather than stretching across the screen. The second line shows completed files, active files, the combined receive/send network rate, and total elapsed time. The description is used as supplied (``Syncing`` by default), and the rate is displayed directly without an additional label. MSC samples the main process and this sync's worker processes approximately once per second in the background, so the rate can update while a large file is still transferring and the completed-file count stays unchanged. Traffic from other processes on a shared host is excluded. The rate includes listing requests, protocol traffic, retries, and other network activity within the monitored processes; it does not measure bytes successfully synchronized. A remote-to-remote copy includes both downloading and uploading bytes. Local filesystem copies may generate no network traffic.

The activity wording follows the sync direction: ``downloaded / downloading`` for downloads, ``uploaded / uploading`` for uploads, and ``copied / copying`` for local copies. Object-storage-to-object-storage syncs use ``transferred / transferring``. The details header follows the same direction: ``Currently downloading`` for object storage to POSIX, ``Currently uploading`` for POSIX to object storage, and ``Currently transferring`` between object stores. Syncs that also delete unmatched files use ``completed`` for the completed-file count while retaining the direction-specific activity wording. The configured description remains unchanged.

The active-file count measures files whose transfer calls are executing, including retries inside those calls. It excludes files waiting in a batch or for a concurrency slot, metadata lookups, skipped files, deletions, and metadata registration. A multipart transfer counts as one file. Worker processes publish bounded snapshots approximately once per second; short transfers may start and finish between snapshots. A failed attempt leaves the active set before a batch-level retry starts. Older custom clients and providers that do not accept transfer callbacks remain supported, but their batch transfers do not contribute active-file details. Recursive deletion retains item progress without a transfer table.

Local syncs automatically show a table of up to five active files in an interactive terminal:

.. code-block:: shell

  $ msc sync msc://source-profile/data --target-url /path/to/dataset
  Syncing  [████████▍░░░░░░░░░░░] 42%
  420/1000 files downloaded · 24 downloading · 25.0 MB/s · elapsed 01:23

  Currently downloading                     Elapsed
  .../shard-000184.tar                         01:12
  .../shard-000207.tar                         00:48
  .../shard-000018.tar                         00:32
  .../shard-000215.tar                         00:19
  .../shard-000236.tar                         00:08
  + 19 more downloading

The file rows are status lines, not per-file progress bars. They show the five oldest active transfers, remain in start-time order, and are replaced as files finish. The table's ``Elapsed`` column is right-aligned and measures time since the current transfer attempt started, not time since the last byte arrived. The entire file table, including the elapsed-time column, is capped at 60 character cells and shrinks further in narrow terminals. Long paths are shortened to fit that width, preserving the filename where possible. The table has a fixed maximum of five file rows plus a header and a remaining-file count, regardless of concurrency, and refreshes approximately once per second. It is cleared on completion or interruption; the two summary lines remain. Narrow terminals use shorter summary labels. Redirected output and terminals with ``TERM=dumb`` retain a single summary progress bar without table rows or cursor positioning. MSC warning and retry logs appear above the progress display. No per-file percentages, transfer rates, or ETAs are calculated.

On macOS, sampling uses one persistent ``nettop`` process. On Linux, it uses ``pyroute2`` to read TCP socket counters and associates them with the monitored processes through ``/proc/<pid>/fd``. Linux sampling covers TCP traffic, excludes UDP and RDMA data paths, and may miss connections that open and close between samples. Sampling typically needs no elevated privileges for MSC's own processes, but system security policies can prevent access. Until a rate is available, the display shows ``--B/s``; if sampling fails or the platform is unsupported, it shows ``network unavailable`` and synchronization continues, including active file reporting. Ray and dryrun modes do not display network rates or active files. Set ``MSC_SUPPRESS_PROGRESS_BAR`` or ``TQDM_DISABLE=1`` to hide the entire progress display and disable network sampling and file activity reporting.

Press ``Ctrl+C`` to cancel a local sync. MSC stops its worker processes and network sampler, removes temporary files staged by stopped worker processes, closes the progress bar, and exits with status 130 without waiting for in-flight transfer thread pools. Interrupted syncs do not perform the final metadata commit; files already transferred are not rolled back. With a single worker process, transfer threads manage their own staging directories, and an immediate CLI exit can leave temporary files from unfinished remote-to-remote transfers.

.. note::
   The sync operation automatically handles metadata updates for the target storage client.

Dryrun Mode
===========

Use ``--dryrun`` to see what would be synced without actually copying or deleting any files. The results are written to JSONL files on disk:

.. code-block:: shell

  $ msc sync msc://source-profile/data --target-url msc://target-profile/data --dryrun

.. code-block:: text
  :caption: Example dryrun output

  Sync dryrun statistics:
    Work units: 1045
    Files added: 42
    Files deleted: 0
    Bytes added: 1073741824
    Bytes deleted: 0
    Time elapsed: 4.27s
    Files to add: /tmp/msc_dryrun_abc123/files_to_add.jsonl
    Files to delete: /tmp/msc_dryrun_abc123/files_to_delete.jsonl

Use ``--dryrun-output-path`` to control where the JSONL files are written:

.. code-block:: shell

  $ msc sync msc://source-profile/data --target-url msc://target-profile/data --dryrun --dryrun-output-path /tmp/my_dryrun

Each JSONL file contains one JSON object per line with ``ObjectMetadata`` fields (``key``, ``content_length``, ``last_modified``, etc.), and can be inspected with standard tools like ``jq``:

.. code-block:: shell

  $ head -1 /tmp/my_dryrun/files_to_add.jsonl | jq .
  {
    "key": "data/train/image_000001.jpg",
    "content_length": 102400,
    "last_modified": "2025-01-15T08:30:00.000000Z",
    "type": "file"
  }

.. _msc-sync-symlink-handling:

Symlink Handling
================

The ``--symlink-handling`` option controls how symbolic links in the source are handled during a sync. Five modes are supported:

* ``follow`` (default) — Internal symlinks are transparently dereferenced and the target's bytes are copied. External symlinks (targets outside the source ``base_path``) are skipped.
* ``follow_strict`` — Same as ``follow`` for internal symlinks, but raises an error on external symlinks.
* ``skip`` — Symlinks (both file and directory symlinks) are excluded from the sync.
* ``preserve`` — Internal symlinks are recreated on the target instead of being dereferenced. External symlinks are skipped. Required for round-trip fidelity (e.g., upload to object storage, then download, and recover the original layout including internal symlinks).
* ``preserve_strict`` — Same as ``preserve`` for internal symlinks, but raises an error on external symlinks.

.. code-block:: shell
  :caption: Preserve symlinks when uploading to object storage

  $ msc sync /path/to/dataset --target-url msc://profile/prefix --symlink-handling preserve

.. code-block:: shell
  :caption: Exclude all symlinks from the sync

  $ msc sync /path/to/dataset --target-url msc://profile/prefix --symlink-handling skip

.. note::

  External-target and broken-symlink checks apply only to POSIX file providers. Object-storage providers ignore ``--symlink-handling``.

  Symlink targets pointing outside the source's ``base_path`` are skipped in ``follow`` and ``preserve`` mode. Use ``follow_strict`` or ``preserve_strict`` to fail instead, or ``skip`` to ignore all symlinks.

  Broken symlinks (missing target) raise an error in ``follow``, ``follow_strict``, ``preserve``, and ``preserve_strict`` mode; use ``skip`` to ignore them.

See :doc:`/user_guide/concepts` and the storage provider documentation for the data model details and backend-specific representation of symlinks.

.. _msc-sync-replicas-cli:

Sync Replicas
=============

If the source profile has replicas configured, the sync operation will copy the data to all the replicas by default without requiring the ``--target-url`` option. Please refer to :doc:`/user_guide/replicas` for the configuration details.

.. code-block:: shell
  :caption: Sync to all replicas
  
  $ msc sync msc://source-profile/data

You can also sync to specific replicas instead of all replicas by using the ``--replica-indices`` option. Replica indices start from 0.

.. code-block:: shell
  :caption: Sync to specific replicas

  $ msc sync msc://source-profile/data --replica-indices "0,1"

Fine-tuning Parallelism
=======================

MSC determines parallelism based on your system's CPU count and storage providers, but you can fine-tune it using environment variables.

For local syncs involving a Python remote storage provider, including S3 without RustClient, the default number of worker processes is ``min(8, CPU_count)``. Each process runs ``max(1, CPU_count // processes // 16)`` sync threads by default. Each sync thread handles one batch with up to 16 concurrent file transfers, so an 8-process sync defaults to 128 concurrent file transfers on hosts with 8 to 128 available CPUs. This accounts for batch parallelism without multiplying the previous file concurrency by 16.

When both clients use RustClient or POSIX storage, local sync instead defaults to one process with eight sync threads. Ray execution retains its default of eight sync threads per worker process. Calls that calculate parallelism without storage clients, such as manifest generation, retain the default of ``max(16, CPU_count // processes)`` threads per process.

An explicit ``MSC_NUM_THREADS_PER_PROCESS`` overrides the calculated thread default. This controls sync threads, not individual file transfers: each thread can start up to 16 file transfers, and multipart transfers add further concurrency. These defaults do not impose a total memory limit. Use fewer threads and processes when syncing large objects on hosts with limited memory.

.. code-block:: shell
   :caption: Environment variables for parallelism

   # Set number of worker processes (default: min(8, CPU_count))
   $ export MSC_NUM_PROCESSES=4

   # Override threads per process (sync defaults depend on storage providers)
   $ export MSC_NUM_THREADS_PER_PROCESS=8

   # Disable parallel source/target listing during sync
   $ export MSC_SYNC_DISABLE_PARALLEL_LISTING=true

   # Run sync with custom parallelism
   $ msc sync msc://source-profile/data --target-url msc://target-profile/data

.. note::
  MSC uses a **producer-consumer pattern** with **multiprocessing** and **multithreading** to maximize throughput:

  1. **Producer Thread**: Compares source and target files, queues sync operations
  2. **Worker Processes**: Multiple processes handle file transfers (multiprocessing bypasses Python's GIL)
  3. **Worker Threads**: Each process spawns multiple threads for concurrent I/O operations
  4. **Consumer Thread**: Collects results and updates progress


Ray Integration
===============

MSC provides integration with `Ray <https://ray.io/>`_ for distributed computing capabilities, enabling you to scale sync operations across multiple machines in a cluster. This is particularly useful for large-scale data transfers that require significant computational resources.

**Prerequisites:**
   - Ray must be installed: ``pip install "multi-storage-client[ray]"``
   - A Ray cluster must be running and accessible

**Benefits of Ray Integration:**
   - **Distributed Processing:** Scale sync operations across multiple machines
   - **Fault Tolerance:** Ray provides automatic task retry and failure recovery
   - **Resource Management:** Efficient utilization of cluster resources
   - **Scalability:** Handle larger datasets by distributing work across nodes

**Usage:**

To use Ray for distributed sync operations, specify the Ray cluster address using the ``--ray-cluster`` option:

.. code-block:: shell
   :caption: Sync with Ray cluster

   # Start a local Ray cluster
   $ ray start --head --port=6379

   # Connect to a local Ray cluster
   $ msc sync msc://source-profile/data --ray-cluster 127.0.0.1:6379 --target-url msc://target-profile/data
