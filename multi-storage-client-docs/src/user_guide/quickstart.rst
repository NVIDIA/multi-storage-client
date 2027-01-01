##########
Quickstart
##########

*************
Configuration
*************

The MSC can be used without any configuration to access POSIX paths. When no configuration is provided, it uses a reserved profile that enables basic file system operations:

.. code-block:: python

   # Using full imports
   from multistorageclient import StorageClient, StorageClientConfig

   # Create a client with default POSIX profile
   client = StorageClient(StorageClientConfig.from_file())

   # Access local files
   client.read("/path/to/file.txt")

   # Using msc shortcut
   import multistorageclient as msc

   # Access local files
   with msc.open("/path/to/file.txt", "r") as f:
       print(f.read())

On POSIX paths, ``msc.open()`` and ``client.open()`` use atomic writes by default in
``"w"`` and ``"wb"`` modes. Each writer uses a separate temporary file in the
destination directory. If writers overlap, the last successful rename on close
determines the file's contents. Calling ``discard()`` cancels only that writer's changes.

For more advanced usage, you'll want to create an MSC configuration. This configuration defines profiles which define
:term:`provider` configurations for different storage backends like S3, GCS, etc.

.. note::
   When using POSIX paths, only absolute paths (starting with "/") are supported.

.. _file-based:

File-Based
==========

File-based configurations can be written in YAML or JSON format. The MSC will search for configuration files in the following locations (in order):

#. Path specified by ``MSC_CONFIG`` environment variable
#. ``${XDG_CONFIG_HOME}/msc/config.yaml`` or ``${XDG_CONFIG_HOME}/msc/config.json``
#. ``${HOME}/.msc_config.yaml`` or ``${HOME}/.msc_config.json``
#. ``${HOME}/.config/msc/config.yaml`` or ``${HOME}/.config/msc/config.json``
#. ``${XDG_CONFIG_DIRS:-/etc/xdg}/msc/config.yaml`` or ``${XDG_CONFIG_DIRS:-/etc/xdg}/msc/config.json``
#. ``/etc/msc_config.yaml`` or ``/etc/msc_config.json``

You can explicitly specify a configuration file by setting the ``MSC_CONFIG`` environment variable:

.. code-block:: bash

   export MSC_CONFIG=/path/to/my/config.yaml

.. code-block:: yaml
   :caption: YAML-based configuration.
   :linenos:

   profiles:
     my-profile:
       storage_provider:
         type: s3
         options:
           base_path: my-bucket
       metadata_provider:
         type: manifest
         options:
           manifest_path: .msc_manifests

.. code-block:: json
   :caption: JSON-based configuration.
   :linenos:

   {
     "profiles": {
       "my-profile": {
         "storage_provider": {
           "type": "s3",
           "options": {
             "base_path": "my-bucket"
           }
         },
         "metadata_provider": {
           "type": "manifest",
           "options": {
             "manifest_path": ".msc_manifests"
           }
         }
       }
     }
   }

Each profile object configures the providers and options for a storage client. The schema includes provider types, options, and optional provider bundles.

See :doc:`/references/configuration` for the complete configuration schema.

Refreshing AIStore credentials
================================

The Python AIStore provider supports expiring bearer credentials from custom
credential providers. When the initial credentials include an ``expiration``,
it calls ``refresh_credentials()`` before ``get_credentials()`` for each HTTP
request so the provider can renew the token when needed. The AIStore SDK client
is reused. Credential refresh errors fail the request; credentials without an expiration keep their existing
static-token behavior.

Writes with attributes and symlink creation use separate content and metadata
requests. A refresh failure on the metadata request can leave uploaded content
without the requested attributes, or a zero-byte object without its
``msc-symlink-target`` marker. A raised ``RuntimeError`` does not imply rollback.

After credentials recover, acquire an application-level lock respected by all
writers to that key, or stop those writers, before inspecting or repairing it.
Use the AIStore SDK object's ``head()`` to inspect custom metadata and size, and
compare its checksum or downloaded content with the intended write. For a
symlink, also check ``msc-symlink-target`` against the intended relative target.
Retry the original operation only while holding exclusive access and after
establishing that the object belongs to the failed write. If ownership is
uncertain or another writer has changed it, leave it untouched and reconcile
with that writer. MSC's AIStore provider does not support conditional PUT or
DELETE for this recovery; an ETag check alone cannot prevent a concurrent change.

Workload identity authentication
================================

For AIStore workloads using a SPIFFE Workload API, install
``multi-storage-client[aistore,spiffe]`` and configure the
``SPIFFETokenExchangeCredentials`` credential provider. It fetches a JWT-SVID,
exchanges it for a service token, and renews it on demand before expiry. AIStore
clients refresh expiring credentials on each request, including clients reused by
shortcuts.
Set the exchange endpoint, its SPIFFE audience, and the target service audience
as shown in :doc:`/references/configuration`. Keep certificate verification enabled.

Dictionary-Based
================

.. note::

   This option can only be used if you create :py:class:`multistorageclient.StorageClient` instances directly.
   See :ref:`operations` for the different ways to interact with MSC.

Dictionary-based configurations use Python dictionaries with :py:meth:`multistorageclient.StorageClientConfig.from_dict`.

The schema is the same as file-based configurations.

.. code-block:: python
   :linenos:

   from multistorageclient import StorageClient, StorageClientConfig

   config = StorageClientConfig.from_dict(
       config_dict={
           "profiles": {
               "my-profile": {
                   "storage_provider": {
                       "type": "s3",
                       "options": {
                           "base_path": "my-bucket"
                       }
                   }
               }
           }
       },
       profile="my-profile",
   )

   client = StorageClient(config=config)

Reading a catalog revision
==========================

For a training run with a fixed input, configure the dataset in a named profile and use
``msc://training/shards/0001.tar`` throughout the script. For applications that receive
different dataset URLs at runtime, install the catalog integration and register its
:ref:`URL resolver <url-resolvers>` once.

In this example the integration owns the ``catalog://`` scheme and the meaning of
``latest``. Resolve it once at the start of the job. Use the returned client for sibling
files and send its pinned URL to workers that have the same catalog integration.

.. code-block:: python

   import multistorageclient as msc

   client, root = msc.resolve_storage_client("catalog://research/images/latest/files/")
   for item in client.list(root):
       file_url = client.url(item.key)
       # A worker can later open this exact revision with msc.open(file_url, "rb").

Catalog references expose a read-only stream. Pass the stream to libraries that accept
file objects. This example reads a NumPy array.

.. code-block:: python

   import numpy as np

   with client.open("arrays/input.npy", "rb") as stream:
       array = np.load(stream)

Opening a remote catalog file again fetches it through the storage provider.
For objects larger than ``memory_load_limit`` (512 MiB by default), use
``"rb"`` for seekable range reads. To read a large text file line by line,
work offline, or use NumPy memory mapping, download a copy with
``client.download_file(key, local_path)``. Catalog references reject backing-path
exports through ``get_posix_path()``, ``as_posix()``, and ``resolve_filesystem_path()``.

When both the catalog source and the sync destination use POSIX storage, MSC
replaces each destination file after the copy succeeds. A failed copy preserves
the previous file, and other hard links keep their original contents.

Rclone-Based
============

MSC also supports using an rclone configuration file as the source for MSC profiles. This is particularly useful if you already have an rclone configuration file and want to leverage the same profiles for MSC.

In an rclone configuration file, profiles are defined as INI sections, and the keys follow rclone's naming conventions. MSC will parse these files to create the corresponding provider configurations.

.. code-block:: INI
   :caption: Rclone-based configuration.
   :linenos:

   [my-profile]
   type = s3
   base_path = my-bucket
   access_key_id = my-access-key-id
   secret_key_id = my-secret-key-id
   endpoint = https://my-endpoint
   region = us-east-1

MSC checks for rclone-based configurations with the following priority:

#. The same directory as the ``rclone`` executable (if found on ``PATH``).
#. ``${XDG_CONFIG_HOME}/rclone/rclone.conf`` (if ``XDG_CONFIG_HOME`` is set).
#. ``/etc/rclone.conf``
#. ``~/.config/rclone/rclone.conf``
#. ``~/.rclone.conf``

.. note::

   MSC :ref:`file-based` configuration uses different configuration keys than rclone. For example, MSC uses ``endpoint_url`` for :py:class:`multistorageclient.providers.s3.S3StorageProvider` but rclone expects ``endpoint``. MSC aligns with rclone defaults so that if you have a rclone configuration, you can use it with MSC without any modifications on existing keys.

.. note::

   Rclone configuration primarily focus on storage access. Some MSC features such as caching and observability cannot be enabled with a rclone configuration. Therefore, MSC allows to use a rclone-based configuration for storage access alongside with a built-in :ref:`file-based` configuration for additional features. You can also use the built-in file-based configuration to add extra parameters to an individual profile such as ``metadata_provider``.

.. _operations:

**********************
Object/File Operations
**********************

There's 3 ways to interact with MSC:

* Shortcut functions in the :py:mod:`multistorageclient` module.
* The :py:class:`multistorageclient.StorageClient` class.
* :doc:`/user_guide/libraries`.

Shortcuts
=========

Shortcuts automatically create and manage :py:class:`multistorageclient.StorageClient` instances for you.
They only support file-based configuration.

.. code-block:: python
   :linenos:

   import multistorageclient as msc

   # Create a client for the data-s3-iad profile and open a file.
   file = msc.open(url="msc://data-s3-iad/animal-photos/giant-panda.png")

   # Reuse the client for the data-s3-iad profile and download a file.
   msc.download_file(
       url="msc://data-s3-iad/animal-photos/red-panda.png",
       local_path="/tmp/animal-photos/red-panda.png"
   )

Shortcuts use ``msc://{profile name}/{file/object path relative to the storage provider's base path}``
URLs for file/object paths.
Repeated slashes in the object path are normalized, so ``msc://profile/path//to/object.bin``
is resolved as ``msc://profile/path/to/object.bin``.

See :py:mod:`multistorageclient` for all shortcut methods.

Recursive deletion with ``msc.delete(url, recursive=True)`` includes hidden files
such as ``.metadata`` and files inside hidden directories. POSIX
profiles without a metadata provider remove symlinks and do not follow them, so
files outside the directory are kept. Replicas can hold copies of the files behind
a symlink. These copies are deleted from writable replicas.

Google Cloud Storage uploads and downloads using ``io.StringIO`` encode and
decode UTF-8, including multipart transfers, independently of the system locale.

When a Python-backed S3 download stages data in a temporary file, MSC attempts
to remove that file if the transfer or final rename fails. Cleanup failures
are logged without replacing the original error. An existing destination is
replaced only after the staged download succeeds.

Cloud listings translate provider errors when each page is fetched. A missing
bucket or container raises ``FileNotFoundError``, including when the failure
occurs after earlier results have already been yielded.

Clients
=======

There may be times when you want to create and manage clients by yourself for programmatic configuration or
manual lifecycle control instead of using shortcuts.

You can create :py:class:`multistorageclient.StorageClientConfig` and :py:class:`multistorageclient.StorageClient`
instances directly.

For direct-provider downloads, passing file information from ``client.info(path)``
as ``metadata`` to ``client.download_file`` avoids a repeated provider lookup.
Downloads routed through a configured metadata provider or replica retain their
own metadata handling, even when ``metadata`` is supplied. Otherwise, leave
``metadata`` unset; MSC fetches the information automatically.

.. code-block:: python
   :linenos:

   from multistorageclient import StorageClient, StorageClientConfig

   # Use a file-based configuration.
   config = StorageClientConfig.from_file(
       # Optional. See the API reference for more details.
       config_file_paths=[
           "path/to/msc_config.yaml",
           "path/to/msc_config.json"
       ],
       profile="my-profile"
   )

   # Use a dictionary-based configuration.
   config = StorageClientConfig.from_dict(
       config_dict={
           "profiles": {
               "my-profile": {
                   "storage_provider": {
                       "type": "s3",
                       "options": {
                           "base_path": "my-bucket"
                       }
                   }
               }
           }
       },
       profile="my-profile",
   )

   # Create a client
   client = StorageClient(config=config)

   # Open a file
   file = client.open("animal-photos/red-panda.png")

   # Recursively list files under a prefix.
   for obj in client.list_recursive(path="animal-photos/"):
       print(obj.key)

Clients use file/object paths relative to the storage provider's base path.

Syncing Files
=============

MSC supports concurrent copying of multiple files between different storage backends using the :py:meth:`multistorageclient.StorageClient.sync_from` method.

:py:meth:`multistorageclient.StorageClient.sync_from`
-----------------------------------------------------

Use :py:meth:`multistorageclient.StorageClient.sync_from` to copy files from one :py:class:`multistorageclient.StorageClient` to another. This is useful for duplicating data across storage backends or syncing environments (e.g., staging to production). This function uses multiple processes and threads to improve performance, which can be controlled by environment variables ``MSC_NUM_PROCESSES`` and ``MSC_NUM_THREADS_PER_PROCESS``.

In the default local mode, sync runs in the calling process when it uses one worker process, and it always does when each client uses either the Rust client or the POSIX file storage provider. Otherwise MSC starts its worker processes with the ``spawn`` method, so a script that syncs files must guard its entry point with ``if __name__ == "__main__":``, as the examples below do. As soon as a worker process exits unexpectedly, for example because the system killed it for running out of memory or it failed during startup, ``sync_from`` stops the other workers and raises :py:class:`multistorageclient.types.SyncError` listing each failed worker's process ID and exit code. Files copied before then stay at the target, and their metadata is committed unless ``commit_metadata=False``.

.. code-block:: python
   :linenos:

   from multistorageclient import StorageClient, StorageClientConfig

   if __name__ == "__main__":
       # Load two clients with different profiles
       src_config = StorageClientConfig.from_file(profile="staging-data")
       dst_config = StorageClientConfig.from_file(profile="prod-data")
       src_client = StorageClient(config=src_config)
       dst_client = StorageClient(config=dst_config)

       # Sync files in images/ from the staging bucket to the prod bucket
       dst_client.sync_from(
           source_client=src_client,
           source_path="images/",
           target_path="images/",
           delete_unmatched_files=False
       )

If ``delete_unmatched_files`` is ``True``, any files in the target not found in the source will be deleted

:py:meth:`multistorageclient.sync`
----------------------------------

The :py:meth:`multistorageclient.sync` shortcut provides a quick way to sync files using MSC URLs:

.. code-block:: python
   :linenos:

   import multistorageclient as msc

   if __name__ == "__main__":
       # Sync data from one profile to another
       msc.sync(
           source_url="msc://staging-data/images/",
           target_url="msc://prod-data/images/",
           delete_unmatched_files=True
       )
