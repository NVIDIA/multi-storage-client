#########
Manifests
#########

A manifest is a file (or group of files) describing the objects in a dataset, such as names, sizes, last-modified timestamps, and custom metadata tags. Manifests are optional but can greatly accelerate object listing and metadata retrieval for large datasets in object stores.

A common approach is to prepare a manifest that includes metadata (e.g. object/file paths, sizes, custom tags) to speed up data loading and parallel processing of very large datasets. By reading a manifest, MSC can quickly discover (list) or filter (glob) objects without having to iterate over every object in the bucket or prefix.

***************
Manifest Format
***************

MSC uses a JSON **manifest index** that references zero or more **manifest parts**. The index declares the manifest version, specifies the part format (JSONL or Parquet), and lists the path to each part.

When you commit the deletion of the last file, MSC writes an index with ``"parts": []`` and no new part files. Readers that load the latest manifest see an empty dataset.

MSC supports two formats for manifest parts.

* **JSON Lines (JSONL)** format (``.jsonl``): Each line is a separate object's metadata. JSONL is more scalable than a single JSON array for large manifests because each line can be processed incrementally, avoiding excessive memory usage.
* **Parquet** format (``.parquet``): A columnar storage format that provides efficient compression and faster read performance for large datasets. Requires the ``pyarrow`` package.

.. code-block:: json
   :caption: Example Main Manifest (JSON)

   {
     "version": "1.0",
     "format": "jsonl",
     "parts": [
       {
         "path": "parts/msc_manifest_part000001.jsonl"
       },
       {
         "path": "parts/msc_manifest_part000002.jsonl"
       }
     ]
   }

.. code-block:: json
   :caption: Example Parts Manifest (JSONL)

   {
     "key": "train/cat-pic001.jpg",
     "size_bytes": 1048576,
     "last_modified": "2024-09-05T15:45:00Z"
   }
   {
     "key": "train/cat-pic002.jpg",
     "size_bytes": 2097152,
     "last_modified": "2024-09-05T15:46:00Z"
   }

Manifest Storage Organization
=============================

This example demonstrates how manifests are organized. Here, we assume that manifests are stored alongside the data in the same bucket. However, this is not strictly required, as MSC also supports placing manifests in a different location.

.. code-block:: text

   s3://bucketA/
       └── .msc_manifests/
           ├── 2024-09-06T14:55:29Z/
           │   ├── msc_manifest_index.json                   # Main manifest file
           │   └── parts/
           │       ├── msc_manifest_part000001.jsonl         # Split part of the manifest
           │       ├── msc_manifest_part000002.jsonl
           │       └── msc_manifest_part000003.jsonl
           └── 2024-10-01T10:21:42Z/                         # New version of the manifest
               ├── msc_manifest_index.json
               └── parts/
                   ├── msc_manifest_part000001.jsonl
                   ├── msc_manifest_part000002.jsonl
                   └── msc_manifest_part000003.jsonl

Writing and Using Manifests Programmatically
============================================

MSC provides a :py:class:`multistorageclient.providers.ManifestMetadataProvider` to read from and write to manifests, and a :py:class:`multistorageclient.generators.ManifestMetadataGenerator` to generate the manifests. When manifests are configured as a “metadata provider,” MSC can utilize them for efficient object metadata retrieval.

Directory metadata is available when the manifest contains files below that directory, including the profile root (``""`` or ``"/"``).
Calling ``get_object_metadata(..., include_pending=True)`` includes uncommitted additions and overwrites and excludes pending removals.
Registering and converting object metadata preserves its storage class and symlink target. These fields also survive committing and reloading JSONL manifests.

Manifest loading accepts both Python ``bytes`` and Rust buffers. The JSON index is decoded
directly from the buffer, so manifests can be read with the Rust client enabled.

If writing a manifest part or index fails, the provider keeps the previous committed view and all pending changes.
With S3, OCI and Google Cloud Storage, that holds until the commit is made (see `Concurrent Writers`_).
To retry without restaging the changes, call ``client.commit_metadata()`` on the same client.
If you use the provider directly, call ``commit_updates()`` on the same provider.

Concurrent Writers
------------------

With S3, OCI and Google Cloud Storage manifest storage, committing uses create-only writes, so writers that commit at
the same time do not silently lose each other's changes. **Every other storage provider is for a single writer only**: if two
writers commit, one of them can lose its changes without an error. That includes ``gcs_s3``, ``ais_s3`` and ``s8k``.

If another writer committed since this one loaded the manifest, ``commit_metadata`` raises
``PreconditionFailedError``. The changes stay pending, and the client now shows the newest manifest. Calling
``commit_metadata`` again applies the pending changes to it, also to files that both writers changed. If ``allow_overwrites``
is ``false``, it raises ``FileExistsError`` instead of replacing another writer's file. That error names the additions it
drops; the other changes stay pending for the next ``commit_metadata``.

To have the provider apply the changes to the newest manifest by itself, set ``retry_on_conflict``. It still raises
``PreconditionFailedError`` if both writers changed the same file in different ways. After 16 failed attempts, it raises that error too.

.. code-block:: yaml
   :caption: Several writers that change different files.

   metadata_provider:
     type: manifest
     options:
       manifest_path: my-dataset
       writable: true
       retry_on_conflict: true

With ``autocommit`` and several writers, set it too, so that changes to different files are not reported as errors. Any
error still stops the periodic commits, and one at exit can lose the changes.

Each commit creates a small record, ``.msc_manifests/msc_manifest_commit_<hash>.json``, and then writes the manifest.
The commit is made once the record exists. If writing the manifest index then fails, ``commit_metadata`` still raises, but
the changes are no longer pending: they become visible when the same writer commits again or when another writer next
tries to commit changes.

To roll back, publish the older manifest as a new version. Do not delete newer manifests or records: the next commit would
restore them or fail. The older manifest's objects must still be there, unchanged.

.. code-block:: python

   older = ManifestMetadataProvider(storage_provider, "my-dataset/.msc_manifests/<version>/msc_manifest_index.json")
   newest = ManifestMetadataProvider(storage_provider, "my-dataset", writable=True, allow_overwrites=True)
   for entry in newest.list_objects(""):
       newest.remove_file(entry.key)
   for entry in older.list_objects(""):
       newest.add_file(entry.key, entry)
   newest.commit_updates()

If this raises an error, run all of it again. Only calling ``commit_updates`` again would keep what others committed.

Limits:

* Only the manifest is protected: writers that upload different data to the same object path still overwrite each
  other's object.
* Writers that run an earlier release, or that reach the same storage through another provider such as ``gcs_s3``,
  create no records. Upgrade all writers of a manifest together and let them use the same provider.
* With an S3-compatible service that ignores or does not support ``If-None-Match``, use a single writer.
* On S3, writers need ``s3:ListBucket``. Without it, S3 answers 403 instead of 404 for a record that does not exist, and
  the commit fails with ``PermissionError``.
* A failed or interrupted commit can leave an unused manifest part behind.

Generating Manifests
--------------------

Using the :py:class:`multistorageclient.generators.ManifestMetadataGenerator` is straightforward. For example:

.. code-block:: python
   :linenos:

   from multistorageclient import StorageClient
   from multistorageclient.generators import ManifestMetadataGenerator
   from multistorageclient.providers.manifest_formats import ManifestFormat

   # Suppose we have two clients:
   # data_storage_client: Reads the data files we want to include in the manifest.
   # manifest_storage_client: Writes the manifest to the desired path (bucket/folder).

   # Generate a JSONL manifest (default)
   ManifestMetadataGenerator.generate_and_write_manifest(
       data_storage_client=data_storage_client,
       manifest_storage_client=manifest_storage_client
   )

   # Generate a Parquet manifest (requires pyarrow)
   ManifestMetadataGenerator.generate_and_write_manifest(
       data_storage_client=data_storage_client,
       manifest_storage_client=manifest_storage_client,
       manifest_format=ManifestFormat.PARQUET
   )


To use Parquet format, install the ``pyarrow`` package:

.. code-block:: bash

   pip install multi-storage-client[parquet]

Referencing Manifests in Configuration
--------------------------------------

When you set a profile's ``metadata_provider`` to ``type: manifest``, you must also provide the ``manifest_path`` option, which refers to manifest path relative to the storage profile's ``base_path``.

You can also specify the ``manifest_format`` option to control the format used when writing new manifests (defaults to ``jsonl``):

.. code-block:: yaml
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
           manifest_format: parquet  # Optional: jsonl (default) or parquet

You can also store manifests in a **different** profile than your data. In that case, the ``metadata_provider`` will refer to storage profile using the ``storage_provider_profile`` option. Here's an example:

.. code-block:: yaml
   :linenos:

   profiles:
     my-manifest-profile:
       storage_provider:
         type: s3
         options:
           base_path: manifest-bucket

     my-profile:
       storage_provider:
         type: s3
         options:
           base_path: my-bucket
       metadata_provider:
         type: manifest
         options:
           # Refer to the storage profile for the manifests
           storage_provider_profile: my-manifest-profile
           # The real path of manifests in this will be manifest-bucket/.msc_manifests
           manifest_path: .msc_manifests

Once configured, MSC automatically uses the manifests to speed up listing or retrieving metadata for objects whenever you perform MSC operations on that profile.
