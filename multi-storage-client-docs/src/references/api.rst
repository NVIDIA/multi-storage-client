#############
API Reference
#############

**************
Storage Client
**************

Main Facade
===========

``StorageClient.open()`` accepts the keyword-only arguments ``errors`` and
``newline`` in text mode. They control encoding and decoding errors and line
ending translation, respectively. Passing either option with a non-``None``
value in binary mode raises ``ValueError``.

``StorageClient.download_file(remote_path, local_path, metadata=None)`` accepts
metadata returned by ``info`` for the same object. Metadata-provider and replica
routes retain their own metadata handling. Custom client implementations and
``download_file`` overrides must accept the optional ``metadata`` argument.

``StorageClient.sync_from()`` and ``multistorageclient.sync()`` accept
``fail_fast=False``. Set it to ``True`` to raise recoverable POSIX source
listing errors. Syncs that delete unmatched files always use strict source
enumeration.

.. autoclass:: multistorageclient.StorageClient
   :members:
   :undoc-members:
   :show-inheritance:

Client Implementations
======================

.. autoclass:: multistorageclient.client.single.SingleStorageClient
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: writable_replicas

.. py:attribute:: multistorageclient.client.single.SingleStorageClient.writable_replicas

   Writable replica storage clients, sorted by read priority.

.. autoclass:: multistorageclient.client.composite.CompositeStorageClient
   :members:
   :undoc-members:
   :show-inheritance:

Configuration
=============

.. autoclass:: multistorageclient.StorageClientConfig
   :members:

URL resolution
==============

.. autoclass:: multistorageclient.references.URLResolver
   :members:

.. autoclass:: multistorageclient.references.ParsedReference

.. autoclass:: multistorageclient.references.BoundProfile

*******
Pathlib
*******

.. automodule:: multistorageclient.pathlib
   :members:
   :undoc-members:

*********
Shortcuts
*********

.. automodule:: multistorageclient.shortcuts
   :members:
   :undoc-members:

*****
Types
*****

``ObjectMetadata.replace(**changes) -> Self`` preserves the concrete metadata
subclass in both its return annotation and the returned shallow copy.

.. automodule:: multistorageclient.types
   :members:
   :undoc-members:

*********
Providers
*********

The POSIX provider's ``list_objects()`` and ``list_objects_recursive()`` methods accept
``fail_fast``. Set it to ``True`` to raise errors that the listing could otherwise skip.
Errors that prevent the listing from continuing can raise in either mode.

.. automodule:: multistorageclient.providers.posix_file
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.manifest_metadata
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.ais
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.ais_s3
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.spiffe
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.azure
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.gcs
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.gcs_s3
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.oci
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.s3
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.s3_cuobject
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.s8k
   :members:
   :undoc-members:

.. automodule:: multistorageclient.providers.huggingface
   :members:
   :undoc-members:

********************
Signed URL Providers
********************

.. automodule:: multistorageclient.signers
   :members:
   :undoc-members:

*********
Telemetry
*********

.. autoclass:: multistorageclient.telemetry.Telemetry

.. autoclass:: multistorageclient.telemetry.TelemetryManager

.. automodule:: multistorageclient.telemetry
   :members: TelemetryMode, init
   :undoc-members:

Attributes
==========

.. automodule:: multistorageclient.telemetry.attributes.base
   :members: AttributesProvider
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.environment_variables
   :members:
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.host
   :members:
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.msc_config
   :members:
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.process
   :members:
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.static
   :members:
   :undoc-members:

.. automodule:: multistorageclient.telemetry.attributes.thread
   :members:
   :undoc-members:

Metrics
=======

Readers
-------

.. automodule:: multistorageclient.telemetry.metrics.readers.diperiodic_exporting
   :members:
   :undoc-members:

**********
Generators
**********

.. automodule:: multistorageclient.generators
   :members:
   :undoc-members:

**********************
Higher-Level Libraries
**********************

fsspec
======

.. automodule:: multistorageclient.contrib.async_fs
   :members:
   :undoc-members:

Hydra
=====

.. automodule:: multistorageclient.contrib.hydra
   :members:
   :undoc-members:

NumPy
=====

.. automodule:: multistorageclient.contrib.numpy
   :members:
   :undoc-members:

PyTorch
=======

.. automodule:: multistorageclient.contrib.torch
   :members:
   :undoc-members:
