############
Installation
############

MSC is vended as the ``multi-storage-client`` package on PyPI.

The base :term:`client` supports POSIX file systems by default, but there are extras for each :term:`storage service`
which provide the necessary package dependencies for its corresponding storage provider.

While MSC can be installed with minimal dependencies, we strongly recommend installing the ``observability-otel``
extra dependencies to enable observability features. Without observability dependencies, you will have limited visibility
into MSC's operations and performance, making it harder to debug issues and optimize your application.

.. code-block:: shell
   :caption: Install MSC with observability dependencies.

   pip install multi-storage-client[observability-otel]

.. code-block:: shell
   :caption: Install MSC with storage provider dependencies.

   # POSIX file systems.
   pip install multi-storage-client

   # NVIDIA AIStore.
   pip install "multi-storage-client[aistore]"

   # Azure Blob Storage.
   pip install "multi-storage-client[azure-storage-blob]"

   # AWS S3 and S3-compatible object stores.
   pip install "multi-storage-client[boto3]"

   # Google Cloud Storage (GCS).
   pip install "multi-storage-client[google-cloud-storage]"

   # Oracle Cloud Infrastructure (OCI) Object Storage.
   pip install "multi-storage-client[oci]"

   # HuggingFace
   pip install "multi-storage-client[huggingface]"

The ``aistore`` extra installs AIStore Python SDK 2.x. Both the native AIStore provider (``ais``)
and the S3-compatible AIStore provider (``ais_s3``) use this SDK. For the S3-compatible provider,
install both extras with ``pip install "multi-storage-client[aistore,boto3]"``.

The ``huggingface`` extra installs Hugging Face Hub 2.6 or later within the 2.x series.
Transfers use the Hub SDK's Xet integration. The legacy ``hf_transfer`` package is no longer
supported, and ``HF_HUB_ENABLE_HF_TRANSFER`` is ignored. Use ``HF_XET_HIGH_PERFORMANCE=1``
to enable Xet's high-performance mode.

MSC retries Hugging Face transport failures for reads and metadata requests. If an upload,
copy, or delete loses its connection or times out, the operation may already have succeeded.
MSC reports the failure without automatically replaying the mutation. Check the repository
state before trying again.

MSC also implements adapters to let higher-level libraries like fsspec or PyTorch work wth the MSC.
Likewise, there are extras for each higher level library.

.. code-block:: shell
   :caption: Install MSC with higher-level library adapter dependencies.

   # fsspec.
   pip install "multi-storage-client[fsspec]"

   # Hydra
   pip install "multi-storage-client[hydra-core]"

   # PyTorch.
   pip install "multi-storage-client[torch]"

   # Ray
   pip install "multi-storage-client[ray]"

MSC also provides an optional Model Context Protocol (MCP) server that enables conversational interaction with storage through AI assistants.

.. code-block:: shell
   :caption: Install MSC with MCP Server support.

   # MCP Server only.
   pip install "multi-storage-client[mcp]"

   # Verify installation.
   msc mcp-server --help

.. note::

   The MCP Server requires Python 3.10 or higher. For complete MCP Server documentation, see :doc:`/user_guide/mcp_server`.

MSC ships inline type annotations with a :pep:`561` ``py.typed`` marker, so type checkers like mypy and
Pyright check code using MSC against its annotations without any extra configuration or stub packages.
