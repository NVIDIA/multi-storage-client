#########
Telemetry
#########

The MSC provides telemetry through the `OpenTelemetry Python API and SDK <https://github.com/open-telemetry/opentelemetry-python>`_.

Only the OpenTelemetry Python API is included by default. The OpenTelemetry Python SDK is included with the ``observability-otel`` extra.

Telemetry can be configured with the ``opentelemetry`` dictionary in the MSC configuration. See :doc:`/references/configuration` for all configuration options.

.. code-block:: yaml
   :caption: Example MSC configuration.

   profiles:
     data:
       # ...
   opentelemetry:
     metrics:
       attributes:
         - type: static
           options:
             attributes:
               organization: NVIDIA
               cluster: DGX SuperPOD 1
         - type: host
           options:
             attributes:
               node: name
         - type: process
           options:
             attributes:
               process: pid
       reader:
         options:
           # ≤ 100 Hz collect frequency.
           collect_interval_millis: 10
           collect_timeout_millis: 100
           # ≤ 1 Hz export frequency.
           export_interval_millis: 1000
           export_timeout_millis: 500
       exporter:
         type: otlp
         options:
           # OpenTelemetry Collector default local HTTP endpoint.
           endpoint: http://localhost:4318/v1/metrics

.. code-block:: python
   :caption: Example usage with automatic telemetry initialization.

   import multistorageclient

   # Directly create a storage client for a profile and open an object/file.
   client = multistorageclient.StorageClient(
       config=multistorageclient.StorageClientConfig.from_file(profile="data")
   )
   client.open("file.txt")

   # Use an MSC shortcut to create a storage client for a profile and open an object/file.
   multistorageclient.open("msc://data/file.txt")

This will automatically create telemetry provider instances which will spin up dedicated telemetry processes and local network ports (for IPC) as needed.

MSC waits up to 60 seconds for a new telemetry process to announce its listening address.
If startup fails or times out, MSC cleans up that child process. Storage operations log a warning and continue without metrics for that provider.
Calling ``multistorageclient.telemetry.init()`` directly raises the startup error instead.
This deadline covers process startup; it does not set a timeout for later telemetry connections or exports.

If the default telemetry provider creation doesn't behave as desired, you can manually create a telemetry provider to use with storage client creation flows.

.. code-block:: python
   :caption: Example usage with manual telemetry initialization.

   import multistorageclient
   import multistorageclient.telemetry

   # Create a telemetry provider.
   def telemetry_provider() -> multistorageclient.telemetry.Telemetry:
       # Based on the mode, this may create a Python multiprocessing manager server
       # listening on 127.0.0.1:{dynamic port based on the process ID} to make the
       # OpenTelemetry Python SDK work correctly with Python multiprocessing.
       #
       # The telemetry mode and address can be provided as function parameters.
       # See the API reference for more details.
       return multistorageclient.telemetry.init()

   # Directly create a storage client with the telemetry provider and open an object/file.
   client = multistorageclient.StorageClient(
       config=multistorageclient.StorageClientConfig.from_file(
           profile="data",
           telemetry_provider=telemetry_provider
       )
   )
   client.open("file.txt")

   # Set the telemetry provider to use when MSC shortcuts create storage clients.
   multistorageclient.set_telemetry_provider(telemetry_provider=telemetry_provider)

   # Use an MSC shortcut to create a storage client for a profile and open an object/file.
   multistorageclient.open("msc://data/file.txt")

**************
Authentication
**************

mTLS
====

MSC supports mTLS (mutual TLS) authentication for secure metric publishing. mTLS requires client certificates to establish secure connections with the telemetry endpoint.

The ``OTLPMetricExporter`` (v1.32.1+) supports mTLS natively via ``client_certificate_file``, ``client_key_file``, and ``certificate_file`` parameters. This approach expects pre-installed certificates on the system.

.. code-block:: yaml
   :caption: Example configuration with pre-installed mTLS certificates.

   opentelemetry:
     metrics:
       exporter:
         type: otlp
         options:
           endpoint: "https://otlp.example.com/v1/metrics"
           client_certificate_file: /path/to/client.crt
           client_key_file: /path/to/client.key
           certificate_file: /path/to/ca.crt

*******
Metrics
*******

MSC prefers publishing raw samples when possible to support arbitrary post-hoc aggregations.

This is done through high frequency gauges, with sums being used for accurate global aggregates.

Concepts
========

Theory
------

.. glossary::

   `sample <https://en.wikipedia.org/wiki/Sampling_(statistics)>`_
      Individual metric data point.

   `distribution <https://en.wikipedia.org/wiki/Probability_distribution>`_
      Collection of samples.

   true distribution
      A distribution with all samples (e.g. true distribution of fair 6-sided dice rolls).

      This may have infinite samples.

   `empirical distribution <https://en.wikipedia.org/wiki/Empirical_distribution_function>`_
      A distribution with a subset of samples (e.g. empirical distribution of 1000 fair 6-sided dice rolls).

   `aggregate <https://en.wikipedia.org/wiki/Aggregate_function>`_
      Compress a distribution into a summary statistic (e.g. minimum, maximum, sum, average, percentile).

   `decomposable aggregate <https://en.wikipedia.org/wiki/Aggregate_function#Decomposable_aggregate_functions>`_
      An aggregate which can be recursively applied.

      For example, the maximum is a decomposable aggregate because the global maximum can be found by taking the maximum of the local maxima of sample subsets.

      On the other hand, the average is not a decomposable aggregate because the global average cannot be found by taking the average of the local averages of sample subsets.

   `sampling rate <https://en.wikipedia.org/wiki/Sampling_(signal_processing)#Sampling_rate>`_
      For a signal over time (e.g. metric data points over time), this is how often a sample is collected.

OpenTelemetry
-------------

OpenTelemetry provides several metric points. Of note are:

.. glossary::

   `gauge <https://opentelemetry.io/docs/specs/otel/metrics/data-model#gauge>`_
      Captures a distribution.

      If the sampling rate is high enough, this captures the true distribution.

      If the sampling rate is not high enough, this captures the empirical distribution. This preserves local (i.e. per-sample) information at the expense of global (i.e. aggregate) information.

   `sum <https://opentelemetry.io/docs/specs/otel/metrics/data-model#sums>`_
      Captures sums, a decomposable aggregate.

      This preserves global (i.e. aggregate) information at the expense of local (i.e. per-sample) information.

   `histogram <https://opentelemetry.io/docs/specs/otel/metrics/data-model#histogram>`_
      Captures a distribution by bucketing samples by value.

      Not used by the MSC since buckets must be pre-defined, requiring the distribution to be known ahead of time.

Emitted Metrics
===============

Storage Provider
----------------

.. glossary::

   ``multistorageclient.latency``
      The time it took for an operation to complete.

      * Operations:

        * All

      * Metric data point:

        * Gauge

      * Unit:

        * Seconds

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)
        * ``multistorageclient.status`` (e.g. ``success``, ``error.{Python error class name}``)

      * Timestamp:

        * Operation End

   ``multistorageclient.file_descriptor.duration``
      The time a :py:class:`multistorageclient.file.PosixFile` held its underlying file descriptor, from a
      successful open until the descriptor was released by ``close()`` or ``discard()``. The duration excludes
      the time spent opening the file and work performed after release, such as atomic rename, extended attribute
      updates, or temporary-file removal.

      * Operations:

        * POSIX file descriptor release

      * Metric data point:

        * Gauge

      * Unit:

        * Seconds

      * Attributes:

        * ``multistorageclient.version``
        * ``multistorageclient.provider`` (always ``file``)
        * ``multistorageclient.file.mode`` (e.g. ``rb``, ``wb``)
        * Configured metric attributes (e.g. node and process)

      * Timestamp:

        * File Descriptor Release

   ``multistorageclient.file_descriptor.open``
      The number of currently open file descriptors owned by :py:class:`multistorageclient.file.PosixFile`.
      A synchronous UpDownCounter adds one after the underlying file is opened successfully and subtracts one
      after it is released by ``close()`` or ``discard()``.

      * Operations:

        * POSIX file descriptor open and release

      * Metric data point:

        * Non-monotonic Sum (UpDownCounter)

      * Unit:

        * File descriptors (``{file_descriptor}``)

      * Attributes:

        * ``multistorageclient.version``
        * ``multistorageclient.provider`` (always ``file``)
        * ``multistorageclient.file.mode`` (e.g. ``rb``, ``wb``)
        * Configured metric attributes (e.g. node and process)

      The increment and decrement for a file descriptor use identical attributes. File paths are not included.

   ``multistorageclient.data_size``
      The data (object/file) size for an operation.

      * Operations:

        * Successful Read, Write, Copy

      * Metric data point:

        * Gauge

      * Unit:

        * Bytes

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)
        * ``multistorageclient.status`` (e.g. ``success``, ``error.{Python error class name}``)

      * Timestamp:

        * Operation End

   ``multistorageclient.data_rate``
      The data size divided by the latency for an operation. Equivalent to an operation's average data rate.

      * Operations:

        * Successful Read, Write, Copy

      * Metric data point:

        * Gauge

      * Unit:

        * Bytes/Second

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)
        * ``multistorageclient.status`` (e.g. ``success``, ``error.{Python error class name}``)

      * Timestamp:

        * Operation End

   ``multistorageclient.request.sum``
      The count of provider operation starts. Local read-cache lookups use
      the ``cache`` provider label.

      * Operations:

        * All

      * Metric data point:

        * Sum

      * Unit:

        * Requests

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)

      * Timestamp:

        * Operation Start

   ``multistorageclient.response.sum``
      The sum of operation ends.

      * Operations:

        * All

      * Metric data point:

        * Sum

      * Unit:

        * Responses

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)
        * ``multistorageclient.status`` (e.g. ``success``, ``error.{Python error class name}``)

      * Timestamp:

        * Operation End

   ``multistorageclient.data_size.sum``
      The size of data transferred by provider operations. Delivered read
      bytes for cache-enabled reads use the ``cache`` provider label.

      * Operations:

        * Successful Read, Write, Copy

      * Metric data point:

        * Sum

      * Unit:

        * Bytes

      * Attributes:

        * ``multistorageclient.provider`` (e.g. ``s3``)
        * ``multistorageclient.operation`` (e.g. ``read``)
        * ``multistorageclient.status`` (e.g. ``success``, ``error.{Python error class name}``)

      * Timestamp:

        * Operation End

Local Read Cache
----------------

Local read-cache measurements use ``multistorageclient.provider=cache`` and
``multistorageclient.operation=read`` with the existing metrics configuration
and workload attributes.

* ``multistorageclient.request.sum`` counts lookups by
  ``multistorageclient.cache.outcome`` (``hit`` or ``miss``). Whole-file reads
  and opens count the file lookup. A range served from a whole cached file
  also counts one file lookup. A chunk-backed range counts each chunk
  separately, including chunks looked up for read-ahead. A chunk reused
  after another reader fills it counts as a hit. Internal rechecks and a
  direct backend fallback add no extra lookups.
* ``multistorageclient.data_size.sum`` counts delivered bytes by
  ``multistorageclient.cache.source`` (``cache`` or ``backend``) with
  ``multistorageclient.status=success``. A mixed range can add bytes to both
  sources. A successful direct fallback attributes its delivered bytes to
  ``backend``. Prefetch and read-ahead keep each byte's source until the
  application reads it.

Delivered bytes cover cache-enabled ``StorageClient.read()`` and binary
``msc.open()`` reads, including iteration and ``readinto()``. Text-mode
opens count file lookups. Decoding and newline translation can consume encoded
bytes ahead of the characters returned, so text-mode reads contribute no
delivered-byte samples. POSIX passthrough and reads that bypass the cache
contribute neither cache lookups nor cache delivered bytes. Reads through an
exported file descriptor or path occur outside the SDK file methods.

To view backend request and transfer totals in the bundled Grafana dashboard,
use the **Provider** selector to choose the storage providers and leave out
``cache``. In custom PromQL queries, filter both counters with
``multistorageclient_provider!="cache"``. Provider transfer totals include the
full backend transfer for a cache fill. Cache byte totals measure only the
portion read by the application.

For cache totals, select ``multistorageclient_provider="cache"``. These
examples use a one-hour window. Apply the same workload filters and time
window to both sources or outcomes.

.. code-block:: text

   sum by (multistorageclient_cache_outcome) (
     increase(multistorageclient_request_sum{multistorageclient_provider="cache"}[1h])
   )

   sum by (multistorageclient_cache_source) (
     increase(multistorageclient_data_size_sum{multistorageclient_provider="cache"}[1h])
   )

Compute the lookup hit rate as ``hits / (hits + misses)`` and the byte hit
rate as ``cache_bytes / (cache_bytes + backend_bytes)``. Treat an absent
outcome or source as zero when the other has samples. A zero total gives no
hit rate for that window.

.. _usage-reporting:

***************
Usage Reporting
***************

Set the top-level ``usage.endpoint`` to opt in to usage reporting for every profile in the configuration.
Omit ``usage.endpoint`` to keep reporting disabled. OpenTelemetry configuration is independent of this setting.

.. code-block:: yaml

   usage:
     endpoint: https://usage.example.com/v1/usage

Use HTTPS for deployed receivers. For local testing, you can use an HTTP endpoint such as
``http://localhost:8080/v1/usage``.

After the first enabled Python storage client initializes, MSC attempts at most one POST per process
in a background thread. The request has content type ``application/json`` and contains
``python_version``, ``msc_version``, and a ``labels`` object.
The sender uses the default proxy and redirect handling of Python's
`urllib.request <https://docs.python.org/3/library/urllib.request.html>`_.

The optional ``usage.labels`` mapping accepts your own keys and JSON-compatible values. MSC sends an empty
object when you omit the mapping. Labels support the same environment variable substitution as the rest of
the configuration.

For example, export a project name in your Slurm batch script before starting Python.
Slurm sets ``SLURM_CLUSTER_NAME`` in the job environment.
See the `Slurm environment variable reference <https://slurm.schedmd.com/sbatch.html#SECTION_OUTPUT-ENVIRONMENT-VARIABLES>`_.

.. code-block:: bash

   export WORKLOAD_PROJECT=research

.. code-block:: yaml

   usage:
     endpoint: https://usage.example.com/v1/usage
     labels:
       project: "${WORKLOAD_PROJECT}"
       cluster: "${SLURM_CLUSTER_NAME}"

Both variables must be available when MSC loads this configuration. If a referenced variable is unset, configuration
loading raises an error.

The request requires no credentials. MSC drops failed requests and exits without waiting for reporting to finish.
Enable debug logging for ``multistorageclient.telemetry.usage`` to see request outcomes.
