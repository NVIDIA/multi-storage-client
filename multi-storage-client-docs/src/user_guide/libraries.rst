######################
Higher-Level Libraries
######################

The MSC adapters for higher-level libraries use shortcuts under the hood.

******
fsspec
******

:py:mod:`multistorageclient.async_fs` aliases the :py:mod:`multistorageclient.contrib.async_fs` module.

This module provides the :py:class:`multistorageclient.contrib.async_fs.MultiStorageAsyncFileSystem` class which implements fsspec's ``AsyncFileSystem`` class.

.. note:: The ``msc://`` protocol is automatically registered when ``pip install multi-storage-client`` is run.

.. code-block:: python
   :linenos:

   import multistorageclient as msc

   # Create an MSC-based AsyncFileSystem instance.
   fs = msc.async_fs.MultiStorageAsyncFileSystem()

   # Create a client for the data-s3-iad profile and open a file.
   file = fs.open("msc://data-s3-iad/animal-photos/red-panda.png")

   # Reuse the client for the data-s3-iad profile and download a file.
   fs.get_file(
       rpath="msc://data-s3-iad/animal-photos/red-panda.png",
       lpath="/tmp/animal-photos/red-panda.png"
   )

``cat_file()``, ``read_bytes()``, and ``cat_ranges()`` honor the ``start`` and ``end`` byte offsets with
Python slice semantics, so libraries such as Zarr read only the byte ranges they request. A negative ``start``
with no ``end`` (e.g. the last 4096 bytes) is read with a single suffix range request when the storage provider
supports it, without first requesting the object metadata.

``cat_file()`` and its asynchronous counterpart ``_cat_file()`` return Python ``bytes``, including when
the Rust client is enabled. Rust buffers are converted at the fsspec boundary; underlying storage reads
retain their existing buffer behavior.

``pipe_file()``, ``put_file()``, ``pipe()``, and ``put()`` overwrite existing files by default. With
``mode="create"``, they raise ``FileExistsError`` if the destination file exists. The check isn't atomic with the
write, so a file created in between can still be overwritten.

*****
Hydra
*****

The MSC Hydra plugin enables loading Hydra configurations directly from object storage using ``msc://`` URLs.

.. note:: The plugin is automatically registered by Hydra when both ``multistorageclient`` and ``hydra-core`` are installed.

.. code-block:: python
   :caption: Programmatic usage.

   import hydra
   import multistorageclient as msc
   from omegaconf import DictConfig

   # Load config directly from object storage
   @hydra.main(version_base=None, config_path="msc://profile/configs", config_name="training")
   def your_app(cfg: DictConfig) -> None:
       print(f"Loaded config: {cfg}")

.. code-block:: shell
   :caption: Shell usage.

   python your_app.py --config-path="msc://profile/configs" --config-name=training

*****
NumPy
*****

:py:mod:`multistorageclient.numpy` aliases the :py:mod:`multistorageclient.contrib.numpy` module.

This module provides ``load``, ``memmap``, and ``save`` methods for loading and saving NumPy arrays.

.. code-block:: python
   :linenos:

   import multistorageclient as msc
   import numpy

   # Create a client for the data-s3-iad profile and load an array.
   array = msc.numpy.load("msc://data-s3-iad/numpy-arrays/ndarray-1.npz")

   # Reuse the client for the data-s3-iad profile and load a memory-mapped array.
   mmarray = msc.numpy.memmap("msc://data-s3-iad/numpy-arrays/ndarray-1.bin")

   # Reuse the client for the data-s3-iad profile and save an array.
   msc.numpy.save(
       "msc://data-s3-iad/numpy-arrays/ndarray-2.npy",
       numpy.array([1, 2, 3, 4, 5], dtype=numpy.int32)
   )

For a ``str`` or ``msc.Path``, ``memmap`` uses mode ``"r"`` by default. On a remote object, ``"r"`` and copy-on-write
``"c"`` map a local copy, which is downloaded in full. Without a cache, or if the object does not fit in it, each call
leaves a full copy in the temporary directory. The modes that write to the file, ``"r+"`` and ``"w+"``, need a POSIX
file storage profile. As in ``numpy.memmap``, ``"w+"`` truncates an existing file in place, so its other hard links
change too. A ``pathlib.Path`` or file object is passed to ``numpy.memmap`` unchanged, including its default mode
``"r+"``.

*******
PyTorch
*******

:py:mod:`multistorageclient.torch` aliases the :py:mod:`multistorageclient.contrib.torch` module.

This module provides ``load`` and ``save`` methods for loading and saving PyTorch data.

.. code-block:: python
   :linenos:

   import multistorageclient as msc
   import torch

   # Create a client for the data-s3-iad profile and load a tensor.
   tensor = msc.torch.load("msc://data-s3-iad/pytorch-tensors/tensor-1.pt")

   # Reuse the client for the data-s3-iad profile and save a tensor.
   msc.torch.save(
       torch.tensor([1, 2, 3, 4]),
       "msc://data-s3-iad/pytorch-tensors/tensor-2.pt"
   )

In addition to the ``load`` and ``save`` methods, the ``torch`` module provides the ``MultiStorageFileSystemReader`` and ``MultiStorageFileSystemWriter`` classes for reading and writing PyTorch objects to multiple storage backends.

.. code-block:: python
   :linenos:

   import multistorageclient as msc
   import torch
   import torch.distributed.checkpoint as dcp

   # Create a MultiStorageFileSystemWriter for the data-s3-iad profile.
   writer = msc.torch.MultiStorageFileSystemWriter("msc://data-s3-iad/checkpoint/1")
   dcp.save(
       state_dict=state_dict,
       storage_writer=writer,
   )

   # Create a MultiStorageFileSystemReader for the data-s3-iad profile.
   reader = msc.torch.MultiStorageFileSystemReader("msc://data-s3-iad/checkpoint/1")
   dcp.load(
       state_dict=loaded_state_dict,
       storage_reader=reader,
   )

******
Xarray
******

Xarray supports ``msc://`` URLs through MSC's built-in fsspec implementation. Use the native Xarray API directly.

.. code-block:: python
   :linenos:

   import xarray

   # Load a Zarr array through MSC's fsspec implementation.
   xarray_dataset = xarray.open_zarr("msc://data-s3-iad/abc.zarr")

.. warning::

   The former ``msc.xarray`` adapter is no longer available. Replace
   ``msc.xarray.open_zarr("msc://...")`` with ``xarray.open_zarr("msc://...")``.

****
Zarr
****

Zarr supports ``msc://`` URLs through MSC's built-in fsspec implementation. Use the native Zarr API directly.

.. code-block:: python
   :linenos:

   import zarr

   # Load a Zarr array through MSC's fsspec implementation.
   z = zarr.open("msc://data-s3-iad/abc.zarr", mode="r")

.. note::

   The former ``msc.zarr`` adapter is no longer available. Replace
   ``msc.zarr.open_consolidated("msc://...")`` with ``zarr.open("msc://...")``.

****
Path
****

:py:class:`multistorageclient.Path` aliases the :py:class:`multistorageclient.pathlib.MultiStoragePath` class.

This module provides the ``Path`` class for working with paths in a way similar to ``pathlib.Path``.

.. code-block:: python
   :linenos:

   import multistorageclient as msc

   # Create a Path object for a file in the data-s3-iad profile
   path = msc.Path("msc://data-s3-iad/data/file.txt")

   # Get parent directory
   parent = path.parent  # msc://data-s3-iad/data

   # Get file name
   name = path.name  # file.txt

   # Join paths
   new_path = path.parent / "other.txt"  # msc://data-s3-iad/data/other.txt

   # Check if path exists
   exists = path.exists()

   # List contents of a directory
   for child in msc.Path("msc://data-s3-iad/data").iterdir():
       print(child)

   # Find files matching a pattern
   for matched in msc.Path("msc://data-s3-iad/data").glob("*.txt"):
       print(matched)

   # Sort paths for deterministic processing
   paths = sorted(msc.Path("msc://data-s3-iad/data").glob("*.txt"))

``path.is_relative_to(other)`` checks whether ``path`` equals ``other`` or is below it
within the same resolved storage profile. Paths from different profiles return
``False``, even when their internal paths match. Local paths and equivalent
``msc://__filesystem__/`` paths use the same profile.

``path.rename(target)`` requires both paths to use the same storage profile and raises
``ValueError`` otherwise. Renaming a path to itself leaves the file unchanged.

Ordering comparisons (``<``, ``<=``, ``>``, and ``>=``) also accept ``pathlib.Path``
and ``pathlib.PurePath`` objects. Equivalent local paths have the same ordering key.

In text mode, ``path.open()`` accepts ``errors`` and ``newline`` for local files and
objects. For example, this reads UTF-8 text, replaces invalid bytes with the
Unicode replacement character, and preserves the original line endings.

.. code-block:: python

   with path.open("r", encoding="utf-8", errors="replace", newline="") as stream:
       lines = stream.readlines()

When writing or appending, use ``newline="\r\n"`` to translate each ``\n`` to
``\r\n``. Leave both options unset in binary mode.

``read_text()`` and ``write_text()`` honor their ``encoding`` and ``errors``
arguments when decoding and encoding text, respectively.
``read_bytes()`` returns Python ``bytes`` even when the Rust client is enabled.
Text reads decode Rust buffers directly without an intermediate Python ``bytes`` copy.

.. note:: The ``Path`` class implements much of the same interface as ``pathlib.Path``, making it familiar to use while working with remote storage.
