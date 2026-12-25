.. _kvstore/gcs_object_store:

``gcs_object_store`` Key-Value Store driver
===========================================

The ``gcs_object_store`` driver provides access to Google Cloud Storage via a
dynamically loaded ``object-store-gcs`` C-ABI shared library
(``libobject_store_gcs_ffi.so`` on Linux, ``libobject_store_gcs_ffi.dylib`` on
macOS, ``object_store_gcs_ffi.dll`` on Windows).  Keys directly correspond to
paths within a Google Cloud Storage bucket.  C++-only builds do not depend on
Python or Cargo.

Shared Library Discovery
------------------------

At runtime, the driver locates the shared library in the following precedence
order (an invalid explicit override fails fast rather than silently falling
back to another copy):

1. ``--tensorstore_gcs_object_store_ffi_lib`` flag.
2. ``OBJECT_STORE_GCS_FFI_LIB`` environment variable (shared with ArrayRecord).
3. The optional ``object-store-gcs-ffi`` Python wheel
   (``object_store_gcs_ffi.library_path()``), registered at ``import
   tensorstore`` without mutating ``os.environ`` or calling ``dlopen()``.
4. Standard shared library search paths, then the sibling directory of the
   loaded module.

Installing ``object-store-gcs-ffi`` alongside ``tensorstore`` and
``array_record`` in the same Python minor version resolves both consumers to
the same native library file so they share one Tokio runtime and compatible
store pool.

Shared Runtime, Store Reuse, and Read Freshness
-----------------------------------------------

- **Shared Tokio runtime:** Created lazily once per process and loaded library
  with default worker threads clamped to ``4..16``.  Override with
  ``OBJECT_STORE_GCS_FFI_WORKER_THREADS`` or
  ``GCS_OBJECT_STORE_WORKER_THREADS`` (conflicting explicit values return an
  error).  Fork safety checks the creator PID before entering inherited locks;
  a forked child fails promptly.  Use ``spawn`` or ``forkserver`` for worker
  processes.  Closing one consumer leaves the other consumer's operations
  intact.
- **Bounded store reuse:** Compatible open configurations with matching
  credential identity share a pooled store.  By default, the pool retains up to
  ``1`` idle store for ``30`` seconds and expires it autonomously
  (``GCS_OBJECT_STORE_MAX_IDLE_STORES``,
  ``GCS_OBJECT_STORE_IDLE_RETENTION_SECS`` /
  ``GCS_OBJECT_STORE_IDLE_RETENTION_MS``; set ``0`` to disable idle retention).
- **Read freshness (ABI 1.1+ / 1.2):** With ABI 1.1 or newer, unconditional
  nonempty reads accepting arbitrary staleness (such as OCDBT immutable data
  ranges) may reuse a finalized object descriptor via ``read_cached`` and
  return the original live validation timestamp.  Metadata probes, finite
  freshness bounds, default reads, and conditional reads validate against
  storage.  ABI 1.0 libraries use fresh reads throughout.  ABI 1.2 additionally
  exposes the streaming ``OsgVtable`` used by Riegeli / ArrayRecord; the
  streaming-only opt-in ``GCS_OBJECT_STORE_IMMUTABLE_SNAPSHOT=1`` (OFF by
  default, for immutable training shards only) never weakens TensorStore
  KvStore reads.
- **OCDBT read coalescing:** When layering OCDBT over ``gcs_object_store``,
  setting ``experimental_read_coalescing_max_merged_bytes`` (default ``0``,
  disabled) to ``16777216`` (16 MiB) is recommended for large checkpoint
  restores without regressing small-leaf reads (paired VM measurements across
  Rapid, Standard flat, and Standard HNS showed consistent positive gains over
  the uncapped default).

Opt-In, Rollback, and Qualification Criteria
--------------------------------------------

Native ``gcs`` and ``gcs_grpc`` remain the default backends.  Orbax / Python
workloads opt in independently via ``TENSORSTORE_GCS_BACKEND=gcs_object_store``
(and ``ARRAY_RECORD_GCS_TRANSPORT=object_store`` for ArrayRecord).  Roll back
either consumer independently by unsetting its opt-in environment variable and
restarting the process.

Switching defaults or publishing packages requires passing the Phase III paired
VM qualification suite (``>= 10`` randomized paired blocks, 10,000 whole-block
bootstrap resamples with seed 42, ``>= 10%`` median improvement over the better
native control, ``>= 90%`` wins against all supported controls including all
four native mixed pairings, positive lower 95% CI against each control,
``>= 1,000``-batch tail latency with ``<= 5%`` repeatable ``p99`` regression
investigation rule, and zero correctness, starvation, or unbounded-resource
failures).

.. json:schema:: kvstore/gcs_object_store

.. json:schema:: Context.gcs_user_project

.. json:schema:: Context.gcs_request_retries

.. json:schema:: Context.data_copy_concurrency

.. json:schema:: KvStoreUrl/gcs_object_store
