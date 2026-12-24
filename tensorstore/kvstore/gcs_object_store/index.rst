.. _kvstore/gcs_object_store:

``gcs_object_store`` Key-Value Store driver
===========================================

The ``gcs_object_store`` driver provides access to Google Cloud Storage via a
dynamically loaded ``object-store-gcs`` C-ABI shared library
(``libobject_store_gcs_ffi.so``).  Keys directly correspond to paths within a
Google Cloud Storage bucket.

At runtime, the driver locates the shared library via the
``--tensorstore_gcs_object_store_ffi_lib`` flag, the
``OBJECT_STORE_GCS_FFI_LIB`` environment variable, or the standard shared
library search paths.

.. json:schema:: kvstore/gcs_object_store

.. json:schema:: Context.gcs_user_project

.. json:schema:: Context.gcs_request_retries

.. json:schema:: Context.data_copy_concurrency

.. json:schema:: KvStoreUrl/gcs_object_store
