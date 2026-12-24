#ifndef OBJECT_STORE_GCS_FFI_H_
#define OBJECT_STORE_GCS_FFI_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OBJECT_STORE_GCS_FFI_ABI_MAJOR 1u
#define OBJECT_STORE_GCS_FFI_ABI_MINOR 1u

/* Canonical gRPC / Abseil status codes. */
typedef enum ObjectStoreGcsStatusCode {
  OBJECT_STORE_GCS_STATUS_OK = 0,
  OBJECT_STORE_GCS_STATUS_CANCELLED = 1,
  OBJECT_STORE_GCS_STATUS_UNKNOWN = 2,
  OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT = 3,
  OBJECT_STORE_GCS_STATUS_DEADLINE_EXCEEDED = 4,
  OBJECT_STORE_GCS_STATUS_NOT_FOUND = 5,
  OBJECT_STORE_GCS_STATUS_ALREADY_EXISTS = 6,
  OBJECT_STORE_GCS_STATUS_PERMISSION_DENIED = 7,
  OBJECT_STORE_GCS_STATUS_RESOURCE_EXHAUSTED = 8,
  OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION = 9,
  OBJECT_STORE_GCS_STATUS_ABORTED = 10,
  OBJECT_STORE_GCS_STATUS_OUT_OF_RANGE = 11,
  OBJECT_STORE_GCS_STATUS_UNIMPLEMENTED = 12,
  OBJECT_STORE_GCS_STATUS_INTERNAL = 13,
  OBJECT_STORE_GCS_STATUS_UNAVAILABLE = 14,
  OBJECT_STORE_GCS_STATUS_DATA_LOSS = 15,
  OBJECT_STORE_GCS_STATUS_UNAUTHENTICATED = 16
} ObjectStoreGcsStatusCode;

/* Data-plane read mode selection. */
typedef enum ObjectStoreGcsReadMode {
  OBJECT_STORE_GCS_READ_MODE_DEFAULT = 0,
  OBJECT_STORE_GCS_READ_MODE_AUTO = 1,
  OBJECT_STORE_GCS_READ_MODE_BIDI = 2,
  OBJECT_STORE_GCS_READ_MODE_HTTP = 3
} ObjectStoreGcsReadMode;

/* Outcome kind for read operations. */
typedef enum ObjectStoreGcsReadResultKind {
  OBJECT_STORE_GCS_READ_RESULT_VALUE = 0,
  OBJECT_STORE_GCS_READ_RESULT_MISSING = 1,
  OBJECT_STORE_GCS_READ_RESULT_ABORTED = 2
} ObjectStoreGcsReadResultKind;

/* Opaque handles. */
typedef struct ObjectStoreGcsStore ObjectStoreGcsStore;
typedef struct ObjectStoreGcsOp ObjectStoreGcsOp;
typedef struct ObjectStoreGcsBuffer ObjectStoreGcsBuffer;

/* Non-owning UTF-8 string slice (ptr == NULL && len == 0 means unset). */
typedef struct ObjectStoreGcsStr {
  const char* ptr;
  size_t len;
} ObjectStoreGcsStr;

/* Non-owning byte slice for chunked writes. */
typedef struct ObjectStoreGcsByteSlice {
  const uint8_t* data;
  size_t len;
} ObjectStoreGcsByteSlice;

/* Configuration for opening a pooled GcsObjectStore handle. */
typedef struct ObjectStoreGcsOpenConfig {
  ObjectStoreGcsStr bucket;
  ObjectStoreGcsStr endpoint;
  ObjectStoreGcsStr user_project;
  uint32_t read_mode;
  uint32_t num_channels;
  uint64_t attempt_timeout_ms;
  int32_t max_retries;
  uint64_t retry_timeout_ms;
  uint64_t initial_delay_ms;
  uint64_t max_delay_ms;
  uint8_t anonymous;
  ObjectStoreGcsStr credentials_path;
  ObjectStoreGcsStr credentials_json;
  ObjectStoreGcsStr bearer_token;
} ObjectStoreGcsOpenConfig;

/*
 * Byte range encoding matches TensorStore OptionalByteRangeRequest:
 *   - inclusive_min == 0 && exclusive_max == -1 : full object [0, size)
 *   - inclusive_min > 0  && exclusive_max == -1 : suffix from [inclusive_min, size)
 *   - inclusive_min < 0  && exclusive_max == -1 : last (-inclusive_min) bytes
 *   - inclusive_min >= 0 && exclusive_max >= 0  : bounded [inclusive_min, exclusive_max)
 */
typedef struct ObjectStoreGcsReadOptions {
  int64_t inclusive_min;
  int64_t exclusive_max;
  uint8_t has_if_equal;
  uint8_t if_equal_is_no_value;
  int64_t if_equal_generation;
  uint8_t has_if_not_equal;
  uint8_t if_not_equal_is_no_value;
  int64_t if_not_equal_generation;
} ObjectStoreGcsReadOptions;

/*
 * Read result delivered to ObjectStoreGcsReadCallback on status_code == OK.
 * If buffer != NULL, the caller takes ownership and MUST free it via
 * api->buffer_free(buffer). data[0..len) remains valid until buffer_free.
 */
typedef struct ObjectStoreGcsReadResult {
  uint32_t kind;
  uint8_t has_generation;
  int64_t generation;
  const uint8_t* data;
  size_t len;
  ObjectStoreGcsBuffer* buffer;
  /* ABI 1.1: only access this tail on a negotiated read_cached callback.
   * Start of the live generation check in Unix nanoseconds, or 0 for fresh. */
  int64_t validated_at_unix_ns;
} ObjectStoreGcsReadResult;

/* Conditional write / delete options. */
typedef struct ObjectStoreGcsWriteOptions {
  uint8_t has_if_equal;
  uint8_t if_equal_is_no_value;
  int64_t if_equal_generation;
} ObjectStoreGcsWriteOptions;

/* Write result delivered to ObjectStoreGcsWriteCallback on status_code == OK. */
typedef struct ObjectStoreGcsWriteResult {
  uint8_t precondition_failed;
  int64_t generation;
} ObjectStoreGcsWriteResult;

/* Delete result delivered to ObjectStoreGcsDeleteCallback on status_code == OK. */
typedef struct ObjectStoreGcsDeleteResult {
  uint8_t precondition_failed;
} ObjectStoreGcsDeleteResult;

/* Single object entry delivered to ObjectStoreGcsListPageCallback. */
typedef struct ObjectStoreGcsListEntry {
  const char* key;
  size_t key_len;
  int64_t size;
} ObjectStoreGcsListEntry;

/* Releaser invoked exactly once when write payload buffers are no longer needed. */
typedef void (*ObjectStoreGcsReleaseFn)(void* release_ctx);

/* Async completion callbacks. Error message pointers are valid only during the callback. */
typedef void (*ObjectStoreGcsOpenCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len,
    ObjectStoreGcsStore* store);

typedef void (*ObjectStoreGcsReadCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len,
    const ObjectStoreGcsReadResult* result);

typedef void (*ObjectStoreGcsWriteCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len,
    const ObjectStoreGcsWriteResult* result);

typedef void (*ObjectStoreGcsDeleteCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len,
    const ObjectStoreGcsDeleteResult* result);

/*
 * Invoked zero or more times with pages of entries during list().
 * Return 0 to continue listing, or non-zero to stop early (cancelled).
 * Entry key pointers are valid only for the duration of the callback.
 */
typedef int32_t (*ObjectStoreGcsListPageCallback)(
    void* user_data,
    const ObjectStoreGcsListEntry* entries,
    size_t num_entries);

/* Invoked exactly once after all on_page calls complete (or on error/cancel). */
typedef void (*ObjectStoreGcsListDoneCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len);

/*
 * Version 1 function table populated by object_store_gcs_ffi_get_api().
 * Async functions may return NULL if the operation completed synchronously
 * (e.g. validation error); op_cancel(NULL) and op_destroy(NULL) are safe no-ops.
 */
typedef struct ObjectStoreGcsFfiV1 {
  size_t struct_size;
  uint32_t abi_major;
  uint32_t abi_minor;

  ObjectStoreGcsOp* (*store_open)(
      const ObjectStoreGcsOpenConfig* config,
      ObjectStoreGcsOpenCallback cb,
      void* user_data);

  void (*store_destroy)(ObjectStoreGcsStore* store);

  ObjectStoreGcsOp* (*read)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsReadOptions* options,
      ObjectStoreGcsReadCallback cb,
      void* user_data);

  ObjectStoreGcsOp* (*write)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsByteSlice* chunks,
      size_t num_chunks,
      ObjectStoreGcsReleaseFn release_fn,
      void* release_ctx,
      const ObjectStoreGcsWriteOptions* options,
      ObjectStoreGcsWriteCallback cb,
      void* user_data);

  ObjectStoreGcsOp* (*delete_object)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsWriteOptions* options,
      ObjectStoreGcsDeleteCallback cb,
      void* user_data);

  ObjectStoreGcsOp* (*list)(
      ObjectStoreGcsStore* store,
      const char* inclusive_min,
      size_t inclusive_min_len,
      const char* exclusive_max,
      size_t exclusive_max_len,
      ObjectStoreGcsListPageCallback on_page,
      ObjectStoreGcsListDoneCallback on_done,
      void* user_data);

  void (*op_cancel)(ObjectStoreGcsOp* op);
  void (*op_destroy)(ObjectStoreGcsOp* op);
  void (*buffer_free)(ObjectStoreGcsBuffer* buffer);

  /* Optional ABI 1.1 extension. Check struct_size and the pointer before use.
   * Like read, but unconditional reads may use a finalized descriptor of
   * arbitrary age. The caller must not stamp the result as newly validated.
   * Generation preconditions still require validation against live storage. */
  ObjectStoreGcsOp* (*read_cached)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsReadOptions* options,
      ObjectStoreGcsReadCallback cb,
      void* user_data);
} ObjectStoreGcsFfiV1;

/*
 * Single exported symbol for ABI handshake.
 * Caller sets out_api->struct_size = sizeof(ObjectStoreGcsFfiV1).
 * Returns OBJECT_STORE_GCS_STATUS_OK (0) on success; non-zero on ABI mismatch
 * or invalid arguments (writing supported abi_major/abi_minor if out_api != NULL
 * and struct_size >= offsetof(ObjectStoreGcsFfiV1, store_open)).
 */
int32_t object_store_gcs_ffi_get_api(uint32_t requested_abi_major,
                                     ObjectStoreGcsFfiV1* out_api);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* OBJECT_STORE_GCS_FFI_H_ */
