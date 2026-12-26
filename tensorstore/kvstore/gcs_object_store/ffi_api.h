#ifndef OBJECT_STORE_GCS_H_
#define OBJECT_STORE_GCS_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OBJECT_STORE_GCS_ABI_VERSION 1u

/* Canonical status codes matching gRPC / absl::StatusCode. */
enum {
  OSG_STATUS_OK = 0,
  OSG_STATUS_CANCELLED = 1,
  OSG_STATUS_UNKNOWN = 2,
  OSG_STATUS_INVALID_ARGUMENT = 3,
  OSG_STATUS_DEADLINE_EXCEEDED = 4,
  OSG_STATUS_NOT_FOUND = 5,
  OSG_STATUS_ALREADY_EXISTS = 6,
  OSG_STATUS_PERMISSION_DENIED = 7,
  OSG_STATUS_RESOURCE_EXHAUSTED = 8,
  OSG_STATUS_FAILED_PRECONDITION = 9,
  OSG_STATUS_ABORTED = 10,
  OSG_STATUS_OUT_OF_RANGE = 11,
  OSG_STATUS_UNIMPLEMENTED = 12,
  OSG_STATUS_INTERNAL = 13,
  OSG_STATUS_UNAVAILABLE = 14,
  OSG_STATUS_DATA_LOSS = 15,
  OSG_STATUS_UNAUTHENTICATED = 16
};

/* Range selection for OsgOpenReadRequest:
 * - OSG_RANGE_BOUNDED requires range_start < range_end (else OSG_STATUS_INVALID_ARGUMENT).
 * - Offset/bounded starts at or past object_size return OSG_STATUS_OUT_OF_RANGE.
 * - OSG_RANGE_SUFFIX with suffix_length == 0 returns an empty read (OSG_STATUS_OK). */
typedef enum OsgRangeKind {
  OSG_RANGE_FULL = 0,
  OSG_RANGE_OFFSET = 1,
  OSG_RANGE_BOUNDED = 2,
  OSG_RANGE_SUFFIX = 3
} OsgRangeKind;

typedef struct OsgRuntime OsgRuntime;
typedef struct OsgReadStream OsgReadStream;

typedef struct OsgStatus {
  int32_t code;
  const char* message;
  size_t message_len;
} OsgStatus;

/* Options for runtime_create:
 * - struct_size must equal sizeof(OsgRuntimeOptions).
 * - worker_threads == 0 uses the runtime default (or GCS_OBJECT_STORE_WORKER_THREADS);
 *   values > 1024 fail with OSG_STATUS_INVALID_ARGUMENT.
 * - user_agent (when user_agent_len > 0) must be valid HTTP header field-value
 *   ASCII (printable ASCII 0x20..0x7E or HTAB 0x09).
 * - OsgRuntime is bound to the creating process PID and returns
 *   OSG_STATUS_FAILED_PRECONDITION if called after fork(). */
typedef struct OsgRuntimeOptions {
  uint32_t struct_size;
  uint32_t worker_threads;
  const char* user_agent;
  size_t user_agent_len;
} OsgRuntimeOptions;

/* Request for open_read:
 * - struct_size must equal sizeof(OsgOpenReadRequest).
 * - reserved0 and all bytes of reserved must be 0.
 * - bucket must be a bare GCS bucket name (no "gs://", "/", "?", "#", or whitespace).
 * - object must be a valid canonical GCS object path accepted verbatim by Path::parse.
 * - generation must be > 0 when has_generation != 0. */
typedef struct OsgOpenReadRequest {
  uint32_t struct_size;
  uint32_t reserved0;
  const char* bucket;
  size_t bucket_len;
  const char* object;
  size_t object_len;
  int64_t generation;
  uint8_t has_generation;
  uint8_t range_kind;
  uint8_t reserved[6];
  uint64_t range_start;
  uint64_t range_end;
  uint64_t suffix_length;
} OsgOpenReadRequest;

/* IN/OUT metadata for open_read:
 * - Caller must initialize struct_size >= sizeof(OsgReadMeta) before open_read.
 * - On success, open_read writes sizeof(OsgReadMeta) bytes and sets struct_size
 *   to sizeof(OsgReadMeta). */
typedef struct OsgReadMeta {
  uint32_t struct_size;
  uint32_t reserved;
  uint64_t object_size;
  uint64_t range_start;
  uint64_t range_end;
  int64_t generation;
  uint8_t has_generation;
  uint8_t reserved2[7];
} OsgReadMeta;

/* Zero-copy chunk returned by read_stream_next_chunk:
 * - On clean EOF, returns OSG_STATUS_OK with {NULL, 0, NULL}.
 * - After a mid-stream error, subsequent read_stream_next_chunk calls continue
 *   returning an error status rather than clean EOF.
 * - Non-null handle must be released exactly once via chunk_release (valid even
 *   after read_stream_close / runtime_destroy). */
typedef struct OsgChunk {
  const uint8_t* data;
  size_t len;
  void* handle;
} OsgChunk;

typedef struct OsgVtable {
  uint32_t abi_version;
  uint32_t struct_size;
  void (*status_free)(OsgStatus*);
  OsgStatus (*runtime_create)(const OsgRuntimeOptions*, OsgRuntime**);
  int64_t (*runtime_pid)(const OsgRuntime*);
  void (*runtime_destroy)(OsgRuntime*);
  OsgStatus (*open_read)(OsgRuntime*, const OsgOpenReadRequest*, OsgReadMeta*,
                         OsgReadStream**);
  OsgStatus (*read_stream_next_chunk)(OsgReadStream*, OsgChunk*);
  void (*chunk_release)(void*);
  void (*read_stream_close)(OsgReadStream*);
} OsgVtable;

/* Compatibility export returning the v1 streaming read vtable.
 * Callers negotiating ABI 1.2 via object_store_gcs_ffi_get_api() in
 * object_store_gcs_ffi.h receive this same OsgVtable in ObjectStoreGcsFfiV1.streaming. */
const OsgVtable* object_store_gcs_vtable(void);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* OBJECT_STORE_GCS_H_ */

#ifndef OBJECT_STORE_GCS_FFI_H_
#define OBJECT_STORE_GCS_FFI_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OBJECT_STORE_GCS_FFI_ABI_MAJOR 1u
#define OBJECT_STORE_GCS_FFI_ABI_MINOR 3u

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

/* Non-owning byte slice for chunked writes and ABI 1.3 chunked reads. */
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

/*
 * Chunked read result delivered to ObjectStoreGcsChunkedReadCallback on
 * status_code == OK (ABI 1.3+).
 * chunks[0..num_chunks) contains non-empty slices in logical byte order whose
 * lengths sum to total_len. If buffer != NULL, the caller takes ownership and
 * MUST free it via api->buffer_free(buffer); both the chunks array and every
 * chunk's data pointer remain valid until buffer_free. For empty values
 * (total_len == 0), chunks == NULL, num_chunks == 0, and buffer == NULL.
 * validated_at_unix_ns is the start of the live generation check in Unix
 * nanoseconds, or 0 for fresh reads.
 */
typedef struct ObjectStoreGcsChunkedReadResult {
  uint32_t kind;
  uint8_t has_generation;
  int64_t generation;
  const ObjectStoreGcsByteSlice* chunks;
  size_t num_chunks;
  size_t total_len;
  ObjectStoreGcsBuffer* buffer;
  int64_t validated_at_unix_ns;
} ObjectStoreGcsChunkedReadResult;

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

typedef void (*ObjectStoreGcsChunkedReadCallback)(
    void* user_data,
    int32_t status_code,
    const char* error_msg,
    size_t error_msg_len,
    const ObjectStoreGcsChunkedReadResult* result);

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

  /* Optional ABI 1.1 extension. Check abi_major == 1, abi_minor >= 1,
   * struct_size >= offsetof(ObjectStoreGcsFfiV1, read_cached) + sizeof(api->read_cached),
   * and read_cached != NULL before use.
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

  /* Optional ABI 1.2 extension. Check abi_major == 1, abi_minor >= 2,
   * struct_size >= offsetof(ObjectStoreGcsFfiV1, streaming) + sizeof(api->streaming),
   * and streaming != NULL before use.
   * Points to the separately versioned and sized OsgVtable for synchronous
   * streaming reads (same table returned by object_store_gcs_vtable()). */
  const OsgVtable* streaming;

  /* Optional ABI 1.3 extension. Check abi_major == 1, abi_minor >= 3,
   * struct_size >= offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) +
   *     sizeof(api->read_cached_chunked),
   * and both pointers != NULL before use. Both fields are populated together
   * only when the entire ABI 1.3 tail fits in out_api->struct_size.
   * Zero-copy counterparts to read and read_cached delivering ordered
   * non-empty byte slices owned by a single ObjectStoreGcsBuffer. */
  ObjectStoreGcsOp* (*read_chunked)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsReadOptions* options,
      ObjectStoreGcsChunkedReadCallback cb,
      void* user_data);

  ObjectStoreGcsOp* (*read_cached_chunked)(
      ObjectStoreGcsStore* store,
      const char* key,
      size_t key_len,
      const ObjectStoreGcsReadOptions* options,
      ObjectStoreGcsChunkedReadCallback cb,
      void* user_data);
} ObjectStoreGcsFfiV1;

/*
 * Negotiated C-ABI handshake entrypoint (exported alongside the legacy
 * object_store_gcs_vtable() compatibility symbol).
 * Caller initializes out_api->struct_size to its allocated table capacity
 * (typically sizeof(ObjectStoreGcsFfiV1)).
 * Writes only complete fields that fit within the caller's capacity and sets
 * out_api->struct_size to the populated prefix length on success.
 * Returns OBJECT_STORE_GCS_STATUS_OK (0) on success; non-zero on ABI mismatch
 * or invalid arguments (writing supported abi_major/abi_minor if out_api != NULL
 * and struct_size >= offsetof(ObjectStoreGcsFfiV1, abi_minor) + sizeof(uint32_t)).
 */
int32_t object_store_gcs_ffi_get_api(uint32_t requested_abi_major,
                                     ObjectStoreGcsFfiV1* out_api);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* OBJECT_STORE_GCS_FFI_H_ */
