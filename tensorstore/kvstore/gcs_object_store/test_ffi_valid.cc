// Copyright 2026 The TensorStore Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <stddef.h>
#include <stdint.h>

#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"

namespace {

#if defined(_WIN32)
#define TEST_FFI_EXPORT __declspec(dllexport)
#else
#define TEST_FFI_EXPORT __attribute__((visibility("default")))
#endif

void StubStatusFree(OsgStatus* /*status*/) {}

OsgStatus StubRuntimeCreate(const OsgRuntimeOptions* /*options*/,
                            OsgRuntime** /*out_runtime*/) {
  return OsgStatus{OSG_STATUS_UNIMPLEMENTED, nullptr, 0};
}

int64_t StubRuntimePid(const OsgRuntime* /*runtime*/) { return 0; }
void StubRuntimeDestroy(OsgRuntime* /*runtime*/) {}

OsgStatus StubOpenRead(OsgRuntime* /*runtime*/,
                       const OsgOpenReadRequest* /*req*/,
                       OsgReadMeta* /*out_meta*/,
                       OsgReadStream** /*out_stream*/) {
  return OsgStatus{OSG_STATUS_UNIMPLEMENTED, nullptr, 0};
}

OsgStatus StubReadStreamNextChunk(OsgReadStream* /*stream*/,
                                  OsgChunk* /*out_chunk*/) {
  return OsgStatus{OSG_STATUS_UNIMPLEMENTED, nullptr, 0};
}

void StubChunkRelease(void* /*handle*/) {}
void StubReadStreamClose(OsgReadStream* /*stream*/) {}

[[maybe_unused]] const OsgVtable kValidOsgVtable = {
    OBJECT_STORE_GCS_ABI_VERSION,
    sizeof(OsgVtable),
    &StubStatusFree,
    &StubRuntimeCreate,
    &StubRuntimePid,
    &StubRuntimeDestroy,
    &StubOpenRead,
    &StubReadStreamNextChunk,
    &StubChunkRelease,
    &StubReadStreamClose,
};

#if defined(TEST_FFI_VARIANT_MALFORMED_BAD_VTABLE)
const OsgVtable kBadOsgVtable = {
    99u,
    sizeof(OsgVtable),
    &StubStatusFree,
    &StubRuntimeCreate,
    &StubRuntimePid,
    &StubRuntimeDestroy,
    &StubOpenRead,
    &StubReadStreamNextChunk,
    &StubChunkRelease,
    &StubReadStreamClose,
};
#endif

#if !defined(TEST_FFI_VARIANT_LEGACY_ONLY)

ObjectStoreGcsOp* StubStoreOpen(const ObjectStoreGcsOpenConfig* /*config*/,
                                ObjectStoreGcsOpenCallback /*cb*/,
                                void* /*user_data*/) {
  return nullptr;
}

void StubStoreDestroy(ObjectStoreGcsStore* /*store*/) {}

ObjectStoreGcsOp* StubRead(ObjectStoreGcsStore* /*store*/, const char* /*key*/,
                           size_t /*key_len*/,
                           const ObjectStoreGcsReadOptions* /*options*/,
                           ObjectStoreGcsReadCallback /*cb*/,
                           void* /*user_data*/) {
  return nullptr;
}

[[maybe_unused]] ObjectStoreGcsOp* StubReadCached(
    ObjectStoreGcsStore* /*store*/, const char* /*key*/, size_t /*key_len*/,
    const ObjectStoreGcsReadOptions* /*options*/,
    ObjectStoreGcsReadCallback /*cb*/, void* /*user_data*/) {
  return nullptr;
}

[[maybe_unused]] ObjectStoreGcsOp* StubReadChunked(
    ObjectStoreGcsStore* /*store*/, const char* /*key*/, size_t /*key_len*/,
    const ObjectStoreGcsReadOptions* /*options*/,
    ObjectStoreGcsChunkedReadCallback /*cb*/, void* /*user_data*/) {
  return nullptr;
}

[[maybe_unused]] ObjectStoreGcsOp* StubReadCachedChunked(
    ObjectStoreGcsStore* /*store*/, const char* /*key*/, size_t /*key_len*/,
    const ObjectStoreGcsReadOptions* /*options*/,
    ObjectStoreGcsChunkedReadCallback /*cb*/, void* /*user_data*/) {
  return nullptr;
}

ObjectStoreGcsOp* StubWrite(ObjectStoreGcsStore* /*store*/, const char* /*key*/,
                            size_t /*key_len*/,
                            const ObjectStoreGcsByteSlice* /*chunks*/,
                            size_t /*num_chunks*/,
                            ObjectStoreGcsReleaseFn /*release_fn*/,
                            void* /*release_ctx*/,
                            const ObjectStoreGcsWriteOptions* /*options*/,
                            ObjectStoreGcsWriteCallback /*cb*/,
                            void* /*user_data*/) {
  return nullptr;
}

ObjectStoreGcsOp* StubDeleteObject(
    ObjectStoreGcsStore* /*store*/, const char* /*key*/, size_t /*key_len*/,
    const ObjectStoreGcsWriteOptions* /*options*/,
    ObjectStoreGcsDeleteCallback /*cb*/, void* /*user_data*/) {
  return nullptr;
}

ObjectStoreGcsOp* StubList(ObjectStoreGcsStore* /*store*/,
                           const char* /*inclusive_min*/,
                           size_t /*inclusive_min_len*/,
                           const char* /*exclusive_max*/,
                           size_t /*exclusive_max_len*/,
                           ObjectStoreGcsListPageCallback /*on_page*/,
                           ObjectStoreGcsListDoneCallback /*on_done*/,
                           void* /*user_data*/) {
  return nullptr;
}

void StubOpCancel(ObjectStoreGcsOp* /*op*/) {}
void StubOpDestroy(ObjectStoreGcsOp* /*op*/) {}
void StubBufferFree(ObjectStoreGcsBuffer* /*buffer*/) {}

void PopulateBaseV10(ObjectStoreGcsFfiV1* out_api) {
  out_api->abi_major = OBJECT_STORE_GCS_FFI_ABI_MAJOR;
  out_api->store_open = &StubStoreOpen;
  out_api->store_destroy = &StubStoreDestroy;
  out_api->read = &StubRead;
  out_api->write = &StubWrite;
  out_api->delete_object = &StubDeleteObject;
  out_api->list = &StubList;
  out_api->op_cancel = &StubOpCancel;
  out_api->op_destroy = &StubOpDestroy;
  out_api->buffer_free = &StubBufferFree;
}

#endif  // !defined(TEST_FFI_VARIANT_LEGACY_ONLY)

}  // namespace

extern "C" {

#if defined(TEST_FFI_VARIANT_LEGACY_ONLY)
TEST_FFI_EXPORT const OsgVtable* object_store_gcs_vtable(void) {
  return &kValidOsgVtable;
}
#else
TEST_FFI_EXPORT int32_t object_store_gcs_ffi_get_api(
    uint32_t requested_abi_major, ObjectStoreGcsFfiV1* out_api) {
  [[maybe_unused]] constexpr size_t kAbi10End =
      offsetof(ObjectStoreGcsFfiV1, buffer_free) +
      sizeof(ObjectStoreGcsFfiV1::buffer_free);
  [[maybe_unused]] constexpr size_t kAbi11End =
      offsetof(ObjectStoreGcsFfiV1, read_cached) +
      sizeof(ObjectStoreGcsFfiV1::read_cached);
  [[maybe_unused]] constexpr size_t kAbi12End =
      offsetof(ObjectStoreGcsFfiV1, streaming) +
      sizeof(ObjectStoreGcsFfiV1::streaming);
  [[maybe_unused]] constexpr size_t kAbi13End =
      offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) +
      sizeof(ObjectStoreGcsFfiV1::read_cached_chunked);

  if (out_api == nullptr) {
    return OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT;
  }
  const size_t capacity = out_api->struct_size;
  if (capacity >=
      offsetof(ObjectStoreGcsFfiV1, abi_minor) + sizeof(uint32_t)) {
    out_api->abi_major = OBJECT_STORE_GCS_FFI_ABI_MAJOR;
    out_api->abi_minor = OBJECT_STORE_GCS_FFI_ABI_MINOR;
  }
  if (requested_abi_major != OBJECT_STORE_GCS_FFI_ABI_MAJOR) {
    return OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION;
  }
  if (capacity < kAbi10End) {
    return OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT;
  }

  PopulateBaseV10(out_api);

#if defined(TEST_FFI_VARIANT_V10)
  out_api->abi_minor = 0u;
  out_api->struct_size = kAbi10End;
#elif defined(TEST_FFI_VARIANT_V11)
  out_api->abi_minor = 1u;
  out_api->struct_size = kAbi10End;
  if (capacity >= kAbi11End) {
    out_api->read_cached = &StubReadCached;
    out_api->struct_size = kAbi11End;
  }
#elif defined(TEST_FFI_VARIANT_V12)
  out_api->abi_minor = 2u;
  out_api->struct_size = kAbi10End;
  if (capacity >= kAbi11End) {
    out_api->read_cached = &StubReadCached;
    out_api->struct_size = kAbi11End;
  }
  if (capacity >= kAbi12End) {
    out_api->streaming = &kValidOsgVtable;
    out_api->struct_size = kAbi12End;
  }
#elif defined(TEST_FFI_VARIANT_V13) || defined(TEST_FFI_VARIANT_V14)
#if defined(TEST_FFI_VARIANT_V14)
  out_api->abi_minor = 4u;
#else
  out_api->abi_minor = 3u;
#endif
  out_api->struct_size = kAbi10End;
  if (capacity >= kAbi11End) {
    out_api->read_cached = &StubReadCached;
    out_api->struct_size = kAbi11End;
  }
  if (capacity >= kAbi12End) {
    out_api->streaming = &kValidOsgVtable;
    out_api->struct_size = kAbi12End;
  }
  if (capacity >= kAbi13End) {
    out_api->read_chunked = &StubReadChunked;
    out_api->read_cached_chunked = &StubReadCachedChunked;
    out_api->struct_size = kAbi13End;
  }
#elif defined(TEST_FFI_VARIANT_MALFORMED_V13_NULL_READ_CHUNKED)
  out_api->abi_minor = 3u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kValidOsgVtable;
  out_api->read_chunked = nullptr;
  out_api->read_cached_chunked = &StubReadCachedChunked;
  out_api->struct_size = kAbi13End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_V13_NULL_READ_CACHED_CHUNKED)
  out_api->abi_minor = 3u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kValidOsgVtable;
  out_api->read_chunked = &StubReadChunked;
  out_api->read_cached_chunked = nullptr;
  out_api->struct_size = kAbi13End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_V13_PARTIAL_TAIL)
  out_api->abi_minor = 3u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kValidOsgVtable;
  out_api->read_chunked = &StubReadChunked;
  out_api->struct_size = offsetof(ObjectStoreGcsFfiV1, read_cached_chunked);
#elif defined(TEST_FFI_VARIANT_MALFORMED_V11_NULL_READ_CACHED)
  out_api->abi_minor = 1u;
  out_api->read_cached = nullptr;
  out_api->struct_size = kAbi11End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_V12_NULL_STREAMING)
  out_api->abi_minor = 2u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = nullptr;
  out_api->struct_size = kAbi12End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_PARTIAL_TAIL)
  out_api->abi_minor = 2u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kValidOsgVtable;
  out_api->struct_size = kAbi11End + 4;
#elif defined(TEST_FFI_VARIANT_MALFORMED_BAD_VTABLE)
  out_api->abi_minor = 2u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kBadOsgVtable;
  out_api->struct_size = kAbi12End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_V10_OVERSIZED)
  out_api->abi_minor = 0u;
  out_api->read_cached = nullptr;
  out_api->struct_size = kAbi11End;
#elif defined(TEST_FFI_VARIANT_MALFORMED_EXCEEDS_CAPACITY)
  out_api->abi_minor = 2u;
  out_api->read_cached = &StubReadCached;
  out_api->streaming = &kValidOsgVtable;
  out_api->struct_size = sizeof(ObjectStoreGcsFfiV1) + 8;
#else  // ABI 1.3 default
  out_api->abi_minor = OBJECT_STORE_GCS_FFI_ABI_MINOR;
  out_api->struct_size = kAbi10End;
  if (capacity >= kAbi11End) {
    out_api->read_cached = &StubReadCached;
    out_api->struct_size = kAbi11End;
  }
  if (capacity >= kAbi12End) {
    out_api->streaming = &kValidOsgVtable;
    out_api->struct_size = kAbi12End;
  }
  if (capacity >= kAbi13End) {
    out_api->read_chunked = &StubReadChunked;
    out_api->read_cached_chunked = &StubReadCachedChunked;
    out_api->struct_size = kAbi13End;
  }
#endif
  return OBJECT_STORE_GCS_STATUS_OK;
}
#endif

}  // extern "C"
