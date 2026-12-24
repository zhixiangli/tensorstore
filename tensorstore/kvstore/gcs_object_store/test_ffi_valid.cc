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

}  // namespace

extern "C" {

#if defined(_WIN32)
__declspec(dllexport)
#else
__attribute__((visibility("default")))
#endif
int32_t object_store_gcs_ffi_get_api(uint32_t requested_abi_major,
                                     ObjectStoreGcsFfiV1* out_api) {
  if (out_api == nullptr || out_api->struct_size < sizeof(ObjectStoreGcsFfiV1)) {
    return OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT;
  }
  out_api->abi_major = OBJECT_STORE_GCS_FFI_ABI_MAJOR;
  out_api->abi_minor = OBJECT_STORE_GCS_FFI_ABI_MINOR;
  if (requested_abi_major != OBJECT_STORE_GCS_FFI_ABI_MAJOR) {
    return OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION;
  }
  out_api->struct_size = sizeof(ObjectStoreGcsFfiV1);
  out_api->store_open = &StubStoreOpen;
  out_api->store_destroy = &StubStoreDestroy;
  out_api->read = &StubRead;
  out_api->write = &StubWrite;
  out_api->delete_object = &StubDeleteObject;
  out_api->list = &StubList;
  out_api->op_cancel = &StubOpCancel;
  out_api->op_destroy = &StubOpDestroy;
  out_api->buffer_free = &StubBufferFree;
  return OBJECT_STORE_GCS_STATUS_OK;
}

}  // extern "C"
