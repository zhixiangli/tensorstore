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

#include <stdint.h>

#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"

extern "C" {

#if defined(_WIN32)
__declspec(dllexport)
#else
__attribute__((visibility("default")))
#endif
int32_t object_store_gcs_ffi_get_api(uint32_t /*requested_abi_major*/,
                                     ObjectStoreGcsFfiV1* out_api) {
  if (out_api != nullptr) {
    out_api->abi_major = 99;
    out_api->abi_minor = 0;
  }
  return OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION;
}

}  // extern "C"
