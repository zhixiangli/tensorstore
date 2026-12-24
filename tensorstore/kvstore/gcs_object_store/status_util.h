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

#ifndef TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_STATUS_UTIL_H_
#define TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_STATUS_UTIL_H_

#include <stdint.h>

#include <string_view>

#include "absl/status/status.h"
#include "absl/types/source_location.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/util/result.h"

namespace tensorstore {
namespace internal_gcs_object_store {

/// Converts an FFI `ObjectStoreGcsStatusCode` and UTF-8 message into an
/// `absl::Status`.
absl::Status FfiStatusToAbslStatus(
    int32_t code, std::string_view msg,
    absl::SourceLocation loc = absl::SourceLocation::current());

/// Encodes a TensorStore `StorageGeneration` precondition into the FFI
/// (`has_cond`, `is_no_value`, `out_gen`) tuple.
void EncodeGenerationPrecondition(const StorageGeneration& gen,
                                  uint8_t* has_cond, uint8_t* is_no_value,
                                  int64_t* out_gen);

/// Decodes a positive GCS generation number from the FFI into a
/// `StorageGeneration`. Returns `kInternal` if `gen <= 0`.
Result<StorageGeneration> DecodeStorageGeneration(int64_t gen);

/// Validates an `OptionalByteRangeRequest` before forwarding to FFI.
/// Returns `kInvalidArgument` if `!byte_range.SatisfiesInvariants()`.
absl::Status ValidateByteRangeRequest(
    const OptionalByteRangeRequest& byte_range,
    absl::SourceLocation loc = absl::SourceLocation::current());

}  // namespace internal_gcs_object_store
}  // namespace tensorstore

#endif  // TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_STATUS_UTIL_H_
