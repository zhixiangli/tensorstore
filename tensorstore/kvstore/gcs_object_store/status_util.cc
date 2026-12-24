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

#include "tensorstore/kvstore/gcs_object_store/status_util.h"

#include <stdint.h>

#include <string_view>

#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/types/source_location.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/util/result.h"

namespace tensorstore {
namespace internal_gcs_object_store {

absl::Status FfiStatusToAbslStatus(int32_t code, std::string_view msg,
                                   absl::SourceLocation loc) {
  switch (code) {
    case OBJECT_STORE_GCS_STATUS_OK:
      return absl::OkStatus();
    case OBJECT_STORE_GCS_STATUS_CANCELLED:
      return absl::Status(absl::StatusCode::kCancelled, msg, loc);
    case OBJECT_STORE_GCS_STATUS_UNKNOWN:
      return absl::Status(absl::StatusCode::kUnknown, msg, loc);
    case OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT:
      return absl::Status(absl::StatusCode::kInvalidArgument, msg, loc);
    case OBJECT_STORE_GCS_STATUS_DEADLINE_EXCEEDED:
      return absl::Status(absl::StatusCode::kDeadlineExceeded, msg, loc);
    case OBJECT_STORE_GCS_STATUS_NOT_FOUND:
      return absl::Status(absl::StatusCode::kNotFound, msg, loc);
    case OBJECT_STORE_GCS_STATUS_ALREADY_EXISTS:
      return absl::Status(absl::StatusCode::kAlreadyExists, msg, loc);
    case OBJECT_STORE_GCS_STATUS_PERMISSION_DENIED:
      return absl::Status(absl::StatusCode::kPermissionDenied, msg, loc);
    case OBJECT_STORE_GCS_STATUS_RESOURCE_EXHAUSTED:
      return absl::Status(absl::StatusCode::kResourceExhausted, msg, loc);
    case OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION:
      return absl::Status(absl::StatusCode::kFailedPrecondition, msg, loc);
    case OBJECT_STORE_GCS_STATUS_ABORTED:
      return absl::Status(absl::StatusCode::kAborted, msg, loc);
    case OBJECT_STORE_GCS_STATUS_OUT_OF_RANGE:
      return absl::Status(absl::StatusCode::kOutOfRange, msg, loc);
    case OBJECT_STORE_GCS_STATUS_UNIMPLEMENTED:
      return absl::Status(absl::StatusCode::kUnimplemented, msg, loc);
    case OBJECT_STORE_GCS_STATUS_INTERNAL:
      return absl::Status(absl::StatusCode::kInternal, msg, loc);
    case OBJECT_STORE_GCS_STATUS_UNAVAILABLE:
      return absl::Status(absl::StatusCode::kUnavailable, msg, loc);
    case OBJECT_STORE_GCS_STATUS_DATA_LOSS:
      return absl::Status(absl::StatusCode::kDataLoss, msg, loc);
    case OBJECT_STORE_GCS_STATUS_UNAUTHENTICATED:
      return absl::Status(absl::StatusCode::kUnauthenticated, msg, loc);
    default:
      return absl::Status(
          absl::StatusCode::kUnknown,
          absl::StrFormat("Unknown object_store_gcs FFI status code %d: %s",
                          code, msg),
          loc);
  }
}

void EncodeGenerationPrecondition(const StorageGeneration& gen,
                                  uint8_t* has_cond, uint8_t* is_no_value,
                                  int64_t* out_gen) {
  if (StorageGeneration::IsUnknown(gen)) {
    *has_cond = 0;
    *is_no_value = 0;
    *out_gen = 0;
  } else if (StorageGeneration::IsNoValue(gen)) {
    *has_cond = 1;
    *is_no_value = 1;
    *out_gen = 0;
  } else {
    *has_cond = 1;
    *is_no_value = 0;
    *out_gen = static_cast<int64_t>(StorageGeneration::ToUint64(gen));
  }
}

Result<StorageGeneration> DecodeStorageGeneration(int64_t gen) {
  if (gen <= 0) {
    return absl::InternalError(absl::StrFormat(
        "Invalid GCS object generation from FFI: expected > 0, got %d", gen));
  }
  return StorageGeneration::FromUint64(static_cast<uint64_t>(gen));
}

absl::Status ValidateByteRangeRequest(
    const OptionalByteRangeRequest& byte_range, absl::SourceLocation loc) {
  if (!byte_range.SatisfiesInvariants()) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        absl::StrFormat("Invalid byte range: %v", byte_range),
                        loc);
  }
  return absl::OkStatus();
}

}  // namespace internal_gcs_object_store
}  // namespace tensorstore
