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

#include "tensorstore/kvstore/gcs_object_store/gcs_object_store.h"

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <deque>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/thread_annotations.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_format.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include <nlohmann/json.hpp>
#include "tensorstore/context.h"
#include "tensorstore/internal/data_copy_concurrency_resource.h"
#include "tensorstore/internal/global_initializer.h"
#include "tensorstore/internal/intrusive_ptr.h"
#include "tensorstore/internal/json_binding/enum.h"
#include "tensorstore/internal/json_binding/json_binding.h"
#include "tensorstore/internal/log/verbose_flag.h"
#include "tensorstore/internal/uri/parse.h"
#include "tensorstore/internal/uri/percent_coder.h"
#include "tensorstore/json_serialization_options_base.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/common_metrics.h"
#include "tensorstore/kvstore/driver.h"
#include "tensorstore/kvstore/gcs/exp_credentials_resource.h"
#include "tensorstore/kvstore/gcs/exp_credentials_spec.h"
#include "tensorstore/kvstore/gcs/gcs_resource.h"
#include "tensorstore/kvstore/gcs/validate.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_loader.h"
#include "tensorstore/kvstore/gcs_object_store/status_util.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/kvstore/generic_coalescing_batch_util.h"
#include "tensorstore/kvstore/key_range.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/kvstore/read_result.h"
#include "tensorstore/kvstore/registry.h"
#include "tensorstore/kvstore/spec.h"
#include "tensorstore/kvstore/url_registry.h"
#include "tensorstore/util/execution/any_receiver.h"
#include "tensorstore/util/execution/execution.h"
#include "tensorstore/util/executor.h"
#include "tensorstore/util/future.h"
#include "tensorstore/util/quote_string.h"
#include "tensorstore/util/result.h"
#include "tensorstore/util/status.h"

// specializations
#include "tensorstore/internal/cache_key/absl_time.h"  // IWYU pragma: keep
#include "tensorstore/internal/cache_key/std_optional.h"  // IWYU pragma: keep
#include "tensorstore/internal/context_binding.h"  // IWYU pragma: keep
#include "tensorstore/internal/json_binding/absl_time.h"  // IWYU pragma: keep
#include "tensorstore/internal/json_binding/bindable.h"  // IWYU pragma: keep
#include "tensorstore/internal/json_binding/std_optional.h"  // IWYU pragma: keep
#include "tensorstore/serialization/absl_time.h"  // IWYU pragma: keep
#include "tensorstore/serialization/fwd.h"  // IWYU pragma: keep

namespace jb = tensorstore::internal_json_binding;

using ::tensorstore::internal::DataCopyConcurrencyResource;
using ::tensorstore::internal_storage_gcs::ExperimentalGcsGrpcCredentials;
using ::tensorstore::internal_storage_gcs::ExperimentalGcsGrpcCredentialsSpec;
using ::tensorstore::internal_storage_gcs::GcsRequestRetries;
using ::tensorstore::internal_storage_gcs::GcsUserProjectResource;
using ::tensorstore::internal_storage_gcs::IsValidBucketName;
using ::tensorstore::internal_storage_gcs::IsValidObjectName;
using ::tensorstore::internal_storage_gcs::IsValidStorageGeneration;
using ::tensorstore::kvstore::ListEntry;
using ::tensorstore::kvstore::ListReceiver;

namespace tensorstore {
namespace internal_gcs_object_store {
namespace {

ABSL_CONST_INIT static internal_kvstore::CommonMetrics gcs_object_store_metrics;

TENSORSTORE_GLOBAL_INITIALIZER {
  TENSORSTORE_KVSTORE_REGISTER_COMMON_METRICS(&gcs_object_store_metrics,
                                              gcs_object_store);
}

ABSL_CONST_INIT internal_log::VerboseFlag gcs_object_store_logging(
    "gcs_object_store");

constexpr auto ReadModeJsonBinder = [](auto is_loading, const auto& options,
                                       auto* obj, auto* j) {
  return jb::Enum<GcsObjectStoreReadMode, std::string_view>({
      {GcsObjectStoreReadMode::kAuto, "auto"},
      {GcsObjectStoreReadMode::kBidi, "bidi"},
      {GcsObjectStoreReadMode::kHttp, "http"},
  })(is_loading, options, obj, j);
};

absl::Status ValidateEndpoint(std::string_view endpoint) {
  if (endpoint.empty()) return absl::OkStatus();
  auto parsed = internal_uri::ParseGenericUri(endpoint);
  if (!parsed.has_authority_delimiter ||
      (parsed.scheme != "http" && parsed.scheme != "https")) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "Invalid gcs_object_store endpoint %s: must start with http:// or "
        "https://",
        internal_uri::RedactUrlForError(endpoint)));
  }
  if (parsed.authority.empty() ||
      !internal_uri::IsValidHttpAuthority(parsed.authority)) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "Invalid gcs_object_store endpoint %s: authority must be host[:port] "
        "without userinfo",
        internal_uri::RedactUrlForError(endpoint)));
  }
  return internal_uri::EnsureNoQueryOrFragment(parsed);
}

ObjectStoreGcsStr ToFfiStr(std::string_view s) {
  if (s.empty()) return ObjectStoreGcsStr{nullptr, 0};
  return ObjectStoreGcsStr{s.data(), s.size()};
}

uint32_t ToFfiReadMode(std::optional<GcsObjectStoreReadMode> mode) {
  if (!mode.has_value()) return OBJECT_STORE_GCS_READ_MODE_DEFAULT;
  switch (*mode) {
    case GcsObjectStoreReadMode::kAuto:
      return OBJECT_STORE_GCS_READ_MODE_AUTO;
    case GcsObjectStoreReadMode::kBidi:
      return OBJECT_STORE_GCS_READ_MODE_BIDI;
    case GcsObjectStoreReadMode::kHttp:
      return OBJECT_STORE_GCS_READ_MODE_HTTP;
  }
  return OBJECT_STORE_GCS_READ_MODE_DEFAULT;
}

uint64_t DurationToPositiveMs(absl::Duration d) {
  if (d <= absl::ZeroDuration()) return 0;
  int64_t ms = absl::ToInt64Milliseconds(d);
  return static_cast<uint64_t>(std::max<int64_t>(1, ms));
}

struct ExtractedCredentials {
  uint8_t anonymous = 0;
  std::string credentials_path;
  std::string credentials_json;
  std::string bearer_token;
};

Result<ExtractedCredentials> ExtractCredentials(
    const ExperimentalGcsGrpcCredentialsSpec& spec) {
  ::nlohmann::json::object_t creds_json;
  ExperimentalGcsGrpcCredentialsSpec::PartialBinder binder;
  TENSORSTORE_RETURN_IF_ERROR(binder(
      std::false_type{}, tensorstore::IncludeDefaults{false}, &spec,
      &creds_json));

  ExtractedCredentials out;
  const std::string cred_type = spec.GetType();
  if (cred_type.empty() || cred_type == "google_default") {
    return out;
  }
  if (cred_type == "insecure") {
    out.anonymous = 1;
    return out;
  }
  if (cred_type == "access_token") {
    auto tok_it = creds_json.find("access_token");
    if (tok_it == creds_json.end() || !tok_it->second.is_string() ||
        tok_it->second.get_ref<const std::string&>().empty()) {
      return absl::InvalidArgumentError(
          "access_token credential requires a non-empty access_token field");
    }
    out.bearer_token = tok_it->second.get<std::string>();
    return out;
  }
  if (cred_type == "service_account") {
    auto path_it = creds_json.find("path");
    if (path_it != creds_json.end() && path_it->second.is_string() &&
        !path_it->second.get_ref<const std::string&>().empty()) {
      out.credentials_path = path_it->second.get<std::string>();
      return out;
    }
    const size_t min_keys = creds_json.count("type") != 0 ? 1 : 0;
    if (creds_json.size() <= min_keys) {
      return absl::InvalidArgumentError(
          "service_account credential must specify either a path or inline "
          "JSON fields");
    }
    if (creds_json.count("type") == 0) {
      creds_json["type"] = "service_account";
    }
    out.credentials_json = ::nlohmann::json(creds_json).dump();
    return out;
  }
  return absl::UnimplementedError(absl::StrFormat(
      "gcs_object_store does not support experimental_gcs_grpc_credentials "
      "type %v",
      QuoteString(cred_type)));
}

// Thread-safe owner for an `ObjectStoreGcsOp*` cancellation token.
// Owned inside a ref-counted operation state so `~FfiOpHandle()` (which calls
// `op_destroy`) only runs after both `SetOp()`, all `Cancel()` calls, and the
// FFI completion callback have finished.
class FfiOpHandle {
 public:
  explicit FfiOpHandle(const ObjectStoreGcsFfiV1* api) : api_(api) {}

  ~FfiOpHandle() {
    ObjectStoreGcsOp* op = nullptr;
    {
      absl::MutexLock lock(mutex_);
      op = std::exchange(op_, nullptr);
    }
    if (op != nullptr) {
      api_->op_destroy(op);
    }
  }

  void SetOp(ObjectStoreGcsOp* op) {
    bool should_cancel = false;
    {
      absl::MutexLock lock(mutex_);
      op_ = op;
      should_cancel = cancelled_;
    }
    if (should_cancel && op != nullptr) {
      api_->op_cancel(op);
    }
  }

  void Cancel() {
    ObjectStoreGcsOp* op = nullptr;
    {
      absl::MutexLock lock(mutex_);
      if (cancelled_) return;
      cancelled_ = true;
      op = op_;
    }
    if (op != nullptr) {
      api_->op_cancel(op);
    }
  }

 private:
  const ObjectStoreGcsFfiV1* api_;
  absl::Mutex mutex_;
  ObjectStoreGcsOp* op_ ABSL_GUARDED_BY(mutex_) = nullptr;
  bool cancelled_ ABSL_GUARDED_BY(mutex_) = false;
};

struct OpenOp : public internal::AtomicReferenceCount<OpenOp> {
  const ObjectStoreGcsFfiV1* api;
  GcsObjectStoreSpecData spec;
  ExtractedCredentials creds;
  std::string user_project_str;
  Promise<kvstore::DriverPtr> promise;
  FfiOpHandle op;

  OpenOp(const ObjectStoreGcsFfiV1* api, GcsObjectStoreSpecData spec,
         ExtractedCredentials creds, std::string user_project_str,
         Promise<kvstore::DriverPtr> promise)
      : api(api),
        spec(std::move(spec)),
        creds(std::move(creds)),
        user_project_str(std::move(user_project_str)),
        promise(std::move(promise)),
        op(api) {}

  static void OnComplete(void* user_data, int32_t status_code,
                         const char* error_msg, size_t error_msg_len,
                         ObjectStoreGcsStore* store) {
    internal::IntrusivePtr<OpenOp> self(static_cast<OpenOp*>(user_data),
                                        internal::adopt_object_ref);
    absl::Status status = FfiStatusToAbslStatus(
        status_code,
        std::string_view(error_msg ? error_msg : "", error_msg_len));
    if (!status.ok()) {
      if (store != nullptr) {
        self->api->store_destroy(store);
      }
      if (!self->promise.result_needed()) return;
      auto executor = self->spec.data_copy_concurrency->executor;
      executor([self = std::move(self), status = std::move(status)]() mutable {
        self->promise.SetResult(std::move(status));
      });
      return;
    }
    if (store == nullptr) {
      if (!self->promise.result_needed()) return;
      auto executor = self->spec.data_copy_concurrency->executor;
      executor([self = std::move(self)]() mutable {
        self->promise.SetResult(
            absl::InternalError("object_store_gcs store_open returned OK with "
                                "null store handle"));
      });
      return;
    }
    if (!self->promise.result_needed()) {
      self->api->store_destroy(store);
      return;
    }
    auto executor = self->spec.data_copy_concurrency->executor;
    auto driver = internal::MakeIntrusivePtr<GcsObjectStoreKeyValueStore>(
        self->api, store, std::move(self->spec));
    executor([self = std::move(self), driver = std::move(driver)]() mutable {
      self->promise.SetResult(std::move(driver));
    });
  }
};

struct ReadOp : public internal::AtomicReferenceCount<ReadOp> {
  internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver;
  kvstore::ReadOptions options;
  absl::Time start_time;
  Promise<kvstore::ReadResult> promise;
  FfiOpHandle op;

  ReadOp(internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver,
         kvstore::ReadOptions options, absl::Time start_time,
         Promise<kvstore::ReadResult> promise)
      : driver(std::move(driver)),
        options(std::move(options)),
        start_time(start_time),
        promise(std::move(promise)),
        op(this->driver->api()) {}

  // Only InfinitePast authorizes arbitrary-age reuse. Default and finite
  // bounds, metadata probes and generation checks always go to the service.
  bool AllowCachedRead() const {
    const auto* api = driver->api();
    return options.staleness_bound == absl::InfinitePast() &&
           (!options.byte_range.IsRange() || options.byte_range.size() != 0) &&
           StorageGeneration::IsUnknown(
               options.generation_conditions.if_equal) &&
           StorageGeneration::IsUnknown(
               options.generation_conditions.if_not_equal) &&
           HasCachedRead(*api);
  }

  static Result<kvstore::ReadResult> DecodeAborted(
      const kvstore::ReadOptions& options, absl::Time start_time,
      uint8_t has_generation, int64_t generation) {
    StorageGeneration gen;
    if (has_generation) {
      if (generation == 0 &&
          StorageGeneration::IsUnknown(options.generation_conditions.if_equal) &&
          StorageGeneration::IsNoValue(
              options.generation_conditions.if_not_equal)) {
        gen = StorageGeneration::NoValue();
      } else {
        TENSORSTORE_ASSIGN_OR_RETURN(gen, DecodeStorageGeneration(generation));
      }
    } else if (!StorageGeneration::IsUnknown(
                   options.generation_conditions.if_equal)) {
      gen = StorageGeneration::Unknown();
    } else {
      gen = options.generation_conditions.if_not_equal;
    }
    if (StorageGeneration::IsNoValue(gen)) {
      return kvstore::ReadResult::Missing(start_time);
    }
    return kvstore::ReadResult::Unspecified(
        TimestampedStorageGeneration{std::move(gen), start_time});
  }

  Result<kvstore::ReadResult> FinalizeValue(absl::Cord cord,
                                            uint8_t has_generation,
                                            int64_t generation,
                                            int64_t validated_at_unix_ns) const {
    StorageGeneration gen = StorageGeneration::Unknown();
    if (has_generation) {
      TENSORSTORE_ASSIGN_OR_RETURN(gen, DecodeStorageGeneration(generation));
    }
    gcs_object_store_metrics.bytes_read.IncrementBy(cord.size());
    // ABI 1.0 only provides the result prefix. On a cache hit, never advance
    // the validation stamp to the time of this request.
    auto stamp = start_time;
    if (AllowCachedRead() && validated_at_unix_ns != 0) {
      stamp = std::min(stamp, absl::FromUnixNanos(validated_at_unix_ns));
    }
    return kvstore::ReadResult::Value(
        std::move(cord), TimestampedStorageGeneration{std::move(gen), stamp});
  }

  static void Deliver(internal::IntrusivePtr<ReadOp> self,
                      Result<kvstore::ReadResult> read_result) {
    if (!self->promise.result_needed()) {
      return;
    }
    auto executor = self->driver->executor();
    executor([self = std::move(self),
              read_result = std::move(read_result)]() mutable {
      self->promise.SetResult(std::move(read_result));
    });
  }

  static void OnComplete(void* user_data, int32_t status_code,
                         const char* error_msg, size_t error_msg_len,
                         const ObjectStoreGcsReadResult* result) {
    internal::IntrusivePtr<ReadOp> self(static_cast<ReadOp*>(user_data),
                                        internal::adopt_object_ref);
    const auto* api = self->driver->api();

    auto latency = absl::Now() - self->start_time;
    gcs_object_store_metrics.read_latency_ms.Observe(
        absl::ToInt64Milliseconds(latency));

    Result<kvstore::ReadResult> read_result = [&]() -> Result<kvstore::ReadResult> {
      absl::Status status = FfiStatusToAbslStatus(
          status_code,
          std::string_view(error_msg ? error_msg : "", error_msg_len));
      if (!status.ok()) {
        if (result != nullptr && result->buffer != nullptr) {
          api->buffer_free(result->buffer);
        }
        return status;
      }
      if (result == nullptr) {
        return absl::InternalError(
            "object_store_gcs read returned OK with null result");
      }

      auto free_buffer_if_present = [&]() {
        if (result->buffer != nullptr) {
          api->buffer_free(result->buffer);
        }
      };

      switch (result->kind) {
        case OBJECT_STORE_GCS_READ_RESULT_MISSING: {
          free_buffer_if_present();
          return kvstore::ReadResult::Missing(self->start_time);
        }
        case OBJECT_STORE_GCS_READ_RESULT_ABORTED: {
          free_buffer_if_present();
          return DecodeAborted(self->options, self->start_time,
                               result->has_generation, result->generation);
        }
        case OBJECT_STORE_GCS_READ_RESULT_VALUE: {
          absl::Cord cord;
          if (result->buffer != nullptr) {
            if (result->len == 0) {
              api->buffer_free(result->buffer);
            } else {
              ObjectStoreGcsBuffer* buf = result->buffer;
              cord = absl::MakeCordFromExternal(
                  std::string_view(reinterpret_cast<const char*>(result->data),
                                   result->len),
                  [api, buf](std::string_view) { api->buffer_free(buf); });
            }
          } else if (result->len > 0 && result->data != nullptr) {
            cord = absl::Cord(std::string_view(
                reinterpret_cast<const char*>(result->data), result->len));
          }
          // ABI 1.0 only provides the result prefix; guard tail access behind
          // AllowCachedRead() (which requires ABI 1.1+ read_cached).
          const int64_t validated_ns =
              self->AllowCachedRead() ? result->validated_at_unix_ns : 0;
          return self->FinalizeValue(std::move(cord), result->has_generation,
                                     result->generation, validated_ns);
        }
        default: {
          free_buffer_if_present();
          return absl::InternalError(absl::StrFormat(
              "Unknown object_store_gcs read result kind: %u", result->kind));
        }
      }
    }();

    Deliver(std::move(self), std::move(read_result));
  }

  static void OnCompleteChunked(
      void* user_data, int32_t status_code, const char* error_msg,
      size_t error_msg_len, const ObjectStoreGcsChunkedReadResult* result) {
    internal::IntrusivePtr<ReadOp> self(static_cast<ReadOp*>(user_data),
                                        internal::adopt_object_ref);
    const auto* api = self->driver->api();

    auto latency = absl::Now() - self->start_time;
    gcs_object_store_metrics.read_latency_ms.Observe(
        absl::ToInt64Milliseconds(latency));

    Result<kvstore::ReadResult> read_result = [&]() -> Result<kvstore::ReadResult> {
      absl::Status status = FfiStatusToAbslStatus(
          status_code,
          std::string_view(error_msg ? error_msg : "", error_msg_len));
      if (!status.ok()) {
        if (result != nullptr && result->buffer != nullptr) {
          api->buffer_free(result->buffer);
        }
        return status;
      }
      if (result == nullptr) {
        return absl::InternalError(
            "object_store_gcs chunked read returned OK with null result");
      }

      auto free_buffer_if_present = [&]() {
        if (result->buffer != nullptr) {
          api->buffer_free(result->buffer);
        }
      };

      switch (result->kind) {
        case OBJECT_STORE_GCS_READ_RESULT_MISSING: {
          free_buffer_if_present();
          return kvstore::ReadResult::Missing(self->start_time);
        }
        case OBJECT_STORE_GCS_READ_RESULT_ABORTED: {
          free_buffer_if_present();
          return DecodeAborted(self->options, self->start_time,
                               result->has_generation, result->generation);
        }
        case OBJECT_STORE_GCS_READ_RESULT_VALUE: {
          absl::Cord cord;
          if (result->buffer != nullptr) {
            // Take ownership immediately so every early return frees buffer.
            std::shared_ptr<ObjectStoreGcsBuffer> shared_buf(
                result->buffer,
                [api](ObjectStoreGcsBuffer* p) { api->buffer_free(p); });
            if (result->num_chunks > 0) {
              if (result->chunks == nullptr) {
                return absl::InternalError(
                    "object_store_gcs chunked read returned null chunks with "
                    "non-zero num_chunks");
              }
              for (size_t i = 0; i < result->num_chunks; ++i) {
                const ObjectStoreGcsByteSlice& slice = result->chunks[i];
                if (slice.len == 0) continue;
                if (slice.data == nullptr) {
                  return absl::InternalError(
                      "object_store_gcs chunked read returned null chunk data "
                      "with non-zero len");
                }
                cord.Append(absl::MakeCordFromExternal(
                    std::string_view(reinterpret_cast<const char*>(slice.data),
                                     slice.len),
                    [shared_buf](std::string_view) {}));
              }
            }
          } else if (result->num_chunks > 0 || result->total_len > 0) {
            if (result->chunks == nullptr) {
              return absl::InternalError(
                  "object_store_gcs chunked read returned null chunks with "
                  "non-zero payload");
            }
            for (size_t i = 0; i < result->num_chunks; ++i) {
              const ObjectStoreGcsByteSlice& slice = result->chunks[i];
              if (slice.len == 0) continue;
              if (slice.data == nullptr) {
                return absl::InternalError(
                    "object_store_gcs chunked read returned null chunk data "
                    "with non-zero len");
              }
              cord.Append(std::string_view(
                  reinterpret_cast<const char*>(slice.data), slice.len));
            }
          }
          if (cord.size() != result->total_len) {
            return absl::InternalError(absl::StrFormat(
                "object_store_gcs chunked read total_len mismatch: got %zu "
                "bytes across %zu chunks, declared %zu",
                cord.size(), result->num_chunks, result->total_len));
          }
          return self->FinalizeValue(std::move(cord), result->has_generation,
                                     result->generation,
                                     result->validated_at_unix_ns);
        }
        default: {
          free_buffer_if_present();
          return absl::InternalError(absl::StrFormat(
              "Unknown object_store_gcs read result kind: %u", result->kind));
        }
      }
    }();

    Deliver(std::move(self), std::move(read_result));
  }
};

static void ReleaseCord(void* release_ctx) {
  delete static_cast<absl::Cord*>(release_ctx);
}

struct WriteOp : public internal::AtomicReferenceCount<WriteOp> {
  internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver;
  absl::Time start_time;
  size_t total_bytes;
  Promise<TimestampedStorageGeneration> promise;
  FfiOpHandle op;

  WriteOp(internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver,
          absl::Time start_time, size_t total_bytes,
          Promise<TimestampedStorageGeneration> promise)
      : driver(std::move(driver)),
        start_time(start_time),
        total_bytes(total_bytes),
        promise(std::move(promise)),
        op(this->driver->api()) {}

  static void OnComplete(void* user_data, int32_t status_code,
                         const char* error_msg, size_t error_msg_len,
                         const ObjectStoreGcsWriteResult* result) {
    internal::IntrusivePtr<WriteOp> self(static_cast<WriteOp*>(user_data),
                                         internal::adopt_object_ref);

    auto latency = absl::Now() - self->start_time;
    gcs_object_store_metrics.write_latency_ms.Observe(
        absl::ToInt64Milliseconds(latency));

    Result<TimestampedStorageGeneration> write_result =
        [&]() -> Result<TimestampedStorageGeneration> {
      absl::Status status = FfiStatusToAbslStatus(
          status_code,
          std::string_view(error_msg ? error_msg : "", error_msg_len));
      if (!status.ok()) return status;
      if (result == nullptr) {
        return absl::InternalError(
            "object_store_gcs write returned OK with null result");
      }
      if (result->precondition_failed) {
        return TimestampedStorageGeneration{StorageGeneration::Unknown(),
                                            self->start_time};
      }
      TENSORSTORE_ASSIGN_OR_RETURN(
          StorageGeneration gen, DecodeStorageGeneration(result->generation));
      gcs_object_store_metrics.bytes_written.IncrementBy(self->total_bytes);
      return TimestampedStorageGeneration{std::move(gen), self->start_time};
    }();

    if (!self->promise.result_needed()) {
      return;
    }
    auto executor = self->driver->executor();
    executor([self = std::move(self),
              write_result = std::move(write_result)]() mutable {
      self->promise.SetResult(std::move(write_result));
    });
  }
};

struct DeleteOp : public internal::AtomicReferenceCount<DeleteOp> {
  internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver;
  absl::Time start_time;
  Promise<TimestampedStorageGeneration> promise;
  FfiOpHandle op;

  DeleteOp(internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver,
           absl::Time start_time, Promise<TimestampedStorageGeneration> promise)
      : driver(std::move(driver)),
        start_time(start_time),
        promise(std::move(promise)),
        op(this->driver->api()) {}

  static void OnComplete(void* user_data, int32_t status_code,
                         const char* error_msg, size_t error_msg_len,
                         const ObjectStoreGcsDeleteResult* result) {
    internal::IntrusivePtr<DeleteOp> self(static_cast<DeleteOp*>(user_data),
                                          internal::adopt_object_ref);

    auto latency = absl::Now() - self->start_time;
    gcs_object_store_metrics.write_latency_ms.Observe(
        absl::ToInt64Milliseconds(latency));

    Result<TimestampedStorageGeneration> del_result =
        [&]() -> Result<TimestampedStorageGeneration> {
      absl::Status status = FfiStatusToAbslStatus(
          status_code,
          std::string_view(error_msg ? error_msg : "", error_msg_len));
      if (!status.ok()) return status;
      if (result == nullptr) {
        return absl::InternalError(
            "object_store_gcs delete returned OK with null result");
      }
      if (result->precondition_failed) {
        return TimestampedStorageGeneration{StorageGeneration::Unknown(),
                                            self->start_time};
      }
      return TimestampedStorageGeneration{StorageGeneration::NoValue(),
                                          self->start_time};
    }();

    if (!self->promise.result_needed()) {
      return;
    }
    auto executor = self->driver->executor();
    executor([self = std::move(self),
              del_result = std::move(del_result)]() mutable {
      self->promise.SetResult(std::move(del_result));
    });
  }
};

struct ListCancelState
    : public internal::AtomicReferenceCount<ListCancelState> {
  FfiOpHandle op;
  std::atomic<bool> receiver_cancelled{false};

  explicit ListCancelState(const ObjectStoreGcsFfiV1* api) : op(api) {}

  void Cancel() {
    receiver_cancelled.store(true, std::memory_order_release);
    op.Cancel();
  }
};

struct ListOp : public internal::AtomicReferenceCount<ListOp> {
  internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver;
  kvstore::ListOptions options;
  ListReceiver receiver;
  internal::IntrusivePtr<ListCancelState> cancel_state;

  std::atomic<bool> range_exhausted{false};

  absl::Mutex mutex;
  std::vector<ListEntry> pending_entries ABSL_GUARDED_BY(mutex);
  bool done ABSL_GUARDED_BY(mutex) = false;
  absl::Status done_status ABSL_GUARDED_BY(mutex);
  bool draining ABSL_GUARDED_BY(mutex) = false;

  ListOp(internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver,
         kvstore::ListOptions options, ListReceiver receiver)
      : driver(std::move(driver)),
        options(std::move(options)),
        receiver(std::move(receiver)),
        cancel_state(
            internal::MakeIntrusivePtr<ListCancelState>(this->driver->api())) {}

  void ScheduleDrainLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    if (draining) return;
    draining = true;
    auto executor = driver->executor();
    internal::IntrusivePtr<ListOp> self(this);
    executor([self = std::move(self)]() { self->Drain(); });
  }

  void Drain() {
    while (true) {
      std::vector<ListEntry> batch;
      bool is_done = false;
      absl::Status status;
      {
        absl::MutexLock lock(mutex);
        batch.swap(pending_entries);
        is_done = done;
        if (is_done) {
          status = std::move(done_status);
        } else if (batch.empty()) {
          draining = false;
          return;
        }
      }

      if (!cancel_state->receiver_cancelled.load(std::memory_order_acquire)) {
        for (auto& entry : batch) {
          if (cancel_state->receiver_cancelled.load(
                  std::memory_order_acquire)) {
            break;
          }
          execution::set_value(receiver, std::move(entry));
        }
      }

      if (is_done) {
        if (cancel_state->receiver_cancelled.load(std::memory_order_acquire) ||
            (range_exhausted.load(std::memory_order_acquire) &&
             absl::IsCancelled(status)) ||
            status.ok()) {
          execution::set_done(receiver);
        } else {
          execution::set_error(receiver, std::move(status));
        }
        execution::set_stopping(receiver);
        return;
      }
    }
  }

  static int32_t OnPage(void* user_data, const ObjectStoreGcsListEntry* entries,
                        size_t num_entries) {
    auto* self = static_cast<ListOp*>(user_data);
    if (self->cancel_state->receiver_cancelled.load(
            std::memory_order_acquire)) {
      return 1;
    }

    std::vector<ListEntry> matched;
    matched.reserve(num_entries);
    bool stop = false;
    for (size_t i = 0; i < num_entries; ++i) {
      if (self->cancel_state->receiver_cancelled.load(
              std::memory_order_acquire)) {
        stop = true;
        break;
      }
      std::string_view name(entries[i].key ? entries[i].key : "",
                            entries[i].key_len);
      if (!Contains(self->options.range, name)) {
        if (KeyRange::CompareKeyAndExclusiveMax(
                name, self->options.range.exclusive_max) >= 0) {
          self->range_exhausted.store(true, std::memory_order_release);
          stop = true;
          break;
        }
        continue;
      }
      if (self->options.strip_prefix_length) {
        if (self->options.strip_prefix_length > name.size()) {
          continue;
        }
        name = name.substr(self->options.strip_prefix_length);
      }
      matched.push_back(ListEntry{
          std::string(name),
          ListEntry::checked_size(entries[i].size),
      });
    }

    if (!matched.empty()) {
      absl::MutexLock lock(self->mutex);
      if (self->pending_entries.empty()) {
        self->pending_entries = std::move(matched);
      } else {
        self->pending_entries.insert(
            self->pending_entries.end(),
            std::make_move_iterator(matched.begin()),
            std::make_move_iterator(matched.end()));
      }
      self->ScheduleDrainLocked();
    }

    return (stop || self->cancel_state->receiver_cancelled.load(
                        std::memory_order_acquire))
               ? 1
               : 0;
  }

  static void OnDone(void* user_data, int32_t status_code,
                     const char* error_msg, size_t error_msg_len) {
    internal::IntrusivePtr<ListOp> self(static_cast<ListOp*>(user_data),
                                        internal::adopt_object_ref);
    absl::Status status = FfiStatusToAbslStatus(
        status_code,
        std::string_view(error_msg ? error_msg : "", error_msg_len));
    absl::MutexLock lock(self->mutex);
    self->done = true;
    self->done_status = std::move(status);
    self->ScheduleDrainLocked();
  }
};

constexpr size_t kMaxConcurrentDeletes = 64;

struct DeleteRangeState
    : public internal::AtomicReferenceCount<DeleteRangeState> {
  internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver;
  Promise<void> promise;
  absl::Mutex mutex;
  std::deque<std::string> pending_keys ABSL_GUARDED_BY(mutex);
  size_t in_flight ABSL_GUARDED_BY(mutex) = 0;
  bool list_done ABSL_GUARDED_BY(mutex) = false;
  bool finished ABSL_GUARDED_BY(mutex) = false;
  absl::Status error ABSL_GUARDED_BY(mutex);
  AnyCancelReceiver list_cancel ABSL_GUARDED_BY(mutex);
  FutureCallbackRegistration cancel_registration;

  DeleteRangeState(internal::IntrusivePtr<GcsObjectStoreKeyValueStore> driver,
                   Promise<void> promise)
      : driver(std::move(driver)), promise(std::move(promise)) {}

  void CancelList() {
    AnyCancelReceiver cancel;
    {
      absl::MutexLock lock(mutex);
      cancel = std::move(list_cancel);
    }
    if (cancel) {
      cancel();
    }
  }

  void EnqueueKey(std::string key) {
    {
      absl::MutexLock lock(mutex);
      if (!error.ok() || !promise.result_needed()) return;
      pending_keys.push_back(std::move(key));
    }
    Pump();
  }

  void OnListError(absl::Status err) {
    {
      absl::MutexLock lock(mutex);
      if (error.ok()) error = std::move(err);
      list_done = true;
      pending_keys.clear();
    }
    Pump();
  }

  void OnListDone() {
    {
      absl::MutexLock lock(mutex);
      list_done = true;
    }
    Pump();
  }

  void OnDeleteDone(absl::Status status) {
    bool should_cancel_list = false;
    {
      absl::MutexLock lock(mutex);
      assert(in_flight > 0);
      --in_flight;
      if (!status.ok() && error.ok()) {
        error = std::move(status);
        pending_keys.clear();
        should_cancel_list = true;
      }
    }
    if (should_cancel_list) {
      CancelList();
    }
    Pump();
  }

  void Pump() {
    std::vector<std::string> to_launch;
    bool should_finish = false;
    absl::Status final_status;
    {
      absl::MutexLock lock(mutex);
      if (finished) return;
      if (!promise.result_needed()) {
        pending_keys.clear();
      }
      while (in_flight < kMaxConcurrentDeletes && !pending_keys.empty() &&
             error.ok() && promise.result_needed()) {
        to_launch.push_back(std::move(pending_keys.front()));
        pending_keys.pop_front();
        ++in_flight;
      }
      if (list_done && in_flight == 0 &&
          (pending_keys.empty() || !error.ok() || !promise.result_needed())) {
        finished = true;
        should_finish = true;
        final_status = std::move(error);
      }
    }

    for (auto& key : to_launch) {
      auto future = driver->Delete(std::move(key));
      internal::IntrusivePtr<DeleteRangeState> self(this);
      future.ExecuteWhenReady(
          [self = std::move(self)](
              ReadyFuture<TimestampedStorageGeneration> f) {
            self->OnDeleteDone(f.status());
          });
    }

    if (should_finish) {
      if (final_status.ok()) {
        promise.SetResult(absl::OkStatus());
      } else {
        promise.SetResult(std::move(final_status));
      }
    }
  }
};

struct DeleteRangeListReceiver {
  internal::IntrusivePtr<DeleteRangeState> state;

  void set_starting(AnyCancelReceiver cancel) {
    {
      absl::MutexLock lock(state->mutex);
      state->list_cancel = std::move(cancel);
    }
    state->cancel_registration = state->promise.ExecuteWhenNotNeeded(
        [state = state] { state->CancelList(); });
  }

  void set_value(ListEntry entry) {
    if (!entry.key.empty()) {
      state->EnqueueKey(std::move(entry.key));
    }
  }

  void set_error(absl::Status error) { state->OnListError(std::move(error)); }

  void set_done() { state->OnListDone(); }

  void set_stopping() {
    state->cancel_registration.Unregister();
    {
      absl::MutexLock lock(state->mutex);
      state->list_cancel = {};
    }
    state = {};
  }
};

}  // namespace

TENSORSTORE_DEFINE_JSON_DEFAULT_BINDER(
    GcsObjectStoreSpecData,
    jb::Object(
        jb::Member("bucket",
                   jb::Projection<&GcsObjectStoreSpecData::bucket>(
                       jb::Validate([](const auto& options,
                                       const std::string* x) {
                         if (!IsValidBucketName(*x)) {
                           return absl::InvalidArgumentError(absl::StrFormat(
                               "Invalid GCS bucket name: %v", QuoteString(*x)));
                         }
                         return absl::OkStatus();
                       }))),
        jb::Member("endpoint",
                   jb::Projection<&GcsObjectStoreSpecData::endpoint>(
                       jb::DefaultInitializedValue(jb::Validate(
                           [](const auto& options, const std::string* x) {
                             return ValidateEndpoint(*x);
                           })))),
        jb::Member("read_mode",
                   jb::Projection<&GcsObjectStoreSpecData::read_mode>(
                       jb::Optional(ReadModeJsonBinder))),
        jb::Member("num_channels",
                   jb::Projection<&GcsObjectStoreSpecData::num_channels>(
                       jb::DefaultInitializedValue())),
        jb::Member("timeout",
                   jb::Projection<&GcsObjectStoreSpecData::timeout>(
                       jb::DefaultValue<jb::kNeverIncludeDefaults>(
                           [](absl::Duration* x) {
                             *x = absl::ZeroDuration();
                           },
                           jb::Validate([](const auto& options,
                                           const absl::Duration* x) {
                             if (*x < absl::ZeroDuration()) {
                               return absl::InvalidArgumentError(
                                   "gcs_object_store timeout must be "
                                   "non-negative");
                             }
                             return absl::OkStatus();
                           })))),
        jb::Member(GcsUserProjectResource::id,
                   jb::Projection<&GcsObjectStoreSpecData::user_project>()),
        jb::Member(GcsRequestRetries::id,
                   jb::Projection<&GcsObjectStoreSpecData::retries>()),
        jb::Member(
            DataCopyConcurrencyResource::id,
            jb::Projection<&GcsObjectStoreSpecData::data_copy_concurrency>()),
        jb::Member(ExperimentalGcsGrpcCredentials::id,
                   jb::Projection<&GcsObjectStoreSpecData::credentials>()),
        jb::DiscardExtraMembers));

GcsObjectStoreKeyValueStore::GcsObjectStoreKeyValueStore(
    const ObjectStoreGcsFfiV1* api, ObjectStoreGcsStore* store,
    GcsObjectStoreSpecData spec)
    : api_(api), store_(store), spec_(std::move(spec)) {}

GcsObjectStoreKeyValueStore::~GcsObjectStoreKeyValueStore() {
  if (store_ != nullptr) {
    api_->store_destroy(store_);
    store_ = nullptr;
  }
}

absl::Status GcsObjectStoreKeyValueStore::GetBoundSpecData(
    GcsObjectStoreSpecData& spec) const {
  spec = spec_;
  return absl::OkStatus();
}

Future<kvstore::ReadResult> GcsObjectStoreKeyValueStore::Read(
    kvstore::Key key, kvstore::ReadOptions options) {
  gcs_object_store_metrics.read.Increment();
  if (!IsValidObjectName(key)) {
    return absl::InvalidArgumentError("Invalid blob object name");
  }
  if (!IsValidStorageGeneration(options.generation_conditions.if_equal) ||
      !IsValidStorageGeneration(options.generation_conditions.if_not_equal)) {
    return absl::InvalidArgumentError("Malformed StorageGeneration");
  }
  TENSORSTORE_RETURN_IF_ERROR(ValidateByteRangeRequest(options.byte_range));
  return internal_kvstore_batch::HandleBatchRequestByGenericByteRangeCoalescing(
      *this, std::move(key), std::move(options));
}

Future<kvstore::ReadResult> GcsObjectStoreKeyValueStore::ReadImpl(
    kvstore::Key&& key, kvstore::ReadOptions&& options) {
  gcs_object_store_metrics.batch_read.Increment();
  TENSORSTORE_RETURN_IF_ERROR(ValidateByteRangeRequest(options.byte_range));

  ObjectStoreGcsReadOptions ffi_opts = {};
  ffi_opts.inclusive_min = options.byte_range.inclusive_min;
  ffi_opts.exclusive_max = options.byte_range.exclusive_max;
  EncodeGenerationPrecondition(options.generation_conditions.if_equal,
                               &ffi_opts.has_if_equal,
                               &ffi_opts.if_equal_is_no_value,
                               &ffi_opts.if_equal_generation);
  EncodeGenerationPrecondition(options.generation_conditions.if_not_equal,
                               &ffi_opts.has_if_not_equal,
                               &ffi_opts.if_not_equal_is_no_value,
                               &ffi_opts.if_not_equal_generation);

  auto pair = PromiseFuturePair<kvstore::ReadResult>::Make();
  auto op_state = internal::MakeIntrusivePtr<ReadOp>(
      internal::IntrusivePtr<GcsObjectStoreKeyValueStore>(this),
      std::move(options), absl::Now(), std::move(pair.promise));

  op_state->promise.ExecuteWhenNotNeeded(
      [op_state] { op_state->op.Cancel(); });

  intrusive_ptr_increment(op_state.get());
  ObjectStoreGcsOp* raw_op = nullptr;
  if (HasChunkedRead(*api_)) {
    auto read_chunked = op_state->AllowCachedRead() ? api_->read_cached_chunked
                                                    : api_->read_chunked;
    raw_op = read_chunked(store_, key.data(), key.size(), &ffi_opts,
                          &ReadOp::OnCompleteChunked, op_state.get());
  } else {
    auto read = op_state->AllowCachedRead() ? api_->read_cached : api_->read;
    raw_op = read(store_, key.data(), key.size(), &ffi_opts,
                  &ReadOp::OnComplete, op_state.get());
  }
  op_state->op.SetOp(raw_op);
  return std::move(pair.future);
}

Future<TimestampedStorageGeneration> GcsObjectStoreKeyValueStore::Write(
    kvstore::Key key, std::optional<kvstore::Value> value,
    kvstore::WriteOptions options) {
  gcs_object_store_metrics.write.Increment();
  if (!IsValidObjectName(key)) {
    return absl::InvalidArgumentError("Invalid blob object name");
  }
  if (!IsValidStorageGeneration(options.generation_conditions.if_equal)) {
    return absl::InvalidArgumentError("Malformed StorageGeneration");
  }

  ObjectStoreGcsWriteOptions ffi_opts = {};
  EncodeGenerationPrecondition(options.generation_conditions.if_equal,
                               &ffi_opts.has_if_equal,
                               &ffi_opts.if_equal_is_no_value,
                               &ffi_opts.if_equal_generation);

  auto pair = PromiseFuturePair<TimestampedStorageGeneration>::Make();
  absl::Time start_time = absl::Now();

  if (!value) {
    auto op_state = internal::MakeIntrusivePtr<DeleteOp>(
        internal::IntrusivePtr<GcsObjectStoreKeyValueStore>(this), start_time,
        std::move(pair.promise));
    op_state->promise.ExecuteWhenNotNeeded(
        [op_state] { op_state->op.Cancel(); });

    intrusive_ptr_increment(op_state.get());
    ObjectStoreGcsOp* raw_op =
        api_->delete_object(store_, key.data(), key.size(), &ffi_opts,
                            &DeleteOp::OnComplete, op_state.get());
    op_state->op.SetOp(raw_op);
    return std::move(pair.future);
  }

  auto* owned_cord = new absl::Cord(std::move(*value));
  const size_t total_bytes = owned_cord->size();
  std::vector<ObjectStoreGcsByteSlice> chunks;
  for (std::string_view chunk : owned_cord->Chunks()) {
    if (!chunk.empty()) {
      chunks.push_back(ObjectStoreGcsByteSlice{
          reinterpret_cast<const uint8_t*>(chunk.data()), chunk.size()});
    }
  }

  auto op_state = internal::MakeIntrusivePtr<WriteOp>(
      internal::IntrusivePtr<GcsObjectStoreKeyValueStore>(this), start_time,
      total_bytes, std::move(pair.promise));
  op_state->promise.ExecuteWhenNotNeeded(
      [op_state] { op_state->op.Cancel(); });

  intrusive_ptr_increment(op_state.get());
  ObjectStoreGcsOp* raw_op =
      api_->write(store_, key.data(), key.size(),
                  chunks.empty() ? nullptr : chunks.data(), chunks.size(),
                  &ReleaseCord, owned_cord, &ffi_opts, &WriteOp::OnComplete,
                  op_state.get());
  op_state->op.SetOp(raw_op);
  return std::move(pair.future);
}

void GcsObjectStoreKeyValueStore::ListImpl(kvstore::ListOptions options,
                                           ListReceiver receiver) {
  gcs_object_store_metrics.list.Increment();
  if (options.range.empty()) {
    execution::set_starting(receiver, [] {});
    execution::set_done(receiver);
    execution::set_stopping(receiver);
    return;
  }

  ABSL_LOG_IF(INFO, gcs_object_store_logging)
      << "ListImpl range=" << options.range;

  auto op_state = internal::MakeIntrusivePtr<ListOp>(
      internal::IntrusivePtr<GcsObjectStoreKeyValueStore>(this),
      std::move(options), std::move(receiver));

  auto cancel_state = op_state->cancel_state;
  execution::set_starting(
      op_state->receiver,
      [cancel_state = std::move(cancel_state)] { cancel_state->Cancel(); });
  if (op_state->cancel_state->receiver_cancelled.load(
          std::memory_order_acquire)) {
    execution::set_done(op_state->receiver);
    execution::set_stopping(op_state->receiver);
    return;
  }

  // Copy range bounds before calling FFI (options stays alive in op_state).
  const std::string& min_key = op_state->options.range.inclusive_min;
  const std::string& max_key = op_state->options.range.exclusive_max;

  intrusive_ptr_increment(op_state.get());
  ObjectStoreGcsOp* raw_op = api_->list(
      store_, min_key.empty() ? nullptr : min_key.data(), min_key.size(),
      max_key.empty() ? nullptr : max_key.data(), max_key.size(),
      &ListOp::OnPage, &ListOp::OnDone, op_state.get());
  op_state->cancel_state->op.SetOp(raw_op);
}

Future<const void> GcsObjectStoreKeyValueStore::DeleteRange(KeyRange range) {
  gcs_object_store_metrics.delete_range.Increment();
  if (range.empty()) return absl::OkStatus();

  auto pair = PromiseFuturePair<void>::Make();
  auto state = internal::MakeIntrusivePtr<DeleteRangeState>(
      internal::IntrusivePtr<GcsObjectStoreKeyValueStore>(this),
      std::move(pair.promise));

  kvstore::ListOptions list_options;
  list_options.range = std::move(range);
  ListImpl(std::move(list_options), DeleteRangeListReceiver{std::move(state)});
  return std::move(pair.future);
}

Future<kvstore::DriverPtr> GcsObjectStoreKeyValueStoreSpec::DoOpen() const {
  TENSORSTORE_ASSIGN_OR_RETURN(const ObjectStoreGcsFfiV1* api, GetFfiApi());
  TENSORSTORE_ASSIGN_OR_RETURN(ExtractedCredentials creds,
                               ExtractCredentials(*data_.credentials));

  std::string user_project_str;
  if (data_.user_project->project_id.has_value() &&
      !data_.user_project->project_id->empty()) {
    user_project_str = *data_.user_project->project_id;
  }

  auto pair = PromiseFuturePair<kvstore::DriverPtr>::Make();
  auto op_state = internal::MakeIntrusivePtr<OpenOp>(
      api, data_, std::move(creds), std::move(user_project_str),
      std::move(pair.promise));

  ObjectStoreGcsOpenConfig config = {};
  config.bucket = ToFfiStr(op_state->spec.bucket);
  config.endpoint = ToFfiStr(op_state->spec.endpoint);
  config.user_project = ToFfiStr(op_state->user_project_str);
  config.read_mode = ToFfiReadMode(op_state->spec.read_mode);
  config.num_channels = op_state->spec.num_channels;
  config.attempt_timeout_ms = DurationToPositiveMs(op_state->spec.timeout);

  const auto default_retries = GcsRequestRetries::Default();
  if (op_state->spec.retries->max_retries == default_retries.max_retries &&
      op_state->spec.retries->initial_delay == default_retries.initial_delay &&
      op_state->spec.retries->max_delay == default_retries.max_delay) {
    config.max_retries = -1;
    config.retry_timeout_ms = 0;
    config.initial_delay_ms = 0;
    config.max_delay_ms = 0;
  } else {
    config.max_retries = static_cast<int32_t>(std::min<int64_t>(
        op_state->spec.retries->max_retries,
        std::numeric_limits<int32_t>::max()));
    config.retry_timeout_ms = 0;
    config.initial_delay_ms =
        DurationToPositiveMs(op_state->spec.retries->initial_delay);
    config.max_delay_ms =
        DurationToPositiveMs(op_state->spec.retries->max_delay);
  }

  config.anonymous = op_state->creds.anonymous;
  config.credentials_path = ToFfiStr(op_state->creds.credentials_path);
  config.credentials_json = ToFfiStr(op_state->creds.credentials_json);
  config.bearer_token = ToFfiStr(op_state->creds.bearer_token);

  op_state->promise.ExecuteWhenNotNeeded(
      [op_state] { op_state->op.Cancel(); });

  intrusive_ptr_increment(op_state.get());
  ObjectStoreGcsOp* raw_op =
      api->store_open(&config, &OpenOp::OnComplete, op_state.get());
  op_state->op.SetOp(raw_op);
  return std::move(pair.future);
}

namespace {

Result<kvstore::Spec> ParseGcsObjectStoreUrl(std::string_view url) {
  auto parsed = internal_uri::ParseGenericUri(url);
  TENSORSTORE_RETURN_IF_ERROR(EnsureSchemaWithAuthorityDelimiter(
      parsed, GcsObjectStoreKeyValueStoreSpec::id));
  TENSORSTORE_RETURN_IF_ERROR(EnsureNoQueryOrFragment(parsed));
  if (!IsValidBucketName(parsed.authority)) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "Invalid GCS bucket name: %v", QuoteString(parsed.authority)));
  }
  std::string decoded_path;
  if (!parsed.path.empty()) {
    TENSORSTORE_ASSIGN_OR_RETURN(
        decoded_path, internal_uri::PercentDecode(parsed.path.substr(1)));
  }

  auto driver_spec =
      internal::MakeIntrusivePtr<GcsObjectStoreKeyValueStoreSpec>();
  driver_spec->data_.bucket = std::string(parsed.authority);
  driver_spec->data_.user_project =
      Context::Resource<GcsUserProjectResource>::DefaultSpec();
  driver_spec->data_.retries =
      Context::Resource<GcsRequestRetries>::DefaultSpec();
  driver_spec->data_.data_copy_concurrency =
      Context::Resource<DataCopyConcurrencyResource>::DefaultSpec();
  driver_spec->data_.credentials =
      Context::Resource<ExperimentalGcsGrpcCredentials>::DefaultSpec();
  return {std::in_place, std::move(driver_spec), std::move(decoded_path)};
}

const internal_kvstore::UrlSchemeRegistration url_scheme_registration{
    GcsObjectStoreKeyValueStoreSpec::id, ParseGcsObjectStoreUrl};

const internal_kvstore::DriverRegistration<GcsObjectStoreKeyValueStoreSpec>
    registration;

}  // namespace
}  // namespace internal_gcs_object_store
}  // namespace tensorstore
