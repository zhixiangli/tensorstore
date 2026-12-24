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

#ifndef TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_GCS_OBJECT_STORE_H_
#define TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_GCS_OBJECT_STORE_H_

#include <stdint.h>

#include <optional>
#include <string>
#include <string_view>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/time/time.h"
#include <nlohmann/json.hpp>
#include "tensorstore/context.h"
#include "tensorstore/internal/data_copy_concurrency_resource.h"
#include "tensorstore/internal/json_binding/bindable.h"
#include "tensorstore/internal/json_binding/json_binding.h"
#include "tensorstore/internal/uri/percent_coder.h"
#include "tensorstore/json_serialization_options.h"
#include "tensorstore/kvstore/batch_util.h"
#include "tensorstore/kvstore/gcs/exp_credentials_resource.h"
#include "tensorstore/kvstore/gcs/gcs_resource.h"
#include "tensorstore/kvstore/gcs/validate.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/kvstore/key_range.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/kvstore/read_result.h"
#include "tensorstore/kvstore/registry.h"
#include "tensorstore/kvstore/spec.h"
#include "tensorstore/kvstore/supported_features.h"
#include "tensorstore/util/executor.h"
#include "tensorstore/util/future.h"
#include "tensorstore/util/garbage_collection/fwd.h"
#include "tensorstore/util/quote_string.h"
#include "tensorstore/util/result.h"

// specializations
#include "tensorstore/internal/cache_key/absl_time.h"  // IWYU pragma: keep
#include "tensorstore/internal/cache_key/std_optional.h"  // IWYU pragma: keep
#include "tensorstore/serialization/absl_time.h"  // IWYU pragma: keep
#include "tensorstore/serialization/fwd.h"  // IWYU pragma: keep
#include "tensorstore/serialization/std_optional.h"  // IWYU pragma: keep
#include "tensorstore/util/garbage_collection/std_optional.h"  // IWYU pragma: keep

namespace tensorstore {
namespace internal_gcs_object_store {

using GcsUserProjectResource = internal_storage_gcs::GcsUserProjectResource;
using GcsRequestRetries = internal_storage_gcs::GcsRequestRetries;
using ExperimentalGcsGrpcCredentials =
    internal_storage_gcs::ExperimentalGcsGrpcCredentials;
using DataCopyConcurrencyResource = internal::DataCopyConcurrencyResource;

enum class GcsObjectStoreReadMode : uint8_t {
  kAuto,
  kBidi,
  kHttp,
};

template <typename Sink>
void AbslStringify(Sink& sink, GcsObjectStoreReadMode mode) {
  switch (mode) {
    case GcsObjectStoreReadMode::kAuto:
      sink.Append("auto");
      return;
    case GcsObjectStoreReadMode::kBidi:
      sink.Append("bidi");
      return;
    case GcsObjectStoreReadMode::kHttp:
      sink.Append("http");
      return;
  }
  absl::Format(&sink, "<unknown GcsObjectStoreReadMode(%d)>",
               static_cast<int>(mode));
}

struct GcsObjectStoreSpecData {
  std::string bucket;
  std::string endpoint;
  std::optional<GcsObjectStoreReadMode> read_mode;
  uint32_t num_channels = 0;
  absl::Duration timeout = absl::ZeroDuration();
  Context::Resource<GcsUserProjectResource> user_project;
  Context::Resource<GcsRequestRetries> retries;
  Context::Resource<DataCopyConcurrencyResource> data_copy_concurrency;
  Context::Resource<ExperimentalGcsGrpcCredentials> credentials;

  constexpr static auto ApplyMembers = [](auto&& x, auto f) {
    return f(x.bucket, x.endpoint, x.read_mode, x.num_channels, x.timeout,
             x.user_project, x.retries, x.data_copy_concurrency, x.credentials);
  };

  TENSORSTORE_INTERNAL_DECLARE_JSON_BINDER_IMPL(
      JsonBinderImpl, GcsObjectStoreSpecData,
      internal_kvstore::DriverFromJsonOptions, JsonSerializationOptions,
      ::nlohmann::json::object_t);

  static constexpr JsonBinderImpl default_json_binder = {};
};

class GcsObjectStoreKeyValueStoreSpec
    : public internal_kvstore::RegisteredDriverSpec<
          GcsObjectStoreKeyValueStoreSpec, GcsObjectStoreSpecData> {
 public:
  static constexpr char id[] = "gcs_object_store";
  Future<kvstore::DriverPtr> DoOpen() const override;

  absl::Status NormalizeSpec(std::string& path) override {
    if (!path.empty() && !internal_storage_gcs::IsValidObjectName(path)) {
      return absl::InvalidArgumentError(
          absl::StrFormat("Invalid GCS path: %v", QuoteString(path)));
    }
    return absl::OkStatus();
  }

  Result<std::string> ToUrl(std::string_view path) const override {
    if (!data_.endpoint.empty()) {
      return absl::UnimplementedError(
          "URL representation does not support custom endpoints");
    }
    return absl::StrCat(id, "://", data_.bucket, "/",
                        internal_uri::PercentEncodeKvStoreUriPath(path));
  }
};

/// Defines the "gcs_object_store" KeyValueStore driver.
class GcsObjectStoreKeyValueStore
    : public internal_kvstore::RegisteredDriver<
          GcsObjectStoreKeyValueStore, GcsObjectStoreKeyValueStoreSpec> {
 public:
  GcsObjectStoreKeyValueStore(const ObjectStoreGcsFfiV1* api,
                              ObjectStoreGcsStore* store,
                              GcsObjectStoreSpecData spec);
  ~GcsObjectStoreKeyValueStore() override;

  internal_kvstore_batch::CoalescingOptions GetBatchReadCoalescingOptions()
      const {
    return internal_kvstore_batch::kDefaultRemoteStorageCoalescingOptions;
  }

  Future<kvstore::ReadResult> Read(kvstore::Key key,
                                   kvstore::ReadOptions options) override;
  Future<kvstore::ReadResult> ReadImpl(kvstore::Key&& key,
                                       kvstore::ReadOptions&& options);

  Future<TimestampedStorageGeneration> Write(
      kvstore::Key key, std::optional<kvstore::Value> value,
      kvstore::WriteOptions options) override;

  void ListImpl(kvstore::ListOptions options,
                kvstore::ListReceiver receiver) override;

  Future<const void> DeleteRange(KeyRange range) override;

  absl::Status GetBoundSpecData(GcsObjectStoreSpecData& spec) const;

  kvstore::SupportedFeatures GetSupportedFeatures(
      const KeyRange& key_range) const final {
    return kvstore::SupportedFeatures::kSingleKeyAtomicReadModifyWrite |
           kvstore::SupportedFeatures::kAtomicWriteWithoutOverwrite;
  }

  const Executor& executor() const {
    return spec_.data_copy_concurrency->executor;
  }

  const ObjectStoreGcsFfiV1* api() const { return api_; }
  ObjectStoreGcsStore* store() const { return store_; }

 private:
  const ObjectStoreGcsFfiV1* api_;
  ObjectStoreGcsStore* store_;
  GcsObjectStoreSpecData spec_;
};

}  // namespace internal_gcs_object_store
}  // namespace tensorstore

TENSORSTORE_DECLARE_GARBAGE_COLLECTION_NOT_REQUIRED(
    ::tensorstore::internal_gcs_object_store::GcsObjectStoreKeyValueStore)

#endif  // TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_GCS_OBJECT_STORE_H_
