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

#include "tensorstore/kvstore/gcs_object_store/ffi_loader.h"

#include <stdint.h>

#include <optional>
#include <string>
#include <utility>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "absl/flags/flag.h"
#include "absl/status/status.h"
#include "tensorstore/internal/env.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/kvstore/gcs_object_store/status_util.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/util/status_testutil.h"

ABSL_FLAG(std::string, valid_fixture_so, "",
          "Path to valid test FFI shared library fixture.");
ABSL_FLAG(std::string, abi_mismatch_fixture_so, "",
          "Path to ABI-mismatch test FFI shared library fixture.");

namespace {

using ::tensorstore::IsOk;
using ::tensorstore::OptionalByteRangeRequest;
using ::tensorstore::StatusIs;
using ::tensorstore::StorageGeneration;
using ::tensorstore::internal_gcs_object_store::DecodeStorageGeneration;
using ::tensorstore::internal_gcs_object_store::EncodeGenerationPrecondition;
using ::tensorstore::internal_gcs_object_store::FfiStatusToAbslStatus;
using ::tensorstore::internal_gcs_object_store::GetFfiApi;
using ::tensorstore::internal_gcs_object_store::LoadFfiApiFromPath;
using ::tensorstore::internal_gcs_object_store::ScopedTestFfiApi;
using ::tensorstore::internal_gcs_object_store::ValidateByteRangeRequest;
using ::testing::AllOf;
using ::testing::AnyOf;
using ::testing::HasSubstr;

class ScopedEnvVar {
 public:
  ScopedEnvVar(const char* name, std::optional<std::string> value)
      : name_(name), previous_(tensorstore::internal::GetEnv(name)) {
    if (value.has_value()) {
      tensorstore::internal::SetEnv(name_, value->c_str());
    } else {
      tensorstore::internal::UnsetEnv(name_);
    }
  }
  ~ScopedEnvVar() {
    if (previous_.has_value()) {
      tensorstore::internal::SetEnv(name_, previous_->c_str());
    } else {
      tensorstore::internal::UnsetEnv(name_);
    }
  }

 private:
  const char* name_;
  std::optional<std::string> previous_;
};

TEST(FfiLoaderTest, EmptyPathRejected) {
  EXPECT_THAT(LoadFfiApiFromPath(""),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST(FfiLoaderTest, NonexistentLibraryPath) {
  auto result = LoadFfiApiFromPath("/nonexistent/libobject_store_gcs_ffi.so");
  EXPECT_THAT(
      result,
      StatusIs(absl::StatusCode::kFailedPrecondition,
               AllOf(HasSubstr("OBJECT_STORE_GCS_FFI_LIB"),
                     HasSubstr("/nonexistent/libobject_store_gcs_ffi.so"),
                     AnyOf(HasSubstr("No such file"),
                           HasSubstr("cannot open"),
                           HasSubstr("not found")))));
}

TEST(FfiLoaderTest, AbiMismatchFixture) {
  const std::string path = absl::GetFlag(FLAGS_abi_mismatch_fixture_so);
  ASSERT_FALSE(path.empty());
  auto result = LoadFfiApiFromPath(path);
  EXPECT_THAT(result,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       AllOf(HasSubstr("1"), HasSubstr("99"),
                             HasSubstr("ABI"))));
}

TEST(FfiLoaderTest, ValidFixtureLoadsAndCaches) {
  const std::string path = absl::GetFlag(FLAGS_valid_fixture_so);
  ASSERT_FALSE(path.empty());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api1,
                                   LoadFfiApiFromPath(path));
  ASSERT_NE(api1, nullptr);
  EXPECT_EQ(api1->abi_major, OBJECT_STORE_GCS_FFI_ABI_MAJOR);
  EXPECT_GE(api1->struct_size, sizeof(ObjectStoreGcsFfiV1));
  EXPECT_NE(api1->store_open, nullptr);
  EXPECT_NE(api1->store_destroy, nullptr);
  EXPECT_NE(api1->read, nullptr);
  EXPECT_NE(api1->write, nullptr);
  EXPECT_NE(api1->delete_object, nullptr);
  EXPECT_NE(api1->list, nullptr);
  EXPECT_NE(api1->op_cancel, nullptr);
  EXPECT_NE(api1->op_destroy, nullptr);
  EXPECT_NE(api1->buffer_free, nullptr);

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api2,
                                   LoadFfiApiFromPath(path));
  EXPECT_EQ(api1, api2);
}

TEST(FfiLoaderTest, EnvVarOverridesAndFailsFast) {
  {
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB",
                     "/nonexistent/explicit_override.so");
    EXPECT_THAT(GetFfiApi(),
                StatusIs(absl::StatusCode::kFailedPrecondition,
                         AllOf(HasSubstr("OBJECT_STORE_GCS_FFI_LIB"),
                               HasSubstr("/nonexistent/explicit_override.so"))));
  }
  {
    const std::string path = absl::GetFlag(FLAGS_valid_fixture_so);
    ASSERT_FALSE(path.empty());
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", path);
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     GetFfiApi());
    ASSERT_NE(api, nullptr);
    EXPECT_EQ(api->abi_major, OBJECT_STORE_GCS_FFI_ABI_MAJOR);
  }
}

TEST(FfiLoaderTest, ScopedTestFfiApiOverridesAndRestores) {
  ObjectStoreGcsFfiV1 fake1 = {};
  fake1.abi_major = 1;
  ObjectStoreGcsFfiV1 fake2 = {};
  fake2.abi_major = 1;

  ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB",
                   "/nonexistent/should_not_be_loaded.so");
  {
    ScopedTestFfiApi outer(&fake1);
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* got1,
                                     GetFfiApi());
    EXPECT_EQ(got1, &fake1);
    {
      ScopedTestFfiApi inner(&fake2);
      TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* got2,
                                       GetFfiApi());
      EXPECT_EQ(got2, &fake2);
    }
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* restored,
                                     GetFfiApi());
    EXPECT_EQ(restored, &fake1);
  }
  // After outer guard exits, GetFfiApi() falls back to env var (nonexistent).
  EXPECT_THAT(GetFfiApi(), StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST(StatusUtilTest, MapsAllCanonicalStatusCodes) {
  const std::pair<int32_t, absl::StatusCode> cases[] = {
      {OBJECT_STORE_GCS_STATUS_OK, absl::StatusCode::kOk},
      {OBJECT_STORE_GCS_STATUS_CANCELLED, absl::StatusCode::kCancelled},
      {OBJECT_STORE_GCS_STATUS_UNKNOWN, absl::StatusCode::kUnknown},
      {OBJECT_STORE_GCS_STATUS_INVALID_ARGUMENT,
       absl::StatusCode::kInvalidArgument},
      {OBJECT_STORE_GCS_STATUS_DEADLINE_EXCEEDED,
       absl::StatusCode::kDeadlineExceeded},
      {OBJECT_STORE_GCS_STATUS_NOT_FOUND, absl::StatusCode::kNotFound},
      {OBJECT_STORE_GCS_STATUS_ALREADY_EXISTS,
       absl::StatusCode::kAlreadyExists},
      {OBJECT_STORE_GCS_STATUS_PERMISSION_DENIED,
       absl::StatusCode::kPermissionDenied},
      {OBJECT_STORE_GCS_STATUS_RESOURCE_EXHAUSTED,
       absl::StatusCode::kResourceExhausted},
      {OBJECT_STORE_GCS_STATUS_FAILED_PRECONDITION,
       absl::StatusCode::kFailedPrecondition},
      {OBJECT_STORE_GCS_STATUS_ABORTED, absl::StatusCode::kAborted},
      {OBJECT_STORE_GCS_STATUS_OUT_OF_RANGE, absl::StatusCode::kOutOfRange},
      {OBJECT_STORE_GCS_STATUS_UNIMPLEMENTED, absl::StatusCode::kUnimplemented},
      {OBJECT_STORE_GCS_STATUS_INTERNAL, absl::StatusCode::kInternal},
      {OBJECT_STORE_GCS_STATUS_UNAVAILABLE, absl::StatusCode::kUnavailable},
      {OBJECT_STORE_GCS_STATUS_DATA_LOSS, absl::StatusCode::kDataLoss},
      {OBJECT_STORE_GCS_STATUS_UNAUTHENTICATED,
       absl::StatusCode::kUnauthenticated},
  };

  for (const auto& [ffi_code, expected_code] : cases) {
    absl::Status status = FfiStatusToAbslStatus(ffi_code, "detail msg");
    EXPECT_EQ(status.code(), expected_code) << "ffi_code=" << ffi_code;
    if (expected_code == absl::StatusCode::kOk) {
      EXPECT_TRUE(status.ok());
    } else {
      EXPECT_EQ(status.message(), "detail msg");
    }
  }

  // Out-of-range status codes map to kUnknown.
  EXPECT_THAT(FfiStatusToAbslStatus(99, "mystery"),
              StatusIs(absl::StatusCode::kUnknown, HasSubstr("mystery")));
  EXPECT_THAT(FfiStatusToAbslStatus(-1, "negative"),
              StatusIs(absl::StatusCode::kUnknown, HasSubstr("negative")));
}

TEST(StatusUtilTest, GenerationEncodeDecode) {
  uint8_t has_cond = 1;
  uint8_t is_no_value = 1;
  int64_t out_gen = 999;

  EncodeGenerationPrecondition(StorageGeneration::Unknown(), &has_cond,
                               &is_no_value, &out_gen);
  EXPECT_EQ(has_cond, 0);
  EXPECT_EQ(is_no_value, 0);
  EXPECT_EQ(out_gen, 0);

  EncodeGenerationPrecondition(StorageGeneration::NoValue(), &has_cond,
                               &is_no_value, &out_gen);
  EXPECT_EQ(has_cond, 1);
  EXPECT_EQ(is_no_value, 1);
  EXPECT_EQ(out_gen, 0);

  EncodeGenerationPrecondition(StorageGeneration::FromUint64(42), &has_cond,
                               &is_no_value, &out_gen);
  EXPECT_EQ(has_cond, 1);
  EXPECT_EQ(is_no_value, 0);
  EXPECT_EQ(out_gen, 42);

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(StorageGeneration decoded,
                                   DecodeStorageGeneration(42));
  EXPECT_EQ(decoded, StorageGeneration::FromUint64(42));

  EXPECT_THAT(DecodeStorageGeneration(0),
              StatusIs(absl::StatusCode::kInternal));
  EXPECT_THAT(DecodeStorageGeneration(-7),
              StatusIs(absl::StatusCode::kInternal));
}

TEST(StatusUtilTest, ValidateByteRangeRequest) {
  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest()), IsOk());
  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest::Range(0, 10)),
              IsOk());
  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest::Suffix(5)),
              IsOk());
  EXPECT_THAT(
      ValidateByteRangeRequest(OptionalByteRangeRequest::SuffixLength(5)),
      IsOk());
  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest::Stat()),
              IsOk());

  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest(10, 5)),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(ValidateByteRangeRequest(OptionalByteRangeRequest(-5, 10)),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

}  // namespace
