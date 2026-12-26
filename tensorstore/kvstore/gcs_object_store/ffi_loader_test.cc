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
#include "absl/flags/declare.h"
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
ABSL_FLAG(std::string, v10_fixture_so, "",
          "Path to valid ABI 1.0 test FFI shared library fixture.");
ABSL_FLAG(std::string, v11_fixture_so, "",
          "Path to valid ABI 1.1 test FFI shared library fixture.");
ABSL_FLAG(std::string, v12_fixture_so, "",
          "Path to valid ABI 1.2 test FFI shared library fixture.");
ABSL_FLAG(std::string, v13_fixture_so, "",
          "Path to valid ABI 1.3 test FFI shared library fixture.");
ABSL_FLAG(std::string, v14_fixture_so, "",
          "Path to valid future ABI 1.4 test FFI shared library fixture.");
ABSL_FLAG(std::string, legacy_only_fixture_so, "",
          "Path to legacy vtable-only test FFI shared library fixture.");
ABSL_FLAG(std::string, malformed_v11_null_read_cached_so, "",
          "Path to malformed ABI 1.1 (null read_cached) fixture.");
ABSL_FLAG(std::string, malformed_v12_null_streaming_so, "",
          "Path to malformed ABI 1.2 (null streaming) fixture.");
ABSL_FLAG(std::string, malformed_v13_null_read_chunked_so, "",
          "Path to malformed ABI 1.3 (null read_chunked) fixture.");
ABSL_FLAG(std::string, malformed_v13_null_read_cached_chunked_so, "",
          "Path to malformed ABI 1.3 (null read_cached_chunked) fixture.");
ABSL_FLAG(std::string, malformed_v13_partial_tail_so, "",
          "Path to malformed ABI 1.3 (partial tail) fixture.");
ABSL_FLAG(std::string, malformed_partial_tail_so, "",
          "Path to malformed partial-tail fixture.");
ABSL_FLAG(std::string, malformed_bad_vtable_so, "",
          "Path to malformed bad OsgVtable fixture.");
ABSL_FLAG(std::string, malformed_v10_oversized_so, "",
          "Path to malformed ABI 1.0 oversized fixture.");
ABSL_FLAG(std::string, malformed_exceeds_capacity_so, "",
          "Path to malformed exceeds-capacity fixture.");

ABSL_DECLARE_FLAG(std::optional<std::string>,
                  tensorstore_gcs_object_store_ffi_lib);

namespace {

using ::tensorstore::IsOk;
using ::tensorstore::OptionalByteRangeRequest;
using ::tensorstore::StatusIs;
using ::tensorstore::StorageGeneration;
using ::tensorstore::internal_gcs_object_store::DecodeStorageGeneration;
using ::tensorstore::internal_gcs_object_store::EncodeGenerationPrecondition;
using ::tensorstore::internal_gcs_object_store::FfiStatusToAbslStatus;
using ::tensorstore::internal_gcs_object_store::GetFfiApi;
using ::tensorstore::internal_gcs_object_store::HasCachedRead;
using ::tensorstore::internal_gcs_object_store::HasChunkedRead;
using ::tensorstore::internal_gcs_object_store::LabeledSearchPath;
using ::tensorstore::internal_gcs_object_store::
    LoadFfiApiFromLabeledSearchPaths;
using ::tensorstore::internal_gcs_object_store::LoadFfiApiFromPath;
using ::tensorstore::internal_gcs_object_store::LoadFfiApiFromSearchPaths;
using ::tensorstore::internal_gcs_object_store::
    RegisterPythonPackageLibraryHint;
using ::tensorstore::internal_gcs_object_store::ScopedPythonPackageLibraryHint;
using ::tensorstore::internal_gcs_object_store::ScopedTestFfiApi;
using ::tensorstore::internal_gcs_object_store::ValidateByteRangeRequest;
using ::testing::AllOf;
using ::testing::AnyOf;
using ::testing::HasSubstr;
using ::testing::Not;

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

class ScopedFfiLibFlag {
 public:
  explicit ScopedFfiLibFlag(std::optional<std::string> value)
      : previous_(absl::GetFlag(FLAGS_tensorstore_gcs_object_store_ffi_lib)) {
    absl::SetFlag(&FLAGS_tensorstore_gcs_object_store_ffi_lib,
                  std::move(value));
  }
  ~ScopedFfiLibFlag() {
    absl::SetFlag(&FLAGS_tensorstore_gcs_object_store_ffi_lib,
                  std::move(previous_));
  }

 private:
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

// Compile-time ABI layout guards matching R/ffi/include/object_store_gcs*.h.
static_assert(OBJECT_STORE_GCS_FFI_ABI_MAJOR == 1u,
              "OBJECT_STORE_GCS_FFI_ABI_MAJOR mismatch");
static_assert(OBJECT_STORE_GCS_FFI_ABI_MINOR == 3u,
              "OBJECT_STORE_GCS_FFI_ABI_MINOR mismatch");
static_assert(offsetof(ObjectStoreGcsFfiV1, struct_size) == 0,
              "ObjectStoreGcsFfiV1.struct_size offset mismatch");
static_assert(offsetof(ObjectStoreGcsFfiV1, read_cached) ==
                  offsetof(ObjectStoreGcsFfiV1, buffer_free) +
                      sizeof(ObjectStoreGcsFfiV1::buffer_free),
              "ObjectStoreGcsFfiV1.read_cached offset mismatch");
static_assert(offsetof(ObjectStoreGcsFfiV1, streaming) ==
                  offsetof(ObjectStoreGcsFfiV1, read_cached) +
                      sizeof(ObjectStoreGcsFfiV1::read_cached),
              "ObjectStoreGcsFfiV1.streaming offset mismatch");
static_assert(offsetof(ObjectStoreGcsFfiV1, read_chunked) ==
                  offsetof(ObjectStoreGcsFfiV1, streaming) +
                      sizeof(ObjectStoreGcsFfiV1::streaming),
              "ObjectStoreGcsFfiV1.read_chunked offset mismatch");
static_assert(offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) ==
                  offsetof(ObjectStoreGcsFfiV1, read_chunked) +
                      sizeof(ObjectStoreGcsFfiV1::read_chunked),
              "ObjectStoreGcsFfiV1.read_cached_chunked offset mismatch");
static_assert(sizeof(ObjectStoreGcsFfiV1) ==
                  offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) +
                      sizeof(ObjectStoreGcsFfiV1::read_cached_chunked),
              "ObjectStoreGcsFfiV1 size mismatch");
static_assert(offsetof(OsgVtable, abi_version) == 0,
              "OsgVtable.abi_version offset mismatch");
static_assert(offsetof(OsgVtable, struct_size) == sizeof(uint32_t),
              "OsgVtable.struct_size offset mismatch");
static_assert(sizeof(OsgVtable) ==
                  offsetof(OsgVtable, read_stream_close) +
                      sizeof(OsgVtable::read_stream_close),
              "OsgVtable size mismatch");

TEST(FfiLoaderTest, Abi11KeepsCachedRead) {
  constexpr size_t kAbi10End = offsetof(ObjectStoreGcsFfiV1, buffer_free) +
                               sizeof(ObjectStoreGcsFfiV1::buffer_free);
  constexpr size_t kAbi11End = offsetof(ObjectStoreGcsFfiV1, read_cached) +
                               sizeof(ObjectStoreGcsFfiV1::read_cached);
  constexpr size_t kAbi12End = offsetof(ObjectStoreGcsFfiV1, streaming) +
                               sizeof(ObjectStoreGcsFfiV1::streaming);
  constexpr size_t kAbi13End =
      offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) +
      sizeof(ObjectStoreGcsFfiV1::read_cached_chunked);

  // Valid ABI 1.1 library reports struct_size == kAbi11End (< sizeof 1.2) and
  // keeps cached reads enabled.
  {
    const std::string path = absl::GetFlag(FLAGS_v11_fixture_so);
    ASSERT_FALSE(path.empty());
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     LoadFfiApiFromPath(path));
    ASSERT_NE(api, nullptr);
    EXPECT_EQ(api->abi_major, OBJECT_STORE_GCS_FFI_ABI_MAJOR);
    EXPECT_EQ(api->abi_minor, 1u);
    EXPECT_EQ(api->struct_size, kAbi11End);
    EXPECT_LT(api->struct_size, sizeof(ObjectStoreGcsFfiV1));
    EXPECT_NE(api->read_cached, nullptr);
    EXPECT_EQ(api->streaming, nullptr);
    EXPECT_TRUE(HasCachedRead(*api));
  }

  // Valid ABI 1.0 library disables cached reads cleanly.
  {
    const std::string path = absl::GetFlag(FLAGS_v10_fixture_so);
    ASSERT_FALSE(path.empty());
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     LoadFfiApiFromPath(path));
    ASSERT_NE(api, nullptr);
    EXPECT_EQ(api->abi_major, OBJECT_STORE_GCS_FFI_ABI_MAJOR);
    EXPECT_EQ(api->abi_minor, 0u);
    EXPECT_EQ(api->struct_size, kAbi10End);
    EXPECT_EQ(api->read_cached, nullptr);
    EXPECT_FALSE(HasCachedRead(*api));
  }

  // Valid ABI 1.2 library keeps cached reads enabled and chunked reads off.
  {
    const std::string path = absl::GetFlag(FLAGS_v12_fixture_so);
    ASSERT_FALSE(path.empty());
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     LoadFfiApiFromPath(path));
    EXPECT_EQ(api->abi_minor, 2u);
    EXPECT_EQ(api->struct_size, kAbi12End);
    EXPECT_TRUE(HasCachedRead(*api));
    EXPECT_FALSE(HasChunkedRead(*api));
    EXPECT_NE(api->streaming, nullptr);
    EXPECT_EQ(api->read_chunked, nullptr);
    EXPECT_EQ(api->read_cached_chunked, nullptr);
  }

  // Valid ABI 1.3 and future ABI 1.4 libraries enable cached + chunked reads.
  for (const auto& [flag_val, expected_minor] :
       std::initializer_list<std::pair<std::string, uint32_t>>{
           {absl::GetFlag(FLAGS_valid_fixture_so), 3u},
           {absl::GetFlag(FLAGS_v13_fixture_so), 3u},
           {absl::GetFlag(FLAGS_v14_fixture_so), 4u},
       }) {
    ASSERT_FALSE(flag_val.empty());
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     LoadFfiApiFromPath(flag_val));
    EXPECT_EQ(api->abi_minor, expected_minor);
    EXPECT_EQ(api->struct_size, kAbi13End);
    EXPECT_TRUE(HasCachedRead(*api));
    EXPECT_TRUE(HasChunkedRead(*api));
    EXPECT_NE(api->streaming, nullptr);
    EXPECT_NE(api->read_chunked, nullptr);
    EXPECT_NE(api->read_cached_chunked, nullptr);
  }

  // Direct HasChunkedRead boundary checks.
  ObjectStoreGcsFfiV1 bad_chunked = {};
  bad_chunked.abi_major = 1u;
  bad_chunked.abi_minor = 3u;
  bad_chunked.struct_size = kAbi13End;
  bad_chunked.read_chunked =
      reinterpret_cast<decltype(bad_chunked.read_chunked)>(1);
  EXPECT_FALSE(HasChunkedRead(bad_chunked));  // missing read_cached_chunked
  bad_chunked.read_cached_chunked =
      reinterpret_cast<decltype(bad_chunked.read_cached_chunked)>(1);
  EXPECT_TRUE(HasChunkedRead(bad_chunked));
  bad_chunked.struct_size = kAbi13End - 1;
  EXPECT_FALSE(HasChunkedRead(bad_chunked));
  bad_chunked.struct_size = kAbi13End;
  bad_chunked.abi_minor = 2u;
  EXPECT_FALSE(HasChunkedRead(bad_chunked));

  // Direct HasCachedRead boundary checks.
  ObjectStoreGcsFfiV1 bad = {};
  bad.abi_major = 2u;
  bad.abi_minor = 1u;
  bad.struct_size = kAbi11End;
  bad.read_cached = reinterpret_cast<decltype(bad.read_cached)>(1);
  EXPECT_FALSE(HasCachedRead(bad));

  bad.abi_major = 1u;
  bad.struct_size = kAbi11End - 1;
  EXPECT_FALSE(HasCachedRead(bad));
}

TEST(FfiLoaderTest, MalformedTailRejected) {
  const std::string valid_path = absl::GetFlag(FLAGS_valid_fixture_so);
  ASSERT_FALSE(valid_path.empty());

  const std::string malformed_paths[] = {
      absl::GetFlag(FLAGS_malformed_v11_null_read_cached_so),
      absl::GetFlag(FLAGS_malformed_v12_null_streaming_so),
      absl::GetFlag(FLAGS_malformed_v13_null_read_chunked_so),
      absl::GetFlag(FLAGS_malformed_v13_null_read_cached_chunked_so),
      absl::GetFlag(FLAGS_malformed_v13_partial_tail_so),
      absl::GetFlag(FLAGS_malformed_partial_tail_so),
      absl::GetFlag(FLAGS_malformed_bad_vtable_so),
      absl::GetFlag(FLAGS_malformed_v10_oversized_so),
      absl::GetFlag(FLAGS_malformed_exceeds_capacity_so),
  };

  for (const std::string& bad_path : malformed_paths) {
    SCOPED_TRACE(bad_path);
    ASSERT_FALSE(bad_path.empty());
    EXPECT_THAT(LoadFfiApiFromPath(bad_path),
                StatusIs(absl::StatusCode::kFailedPrecondition));
    // An invalid negotiated table must NOT silently switch to a fallback
    // library.
    EXPECT_THAT(LoadFfiApiFromSearchPaths({bad_path, valid_path}),
                StatusIs(absl::StatusCode::kFailedPrecondition));
    // Explicit env override also fails fast without switching libraries.
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", bad_path);
    EXPECT_THAT(GetFfiApi(), StatusIs(absl::StatusCode::kFailedPrecondition));
  }

  // Incompatible major and legacy-only (missing handshake symbol) also fail
  // without silently switching to a fallback library.
  const std::string abi_mismatch_path =
      absl::GetFlag(FLAGS_abi_mismatch_fixture_so);
  ASSERT_FALSE(abi_mismatch_path.empty());
  EXPECT_THAT(LoadFfiApiFromSearchPaths({abi_mismatch_path, valid_path}),
              StatusIs(absl::StatusCode::kFailedPrecondition));

  const std::string legacy_only_path =
      absl::GetFlag(FLAGS_legacy_only_fixture_so);
  ASSERT_FALSE(legacy_only_path.empty());
  EXPECT_THAT(LoadFfiApiFromPath(legacy_only_path),
              StatusIs(absl::StatusCode::kFailedPrecondition));
  EXPECT_THAT(LoadFfiApiFromSearchPaths({legacy_only_path, valid_path}),
              StatusIs(absl::StatusCode::kFailedPrecondition));

  // Missing (unopenable) primary candidate DOES fall back to valid secondary.
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      const ObjectStoreGcsFfiV1* fallback_api,
      LoadFfiApiFromSearchPaths(
          {"/nonexistent/primary_missing.so", valid_path}));
  ASSERT_NE(fallback_api, nullptr);
  EXPECT_TRUE(HasCachedRead(*fallback_api));
}

TEST(FfiLoaderTest, SearchPathErrorLabels) {
  // Two labeled paths without a sibling path must preserve their real labels
  // instead of hardcoding "default search" / "sibling path".
  EXPECT_THAT(
      LoadFfiApiFromLabeledSearchPaths({
          LabeledSearchPath{"python package hint", "/nonexistent/py_hint.so"},
          LabeledSearchPath{"default search", "/nonexistent/default.so"},
      }),
      StatusIs(absl::StatusCode::kFailedPrecondition,
               AllOf(HasSubstr("python package hint"),
                     HasSubstr("/nonexistent/py_hint.so"),
                     HasSubstr("default search"),
                     HasSubstr("/nonexistent/default.so"),
                     Not(HasSubstr("sibling path")))));

  // Unlabeled two-path search does not fabricate source labels.
  EXPECT_THAT(
      LoadFfiApiFromSearchPaths({"/nonexistent/first.so",
                                 "/nonexistent/second.so"}),
      StatusIs(absl::StatusCode::kFailedPrecondition,
               AllOf(HasSubstr("/nonexistent/first.so"),
                     HasSubstr("/nonexistent/second.so"),
                     Not(HasSubstr("default search")),
                     Not(HasSubstr("sibling path")))));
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

TEST(FfiLoaderTest, PythonPackageHintPrecedenceAndNonSwitching) {
  const std::string valid_path = absl::GetFlag(FLAGS_valid_fixture_so);
  const std::string v11_path = absl::GetFlag(FLAGS_v11_fixture_so);
  const std::string mismatch_path =
      absl::GetFlag(FLAGS_abi_mismatch_fixture_so);
  ASSERT_FALSE(valid_path.empty());
  ASSERT_FALSE(v11_path.empty());
  ASSERT_FALSE(mismatch_path.empty());

  // 1. Priority 3 Python package hint is used when P1 flag and P2 env are unset.
  {
    ScopedFfiLibFlag flag(std::nullopt);
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", std::nullopt);
    ScopedPythonPackageLibraryHint hint(valid_path);
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     GetFfiApi());
    ASSERT_NE(api, nullptr);
    EXPECT_EQ(api->abi_minor, OBJECT_STORE_GCS_FFI_ABI_MINOR);
  }

  // 2. RegisterPythonPackageLibraryHint stores path without touching env var.
  {
    ScopedFfiLibFlag flag(std::nullopt);
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", std::nullopt);
    ScopedPythonPackageLibraryHint restore(std::nullopt);
    RegisterPythonPackageLibraryHint(v11_path);
    EXPECT_EQ(tensorstore::internal::GetEnv("OBJECT_STORE_GCS_FFI_LIB"),
              std::nullopt);
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                     GetFfiApi());
    ASSERT_NE(api, nullptr);
    EXPECT_EQ(api->abi_minor, 1u);
    RegisterPythonPackageLibraryHint("");
  }

  // 3. Priority 2 (OBJECT_STORE_GCS_FFI_LIB) overrides Priority 3 hint and
  //    fails fast when broken (never falls back to valid hint).
  {
    ScopedFfiLibFlag flag(std::nullopt);
    ScopedPythonPackageLibraryHint hint(valid_path);
    {
      ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB",
                       "/nonexistent/broken_p2_env.so");
      EXPECT_THAT(
          GetFfiApi(),
          StatusIs(absl::StatusCode::kFailedPrecondition,
                   HasSubstr("/nonexistent/broken_p2_env.so")));
    }
    {
      ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", v11_path);
      TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                       GetFfiApi());
      EXPECT_EQ(api->abi_minor, 1u);
    }
  }

  // 4. Priority 1 (--tensorstore_gcs_object_store_ffi_lib) overrides Priority 2
  //    and Priority 3, fails fast when broken, and empty flag does not mask P2.
  {
    ScopedPythonPackageLibraryHint hint(valid_path);
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", valid_path);
    {
      ScopedFfiLibFlag flag("/nonexistent/broken_p1_flag.so");
      EXPECT_THAT(
          GetFfiApi(),
          StatusIs(absl::StatusCode::kFailedPrecondition,
                   HasSubstr("/nonexistent/broken_p1_flag.so")));
    }
    {
      ScopedFfiLibFlag flag(v11_path);
      TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                       GetFfiApi());
      EXPECT_EQ(api->abi_minor, 1u);
    }
    {
      ScopedFfiLibFlag empty_flag(std::string(""));
      TENSORSTORE_ASSERT_OK_AND_ASSIGN(const ObjectStoreGcsFfiV1* api,
                                       GetFfiApi());
      EXPECT_EQ(api->abi_minor, OBJECT_STORE_GCS_FFI_ABI_MINOR);
    }
  }

  // 5. Incompatible library at Priority 3 hint fails explicitly without
  //    switching to a fallback library.
  {
    ScopedFfiLibFlag flag(std::nullopt);
    ScopedEnvVar env("OBJECT_STORE_GCS_FFI_LIB", std::nullopt);
    ScopedPythonPackageLibraryHint hint(mismatch_path);
    EXPECT_THAT(GetFfiApi(),
                StatusIs(absl::StatusCode::kFailedPrecondition,
                         AllOf(HasSubstr("ABI"), HasSubstr("99"))));
  }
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
