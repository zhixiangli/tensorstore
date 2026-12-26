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

#ifndef TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_FFI_LOADER_H_
#define TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_FFI_LOADER_H_

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/util/result.h"

namespace tensorstore {
namespace internal_gcs_object_store {

/// Returns true if `api` advertises ABI 1.1+ with a populated `read_cached`
/// slot within `api.struct_size`.
bool HasCachedRead(const ObjectStoreGcsFfiV1& api);

/// Returns true if `api` advertises ABI 1.3+ with populated `read_chunked` and
/// `read_cached_chunked` slots within `api.struct_size`.
bool HasChunkedRead(const ObjectStoreGcsFfiV1& api);

/// Returns the process-wide `ObjectStoreGcsFfiV1` function table.
///
/// Resolution order:
///   1. Test override installed via `ScopedTestFfiApi`.
///   2. Explicit path from `--tensorstore_gcs_object_store_ffi_lib` or
///      `OBJECT_STORE_GCS_FFI_LIB` (fails fast if missing or incompatible;
///      never falls back).
///   3. Optional shared Python package hint registered via
///      `RegisterPythonPackageLibraryHint()` before first open.
///   4. Default shared library search (`libobject_store_gcs_ffi.so` /
///      `.dylib` / `.dll`) and sibling directory of the current module.
///
/// Loaded shared libraries are intentionally never unloaded (`dlclose` is
/// never called) so background Tokio worker threads and `absl::Cord` external
/// buffer deleters remain valid for process lifetime.
Result<const ObjectStoreGcsFfiV1*> GetFfiApi();

/// Registers an optional library path hint from the `object_store_gcs_ffi`
/// Python package before the first backend open. Stores only the path string;
/// never mutates the process environment and never eagerly loads the library.
/// Passing an empty path clears any previously registered hint.
void RegisterPythonPackageLibraryHint(std::string_view path);

/// RAII test hook that installs a Python package library hint for the lifetime
/// of this guard and restores the previous hint on destruction.
class ScopedPythonPackageLibraryHint {
 public:
  explicit ScopedPythonPackageLibraryHint(std::optional<std::string> path);
  ~ScopedPythonPackageLibraryHint();

  ScopedPythonPackageLibraryHint(const ScopedPythonPackageLibraryHint&) =
      delete;
  ScopedPythonPackageLibraryHint& operator=(
      const ScopedPythonPackageLibraryHint&) = delete;

 private:
  std::optional<std::string> previous_;
};

/// Loads and validates `ObjectStoreGcsFfiV1` from `path`, caching successful
/// loads process-wide keyed by `path`.
Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromPath(std::string_view path);

/// Candidate shared library path paired with an optional human-readable source
/// label for error messages (for example, `"python package hint"`,
/// `"default search"`, or `"sibling path"`).
struct LabeledSearchPath {
  std::string_view label;
  std::string_view path;
};

/// Loads and validates `ObjectStoreGcsFfiV1` from the first openable candidate
/// in `paths`. Only falls through when a candidate cannot be opened; an opened
/// library with a missing symbol, ABI mismatch, or malformed table fails
/// immediately without switching libraries.
Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromSearchPaths(
    const std::vector<std::string_view>& paths);

/// Same as `LoadFfiApiFromSearchPaths`, attaching each candidate's source label
/// (when non-empty) to the combined failure message.
Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromLabeledSearchPaths(
    const std::vector<LabeledSearchPath>& paths);

/// RAII test hook that overrides `GetFfiApi()` for the lifetime of this guard
/// and restores the previous override on destruction.
class ScopedTestFfiApi {
 public:
  explicit ScopedTestFfiApi(const ObjectStoreGcsFfiV1* api);
  ~ScopedTestFfiApi();

  ScopedTestFfiApi(const ScopedTestFfiApi&) = delete;
  ScopedTestFfiApi& operator=(const ScopedTestFfiApi&) = delete;

 private:
  const ObjectStoreGcsFfiV1* previous_;
};

}  // namespace internal_gcs_object_store
}  // namespace tensorstore

#endif  // TENSORSTORE_KVSTORE_GCS_OBJECT_STORE_FFI_LOADER_H_
