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

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <dlfcn.h>
#endif

#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/flags/flag.h"
#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/synchronization/mutex.h"
#include "tensorstore/internal/env.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/util/result.h"
#include "tensorstore/util/status.h"

ABSL_FLAG(std::optional<std::string>, tensorstore_gcs_object_store_ffi_lib,
          std::nullopt,
          "Path to the object_store_gcs FFI shared library. Overrides "
          "OBJECT_STORE_GCS_FFI_LIB and default shared library search.");

namespace tensorstore {
namespace internal_gcs_object_store {
namespace {

constexpr std::string_view kEnvVarName = "OBJECT_STORE_GCS_FFI_LIB";
constexpr std::string_view kGetApiSymbol = "object_store_gcs_ffi_get_api";

#if defined(_WIN32)
constexpr std::string_view kDefaultLibraryName = "object_store_gcs_ffi.dll";
#elif defined(__APPLE__)
constexpr std::string_view kDefaultLibraryName = "libobject_store_gcs_ffi.dylib";
#else
constexpr std::string_view kDefaultLibraryName = "libobject_store_gcs_ffi.so";
#endif

struct LoaderState {
  absl::Mutex mutex;
  const ObjectStoreGcsFfiV1* test_override ABSL_GUARDED_BY(mutex) = nullptr;
  absl::flat_hash_map<std::string, std::unique_ptr<ObjectStoreGcsFfiV1>>
      loaded_by_path ABSL_GUARDED_BY(mutex);
};

LoaderState& GetLoaderState() {
  static absl::NoDestructor<LoaderState> state;
  return *state;
}

using GetApiFn = int32_t (*)(uint32_t, ObjectStoreGcsFfiV1*);

#if defined(_WIN32)

std::string FormatWindowsError(DWORD error_code) {
  LPSTR buffer = nullptr;
  DWORD size = FormatMessageA(
      FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM |
          FORMAT_MESSAGE_IGNORE_INSERTS,
      nullptr, error_code, MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT),
      reinterpret_cast<LPSTR>(&buffer), 0, nullptr);
  std::string message;
  if (size > 0 && buffer != nullptr) {
    message.assign(buffer, size);
    while (!message.empty() &&
           (message.back() == '\r' || message.back() == '\n')) {
      message.pop_back();
    }
    LocalFree(buffer);
  } else {
    message = absl::StrFormat("Windows error code %lu", error_code);
  }
  return message;
}

Result<std::wstring> Utf8ToWide(std::string_view utf8) {
  int wide_len = MultiByteToWideChar(CP_UTF8, 0, utf8.data(),
                                     static_cast<int>(utf8.size()), nullptr, 0);
  if (wide_len <= 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat("Invalid UTF-8 library path '%s'", utf8));
  }
  std::wstring wide(static_cast<size_t>(wide_len), L'\0');
  MultiByteToWideChar(CP_UTF8, 0, utf8.data(), static_cast<int>(utf8.size()),
                      wide.data(), wide_len);
  return wide;
}

Result<GetApiFn> OpenAndLookupSymbol(const std::string& path) {
  TENSORSTORE_ASSIGN_OR_RETURN(std::wstring wide_path, Utf8ToWide(path));
  // Intentionally never FreeLibrary()-ed: keeps Tokio runtime and absl::Cord
  // external buffer deleters valid for process lifetime.
  HMODULE handle = LoadLibraryExW(wide_path.c_str(), nullptr, 0);
  if (handle == nullptr) {
    const std::string os_err = FormatWindowsError(GetLastError());
    return absl::FailedPreconditionError(absl::StrFormat(
        "Failed to load object_store_gcs FFI library '%s': %s. Set %s or "
        "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
        path, os_err, kEnvVarName, kDefaultLibraryName));
  }
  FARPROC sym = GetProcAddress(handle, kGetApiSymbol.data());
  if (sym == nullptr) {
    const std::string os_err = FormatWindowsError(GetLastError());
    return absl::FailedPreconditionError(absl::StrFormat(
        "Loaded '%s' but failed to resolve symbol '%s': %s. Verify %s points "
        "to a valid %s build.",
        path, kGetApiSymbol, os_err, kEnvVarName, kDefaultLibraryName));
  }
  return reinterpret_cast<GetApiFn>(sym);
}

std::optional<std::string> GetSiblingLibraryPath() {
  HMODULE module = nullptr;
  if (!GetModuleHandleExW(
          GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
              GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
          reinterpret_cast<LPCWSTR>(&GetFfiApi), &module)) {
    return std::nullopt;
  }
  std::wstring wide_buf(MAX_PATH, L'\0');
  DWORD len = GetModuleFileNameW(module, wide_buf.data(),
                                 static_cast<DWORD>(wide_buf.size()));
  if (len == 0 || len >= wide_buf.size()) {
    return std::nullopt;
  }
  wide_buf.resize(len);
  int utf8_len = WideCharToMultiByte(CP_UTF8, 0, wide_buf.data(),
                                     static_cast<int>(wide_buf.size()), nullptr,
                                     0, nullptr, nullptr);
  if (utf8_len <= 0) return std::nullopt;
  std::string module_path(static_cast<size_t>(utf8_len), '\0');
  WideCharToMultiByte(CP_UTF8, 0, wide_buf.data(),
                      static_cast<int>(wide_buf.size()), module_path.data(),
                      utf8_len, nullptr, nullptr);
  const size_t sep = module_path.find_last_of("\\/");
  if (sep == std::string::npos) return std::nullopt;
  return module_path.substr(0, sep + 1) + std::string(kDefaultLibraryName);
}

#else  // POSIX

Result<GetApiFn> OpenAndLookupSymbol(const std::string& path) {
  // Intentionally never dlclose()-ed: keeps Tokio runtime and absl::Cord
  // external buffer deleters valid for process lifetime.
  void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    const char* err = dlerror();
    return absl::FailedPreconditionError(absl::StrFormat(
        "Failed to load object_store_gcs FFI library '%s': %s. Set %s or "
        "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
        path, err != nullptr ? err : "unknown dlopen error", kEnvVarName,
        kDefaultLibraryName));
  }
  dlerror();  // Clear any prior error state.
  void* sym = dlsym(handle, kGetApiSymbol.data());
  const char* sym_err = dlerror();
  if (sym == nullptr || sym_err != nullptr) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Loaded '%s' but failed to resolve symbol '%s': %s. Verify %s points "
        "to a valid %s build.",
        path, kGetApiSymbol, sym_err != nullptr ? sym_err : "symbol is null",
        kEnvVarName, kDefaultLibraryName));
  }
  return reinterpret_cast<GetApiFn>(sym);
}

std::optional<std::string> GetSiblingLibraryPath() {
  Dl_info info = {};
  if (dladdr(reinterpret_cast<const void*>(&GetFfiApi), &info) == 0 ||
      info.dli_fname == nullptr) {
    return std::nullopt;
  }
  std::string_view module_path(info.dli_fname);
  const size_t sep = module_path.rfind('/');
  if (sep == std::string_view::npos) {
    return std::nullopt;
  }
  return std::string(module_path.substr(0, sep + 1)) +
         std::string(kDefaultLibraryName);
}

#endif

absl::Status ValidateFfiApiTable(std::string_view path,
                                 const ObjectStoreGcsFfiV1& api) {
  if (api.abi_major != OBJECT_STORE_GCS_FFI_ABI_MAJOR) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Incompatible object_store_gcs FFI ABI in '%s': expected major %u, "
        "got %u.%u.",
        path, OBJECT_STORE_GCS_FFI_ABI_MAJOR, api.abi_major, api.abi_minor));
  }
  // ABI 1.0 ends immediately before the optional cacheable read entry.
  constexpr size_t kV1Size = offsetof(ObjectStoreGcsFfiV1, read_cached);
  if (api.struct_size < kV1Size) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Incompatible object_store_gcs FFI struct_size in '%s': expected at "
        "least %zu, got %zu.",
        path, kV1Size, api.struct_size));
  }
  const auto check_fn = [&](const void* fn,
                            std::string_view name) -> absl::Status {
    if (fn == nullptr) {
      return absl::FailedPreconditionError(absl::StrFormat(
          "object_store_gcs FFI library '%s' returned null function pointer "
          "'%s'.",
          path, name));
    }
    return absl::OkStatus();
  };
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.store_open), "store_open"));
  TENSORSTORE_RETURN_IF_ERROR(check_fn(
      reinterpret_cast<const void*>(api.store_destroy), "store_destroy"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.read), "read"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.write), "write"));
  TENSORSTORE_RETURN_IF_ERROR(check_fn(
      reinterpret_cast<const void*>(api.delete_object), "delete_object"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.list), "list"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.op_cancel), "op_cancel"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.op_destroy), "op_destroy"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.buffer_free), "buffer_free"));
  return absl::OkStatus();
}

}  // namespace

Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromPath(std::string_view path) {
  if (path.empty()) {
    return absl::InvalidArgumentError(
        "object_store_gcs FFI library path must not be empty");
  }

  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);

  if (auto it = state.loaded_by_path.find(path);
      it != state.loaded_by_path.end()) {
    return it->second.get();
  }

  std::string path_str(path);
  TENSORSTORE_ASSIGN_OR_RETURN(GetApiFn get_api, OpenAndLookupSymbol(path_str));

  auto api = std::make_unique<ObjectStoreGcsFfiV1>();
  *api = {};
  api->struct_size = sizeof(ObjectStoreGcsFfiV1);
  const int32_t rc = get_api(OBJECT_STORE_GCS_FFI_ABI_MAJOR, api.get());
  if (rc != OBJECT_STORE_GCS_STATUS_OK) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Incompatible object_store_gcs FFI library ABI at '%s': expected ABI "
        "major %u, library reported %u.%u (status_code=%d). Verify %s or "
        "--tensorstore_gcs_object_store_ffi_lib points to a matching build.",
        path_str, OBJECT_STORE_GCS_FFI_ABI_MAJOR, api->abi_major,
        api->abi_minor, rc, kEnvVarName));
  }
  TENSORSTORE_RETURN_IF_ERROR(ValidateFfiApiTable(path_str, *api));

  const ObjectStoreGcsFfiV1* ptr = api.get();
  state.loaded_by_path.emplace(std::move(path_str), std::move(api));
  return ptr;
}

Result<const ObjectStoreGcsFfiV1*> GetFfiApi() {
  {
    auto& state = GetLoaderState();
    absl::MutexLock lock(state.mutex);
    if (state.test_override != nullptr) {
      return state.test_override;
    }
  }

  // Explicit flag or environment variable takes precedence and fails fast
  // without falling back to default search paths.
  if (auto configured = internal::GetFlagOrEnvValue(
          FLAGS_tensorstore_gcs_object_store_ffi_lib, kEnvVarName.data());
      configured.has_value() && !configured->empty()) {
    return LoadFfiApiFromPath(*configured);
  }

  // Default shared library search path.
  auto default_result = LoadFfiApiFromPath(kDefaultLibraryName);
  if (default_result.ok()) {
    return default_result;
  }

  // Sibling directory next to the current shared module / executable.
  if (auto sibling = GetSiblingLibraryPath();
      sibling.has_value() && *sibling != kDefaultLibraryName) {
    auto sibling_result = LoadFfiApiFromPath(*sibling);
    if (sibling_result.ok()) {
      return sibling_result;
    }
    return absl::FailedPreconditionError(absl::StrFormat(
        "Unable to load object_store_gcs FFI library from default search (%s) "
        "or sibling path (%s). Set %s or "
        "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
        default_result.status().message(), sibling_result.status().message(),
        kEnvVarName, kDefaultLibraryName));
  }

  return default_result;
}

ScopedTestFfiApi::ScopedTestFfiApi(const ObjectStoreGcsFfiV1* api) {
  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);
  previous_ = state.test_override;
  state.test_override = api;
}

ScopedTestFfiApi::~ScopedTestFfiApi() {
  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);
  state.test_override = previous_;
}

}  // namespace internal_gcs_object_store
}  // namespace tensorstore
