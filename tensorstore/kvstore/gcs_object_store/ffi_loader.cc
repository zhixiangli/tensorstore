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
#include <vector>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <dlfcn.h>
#include <sys/stat.h>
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
  std::optional<std::string> python_package_hint ABSL_GUARDED_BY(mutex);
  absl::flat_hash_map<std::string, std::unique_ptr<ObjectStoreGcsFfiV1>>
      loaded_by_path ABSL_GUARDED_BY(mutex);
};

LoaderState& GetLoaderState() {
  static absl::NoDestructor<LoaderState> state;
  return *state;
}

using GetApiFn = int32_t (*)(uint32_t, ObjectStoreGcsFfiV1*);

struct OpenSymbolResult {
  GetApiFn fn = nullptr;
  bool library_opened = false;
  absl::Status status;
};

struct LoadAttempt {
  Result<const ObjectStoreGcsFfiV1*> result;
  bool library_opened = false;
};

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

OpenSymbolResult OpenAndLookupSymbol(const std::string& path) {
  auto wide_path = Utf8ToWide(path);
  if (!wide_path.ok()) {
    return OpenSymbolResult{nullptr, /*library_opened=*/false,
                            wide_path.status()};
  }
  // Intentionally never FreeLibrary()-ed: keeps Tokio runtime and absl::Cord
  // external buffer deleters valid for process lifetime.
  HMODULE handle = LoadLibraryExW(wide_path->c_str(), nullptr, 0);
  if (handle == nullptr) {
    const std::string os_err = FormatWindowsError(GetLastError());
    const bool has_sep =
        path.find('\\') != std::string::npos || path.find('/') != std::string::npos;
    const bool exists_on_disk =
        has_sep && GetFileAttributesW(wide_path->c_str()) != INVALID_FILE_ATTRIBUTES;
    return OpenSymbolResult{
        nullptr, /*library_opened=*/exists_on_disk,
        absl::FailedPreconditionError(absl::StrFormat(
            "Failed to load object_store_gcs FFI library '%s': %s. Set %s or "
            "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
            path, os_err, kEnvVarName, kDefaultLibraryName))};
  }
  FARPROC sym = GetProcAddress(handle, kGetApiSymbol.data());
  if (sym == nullptr) {
    const std::string os_err = FormatWindowsError(GetLastError());
    return OpenSymbolResult{
        nullptr, /*library_opened=*/true,
        absl::FailedPreconditionError(absl::StrFormat(
            "Loaded '%s' but failed to resolve symbol '%s': %s. Verify %s "
            "points to a valid %s build.",
            path, kGetApiSymbol, os_err, kEnvVarName, kDefaultLibraryName))};
  }
  return OpenSymbolResult{reinterpret_cast<GetApiFn>(sym),
                          /*library_opened=*/true, absl::OkStatus()};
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

OpenSymbolResult OpenAndLookupSymbol(const std::string& path) {
  // Intentionally never dlclose()-ed: keeps Tokio runtime and absl::Cord
  // external buffer deleters valid for process lifetime.
  void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    const char* err = dlerror();
    bool exists_on_disk = false;
    if (path.find('/') != std::string::npos) {
      struct stat st = {};
      exists_on_disk = (stat(path.c_str(), &st) == 0);
    }
    return OpenSymbolResult{
        nullptr, /*library_opened=*/exists_on_disk,
        absl::FailedPreconditionError(absl::StrFormat(
            "Failed to load object_store_gcs FFI library '%s': %s. Set %s or "
            "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
            path, err != nullptr ? err : "unknown dlopen error", kEnvVarName,
            kDefaultLibraryName))};
  }
  dlerror();  // Clear any prior error state.
  void* sym = dlsym(handle, kGetApiSymbol.data());
  const char* sym_err = dlerror();
  if (sym == nullptr || sym_err != nullptr) {
    return OpenSymbolResult{
        nullptr, /*library_opened=*/true,
        absl::FailedPreconditionError(absl::StrFormat(
            "Loaded '%s' but failed to resolve symbol '%s': %s. Verify %s "
            "points to a valid %s build.",
            path, kGetApiSymbol, sym_err != nullptr ? sym_err : "symbol is null",
            kEnvVarName, kDefaultLibraryName))};
  }
  return OpenSymbolResult{reinterpret_cast<GetApiFn>(sym),
                          /*library_opened=*/true, absl::OkStatus()};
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

constexpr size_t kAbi10End =
    offsetof(ObjectStoreGcsFfiV1, buffer_free) +
    sizeof(ObjectStoreGcsFfiV1::buffer_free);
constexpr size_t kAbi11End =
    offsetof(ObjectStoreGcsFfiV1, read_cached) +
    sizeof(ObjectStoreGcsFfiV1::read_cached);
constexpr size_t kAbi12End =
    offsetof(ObjectStoreGcsFfiV1, streaming) +
    sizeof(ObjectStoreGcsFfiV1::streaming);
constexpr size_t kAbi13End =
    offsetof(ObjectStoreGcsFfiV1, read_cached_chunked) +
    sizeof(ObjectStoreGcsFfiV1::read_cached_chunked);

absl::Status ValidateOsgVtable(std::string_view path, const OsgVtable* vtable) {
  if (vtable == nullptr) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "object_store_gcs FFI library '%s' returned null ABI 1.2 streaming "
        "vtable.",
        path));
  }
  if (vtable->abi_version != OBJECT_STORE_GCS_ABI_VERSION) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "object_store_gcs FFI library '%s' returned incompatible streaming "
        "OsgVtable abi_version %u, expected %u.",
        path, vtable->abi_version, OBJECT_STORE_GCS_ABI_VERSION));
  }
  if (vtable->struct_size < sizeof(OsgVtable)) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "object_store_gcs FFI library '%s' returned truncated streaming "
        "OsgVtable struct_size %u, expected at least %zu.",
        path, vtable->struct_size, sizeof(OsgVtable)));
  }
  if (vtable->status_free == nullptr || vtable->runtime_create == nullptr ||
      vtable->runtime_pid == nullptr || vtable->runtime_destroy == nullptr ||
      vtable->open_read == nullptr ||
      vtable->read_stream_next_chunk == nullptr ||
      vtable->chunk_release == nullptr ||
      vtable->read_stream_close == nullptr) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "object_store_gcs FFI library '%s' returned streaming OsgVtable with "
        "null function pointer.",
        path));
  }
  return absl::OkStatus();
}

absl::Status ValidateFfiApiTable(std::string_view path,
                                 const ObjectStoreGcsFfiV1& api) {
  if (api.abi_major != OBJECT_STORE_GCS_FFI_ABI_MAJOR) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Incompatible object_store_gcs FFI ABI in '%s': expected major %u, "
        "got %u.%u.",
        path, OBJECT_STORE_GCS_FFI_ABI_MAJOR, api.abi_major, api.abi_minor));
  }
  if (api.struct_size < kAbi10End ||
      api.struct_size > sizeof(ObjectStoreGcsFfiV1)) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Incompatible object_store_gcs FFI struct_size in '%s': expected "
        "between %zu and %zu, got %zu.",
        path, kAbi10End, sizeof(ObjectStoreGcsFfiV1), api.struct_size));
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

  if (api.abi_minor == 0) {
    if (api.struct_size != kAbi10End) {
      return absl::FailedPreconditionError(absl::StrFormat(
          "Malformed ABI 1.0 object_store_gcs FFI table in '%s': struct_size "
          "%zu != %zu.",
          path, api.struct_size, kAbi10End));
    }
    return absl::OkStatus();
  }
  if (api.abi_minor == 1) {
    if (api.struct_size != kAbi11End) {
      return absl::FailedPreconditionError(absl::StrFormat(
          "Malformed ABI 1.1 object_store_gcs FFI tail in '%s': struct_size "
          "%zu != %zu.",
          path, api.struct_size, kAbi11End));
    }
    TENSORSTORE_RETURN_IF_ERROR(
        check_fn(reinterpret_cast<const void*>(api.read_cached), "read_cached"));
    return absl::OkStatus();
  }
  if (api.abi_minor == 2) {
    if (api.struct_size != kAbi12End) {
      return absl::FailedPreconditionError(absl::StrFormat(
          "Malformed ABI 1.2 object_store_gcs FFI tail in '%s': struct_size "
          "%zu != %zu.",
          path, api.struct_size, kAbi12End));
    }
    TENSORSTORE_RETURN_IF_ERROR(
        check_fn(reinterpret_cast<const void*>(api.read_cached), "read_cached"));
    TENSORSTORE_RETURN_IF_ERROR(ValidateOsgVtable(path, api.streaming));
    return absl::OkStatus();
  }
  // abi_minor >= 3: caller passed sizeof(ObjectStoreGcsFfiV1) == kAbi13End.
  if (api.struct_size != kAbi13End) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Malformed ABI 1.%u object_store_gcs FFI tail in '%s': struct_size "
        "%zu != %zu.",
        api.abi_minor, path, api.struct_size, kAbi13End));
  }
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.read_cached), "read_cached"));
  TENSORSTORE_RETURN_IF_ERROR(ValidateOsgVtable(path, api.streaming));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.read_chunked), "read_chunked"));
  TENSORSTORE_RETURN_IF_ERROR(
      check_fn(reinterpret_cast<const void*>(api.read_cached_chunked),
               "read_cached_chunked"));
  return absl::OkStatus();
}

LoadAttempt LoadFfiApiFromPathInternal(std::string_view path) {
  if (path.empty()) {
    return LoadAttempt{
        absl::InvalidArgumentError(
            "object_store_gcs FFI library path must not be empty"),
        /*library_opened=*/false};
  }

  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);

  if (auto it = state.loaded_by_path.find(path);
      it != state.loaded_by_path.end()) {
    return LoadAttempt{it->second.get(), /*library_opened=*/true};
  }

  std::string path_str(path);
  OpenSymbolResult opened = OpenAndLookupSymbol(path_str);
  if (!opened.status.ok()) {
    return LoadAttempt{std::move(opened.status), opened.library_opened};
  }

  auto api = std::make_unique<ObjectStoreGcsFfiV1>();
  *api = {};
  api->struct_size = sizeof(ObjectStoreGcsFfiV1);
  const int32_t rc = opened.fn(OBJECT_STORE_GCS_FFI_ABI_MAJOR, api.get());
  if (rc != OBJECT_STORE_GCS_STATUS_OK) {
    return LoadAttempt{
        absl::FailedPreconditionError(absl::StrFormat(
            "Incompatible object_store_gcs FFI library ABI at '%s': expected "
            "ABI major %u, library reported %u.%u (status_code=%d). Verify %s "
            "or --tensorstore_gcs_object_store_ffi_lib points to a matching "
            "build.",
            path_str, OBJECT_STORE_GCS_FFI_ABI_MAJOR, api->abi_major,
            api->abi_minor, rc, kEnvVarName)),
        /*library_opened=*/true};
  }
  if (absl::Status valid = ValidateFfiApiTable(path_str, *api); !valid.ok()) {
    return LoadAttempt{std::move(valid), /*library_opened=*/true};
  }

  const ObjectStoreGcsFfiV1* ptr = api.get();
  state.loaded_by_path.emplace(std::move(path_str), std::move(api));
  return LoadAttempt{ptr, /*library_opened=*/true};
}

}  // namespace

bool HasCachedRead(const ObjectStoreGcsFfiV1& api) {
  return api.abi_major == OBJECT_STORE_GCS_FFI_ABI_MAJOR &&
         api.abi_minor >= 1 && api.struct_size >= kAbi11End &&
         api.read_cached != nullptr;
}

bool HasChunkedRead(const ObjectStoreGcsFfiV1& api) {
  return api.abi_major == OBJECT_STORE_GCS_FFI_ABI_MAJOR &&
         api.abi_minor >= 3 && api.struct_size >= kAbi13End &&
         api.read_chunked != nullptr && api.read_cached_chunked != nullptr;
}

Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromPath(std::string_view path) {
  return LoadFfiApiFromPathInternal(path).result;
}

Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromLabeledSearchPaths(
    const std::vector<LabeledSearchPath>& paths) {
  if (paths.empty()) {
    return absl::InvalidArgumentError(
        "object_store_gcs FFI library search path list must not be empty");
  }
  struct OpenError {
    std::string_view label;
    absl::Status status;
  };
  std::vector<OpenError> open_errors;
  open_errors.reserve(paths.size());
  for (const LabeledSearchPath& candidate : paths) {
    LoadAttempt attempt = LoadFfiApiFromPathInternal(candidate.path);
    if (attempt.result.ok()) {
      return attempt.result;
    }
    // Never silently switch to a later library if this candidate was opened
    // and failed symbol lookup, ABI handshake, or table/tail validation.
    if (attempt.library_opened) {
      return attempt.result;
    }
    open_errors.push_back({candidate.label, attempt.result.status()});
  }
  if (open_errors.size() == 1) {
    return open_errors.front().status;
  }
  const auto format_entry = [](const OpenError& err) -> std::string {
    if (err.label.empty()) {
      return std::string(err.status.message());
    }
    return absl::StrFormat("%s (%s)", err.label, err.status.message());
  };
  if (open_errors.size() == 2 && !open_errors[0].label.empty() &&
      !open_errors[1].label.empty()) {
    return absl::FailedPreconditionError(absl::StrFormat(
        "Unable to load object_store_gcs FFI library from %s or %s. Set %s or "
        "--tensorstore_gcs_object_store_ffi_lib to the path of %s.",
        format_entry(open_errors[0]), format_entry(open_errors[1]), kEnvVarName,
        kDefaultLibraryName));
  }
  std::string joined;
  for (size_t i = 0; i < open_errors.size(); ++i) {
    if (i > 0) joined += "; ";
    joined += format_entry(open_errors[i]);
  }
  return absl::FailedPreconditionError(absl::StrFormat(
      "Unable to load object_store_gcs FFI library from %zu search paths "
      "(%s). Set %s or --tensorstore_gcs_object_store_ffi_lib to the path of "
      "%s.",
      open_errors.size(), joined, kEnvVarName, kDefaultLibraryName));
}

Result<const ObjectStoreGcsFfiV1*> LoadFfiApiFromSearchPaths(
    const std::vector<std::string_view>& paths) {
  std::vector<LabeledSearchPath> candidates;
  candidates.reserve(paths.size());
  for (std::string_view path : paths) {
    candidates.push_back({/*label=*/"", path});
  }
  return LoadFfiApiFromLabeledSearchPaths(candidates);
}

Result<const ObjectStoreGcsFfiV1*> GetFfiApi() {
  std::optional<std::string> python_hint;
  {
    auto& state = GetLoaderState();
    absl::MutexLock lock(state.mutex);
    if (state.test_override != nullptr) {
      return state.test_override;
    }
    python_hint = state.python_package_hint;
  }

  // Priority 1: Explicit TensorStore flag (fails fast, never falls back).
  if (auto flag_val = absl::GetFlag(FLAGS_tensorstore_gcs_object_store_ffi_lib);
      flag_val.has_value() && !flag_val->empty()) {
    return LoadFfiApiFromPath(*flag_val);
  }
  // Priority 2: Shared explicit environment variable (fails fast, never falls
  // back).
  if (auto env_val = internal::GetEnv(kEnvVarName.data());
      env_val.has_value() && !env_val->empty()) {
    return LoadFfiApiFromPath(*env_val);
  }

  // Priority 3: Optional shared Python wheel hint.
  // Priority 4: Default shared library search, then sibling directory of the
  // current module.
  std::vector<LabeledSearchPath> candidates;
  const auto push_unique = [&](std::string_view label,
                               std::string_view candidate) {
    if (candidate.empty()) return;
    for (const LabeledSearchPath& existing : candidates) {
      if (existing.path == candidate) return;
    }
    candidates.push_back({label, candidate});
  };
  if (python_hint.has_value()) {
    push_unique("python package hint", *python_hint);
  }
  push_unique("default search", kDefaultLibraryName);
  std::optional<std::string> sibling = GetSiblingLibraryPath();
  if (sibling.has_value()) {
    push_unique("sibling path", *sibling);
  }
  return LoadFfiApiFromLabeledSearchPaths(candidates);
}

void RegisterPythonPackageLibraryHint(std::string_view path) {
  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);
  if (path.empty()) {
    state.python_package_hint.reset();
  } else {
    state.python_package_hint = std::string(path);
  }
}

ScopedPythonPackageLibraryHint::ScopedPythonPackageLibraryHint(
    std::optional<std::string> path) {
  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);
  previous_ = std::move(state.python_package_hint);
  if (path.has_value() && !path->empty()) {
    state.python_package_hint = std::move(path);
  } else {
    state.python_package_hint.reset();
  }
}

ScopedPythonPackageLibraryHint::~ScopedPythonPackageLibraryHint() {
  auto& state = GetLoaderState();
  absl::MutexLock lock(state.mutex);
  state.python_package_hint = std::move(previous_);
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
