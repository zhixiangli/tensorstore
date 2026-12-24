load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load(
    "//bazel:tensorstore.bzl",
    "tensorstore_cc_library",
    "tensorstore_cc_test",
)

package(default_visibility = ["//visibility:public"])

licenses(["notice"])

_DL_LINKOPTS = select({
    "@platforms//os:linux": ["-ldl"],
    "//conditions:default": [],
})

tensorstore_cc_library(
    name = "ffi_api",
    hdrs = ["ffi_api.h"],
)

tensorstore_cc_library(
    name = "ffi_loader",
    srcs = ["ffi_loader.cc"],
    hdrs = ["ffi_loader.h"],
    linkopts = _DL_LINKOPTS,
    deps = [
        ":ffi_api",
        "//tensorstore/internal:env",
        "//tensorstore/util:result",
        "//tensorstore/util:status",
        "@abseil-cpp//absl/base:core_headers",
        "@abseil-cpp//absl/base:no_destructor",
        "@abseil-cpp//absl/container:flat_hash_map",
        "@abseil-cpp//absl/flags:flag",
        "@abseil-cpp//absl/status",
        "@abseil-cpp//absl/strings:str_format",
        "@abseil-cpp//absl/synchronization",
    ],
)

tensorstore_cc_library(
    name = "status_util",
    srcs = ["status_util.cc"],
    hdrs = ["status_util.h"],
    deps = [
        ":ffi_api",
        "//tensorstore/kvstore:byte_range",
        "//tensorstore/kvstore:generation",
        "//tensorstore/util:result",
        "@abseil-cpp//absl/status",
        "@abseil-cpp//absl/strings:str_format",
        "@abseil-cpp//absl/types:source_location",
    ],
)

cc_binary(
    name = "test_ffi_valid.so",
    testonly = True,
    srcs = ["test_ffi_valid.cc"],
    linkshared = True,
    visibility = ["//visibility:private"],
    deps = [":ffi_api"],
)

cc_binary(
    name = "test_ffi_abi_mismatch.so",
    testonly = True,
    srcs = ["test_ffi_abi_mismatch.cc"],
    linkshared = True,
    visibility = ["//visibility:private"],
    deps = [":ffi_api"],
)

tensorstore_cc_test(
    name = "ffi_loader_test",
    size = "small",
    srcs = ["ffi_loader_test.cc"],
    args = [
        "--valid_fixture_so=$(location :test_ffi_valid.so)",
        "--abi_mismatch_fixture_so=$(location :test_ffi_abi_mismatch.so)",
    ],
    data = [
        ":test_ffi_abi_mismatch.so",
        ":test_ffi_valid.so",
    ],
    deps = [
        ":ffi_api",
        ":ffi_loader",
        ":status_util",
        "//tensorstore/internal:env",
        "//tensorstore/kvstore:byte_range",
        "//tensorstore/kvstore:generation",
        "//tensorstore/util:status_testutil",
        "@abseil-cpp//absl/flags:flag",
        "@abseil-cpp//absl/status",
        "@googletest//:gtest_main",
    ],
)
