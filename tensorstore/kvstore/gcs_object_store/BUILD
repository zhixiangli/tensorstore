load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load(
    "//bazel:tensorstore.bzl",
    "tensorstore_cc_library",
    "tensorstore_cc_test",
)

package(default_visibility = ["//visibility:public"])

licenses(["notice"])

filegroup(
    name = "doc_sources",
    srcs = glob([
        "**/*.rst",
        "**/*.yml",
    ]),
)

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

tensorstore_cc_library(
    name = "gcs_object_store",
    srcs = ["gcs_object_store.cc"],
    hdrs = ["gcs_object_store.h"],
    deps = [
        ":ffi_api",
        ":ffi_loader",
        ":status_util",
        "//tensorstore:context",
        "//tensorstore:json_serialization_options",
        "//tensorstore:json_serialization_options_base",
        "//tensorstore/internal:context_binding",
        "//tensorstore/internal:data_copy_concurrency_resource",
        "//tensorstore/internal:global_initializer",
        "//tensorstore/internal:intrusive_ptr",
        "//tensorstore/internal/cache_key",
        "//tensorstore/internal/json_binding",
        "//tensorstore/internal/json_binding:absl_time",
        "//tensorstore/internal/json_binding:bindable",
        "//tensorstore/internal/log:verbose_flag",
        "//tensorstore/internal/uri:parse",
        "//tensorstore/internal/uri:percent_coder",
        "//tensorstore/kvstore",
        "//tensorstore/kvstore:batch_util",
        "//tensorstore/kvstore:byte_range",
        "//tensorstore/kvstore:common_metrics",
        "//tensorstore/kvstore:generation",
        "//tensorstore/kvstore:key_range",
        "//tensorstore/kvstore/gcs:exp_credentials_resource",
        "//tensorstore/kvstore/gcs:exp_credentials_spec",
        "//tensorstore/kvstore/gcs:gcs_resource",
        "//tensorstore/kvstore/gcs:validate",
        "//tensorstore/serialization",
        "//tensorstore/serialization:absl_time",
        "//tensorstore/util:executor",
        "//tensorstore/util:future",
        "//tensorstore/util:quote_string",
        "//tensorstore/util:result",
        "//tensorstore/util:status",
        "//tensorstore/util/execution",
        "//tensorstore/util/execution:any_receiver",
        "//tensorstore/util/garbage_collection",
        "@abseil-cpp//absl/base:core_headers",
        "@abseil-cpp//absl/log:absl_log",
        "@abseil-cpp//absl/status",
        "@abseil-cpp//absl/strings",
        "@abseil-cpp//absl/strings:cord",
        "@abseil-cpp//absl/strings:str_format",
        "@abseil-cpp//absl/synchronization",
        "@abseil-cpp//absl/time",
        "@nlohmann_json//:json",
    ],
    alwayslink = 1,
)

tensorstore_cc_test(
    name = "gcs_object_store_test",
    size = "small",
    srcs = ["gcs_object_store_test.cc"],
    deps = [
        ":ffi_api",
        ":ffi_loader",
        ":gcs_object_store",
        "//tensorstore:batch",
        "//tensorstore:context",
        "//tensorstore/internal:env",
        "//tensorstore/internal:global_initializer",
        "//tensorstore/internal/testing:json_gtest",
        "//tensorstore/kvstore",
        "//tensorstore/kvstore:batch_util",
        "//tensorstore/kvstore:byte_range",
        "//tensorstore/kvstore:generation",
        "//tensorstore/kvstore:key_range",
        "//tensorstore/kvstore:test_matchers",
        "//tensorstore/kvstore:test_util",
        "//tensorstore/kvstore/ocdbt",
        "//tensorstore/util:future",
        "//tensorstore/util:status_testutil",
        "//tensorstore/util/execution",
        "//tensorstore/util/execution:sender_testutil",
        "@abseil-cpp//absl/base:core_headers",
        "@abseil-cpp//absl/base:no_destructor",
        "@abseil-cpp//absl/status",
        "@abseil-cpp//absl/strings",
        "@abseil-cpp//absl/strings:cord",
        "@abseil-cpp//absl/synchronization",
        "@abseil-cpp//absl/time",
        "@googletest//:gtest_main",
        "@nlohmann_json//:json",
    ],
)

cc_binary(
    name = "test_ffi_valid.so",
    testonly = True,
    srcs = ["test_ffi_valid.cc"],
    linkshared = True,
    tags = ["skip-cmake"],
    visibility = ["//visibility:private"],
    deps = [":ffi_api"],
)

cc_binary(
    name = "test_ffi_abi_mismatch.so",
    testonly = True,
    srcs = ["test_ffi_abi_mismatch.cc"],
    linkshared = True,
    tags = ["skip-cmake"],
    visibility = ["//visibility:private"],
    deps = [":ffi_api"],
)

_EXTRA_FFI_TEST_FIXTURES = {
    "test_ffi_v10.so": ["TEST_FFI_VARIANT_V10"],
    "test_ffi_v11.so": ["TEST_FFI_VARIANT_V11"],
    "test_ffi_v12.so": ["TEST_FFI_VARIANT_V12"],
    "test_ffi_v13.so": ["TEST_FFI_VARIANT_V13"],
    "test_ffi_v14.so": ["TEST_FFI_VARIANT_V14"],
    "test_ffi_legacy_only.so": ["TEST_FFI_VARIANT_LEGACY_ONLY"],
    "test_ffi_malformed_v11_null_read_cached.so": [
        "TEST_FFI_VARIANT_MALFORMED_V11_NULL_READ_CACHED",
    ],
    "test_ffi_malformed_v12_null_streaming.so": [
        "TEST_FFI_VARIANT_MALFORMED_V12_NULL_STREAMING",
    ],
    "test_ffi_malformed_v13_null_read_chunked.so": [
        "TEST_FFI_VARIANT_MALFORMED_V13_NULL_READ_CHUNKED",
    ],
    "test_ffi_malformed_v13_null_read_cached_chunked.so": [
        "TEST_FFI_VARIANT_MALFORMED_V13_NULL_READ_CACHED_CHUNKED",
    ],
    "test_ffi_malformed_v13_partial_tail.so": [
        "TEST_FFI_VARIANT_MALFORMED_V13_PARTIAL_TAIL",
    ],
    "test_ffi_malformed_partial_tail.so": [
        "TEST_FFI_VARIANT_MALFORMED_PARTIAL_TAIL",
    ],
    "test_ffi_malformed_bad_vtable.so": [
        "TEST_FFI_VARIANT_MALFORMED_BAD_VTABLE",
    ],
    "test_ffi_malformed_v10_oversized.so": [
        "TEST_FFI_VARIANT_MALFORMED_V10_OVERSIZED",
    ],
    "test_ffi_malformed_exceeds_capacity.so": [
        "TEST_FFI_VARIANT_MALFORMED_EXCEEDS_CAPACITY",
    ],
}

[
    cc_binary(
        name = name,
        testonly = True,
        srcs = ["test_ffi_valid.cc"],
        defines = defines,
        linkshared = True,
        tags = ["skip-cmake"],
        visibility = ["//visibility:private"],
        deps = [":ffi_api"],
    )
    for name, defines in _EXTRA_FFI_TEST_FIXTURES.items()
]

tensorstore_cc_test(
    name = "ffi_loader_test",
    size = "small",
    srcs = ["ffi_loader_test.cc"],
    args = [
        "--valid_fixture_so=$(location :test_ffi_valid.so)",
        "--abi_mismatch_fixture_so=$(location :test_ffi_abi_mismatch.so)",
        "--v10_fixture_so=$(location :test_ffi_v10.so)",
        "--v11_fixture_so=$(location :test_ffi_v11.so)",
        "--v12_fixture_so=$(location :test_ffi_v12.so)",
        "--v13_fixture_so=$(location :test_ffi_v13.so)",
        "--v14_fixture_so=$(location :test_ffi_v14.so)",
        "--legacy_only_fixture_so=$(location :test_ffi_legacy_only.so)",
        "--malformed_v11_null_read_cached_so=$(location :test_ffi_malformed_v11_null_read_cached.so)",
        "--malformed_v12_null_streaming_so=$(location :test_ffi_malformed_v12_null_streaming.so)",
        "--malformed_v13_null_read_chunked_so=$(location :test_ffi_malformed_v13_null_read_chunked.so)",
        "--malformed_v13_null_read_cached_chunked_so=$(location :test_ffi_malformed_v13_null_read_cached_chunked.so)",
        "--malformed_v13_partial_tail_so=$(location :test_ffi_malformed_v13_partial_tail.so)",
        "--malformed_partial_tail_so=$(location :test_ffi_malformed_partial_tail.so)",
        "--malformed_bad_vtable_so=$(location :test_ffi_malformed_bad_vtable.so)",
        "--malformed_v10_oversized_so=$(location :test_ffi_malformed_v10_oversized.so)",
        "--malformed_exceeds_capacity_so=$(location :test_ffi_malformed_exceeds_capacity.so)",
    ],
    data = [
        ":test_ffi_abi_mismatch.so",
        ":test_ffi_valid.so",
    ] + [":" + name for name in _EXTRA_FFI_TEST_FIXTURES],
    tags = ["skip-cmake"],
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

tensorstore_cc_test(
    name = "gcs_object_store_ffi_e2e_test",
    size = "large",
    srcs = ["gcs_object_store_ffi_e2e_test.cc"],
    args = ["--testbench_binary=$(location @com_google_storagetestbench//:rest_server)"],
    data = ["@com_google_storagetestbench//:rest_server"],
    tags = [
        "cpu:2",
        "manual",
        "requires-net:loopback",
        "skip-cmake",
        "skip-darwin",
    ],
    deps = [
        ":gcs_object_store",
        "//tensorstore/internal:env",
        "//tensorstore/internal:global_initializer",
        "//tensorstore/kvstore",
        "//tensorstore/kvstore:batch_util",
        "//tensorstore/kvstore:key_range",
        "//tensorstore/kvstore:test_matchers",
        "//tensorstore/kvstore:test_util",
        "//tensorstore/kvstore/gcs:gcs_testbench",
        "//tensorstore/kvstore/gcs_grpc",
        "//tensorstore/kvstore/ocdbt",
        "//tensorstore/util:status_testutil",
        "@abseil-cpp//absl/log:absl_check",
        "@abseil-cpp//absl/log:absl_log",
        "@abseil-cpp//absl/strings",
        "@abseil-cpp//absl/strings:cord",
        "@abseil-cpp//absl/strings:str_format",
        "@abseil-cpp//absl/time",
        "@googletest//:gtest_main",
        "@nlohmann_json//:json",
    ],
)
