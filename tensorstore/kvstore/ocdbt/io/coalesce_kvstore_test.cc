// Copyright 2023 The TensorStore Authors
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

#include "tensorstore/kvstore/ocdbt/io/coalesce_kvstore.h"

#include <stddef.h>

#include <string>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "absl/strings/cord.h"
#include "absl/time/time.h"
#include "tensorstore/internal/thread/thread_pool.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/mock_kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/kvstore/spec.h"
#include "tensorstore/kvstore/test_matchers.h"
#include "tensorstore/util/status_testutil.h"

namespace {

namespace kvstore = ::tensorstore::kvstore;
using ::tensorstore::Context;
using ::tensorstore::OptionalByteRangeRequest;
using ::tensorstore::internal::MatchesKvsReadResult;
using ::tensorstore::internal::MockKeyValueStore;
using ::tensorstore::internal_ocdbt::MakeCoalesceKvStoreDriver;
using ::tensorstore::kvstore::ReadOptions;

TEST(CoalesceKvstoreTest, SimpleRead) {
  // make sure a simple write then read can be done properly
  auto context = Context::Default();

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());

  auto mock_key_value_store = MockKeyValueStore::Make();

  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/100, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  auto write_future = kvstore::Write(coalesce_driver, "a", absl::Cord("a"));
  write_future.Force();
  {
    auto req = mock_key_value_store->write_requests.pop();
    EXPECT_EQ("a", req.key);
    req(base_store.driver);
  }

  auto read_future = kvstore::Read(coalesce_driver, "a");
  read_future.Force();
  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    req(base_store.driver);
  }
  ASSERT_TRUE(read_future.result().has_value());
  ASSERT_TRUE(read_future.result().value().has_value());
  EXPECT_EQ(read_future.result().value().value, absl::Cord("a"));
}

TEST(CoalesceKvstoreTest, ReadWithThreshold) {
  auto context = Context::Default();

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());

  auto mock_key_value_store = MockKeyValueStore::Make();

  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/1, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  auto write_future =
      kvstore::Write(coalesce_driver, "a", absl::Cord("0123456789"));
  write_future.Force();
  {
    auto req = mock_key_value_store->write_requests.pop();
    EXPECT_EQ("a", req.key);
    req(base_store.driver);
  }

  ReadOptions ro1, ro2, ro3, ro4;
  ro1.byte_range =
      OptionalByteRangeRequest(0, 1);  // 1st read will not be coalesced
  ro2.byte_range = OptionalByteRangeRequest(2, 3);  // coalesced
  ro3.byte_range = OptionalByteRangeRequest(4, 5);  /// coalesced
  ro4.byte_range =
      OptionalByteRangeRequest(7, 8);  // out of threshold to be coalesced

  auto read_future1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto read_future2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto read_future3 = kvstore::Read(coalesce_driver, "a", ro3);
  auto read_future4 = kvstore::Read(coalesce_driver, "a", ro4);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, ro1.byte_range);
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future1.result());
  EXPECT_EQ(read_future1.result().value().value, absl::Cord("0"));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    // merged range
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(2, 5));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future2.result());
  EXPECT_EQ(read_future2.result().value().value, absl::Cord("2"));

  TENSORSTORE_EXPECT_OK(read_future3.result());
  EXPECT_EQ(read_future3.result().value().value, absl::Cord("4"));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(7, 8));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future4.result());
  EXPECT_EQ(read_future4.result().value().value, absl::Cord("7"));
}

TEST(CoalesceKvstoreTest, ReadWithMergedThreshold) {
  auto context = Context::Default();

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());

  auto mock_key_value_store = MockKeyValueStore::Make();

  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/1, /*merged_threshold=*/2,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  auto write_future =
      kvstore::Write(coalesce_driver, "a", absl::Cord("0123456789"));
  write_future.Force();
  {
    auto req = mock_key_value_store->write_requests.pop();
    EXPECT_EQ("a", req.key);
    req(base_store.driver);
  }

  ReadOptions ro1, ro2, ro3, ro4, ro5;
  ro1.byte_range =
      OptionalByteRangeRequest(0, 1);  // 1st read will not be coalesced
  ro2.byte_range = OptionalByteRangeRequest(2, 3);  // coalesced in 2nd read
  ro3.byte_range = OptionalByteRangeRequest(4, 5);  // coalesced in 2nd read
  ro4.byte_range = OptionalByteRangeRequest(6, 7);  // coalesced in 3rd read
  ro5.byte_range = OptionalByteRangeRequest(8, 9);  // coalesced in 3rd read

  auto read_future1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto read_future2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto read_future3 = kvstore::Read(coalesce_driver, "a", ro3);
  auto read_future4 = kvstore::Read(coalesce_driver, "a", ro4);
  auto read_future5 = kvstore::Read(coalesce_driver, "a", ro5);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, ro1.byte_range);
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future1.result());
  EXPECT_EQ(read_future1.result().value().value, absl::Cord("0"));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    // merged range
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(2, 5));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future2.result());
  EXPECT_EQ(read_future2.result().value().value, absl::Cord("2"));

  TENSORSTORE_EXPECT_OK(read_future3.result());
  EXPECT_EQ(read_future3.result().value().value, absl::Cord("4"));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(6, 9));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future4.result());
  EXPECT_EQ(read_future4.result().value().value, absl::Cord("6"));
  TENSORSTORE_EXPECT_OK(read_future5.result());
  EXPECT_EQ(read_future5.result().value().value, absl::Cord("8"));
}

TEST(CoalesceKvstoreTest, ReadWithInterval) {
  auto context = Context::Default();

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());

  auto mock_key_value_store = MockKeyValueStore::Make();

  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/1, /*merged_threshold=*/0,
      /*interval=*/absl::Milliseconds(100),
      tensorstore::internal::DetachedThreadPool(1));

  auto write_future =
      kvstore::Write(coalesce_driver, "a", absl::Cord("0123456789"));
  write_future.Force();
  {
    auto req = mock_key_value_store->write_requests.pop();
    EXPECT_EQ("a", req.key);
    req(base_store.driver);
  }

  ReadOptions ro1, ro2, ro3, ro4;
  ro1.byte_range = OptionalByteRangeRequest(0, 1);  // will be coalesced as well
  ro2.byte_range = OptionalByteRangeRequest(2, 3);  // coalesced
  ro3.byte_range = OptionalByteRangeRequest(4, 5);  // coalesced
  ro4.byte_range =
      OptionalByteRangeRequest(7, 8);  // out of threshold to be coalesced

  // NOTE: The coalescing is sensitive to OS scheduling.
  auto read_future1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto read_future2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto read_future3 = kvstore::Read(coalesce_driver, "a", ro3);
  auto read_future4 = kvstore::Read(coalesce_driver, "a", ro4);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 5));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future1.result());
  EXPECT_EQ(read_future1.result().value().value, absl::Cord("0"));

  TENSORSTORE_EXPECT_OK(read_future2.result());
  EXPECT_EQ(read_future2.result().value().value, absl::Cord("2"));

  TENSORSTORE_EXPECT_OK(read_future3.result());
  EXPECT_EQ(read_future3.result().value().value, absl::Cord("4"));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ("a", req.key);
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(7, 8));
    req(base_store.driver);
  }
  TENSORSTORE_EXPECT_OK(read_future4.result());
  EXPECT_EQ(read_future4.result().value().value, absl::Cord("7"));
}

TEST(CoalesceKvstoreTest, FragmentedCordSingleAndMergedSubreads) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/64, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  std::string part1(4096, 'x');
  std::string part2(4096, 'y');
  absl::Cord payload;
  payload.Append(absl::MakeCordFromExternal(part1, [] {}));
  payload.Append(absl::MakeCordFromExternal(part2, [] {}));
  ASSERT_FALSE(payload.TryFlat().has_value());

  auto write_future = kvstore::Write(coalesce_driver, "k", payload);
  write_future.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_future.result());

  // Enqueue 1 initial read + 2 coalesced subreads spanning the chunk boundary
  // + 1 separate unmerged single subread (`merge_values.subreads.size() == 1`).
  ReadOptions ro1, ro2, ro3, ro4;
  ro1.byte_range = OptionalByteRangeRequest(0, 10);
  ro2.byte_range = OptionalByteRangeRequest(4090, 4100);
  ro3.byte_range = OptionalByteRangeRequest(4110, 4120);
  ro4.byte_range = OptionalByteRangeRequest(5000, 5010);

  auto rf1 = kvstore::Read(coalesce_driver, "k", ro1);
  auto rf2 = kvstore::Read(coalesce_driver, "k", ro2);
  auto rf3 = kvstore::Read(coalesce_driver, "k", ro3);
  auto rf4 = kvstore::Read(coalesce_driver, "k", ro4);

  mock_key_value_store->read_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto res1, rf1.result());
  EXPECT_EQ(res1.value, payload.Subcord(0, 10));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(4090, 4120));
    req(base_store.driver);
  }
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto res2, rf2.result());
  EXPECT_EQ(res2.value, payload.Subcord(4090, 10));
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto res3, rf3.result());
  EXPECT_EQ(res3.value, payload.Subcord(4110, 10));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(5000, 5010));
    req(base_store.driver);
  }
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto res4, rf4.result());
  EXPECT_EQ(res4.value, payload.Subcord(5000, 10));
}

// Concurrent byte-range reads whose intervals overlap or nest (e.g. [2, 8),
// [4, 6), [5, 9)) must coalesce into their union [2, 9) without signed-to-
// unsigned wraparound in `inclusive_min - prev_exclusive_max <= threshold_` or
// shrinking `exclusive_max`.
TEST(CoalesceKvstoreTest, OverlappingAndNestedByteRanges) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/1, /*merged_threshold=*/100,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  auto write_future =
      kvstore::Write(coalesce_driver, "a", absl::Cord("0123456789"));
  write_future.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_future.result());

  ReadOptions ro1, ro2, ro3, ro4;
  ro1.byte_range = OptionalByteRangeRequest(0, 1);
  ro2.byte_range = OptionalByteRangeRequest(2, 8);
  // Nested inside ro2:
  ro3.byte_range = OptionalByteRangeRequest(4, 6);
  // Overlapping with ro2 and ro3:
  ro4.byte_range = OptionalByteRangeRequest(5, 9);

  auto rf1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto rf2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto rf3 = kvstore::Read(coalesce_driver, "a", ro3);
  auto rf4 = kvstore::Read(coalesce_driver, "a", ro4);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 1));
    req(base_store.driver);
  }
  EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord("0")));

  // Overlapping ranges [2, 8), [4, 6), and [5, 9) must be coalesced into a
  // single [2, 9) read without signed-to-unsigned wraparound in the gap
  // comparison against `threshold_`.
  {
    auto req = mock_key_value_store->read_requests.pop();
    req(base_store.driver);
    ASSERT_EQ(req.options.byte_range, OptionalByteRangeRequest(2, 9));
  }
  EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord("234567")));
  EXPECT_THAT(rf3.result(), MatchesKvsReadResult(absl::Cord("45")));
  EXPECT_THAT(rf4.result(), MatchesKvsReadResult(absl::Cord("5678")));
}

// Merged `SuffixLength` reads on a file shorter than one of the requested
// suffixes must clamp `request_start` to 0 rather than wrapping around in
// unsigned `value.size() + inclusive_min` arithmetic.
TEST(CoalesceKvstoreTest, MergedSuffixLengthOnShortFile) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/1, /*merged_threshold=*/100,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1));

  // Write a 7-byte value.
  auto write_future =
      kvstore::Write(coalesce_driver, "a", absl::Cord("0123456"));
  write_future.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_future.result());

  ReadOptions ro1, ro2, ro3;
  ro1.byte_range = OptionalByteRangeRequest(0, 1);
  // Suffix of 10 bytes on a 7-byte file (inclusive_min = -10):
  ro2.byte_range = OptionalByteRangeRequest::SuffixLength(10);
  // Suffix of 5 bytes on a 7-byte file (inclusive_min = -5):
  ro3.byte_range = OptionalByteRangeRequest::SuffixLength(5);

  auto rf1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto rf2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto rf3 = kvstore::Read(coalesce_driver, "a", ro3);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 1));
    req(base_store.driver);
  }
  EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord("0")));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range,
              OptionalByteRangeRequest::SuffixLength(10));
    // HTTP/GCS backends clamp `Range: bytes=-10` on a 7-byte object to all 7
    // bytes.
    req.promise.SetResult(
        kvstore::ReadResult::Value(absl::Cord("0123456"), {}));
  }
  EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord("0123456")));
  EXPECT_THAT(rf3.result(), MatchesKvsReadResult(absl::Cord("23456")));
}

TEST(CoalesceKvstoreTest, HardMergedThresholdChecksProposedUnion) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/100, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1),
      /*hard_merged_threshold=*/8);

  const std::string data = "abcdefghijklmnopqrstuvwxyz0123";
  auto write_future = kvstore::Write(coalesce_driver, "a", absl::Cord(data));
  write_future.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_future.result());

  // Sentinel read holds the key reservation so the queued reads are coalesced
  // deterministically in a single batch.
  ReadOptions sentinel, ro1, ro2, ro3;
  sentinel.byte_range = OptionalByteRangeRequest(29, 30);
  ro1.byte_range = OptionalByteRangeRequest(0, 3);
  ro2.byte_range = OptionalByteRangeRequest(3, 7);
  ro3.byte_range = OptionalByteRangeRequest(7, 12);

  auto rs = kvstore::Read(coalesce_driver, "a", sentinel);
  auto rf1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto rf2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto rf3 = kvstore::Read(coalesce_driver, "a", ro3);

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(29, 30));
    req(base_store.driver);
  }
  EXPECT_THAT(rs.result(), MatchesKvsReadResult(absl::Cord("3")));

  // [0, 3) + [3, 7) -> [0, 7) (7 <= 8), while adding [7, 12) would yield
  // [0, 12) (12 > 8), so [0, 7) must flush first.
  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 7));
    req(base_store.driver);
  }
  EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord("abc")));
  EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord("defg")));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(7, 12));
    req(base_store.driver);
  }
  EXPECT_THAT(rf3.result(), MatchesKvsReadResult(absl::Cord("hijkl")));

  // Exact equality (8 == 8) merges into a single read.
  auto write_b = kvstore::Write(coalesce_driver, "b", absl::Cord(data));
  write_b.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_b.result());

  ReadOptions eb1, eb2;
  eb1.byte_range = OptionalByteRangeRequest(0, 3);
  eb2.byte_range = OptionalByteRangeRequest(3, 8);
  auto rsb = kvstore::Read(coalesce_driver, "b", sentinel);
  auto rfb1 = kvstore::Read(coalesce_driver, "b", eb1);
  auto rfb2 = kvstore::Read(coalesce_driver, "b", eb2);

  mock_key_value_store->read_requests.pop()(base_store.driver);
  TENSORSTORE_EXPECT_OK(rsb.result());
  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 8));
    req(base_store.driver);
  }
  EXPECT_THAT(rfb1.result(), MatchesKvsReadResult(absl::Cord("abc")));
  EXPECT_THAT(rfb2.result(), MatchesKvsReadResult(absl::Cord("defgh")));
}

TEST(CoalesceKvstoreTest, HardMergedThresholdKeepsSingleOversizedRequestIntact) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/100, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1),
      /*hard_merged_threshold=*/8);

  const std::string data = "abcdefghijklmnopqrstuvwxyz0123";
  auto write_future = kvstore::Write(coalesce_driver, "a", absl::Cord(data));
  write_future.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_future.result());

  ReadOptions sentinel, oversized, next;
  sentinel.byte_range = OptionalByteRangeRequest(29, 30);
  oversized.byte_range = OptionalByteRangeRequest(0, 20);
  next.byte_range = OptionalByteRangeRequest(20, 22);

  auto rs = kvstore::Read(coalesce_driver, "a", sentinel);
  auto rf1 = kvstore::Read(coalesce_driver, "a", oversized);
  auto rf2 = kvstore::Read(coalesce_driver, "a", next);

  mock_key_value_store->read_requests.pop()(base_store.driver);
  TENSORSTORE_EXPECT_OK(rs.result());

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 20));
    req(base_store.driver);
  }
  EXPECT_THAT(rf1.result(),
              MatchesKvsReadResult(absl::Cord(data.substr(0, 20))));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(20, 22));
    req(base_store.driver);
  }
  EXPECT_THAT(rf2.result(),
              MatchesKvsReadResult(absl::Cord(data.substr(20, 2))));
}

TEST(CoalesceKvstoreTest, HardMergedThresholdDoesNotMergeUnboundedIntoBounded) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/100, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1),
      /*hard_merged_threshold=*/8);

  const std::string data = "abcdefghijklmnopqrstuvwxyz0123";
  auto write_key = [&](const std::string& key) {
    auto wf = kvstore::Write(coalesce_driver, key, absl::Cord(data));
    wf.Force();
    mock_key_value_store->write_requests.pop()(base_store.driver);
    TENSORSTORE_ASSERT_OK(wf.result());
  };

  ReadOptions sentinel;
  sentinel.byte_range = OptionalByteRangeRequest(29, 30);

  // Bounded [0, 3) followed by unbounded [3, -1).
  write_key("a");
  {
    ReadOptions ro1, ro2;
    ro1.byte_range = OptionalByteRangeRequest(0, 3);
    ro2.byte_range = OptionalByteRangeRequest::Suffix(3);
    auto rs = kvstore::Read(coalesce_driver, "a", sentinel);
    auto rf1 = kvstore::Read(coalesce_driver, "a", ro1);
    auto rf2 = kvstore::Read(coalesce_driver, "a", ro2);

    mock_key_value_store->read_requests.pop()(base_store.driver);
    TENSORSTORE_EXPECT_OK(rs.result());
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 3));
      req(base_store.driver);
    }
    EXPECT_THAT(rf1.result(),
                MatchesKvsReadResult(absl::Cord(data.substr(0, 3))));
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest::Suffix(3));
      req(base_store.driver);
    }
    EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord(data.substr(3))));
  }

  // Unbounded [0, -1) sorting before bounded [3, 7) must not swallow [3, 7).
  write_key("b");
  {
    ReadOptions ro1, ro2;
    ro1.byte_range = OptionalByteRangeRequest(0, -1);
    ro2.byte_range = OptionalByteRangeRequest(3, 7);
    auto rs = kvstore::Read(coalesce_driver, "b", sentinel);
    auto rf1 = kvstore::Read(coalesce_driver, "b", ro1);
    auto rf2 = kvstore::Read(coalesce_driver, "b", ro2);

    mock_key_value_store->read_requests.pop()(base_store.driver);
    TENSORSTORE_EXPECT_OK(rs.result());
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, -1));
      req(base_store.driver);
    }
    EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord(data)));
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(3, 7));
      req(base_store.driver);
    }
    EXPECT_THAT(rf2.result(),
                MatchesKvsReadResult(absl::Cord(data.substr(3, 4))));
  }

  // Identical unbounded ranges [3, -1) still coalesce.
  write_key("c");
  {
    ReadOptions ro;
    ro.byte_range = OptionalByteRangeRequest::Suffix(3);
    auto rs = kvstore::Read(coalesce_driver, "c", sentinel);
    auto rf1 = kvstore::Read(coalesce_driver, "c", ro);
    auto rf2 = kvstore::Read(coalesce_driver, "c", ro);

    mock_key_value_store->read_requests.pop()(base_store.driver);
    TENSORSTORE_EXPECT_OK(rs.result());
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest::Suffix(3));
      req(base_store.driver);
    }
    EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord(data.substr(3))));
    EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord(data.substr(3))));
    EXPECT_TRUE(mock_key_value_store->read_requests.empty());
  }

  // Identical suffix-length ranges coalesce, while distinct ones do not.
  write_key("d");
  {
    ReadOptions suf6, suf3;
    suf6.byte_range = OptionalByteRangeRequest::SuffixLength(6);
    suf3.byte_range = OptionalByteRangeRequest::SuffixLength(3);
    auto rs = kvstore::Read(coalesce_driver, "d", sentinel);
    auto rf1 = kvstore::Read(coalesce_driver, "d", suf6);
    auto rf2 = kvstore::Read(coalesce_driver, "d", suf6);
    auto rf3 = kvstore::Read(coalesce_driver, "d", suf3);

    mock_key_value_store->read_requests.pop()(base_store.driver);
    TENSORSTORE_EXPECT_OK(rs.result());
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range,
                OptionalByteRangeRequest::SuffixLength(6));
      req(base_store.driver);
    }
    EXPECT_THAT(rf1.result(),
                MatchesKvsReadResult(absl::Cord(data.substr(data.size() - 6))));
    EXPECT_THAT(rf2.result(),
                MatchesKvsReadResult(absl::Cord(data.substr(data.size() - 6))));
    {
      auto req = mock_key_value_store->read_requests.pop();
      EXPECT_EQ(req.options.byte_range,
                OptionalByteRangeRequest::SuffixLength(3));
      req(base_store.driver);
    }
    EXPECT_THAT(rf3.result(),
                MatchesKvsReadResult(absl::Cord(data.substr(data.size() - 3))));
  }
}

TEST(CoalesceKvstoreTest,
     HardMergedThresholdPreservesSmallLeafBatchingAndFreshness) {
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto base_store,
                                   kvstore::Open("memory://").result());
  auto mock_key_value_store = MockKeyValueStore::Make();
  auto coalesce_driver = MakeCoalesceKvStoreDriver(
      mock_key_value_store, /*threshold=*/100, /*merged_threshold=*/0,
      /*interval=*/absl::ZeroDuration(),
      tensorstore::internal::DetachedThreadPool(1),
      /*hard_merged_threshold=*/8);

  const std::string data = "abcdefghijklmnopqrstuvwxyz0123";
  auto write_a = kvstore::Write(coalesce_driver, "a", absl::Cord(data));
  write_a.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK(write_a.result());

  const absl::Time t1 = absl::FromUnixSeconds(100);
  const absl::Time t2 = absl::FromUnixSeconds(200);
  const absl::Time t3 = absl::FromUnixSeconds(300);

  ReadOptions sentinel, ro1, ro2, ro3, ro4, ro5;
  sentinel.byte_range = OptionalByteRangeRequest(29, 30);
  ro1.byte_range = OptionalByteRangeRequest(0, 1);
  ro1.staleness_bound = t1;
  ro2.byte_range = OptionalByteRangeRequest(2, 3);
  ro2.staleness_bound = t3;
  ro3.byte_range = OptionalByteRangeRequest(6, 7);
  ro3.staleness_bound = t2;
  ro4.byte_range = OptionalByteRangeRequest(9, 10);
  ro4.staleness_bound = t1;
  ro5.byte_range = OptionalByteRangeRequest(12, 13);
  ro5.staleness_bound = t2;

  auto rs = kvstore::Read(coalesce_driver, "a", sentinel);
  auto rf1 = kvstore::Read(coalesce_driver, "a", ro1);
  auto rf2 = kvstore::Read(coalesce_driver, "a", ro2);
  auto rf3 = kvstore::Read(coalesce_driver, "a", ro3);
  auto rf4 = kvstore::Read(coalesce_driver, "a", ro4);
  auto rf5 = kvstore::Read(coalesce_driver, "a", ro5);

  mock_key_value_store->read_requests.pop()(base_store.driver);
  TENSORSTORE_EXPECT_OK(rs.result());

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(0, 7));
    EXPECT_EQ(req.options.staleness_bound, t3);
    req(base_store.driver);
  }
  EXPECT_THAT(rf1.result(), MatchesKvsReadResult(absl::Cord("a")));
  EXPECT_THAT(rf2.result(), MatchesKvsReadResult(absl::Cord("c")));
  EXPECT_THAT(rf3.result(), MatchesKvsReadResult(absl::Cord("g")));

  {
    auto req = mock_key_value_store->read_requests.pop();
    EXPECT_EQ(req.options.byte_range, OptionalByteRangeRequest(9, 13));
    EXPECT_EQ(req.options.staleness_bound, t2);
    req(base_store.driver);
  }
  EXPECT_THAT(rf4.result(), MatchesKvsReadResult(absl::Cord("j")));
  EXPECT_THAT(rf5.result(), MatchesKvsReadResult(absl::Cord("m")));

  // Differing generation_conditions split even when union is within the cap.
  auto write_b = kvstore::Write(coalesce_driver, "b", absl::Cord(data));
  write_b.Force();
  mock_key_value_store->write_requests.pop()(base_store.driver);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto stamp_b, write_b.result());
  const auto gen_a = stamp_b.generation;
  const auto gen_b = tensorstore::StorageGeneration::FromString("other-gen");
  ASSERT_NE(gen_a, gen_b);

  ReadOptions g1, g2, g3;
  g1.byte_range = OptionalByteRangeRequest(0, 1);
  g1.generation_conditions.if_equal = gen_a;
  g2.byte_range = OptionalByteRangeRequest(2, 3);
  g2.generation_conditions.if_equal = gen_b;
  g3.byte_range = OptionalByteRangeRequest(4, 5);
  g3.generation_conditions.if_not_equal = gen_b;

  auto rsb = kvstore::Read(coalesce_driver, "b", sentinel);
  auto rg1 = kvstore::Read(coalesce_driver, "b", g1);
  auto rg2 = kvstore::Read(coalesce_driver, "b", g2);
  auto rg3 = kvstore::Read(coalesce_driver, "b", g3);

  mock_key_value_store->read_requests.pop()(base_store.driver);
  TENSORSTORE_EXPECT_OK(rsb.result());

  std::vector<std::tuple<OptionalByteRangeRequest,
                         tensorstore::StorageGeneration,
                         tensorstore::StorageGeneration>>
      seen;
  for (int i = 0; i < 3; ++i) {
    auto req = mock_key_value_store->read_requests.pop();
    seen.emplace_back(req.options.byte_range,
                      req.options.generation_conditions.if_equal,
                      req.options.generation_conditions.if_not_equal);
    req(base_store.driver);
  }
  EXPECT_THAT(seen,
              ::testing::UnorderedElementsAre(
                  std::make_tuple(OptionalByteRangeRequest(0, 1), gen_a,
                                  tensorstore::StorageGeneration::Unknown()),
                  std::make_tuple(OptionalByteRangeRequest(2, 3), gen_b,
                                  tensorstore::StorageGeneration::Unknown()),
                  std::make_tuple(OptionalByteRangeRequest(4, 5),
                                  tensorstore::StorageGeneration::Unknown(),
                                  gen_b)));
  EXPECT_THAT(rg1.result(), MatchesKvsReadResult(absl::Cord("a")));
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto res_g2, rg2.result());
  EXPECT_EQ(res_g2.state, kvstore::ReadResult::kUnspecified);
  EXPECT_THAT(rg3.result(), MatchesKvsReadResult(absl::Cord("e")));
}

}  // namespace
