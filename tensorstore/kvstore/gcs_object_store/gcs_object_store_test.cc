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

#include <atomic>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/status/status.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "absl/synchronization/notification.h"
#include "absl/time/time.h"
#include <nlohmann/json.hpp>
#include "tensorstore/internal/env.h"
#include "tensorstore/internal/global_initializer.h"
#include "tensorstore/internal/testing/json_gtest.h"
#include "tensorstore/kvstore/batch_util.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_api.h"
#include "tensorstore/kvstore/gcs_object_store/ffi_loader.h"
#include "tensorstore/kvstore/generation.h"
#include "tensorstore/kvstore/key_range.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/kvstore/read_result.h"
#include "tensorstore/kvstore/spec.h"
#include "tensorstore/kvstore/supported_features.h"
#include "tensorstore/kvstore/test_matchers.h"
#include "tensorstore/kvstore/test_util.h"
#include "tensorstore/util/execution/execution.h"
#include "tensorstore/util/future.h"
#include "tensorstore/util/status_testutil.h"

namespace {

namespace kvstore = ::tensorstore::kvstore;
using ::tensorstore::IsOkAndHolds;
using ::tensorstore::KeyRange;
using ::tensorstore::KvStore;
using ::tensorstore::MatchesJson;
using ::tensorstore::OptionalByteRangeRequest;
using ::tensorstore::StatusIs;
using ::tensorstore::StorageGeneration;
using ::tensorstore::internal::KeyValueStoreOpsTestParameters;
using ::tensorstore::internal::MatchesKvsReadResult;
using ::tensorstore::internal::MatchesKvsReadResultNotFound;
using ::tensorstore::internal::MatchesListEntry;
using ::tensorstore::internal_gcs_object_store::HasCachedRead;
using ::tensorstore::internal_gcs_object_store::HasChunkedRead;
using ::tensorstore::internal_gcs_object_store::ScopedTestFfiApi;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::UnorderedElementsAre;

struct CapturedOpenConfig {
  std::string bucket;
  std::string endpoint;
  std::string user_project;
  uint32_t read_mode = 0;
  uint32_t num_channels = 0;
  uint64_t attempt_timeout_ms = 0;
  int32_t max_retries = 0;
  uint64_t retry_timeout_ms = 0;
  uint64_t initial_delay_ms = 0;
  uint64_t max_delay_ms = 0;
  uint8_t anonymous = 0;
  std::string credentials_path;
  std::string credentials_json;
  std::string bearer_token;
};

struct MockObject {
  std::string data;
  int64_t generation = 0;
};

struct MockOpImpl {
  std::atomic<bool> cancelled{false};
  std::atomic<int> cancel_calls{0};
  absl::Notification cancel_notified;
};

struct MockBufferImpl {
  std::string data;
  std::vector<ObjectStoreGcsByteSlice> slices;
  std::atomic<int>* free_counter = nullptr;
};

class InMemoryMockFfi {
 public:
  struct BucketState {
    absl::Mutex mutex;
    std::map<std::string, MockObject> objects ABSL_GUARDED_BY(mutex);
    int64_t next_gen ABSL_GUARDED_BY(mutex) = 1;
  };

  struct StoreHandle {
    InMemoryMockFfi* owner;
    std::shared_ptr<BucketState> bucket;
  };

  InMemoryMockFfi() {
    api_.struct_size = sizeof(ObjectStoreGcsFfiV1);
    api_.abi_major = OBJECT_STORE_GCS_FFI_ABI_MAJOR;
    api_.abi_minor = OBJECT_STORE_GCS_FFI_ABI_MINOR;
    api_.store_open = &StoreOpen;
    api_.store_destroy = &StoreDestroy;
    api_.read = &Read;
    api_.read_cached = &ReadCached;
    api_.read_chunked = &ReadChunked;
    api_.read_cached_chunked = &ReadCachedChunked;
    api_.write = &Write;
    api_.delete_object = &DeleteObject;
    api_.list = &List;
    api_.op_cancel = &OpCancel;
    api_.op_destroy = &OpDestroy;
    api_.buffer_free = &BufferFree;
  }

  ~InMemoryMockFfi() { JoinWorkerThreads(); }

  const ObjectStoreGcsFfiV1* api() const { return &api_; }

  void ClearBucket(const std::string& bucket) {
    absl::MutexLock lock(mutex_);
    buckets_.erase(bucket);
  }

  CapturedOpenConfig last_open_config() {
    absl::MutexLock lock(mutex_);
    return last_open_config_;
  }

  int total_store_opens() const { return total_store_opens_.load(); }
  int cacheable_reads() const { return cacheable_reads_.load(); }
  int chunked_reads() const { return chunked_reads_.load(); }
  int legacy_reads() const { return legacy_reads_.load(); }

  void SetChunkSize(size_t chunk_size) { chunk_size_.store(chunk_size); }
  int active_buffers() const { return active_buffers_.load(); }
  int total_buffers_freed() const { return total_buffers_freed_.load(); }
  int total_write_releases() const { return total_write_releases_.load(); }
  int total_op_cancels() const { return total_op_cancels_.load(); }
  int active_ops() const { return active_ops_.load(); }
  int active_stores() const { return active_stores_.load(); }
  int last_list_pages_delivered() const {
    return last_list_pages_delivered_.load();
  }

  void JoinWorkerThreads() {
    std::vector<std::thread> threads;
    {
      absl::MutexLock lock(mutex_);
      threads.swap(worker_threads_);
    }
    for (auto& t : threads) {
      if (t.joinable()) t.join();
    }
  }

  void WaitForActiveOpsZero() {
    absl::MutexLock lock(ops_mutex_);
    auto is_zero = [this]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(ops_mutex_) {
      return active_ops_.load() == 0;
    };
    ops_mutex_.Await(absl::Condition(&is_zero));
  }

  // Hooks for cancellation / blocking tests.
  void SetBlockOps(absl::Notification* started, absl::Notification* release,
                   bool deliver_value_even_if_cancelled = false) {
    absl::MutexLock lock(mutex_);
    block_started_ = started;
    block_release_ = release;
    deliver_value_even_if_cancelled_ = deliver_value_even_if_cancelled;
  }

  void SetFailDeletes(int32_t status_code) {
    absl::MutexLock lock(mutex_);
    fail_delete_status_ = status_code;
  }

  void SetPauseListAfterFirstPage(bool enabled) {
    absl::MutexLock lock(mutex_);
    pause_list_after_first_page_ = enabled;
    last_list_pages_delivered_.store(0);
  }

  static InMemoryMockFfi* active_instance;

 private:
  static std::string FromStr(ObjectStoreGcsStr s) {
    return (s.ptr != nullptr && s.len > 0) ? std::string(s.ptr, s.len)
                                           : std::string();
  }

  std::shared_ptr<BucketState> GetOrCreateBucket(const std::string& name) {
    absl::MutexLock lock(mutex_);
    auto& b = buckets_[name];
    if (!b) b = std::make_shared<BucketState>();
    return b;
  }

  static ObjectStoreGcsOp* StoreOpen(const ObjectStoreGcsOpenConfig* config,
                                     ObjectStoreGcsOpenCallback cb,
                                     void* user_data) {
    auto* self = active_instance;
    CapturedOpenConfig cap;
    cap.bucket = FromStr(config->bucket);
    cap.endpoint = FromStr(config->endpoint);
    cap.user_project = FromStr(config->user_project);
    cap.read_mode = config->read_mode;
    cap.num_channels = config->num_channels;
    cap.attempt_timeout_ms = config->attempt_timeout_ms;
    cap.max_retries = config->max_retries;
    cap.retry_timeout_ms = config->retry_timeout_ms;
    cap.initial_delay_ms = config->initial_delay_ms;
    cap.max_delay_ms = config->max_delay_ms;
    cap.anonymous = config->anonymous;
    cap.credentials_path = FromStr(config->credentials_path);
    cap.credentials_json = FromStr(config->credentials_json);
    cap.bearer_token = FromStr(config->bearer_token);
    {
      absl::MutexLock lock(self->mutex_);
      self->last_open_config_ = cap;
    }

    auto bucket = self->GetOrCreateBucket(cap.bucket);
    auto* handle = new StoreHandle{self, std::move(bucket)};
    self->total_store_opens_.fetch_add(1);
    self->active_stores_.fetch_add(1);
    cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0,
       reinterpret_cast<ObjectStoreGcsStore*>(handle));
    return nullptr;
  }

  static void StoreDestroy(ObjectStoreGcsStore* store) {
    if (!store) return;
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    handle->owner->active_stores_.fetch_sub(1);
    delete handle;
  }

  static ObjectStoreGcsOp* ReadCached(ObjectStoreGcsStore* store,
                                      const char* key, size_t key_len,
                                      const ObjectStoreGcsReadOptions* options,
                                      ObjectStoreGcsReadCallback cb,
                                      void* user_data) {
    reinterpret_cast<StoreHandle*>(store)->owner->cacheable_reads_.fetch_add(1);
    return Read(store, key, key_len, options, cb, user_data);
  }

  static ObjectStoreGcsOp* ReadCachedChunked(
      ObjectStoreGcsStore* store, const char* key, size_t key_len,
      const ObjectStoreGcsReadOptions* options,
      ObjectStoreGcsChunkedReadCallback cb, void* user_data) {
    reinterpret_cast<StoreHandle*>(store)->owner->cacheable_reads_.fetch_add(1);
    return ReadChunked(store, key, key_len, options, cb, user_data);
  }

  static ObjectStoreGcsOp* ReadChunked(ObjectStoreGcsStore* store,
                                       const char* key, size_t key_len,
                                       const ObjectStoreGcsReadOptions* options,
                                       ObjectStoreGcsChunkedReadCallback cb,
                                       void* user_data) {
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    auto* self = handle->owner;
    self->chunked_reads_.fetch_add(1);
    std::string key_str(key, key_len);
    ObjectStoreGcsReadOptions opts = *options;

    absl::Notification* started = nullptr;
    absl::Notification* release = nullptr;
    bool deliver_value = false;
    {
      absl::MutexLock lock(self->mutex_);
      started = self->block_started_;
      release = self->block_release_;
      deliver_value = self->deliver_value_even_if_cancelled_;
    }

    if (started != nullptr && release != nullptr) {
      auto* op = new MockOpImpl();
      {
        absl::MutexLock lock(self->ops_mutex_);
        self->active_ops_.fetch_add(1);
      }
      absl::MutexLock lock(self->mutex_);
      self->worker_threads_.emplace_back(
          [self, op, started, release, deliver_value, cb, user_data]() {
            if (!started->HasBeenNotified()) started->Notify();
            release->WaitForNotification();
            if (op->cancelled.load() && !deliver_value) {
              cb(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "cancelled", 9,
                 nullptr);
            } else {
              auto* buf =
                  new MockBufferImpl{"late", {}, &self->total_buffers_freed_};
              buf->slices.push_back(ObjectStoreGcsByteSlice{
                  reinterpret_cast<const uint8_t*>(buf->data.data()),
                  buf->data.size()});
              self->active_buffers_.fetch_add(1);
              ObjectStoreGcsChunkedReadResult res = {};
              res.kind = OBJECT_STORE_GCS_READ_RESULT_VALUE;
              res.has_generation = 1;
              res.generation = 1;
              res.chunks = buf->slices.data();
              res.num_chunks = buf->slices.size();
              res.total_len = buf->data.size();
              res.buffer = reinterpret_cast<ObjectStoreGcsBuffer*>(buf);
              cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
            }
          });
      return reinterpret_cast<ObjectStoreGcsOp*>(op);
    }

    absl::MutexLock lock(handle->bucket->mutex);
    auto it = handle->bucket->objects.find(key_str);
    if (it == handle->bucket->objects.end()) {
      ObjectStoreGcsChunkedReadResult res = {};
      res.kind = (opts.has_if_equal && !opts.if_equal_is_no_value)
                     ? OBJECT_STORE_GCS_READ_RESULT_ABORTED
                     : OBJECT_STORE_GCS_READ_RESULT_MISSING;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    }

    const MockObject& obj = it->second;
    if (opts.has_if_equal &&
        (opts.if_equal_is_no_value ||
         obj.generation != opts.if_equal_generation)) {
      ObjectStoreGcsChunkedReadResult res = {};
      res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    }
    if (opts.has_if_not_equal && !opts.if_not_equal_is_no_value &&
        obj.generation == opts.if_not_equal_generation) {
      ObjectStoreGcsChunkedReadResult res = {};
      res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
      res.has_generation = 1;
      res.generation = obj.generation;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    }

    OptionalByteRangeRequest br{opts.inclusive_min, opts.exclusive_max};
    auto validated = br.Validate(static_cast<int64_t>(obj.data.size()));
    if (!validated.ok()) {
      std::string msg(validated.status().message());
      cb(user_data, OBJECT_STORE_GCS_STATUS_OUT_OF_RANGE, msg.data(),
         msg.size(), nullptr);
      return nullptr;
    }

    std::string slice =
        obj.data.substr(static_cast<size_t>(validated->inclusive_min),
                        static_cast<size_t>(validated->size()));
    ObjectStoreGcsChunkedReadResult res = {};
    res.kind = OBJECT_STORE_GCS_READ_RESULT_VALUE;
    res.has_generation = 1;
    res.generation = obj.generation;
    res.validated_at_unix_ns = 123456789;
    if (!slice.empty()) {
      auto* buf =
          new MockBufferImpl{std::move(slice), {}, &self->total_buffers_freed_};
      const size_t csz = self->chunk_size_.load();
      if (csz > 0 && csz < buf->data.size()) {
        for (size_t off = 0; off < buf->data.size(); off += csz) {
          buf->slices.push_back(ObjectStoreGcsByteSlice{
              reinterpret_cast<const uint8_t*>(buf->data.data() + off),
              std::min(csz, buf->data.size() - off)});
        }
      } else {
        buf->slices.push_back(ObjectStoreGcsByteSlice{
            reinterpret_cast<const uint8_t*>(buf->data.data()),
            buf->data.size()});
      }
      self->active_buffers_.fetch_add(1);
      res.chunks = buf->slices.data();
      res.num_chunks = buf->slices.size();
      res.total_len = buf->data.size();
      res.buffer = reinterpret_cast<ObjectStoreGcsBuffer*>(buf);
    }
    cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
    return nullptr;
  }

  static ObjectStoreGcsOp* Read(ObjectStoreGcsStore* store, const char* key,
                                size_t key_len,
                                const ObjectStoreGcsReadOptions* options,
                                ObjectStoreGcsReadCallback cb,
                                void* user_data) {
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    auto* self = handle->owner;
    self->legacy_reads_.fetch_add(1);
    std::string key_str(key, key_len);
    ObjectStoreGcsReadOptions opts = *options;

    absl::Notification* started = nullptr;
    absl::Notification* release = nullptr;
    bool deliver_value = false;
    {
      absl::MutexLock lock(self->mutex_);
      started = self->block_started_;
      release = self->block_release_;
      deliver_value = self->deliver_value_even_if_cancelled_;
    }

    if (started != nullptr && release != nullptr) {
      auto* op = new MockOpImpl();
      {
        absl::MutexLock lock(self->ops_mutex_);
        self->active_ops_.fetch_add(1);
      }
      absl::MutexLock lock(self->mutex_);
      self->worker_threads_.emplace_back(
          [self, op, started, release, deliver_value, cb, user_data]() {
            if (!started->HasBeenNotified()) started->Notify();
            release->WaitForNotification();
            if (op->cancelled.load() && !deliver_value) {
              cb(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "cancelled", 9,
                 nullptr);
            } else {
              auto* buf =
                  new MockBufferImpl{"late", {}, &self->total_buffers_freed_};
              self->active_buffers_.fetch_add(1);
              ObjectStoreGcsReadResult res = {};
              res.kind = OBJECT_STORE_GCS_READ_RESULT_VALUE;
              res.has_generation = 1;
              res.generation = 1;
              res.data = reinterpret_cast<const uint8_t*>(buf->data.data());
              res.len = buf->data.size();
              res.buffer = reinterpret_cast<ObjectStoreGcsBuffer*>(buf);
              cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
            }
          });
      return reinterpret_cast<ObjectStoreGcsOp*>(op);
    }

    // Immediate in-memory execution.
    absl::MutexLock lock(handle->bucket->mutex);
    auto it = handle->bucket->objects.find(key_str);
    if (it == handle->bucket->objects.end()) {
      // Missing object: GCS returns NOT_FOUND (Missing) unless if_equal
      // demanded a specific positive generation.
      if (opts.has_if_equal && !opts.if_equal_is_no_value) {
        ObjectStoreGcsReadResult res = {};
        res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
        cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
        return nullptr;
      }
      ObjectStoreGcsReadResult res = {};
      res.kind = OBJECT_STORE_GCS_READ_RESULT_MISSING;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    }

    const MockObject& obj = it->second;
    if (opts.has_if_equal) {
      if (opts.if_equal_is_no_value || obj.generation != opts.if_equal_generation) {
        ObjectStoreGcsReadResult res = {};
        res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
        cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
        return nullptr;
      }
    }
    if (opts.has_if_not_equal) {
      if (!opts.if_not_equal_is_no_value &&
          obj.generation == opts.if_not_equal_generation) {
        ObjectStoreGcsReadResult res = {};
        res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
        res.has_generation = 1;
        res.generation = obj.generation;
        cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
        return nullptr;
      }
    }

    OptionalByteRangeRequest br{opts.inclusive_min, opts.exclusive_max};
    auto validated = br.Validate(static_cast<int64_t>(obj.data.size()));
    if (!validated.ok()) {
      std::string msg(validated.status().message());
      cb(user_data, OBJECT_STORE_GCS_STATUS_OUT_OF_RANGE, msg.data(),
         msg.size(), nullptr);
      return nullptr;
    }

    std::string slice = obj.data.substr(static_cast<size_t>(validated->inclusive_min),
                                        static_cast<size_t>(validated->size()));
    auto* buf = new MockBufferImpl{std::move(slice), {}, &self->total_buffers_freed_};
    self->active_buffers_.fetch_add(1);

    ObjectStoreGcsReadResult res = {};
    res.kind = OBJECT_STORE_GCS_READ_RESULT_VALUE;
    res.has_generation = 1;
    res.generation = obj.generation;
    res.validated_at_unix_ns = 123456789;
    res.data = reinterpret_cast<const uint8_t*>(buf->data.data());
    res.len = buf->data.size();
    res.buffer = reinterpret_cast<ObjectStoreGcsBuffer*>(buf);
    cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
    return nullptr;
  }

  static ObjectStoreGcsOp* Write(ObjectStoreGcsStore* store, const char* key,
                                 size_t key_len,
                                 const ObjectStoreGcsByteSlice* chunks,
                                 size_t num_chunks,
                                 ObjectStoreGcsReleaseFn release_fn,
                                 void* release_ctx,
                                 const ObjectStoreGcsWriteOptions* options,
                                 ObjectStoreGcsWriteCallback cb,
                                 void* user_data) {
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    auto* self = handle->owner;
    std::string key_str(key, key_len);
    std::string payload;
    for (size_t i = 0; i < num_chunks; ++i) {
      if (chunks[i].len > 0) {
        payload.append(reinterpret_cast<const char*>(chunks[i].data),
                       chunks[i].len);
      }
    }

    absl::Notification* started = nullptr;
    absl::Notification* release = nullptr;
    {
      absl::MutexLock lock(self->mutex_);
      started = self->block_started_;
      release = self->block_release_;
    }

    if (started != nullptr && release != nullptr) {
      auto* op = new MockOpImpl();
      {
        absl::MutexLock lock(self->ops_mutex_);
        self->active_ops_.fetch_add(1);
      }
      absl::MutexLock lock(self->mutex_);
      self->worker_threads_.emplace_back([self, op, started, release,
                                          release_fn, release_ctx, cb,
                                          user_data]() {
        if (!started->HasBeenNotified()) started->Notify();
        release->WaitForNotification();
        if (release_fn) {
          release_fn(release_ctx);
          self->total_write_releases_.fetch_add(1);
        }
        if (op->cancelled.load()) {
          cb(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "cancelled", 9,
             nullptr);
        } else {
          ObjectStoreGcsWriteResult res = {};
          res.precondition_failed = 0;
          res.generation = 1;
          cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
        }
      });
      return reinterpret_cast<ObjectStoreGcsOp*>(op);
    }

    if (release_fn) {
      release_fn(release_ctx);
      self->total_write_releases_.fetch_add(1);
    }

    ObjectStoreGcsWriteOptions opts = *options;
    absl::MutexLock lock(handle->bucket->mutex);
    auto it = handle->bucket->objects.find(key_str);
    if (opts.has_if_equal) {
      if (opts.if_equal_is_no_value) {
        if (it != handle->bucket->objects.end()) {
          ObjectStoreGcsWriteResult res = {};
          res.precondition_failed = 1;
          cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
          return nullptr;
        }
      } else {
        if (it == handle->bucket->objects.end() ||
            it->second.generation != opts.if_equal_generation) {
          ObjectStoreGcsWriteResult res = {};
          res.precondition_failed = 1;
          cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
          return nullptr;
        }
      }
    }

    int64_t new_gen = handle->bucket->next_gen++;
    handle->bucket->objects[key_str] = MockObject{std::move(payload), new_gen};
    ObjectStoreGcsWriteResult res = {};
    res.precondition_failed = 0;
    res.generation = new_gen;
    cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
    return nullptr;
  }

  static ObjectStoreGcsOp* DeleteObject(
      ObjectStoreGcsStore* store, const char* key, size_t key_len,
      const ObjectStoreGcsWriteOptions* options,
      ObjectStoreGcsDeleteCallback cb, void* user_data) {
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    auto* self = handle->owner;
    {
      absl::MutexLock lock(self->mutex_);
      if (self->fail_delete_status_ != OBJECT_STORE_GCS_STATUS_OK) {
        cb(user_data, self->fail_delete_status_, "injected delete error", 21,
           nullptr);
        return nullptr;
      }
    }
    std::string key_str(key, key_len);
    ObjectStoreGcsWriteOptions opts = *options;

    absl::MutexLock lock(handle->bucket->mutex);
    auto it = handle->bucket->objects.find(key_str);
    if (opts.has_if_equal) {
      if (opts.if_equal_is_no_value) {
        if (it != handle->bucket->objects.end()) {
          ObjectStoreGcsDeleteResult res = {};
          res.precondition_failed = 1;
          cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
          return nullptr;
        }
      } else {
        if (it == handle->bucket->objects.end() ||
            it->second.generation != opts.if_equal_generation) {
          ObjectStoreGcsDeleteResult res = {};
          res.precondition_failed = 1;
          cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
          return nullptr;
        }
      }
    }
    if (it != handle->bucket->objects.end()) {
      handle->bucket->objects.erase(it);
    }
    ObjectStoreGcsDeleteResult res = {};
    res.precondition_failed = 0;
    cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
    return nullptr;
  }

  static ObjectStoreGcsOp* List(ObjectStoreGcsStore* store,
                                const char* inclusive_min,
                                size_t inclusive_min_len,
                                const char* exclusive_max,
                                size_t exclusive_max_len,
                                ObjectStoreGcsListPageCallback on_page,
                                ObjectStoreGcsListDoneCallback on_done,
                                void* user_data) {
    auto* handle = reinterpret_cast<StoreHandle*>(store);
    auto* self = handle->owner;

    absl::Notification* started = nullptr;
    absl::Notification* release = nullptr;
    bool pause_after_first = false;
    {
      absl::MutexLock lock(self->mutex_);
      started = self->block_started_;
      release = self->block_release_;
      pause_after_first = self->pause_list_after_first_page_;
    }

    if (started != nullptr && release != nullptr) {
      auto* op = new MockOpImpl();
      {
        absl::MutexLock lock(self->ops_mutex_);
        self->active_ops_.fetch_add(1);
      }
      absl::MutexLock lock(self->mutex_);
      self->worker_threads_.emplace_back(
          [op, started, release, on_done, user_data]() {
            if (!started->HasBeenNotified()) started->Notify();
            release->WaitForNotification();
            if (op->cancelled.load()) {
              on_done(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "cancelled",
                      9);
            } else {
              on_done(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0);
            }
          });
      return reinterpret_cast<ObjectStoreGcsOp*>(op);
    }

    std::string min_str(inclusive_min ? inclusive_min : "", inclusive_min_len);
    std::string max_str(exclusive_max ? exclusive_max : "", exclusive_max_len);

    std::vector<std::pair<std::string, int64_t>> snapshot;
    {
      absl::MutexLock lock(handle->bucket->mutex);
      for (const auto& [k, v] : handle->bucket->objects) {
        if (!min_str.empty() && k < min_str) continue;
        if (!max_str.empty() && k >= max_str) break;
        snapshot.emplace_back(k, static_cast<int64_t>(v.data.size()));
      }
    }

    if (pause_after_first) {
      auto* op = new MockOpImpl();
      {
        absl::MutexLock lock(self->ops_mutex_);
        self->active_ops_.fetch_add(1);
      }
      absl::MutexLock lock(self->mutex_);
      self->worker_threads_.emplace_back([self, op, snapshot = std::move(snapshot),
                                          on_page, on_done, user_data]() {
        constexpr size_t kPageSize = 2;
        for (size_t i = 0; i < snapshot.size(); i += kPageSize) {
          if (i > 0) {
            // Wait for cancellation from DeleteRange's first delete error.
            op->cancel_notified.WaitForNotificationWithTimeout(
                absl::Seconds(5));
            if (op->cancelled.load()) {
              on_done(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "cancelled",
                      9);
              return;
            }
          }
          size_t count = std::min(kPageSize, snapshot.size() - i);
          std::vector<ObjectStoreGcsListEntry> page(count);
          for (size_t j = 0; j < count; ++j) {
            page[j].key = snapshot[i + j].first.data();
            page[j].key_len = snapshot[i + j].first.size();
            page[j].size = snapshot[i + j].second;
          }
          self->last_list_pages_delivered_.fetch_add(1);
          if (on_page(user_data, page.data(), page.size()) != 0) {
            on_done(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "stopped", 7);
            return;
          }
        }
        on_done(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0);
      });
      return reinterpret_cast<ObjectStoreGcsOp*>(op);
    }

    // Deliver in small pages of 2 to exercise pagination.
    constexpr size_t kPageSize = 2;
    for (size_t i = 0; i < snapshot.size(); i += kPageSize) {
      size_t count = std::min(kPageSize, snapshot.size() - i);
      std::vector<ObjectStoreGcsListEntry> page(count);
      for (size_t j = 0; j < count; ++j) {
        page[j].key = snapshot[i + j].first.data();
        page[j].key_len = snapshot[i + j].first.size();
        page[j].size = snapshot[i + j].second;
      }
      if (on_page(user_data, page.data(), page.size()) != 0) {
        on_done(user_data, OBJECT_STORE_GCS_STATUS_CANCELLED, "stopped", 7);
        return nullptr;
      }
    }
    on_done(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0);
    return nullptr;
  }

  static void OpCancel(ObjectStoreGcsOp* op) {
    if (!op) return;
    auto* impl = reinterpret_cast<MockOpImpl*>(op);
    impl->cancelled.store(true);
    impl->cancel_calls.fetch_add(1);
    if (!impl->cancel_notified.HasBeenNotified()) {
      impl->cancel_notified.Notify();
    }
    if (active_instance) {
      active_instance->total_op_cancels_.fetch_add(1);
    }
  }

  static void OpDestroy(ObjectStoreGcsOp* op) {
    if (!op) return;
    auto* impl = reinterpret_cast<MockOpImpl*>(op);
    if (active_instance) {
      absl::MutexLock lock(active_instance->ops_mutex_);
      active_instance->active_ops_.fetch_sub(1);
    }
    delete impl;
  }

  static void BufferFree(ObjectStoreGcsBuffer* buffer) {
    if (!buffer) return;
    auto* impl = reinterpret_cast<MockBufferImpl*>(buffer);
    if (impl->free_counter) {
      impl->free_counter->fetch_add(1);
    }
    if (active_instance) {
      active_instance->active_buffers_.fetch_sub(1);
    }
    delete impl;
  }

  ObjectStoreGcsFfiV1 api_ = {};
  std::atomic<int> cacheable_reads_{0};
  std::atomic<int> chunked_reads_{0};
  std::atomic<int> legacy_reads_{0};
  std::atomic<size_t> chunk_size_{0};
  absl::Mutex mutex_;
  absl::Mutex ops_mutex_;
  std::map<std::string, std::shared_ptr<BucketState>> buckets_
      ABSL_GUARDED_BY(mutex_);
  CapturedOpenConfig last_open_config_ ABSL_GUARDED_BY(mutex_);
  absl::Notification* block_started_ ABSL_GUARDED_BY(mutex_) = nullptr;
  absl::Notification* block_release_ ABSL_GUARDED_BY(mutex_) = nullptr;
  bool deliver_value_even_if_cancelled_ ABSL_GUARDED_BY(mutex_) = false;
  int32_t fail_delete_status_ ABSL_GUARDED_BY(mutex_) =
      OBJECT_STORE_GCS_STATUS_OK;
  bool pause_list_after_first_page_ ABSL_GUARDED_BY(mutex_) = false;
  std::vector<std::thread> worker_threads_ ABSL_GUARDED_BY(mutex_);
  std::atomic<int> active_buffers_{0};
  std::atomic<int> total_buffers_freed_{0};
  std::atomic<int> total_write_releases_{0};
  std::atomic<int> total_op_cancels_{0};
  std::atomic<int> active_ops_{0};
  std::atomic<int> active_stores_{0};
  std::atomic<int> total_store_opens_{0};
  std::atomic<int> last_list_pages_delivered_{0};
};

InMemoryMockFfi* InMemoryMockFfi::active_instance = nullptr;

InMemoryMockFfi& GetGlobalMock() {
  static absl::NoDestructor<InMemoryMockFfi> mock;
  InMemoryMockFfi::active_instance = mock.get();
  return *mock;
}

TEST(GcsObjectStoreTest, SpecAndUrlRoundtrip) {
  // Full JSON round-trip for all fields.
  ::nlohmann::json full_spec = {
      {"driver", "gcs_object_store"},
      {"bucket", "my-bucket"},
      {"endpoint", "http://localhost:8080"},
      {"read_mode", "bidi"},
      {"num_channels", 8},
      {"timeout", "5s"},
      {"path", "prefix/key"},
  };
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto spec,
                                   kvstore::Spec::FromJson(full_spec));
  EXPECT_THAT(spec.ToJson(), IsOkAndHolds(MatchesJson(full_spec)));

  // ToUrl returns kUnimplemented when endpoint is set.
  EXPECT_THAT(spec.ToUrl(), StatusIs(absl::StatusCode::kUnimplemented));

  // URL round-trip without endpoint.
  tensorstore::internal::TestKeyValueStoreUrlRoundtrip(
      {{"driver", "gcs_object_store"},
       {"bucket", "my-bucket"},
       {"path", "abc def"}},
      "gcs_object_store://my-bucket/abc%20def");

  // Full store spec + serialization round-trip with mock FFI.
  {
    auto& mock = GetGlobalMock();
    ScopedTestFfiApi guard(mock.api());
    mock.ClearBucket("roundtrip-bucket");
    tensorstore::internal::KeyValueStoreSpecRoundtripOptions rt_opts;
    rt_opts.full_spec = {
        {"driver", "gcs_object_store"},
        {"bucket", "roundtrip-bucket"},
        {"read_mode", "auto"},
        {"num_channels", 4},
        {"timeout", "2s"},
        {"path", "sub/"},
    };
    rt_opts.url = "gcs_object_store://roundtrip-bucket/sub/";
    tensorstore::internal::TestKeyValueStoreSpecRoundtrip(rt_opts);
  }

  // Rejection of invalid bucket.
  EXPECT_THAT(kvstore::Spec::FromJson(
                  {{"driver", "gcs_object_store"}, {"bucket", "INVALID_BUCKET"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Rejection of invalid path ("a\tb" or "a\nb").
  EXPECT_THAT(kvstore::Spec::FromJson({{"driver", "gcs_object_store"},
                                       {"bucket", "my-bucket"},
                                       {"path", "a\tb"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Rejection of invalid read_mode.
  EXPECT_THAT(kvstore::Spec::FromJson({{"driver", "gcs_object_store"},
                                       {"bucket", "my-bucket"},
                                       {"read_mode", "invalid"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Rejection of invalid endpoint (missing scheme, userinfo).
  EXPECT_THAT(kvstore::Spec::FromJson({{"driver", "gcs_object_store"},
                                       {"bucket", "my-bucket"},
                                       {"endpoint", "localhost:8080"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(kvstore::Spec::FromJson({{"driver", "gcs_object_store"},
                                       {"bucket", "my-bucket"},
                                       {"endpoint", "https://u:p@host"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(kvstore::Spec::FromJson({{"driver", "gcs_object_store"},
                                       {"bucket", "my-bucket"},
                                       {"endpoint", "ftp://host"}}),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST(GcsObjectStoreTest, RetryDefaultVsCustomForwarding) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());

  // Default retries -> max_retries = -1, initial_delay_ms = 0, max_delay_ms = 0
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"}, {"bucket", "retry-bucket"}})
          .result());
  {
    auto cfg = mock.last_open_config();
    EXPECT_EQ(cfg.bucket, "retry-bucket");
    EXPECT_EQ(cfg.max_retries, -1);
    EXPECT_EQ(cfg.retry_timeout_ms, 0u);
    EXPECT_EQ(cfg.initial_delay_ms, 0u);
    EXPECT_EQ(cfg.max_delay_ms, 0u);
  }

  // Custom retries -> forward 3, 50, 200 with retry_timeout_ms = 0.
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "retry-bucket"},
                     {"context",
                      {{"gcs_request_retries",
                        {{"max_retries", 3},
                         {"initial_delay", "50ms"},
                         {"max_delay", "200ms"}}}}}})
          .result());
  {
    auto cfg = mock.last_open_config();
    EXPECT_EQ(cfg.max_retries, 3);
    EXPECT_EQ(cfg.retry_timeout_ms, 0u);
    EXPECT_EQ(cfg.initial_delay_ms, 50u);
    EXPECT_EQ(cfg.max_delay_ms, 200u);
  }
}

TEST(GcsObjectStoreTest, CredentialsForwarding) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());

  // insecure -> anonymous = 1.
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "insecure"}}}}}})
          .result());
  EXPECT_EQ(mock.last_open_config().anonymous, 1u);

  // access_token -> bearer_token.
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "access_token"},
                         {"access_token", "tok-123"}}}}}})
          .result());
  EXPECT_EQ(mock.last_open_config().bearer_token, "tok-123");
  EXPECT_EQ(mock.last_open_config().anonymous, 0u);

  // service_account with path.
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "service_account"},
                         {"path", "/tmp/sa.json"}}}}}})
          .result());
  EXPECT_EQ(mock.last_open_config().credentials_path, "/tmp/sa.json");

  // service_account with inline JSON.
  TENSORSTORE_ASSERT_OK(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "service_account"},
                         {"client_email", "sa@example.com"}}}}}})
          .result());
  EXPECT_THAT(mock.last_open_config().credentials_json,
              HasSubstr("sa@example.com"));

  // Unsupported impersonate_service_account -> kUnimplemented.
  EXPECT_THAT(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "impersonate_service_account"},
                         {"target_service_account", "sa@example.com"},
                         {"base", {{"type", "google_default"}}}}}}}})
          .result(),
      StatusIs(absl::StatusCode::kUnimplemented));

  // Explicit empty credentials must fail before calling store_open (never
  // silently fall back to ambient ADC).
  const int opens_before = mock.total_store_opens();
  EXPECT_THAT(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "access_token"}, {"access_token", ""}}}}}})
          .result(),
      StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "service_account"}, {"path", ""}}}}}})
          .result(),
      StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "cred-bucket"},
                     {"context",
                      {{"experimental_gcs_grpc_credentials",
                        {{"type", "external_account"}, {"path", ""}}}}}})
          .result(),
      StatusIs(absl::StatusCode::kUnimplemented));
  EXPECT_EQ(mock.total_store_opens(), opens_before);
}

TEST(GcsObjectStoreTest, ReadAbortedWithZeroGeneration) {
  auto& mock = GetGlobalMock();
  static const ObjectStoreGcsFfiV1 kAbortedGen0Api = [&] {
    auto api = *mock.api();
    api.read_chunked = [](ObjectStoreGcsStore*, const char*, size_t,
                          const ObjectStoreGcsReadOptions*,
                          ObjectStoreGcsChunkedReadCallback cb,
                          void* user_data) -> ObjectStoreGcsOp* {
      ObjectStoreGcsChunkedReadResult res = {};
      res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
      res.has_generation = 1;
      res.generation = 0;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    };
    api.read = [](ObjectStoreGcsStore*, const char*, size_t,
                  const ObjectStoreGcsReadOptions*,
                  ObjectStoreGcsReadCallback cb,
                  void* user_data) -> ObjectStoreGcsOp* {
      ObjectStoreGcsReadResult res = {};
      res.kind = OBJECT_STORE_GCS_READ_RESULT_ABORTED;
      res.has_generation = 1;
      res.generation = 0;
      cb(user_data, OBJECT_STORE_GCS_STATUS_OK, nullptr, 0, &res);
      return nullptr;
    };
    return api;
  }();

  ScopedTestFfiApi guard(&kAbortedGen0Api);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "aborted-gen0-bucket"}})
                      .result());

  // Unset if_equal + if_not_equal == NoValue -> Missing.
  {
    kvstore::ReadOptions options;
    options.generation_conditions.if_not_equal = StorageGeneration::NoValue();
    EXPECT_THAT(kvstore::Read(store, "k", options).result(),
                MatchesKvsReadResultNotFound());
  }

  // Other precondition combinations still reject generation 0 as kInternal.
  {
    kvstore::ReadOptions options;
    options.generation_conditions.if_equal = StorageGeneration::FromUint64(5);
    EXPECT_THAT(kvstore::Read(store, "k", options).result(),
                StatusIs(absl::StatusCode::kInternal));
  }
  {
    kvstore::ReadOptions options;
    options.generation_conditions.if_not_equal =
        StorageGeneration::FromUint64(5);
    EXPECT_THAT(kvstore::Read(store, "k", options).result(),
                StatusIs(absl::StatusCode::kInternal));
  }
}

TEST(GcsObjectStoreTest, CacheableReadDoesNotClaimFreshValidation) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "freshness-bucket"}})
                      .result());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written, kvstore::Write(store, "k", absl::Cord("v")).result());
  kvstore::ReadOptions options;
  const int before = mock.cacheable_reads();
  options.staleness_bound = absl::InfinitePast();
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto cached,
                                   kvstore::Read(store, "k", options).result());
  EXPECT_EQ(cached.value, absl::Cord("v"));
  EXPECT_EQ(cached.stamp.time, absl::FromUnixNanos(123456789));
  options.generation_conditions.if_equal = written.generation;
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto checked,
                                   kvstore::Read(store, "k", options).result());
  EXPECT_GE(checked.stamp.time, written.time);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto current,
                                   kvstore::Read(store, "k").result());
  EXPECT_GE(current.stamp.time, written.time);
  options = {};
  options.staleness_bound = written.time;
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto finite,
                                   kvstore::Read(store, "k", options).result());
  EXPECT_GE(finite.stamp.time, written.time);
  EXPECT_EQ(mock.cacheable_reads(), before + 1);
}

TEST(GcsObjectStoreTest, Abi11KeepsCachedRead) {
  auto& mock = GetGlobalMock();
  static const ObjectStoreGcsFfiV1 kV11 = [&] {
    auto api = *mock.api();
    api.abi_minor = 1;
    api.struct_size =
        offsetof(ObjectStoreGcsFfiV1, read_cached) + sizeof(api.read_cached);
    api.streaming = nullptr;
    return api;
  }();
  ASSERT_LT(kV11.struct_size, sizeof(ObjectStoreGcsFfiV1));
  EXPECT_TRUE(HasCachedRead(kV11));

  ScopedTestFfiApi guard(&kV11);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "abi11-bucket"}})
                      .result());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written, kvstore::Write(store, "k", absl::Cord("v11")).result());
  const int before = mock.cacheable_reads();
  kvstore::ReadOptions options;
  options.staleness_bound = absl::InfinitePast();
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto cached,
                                   kvstore::Read(store, "k", options).result());
  EXPECT_EQ(cached.value, absl::Cord("v11"));
  EXPECT_EQ(cached.stamp.time, absl::FromUnixNanos(123456789));
  EXPECT_EQ(mock.cacheable_reads(), before + 1);
  EXPECT_GT(written.time, absl::FromUnixNanos(123456789));
}

TEST(GcsObjectStoreTest, OldApiFallsBackToFreshRead) {
  auto& mock = GetGlobalMock();
  static const ObjectStoreGcsFfiV1 kLegacy = [&] {
    auto api = *mock.api();
    api.struct_size = offsetof(ObjectStoreGcsFfiV1, read_cached);
    api.abi_minor = 0;
    api.read_cached = nullptr;
    api.streaming = nullptr;
    return api;
  }();
  EXPECT_FALSE(HasCachedRead(kLegacy));
  ScopedTestFfiApi guard(&kLegacy);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "legacy-bucket"}})
                      .result());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written, kvstore::Write(store, "k", absl::Cord("v10")).result());
  const int before = mock.cacheable_reads();
  kvstore::ReadOptions options;
  options.staleness_bound = absl::InfinitePast();
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto live,
                                   kvstore::Read(store, "k", options).result());
  EXPECT_EQ(live.value, absl::Cord("v10"));
  EXPECT_GE(live.stamp.time, written.time);
  EXPECT_THAT(kvstore::Read(store, "absent", options).result(),
              MatchesKvsReadResultNotFound());
  EXPECT_EQ(mock.cacheable_reads(), before);
}

TEST(GcsObjectStoreTest, ChunkedReadMultiChunkLifetimeAndAbi12Fallback) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  mock.ClearBucket("chunked-abi13-bucket");
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "chunked-abi13-bucket"}})
                      .result());

  // 192 KiB split into 3 x 64 KiB chunks (far above absl::Cord inline size).
  constexpr size_t kChunk = 64 * 1024;
  std::string payload(3 * kChunk, '\0');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>((i * 29 + 3) & 0xff);
  }
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written, kvstore::Write(store, "big", absl::Cord(payload)).result());
  TENSORSTORE_ASSERT_OK(kvstore::Write(store, "empty", absl::Cord()).result());

  struct ResetChunkSize {
    InMemoryMockFfi* m;
    ~ResetChunkSize() { m->SetChunkSize(0); }
  } reset{&mock};
  mock.SetChunkSize(kChunk);

  const int chunked_before = mock.chunked_reads();
  const int legacy_before = mock.legacy_reads();
  const int freed_before = mock.total_buffers_freed();
  const int active_before = mock.active_buffers();

  // Multi-chunk read_chunked retains the single ObjectStoreGcsBuffer until the
  // last Cord sub-slice drops.
  {
    std::optional<absl::Cord> last_slice;
    {
      TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto r,
                                       kvstore::Read(store, "big").result());
      EXPECT_EQ(r.value, absl::Cord(payload));
      EXPECT_EQ(mock.chunked_reads(), chunked_before + 1);
      EXPECT_EQ(mock.legacy_reads(), legacy_before);
      EXPECT_EQ(mock.active_buffers(), active_before + 1);
      EXPECT_EQ(mock.total_buffers_freed(), freed_before);
      // Keep only a sub-slice inside the final 64 KiB chunk.
      last_slice = r.value.Subcord(2 * kChunk + 100, kChunk - 100);
    }
    // Original ReadResult::value dropped, but last_slice still pins the buffer.
    EXPECT_EQ(mock.active_buffers(), active_before + 1);
    EXPECT_EQ(mock.total_buffers_freed(), freed_before);
    EXPECT_EQ(std::string(*last_slice),
              payload.substr(2 * kChunk + 100, kChunk - 100));
  }
  EXPECT_EQ(mock.active_buffers(), active_before);
  EXPECT_EQ(mock.total_buffers_freed(), freed_before + 1);

  // read_cached_chunked preserves validated_at_unix_ns.
  const int cached_before = mock.cacheable_reads();
  kvstore::ReadOptions cached_opts;
  cached_opts.staleness_bound = absl::InfinitePast();
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto cached, kvstore::Read(store, "big", cached_opts).result());
  EXPECT_EQ(cached.value, absl::Cord(payload));
  EXPECT_EQ(cached.stamp.time, absl::FromUnixNanos(123456789));
  EXPECT_EQ(mock.cacheable_reads(), cached_before + 1);
  EXPECT_EQ(mock.chunked_reads(), chunked_before + 2);

  // Empty, missing, and aborted via read_chunked.
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto empty_res,
                                   kvstore::Read(store, "empty").result());
  EXPECT_TRUE(empty_res.has_value());
  EXPECT_TRUE(empty_res.value.empty());
  EXPECT_THAT(kvstore::Read(store, "missing").result(),
              MatchesKvsReadResultNotFound());
  kvstore::ReadOptions ne_opts;
  ne_opts.generation_conditions.if_not_equal = written.generation;
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto aborted, kvstore::Read(store, "big", ne_opts).result());
  EXPECT_EQ(aborted.state, kvstore::ReadResult::kUnspecified);
  EXPECT_EQ(aborted.stamp.generation, written.generation);

  // ABI 1.2 fallback when read_chunked / read_cached_chunked are absent.
  static const ObjectStoreGcsFfiV1 kV12 = [&] {
    auto api = *mock.api();
    api.abi_minor = 2;
    api.struct_size =
        offsetof(ObjectStoreGcsFfiV1, streaming) + sizeof(api.streaming);
    api.read_chunked = nullptr;
    api.read_cached_chunked = nullptr;
    return api;
  }();
  EXPECT_TRUE(HasCachedRead(kV12));
  EXPECT_FALSE(HasChunkedRead(kV12));
  ScopedTestFfiApi v12_guard(&kV12);
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store_v12, kvstore::Open({{"driver", "gcs_object_store"},
                                     {"bucket", "chunked-abi13-bucket"}})
                          .result());
  const int c_before = mock.chunked_reads();
  const int l_before = mock.legacy_reads();
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto v12_res, kvstore::Read(store_v12, "big", cached_opts).result());
  EXPECT_EQ(v12_res.value, absl::Cord(payload));
  EXPECT_EQ(mock.chunked_reads(), c_before);
  EXPECT_EQ(mock.legacy_reads(), l_before + 1);
}

TEST(GcsObjectStoreTest, BatchReadCoalescing) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  mock.ClearBucket("batch-bucket");

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store,
      kvstore::Open({{"driver", "gcs_object_store"},
                     {"bucket", "batch-bucket"},
                     {"path", "batch_read/"}})
          .result());

  tensorstore::internal::BatchReadGenericCoalescingTestOptions options;
  options.coalescing_options = tensorstore::internal_kvstore_batch::
      kDefaultRemoteStorageCoalescingOptions;
  options.coalescing_options.target_coalesced_size =
      std::numeric_limits<int64_t>::max();
  options.metric_prefix = "/tensorstore/kvstore/gcs_object_store/";
  tensorstore::internal::TestBatchReadGenericCoalescing(store, options);
}

TEST(GcsObjectStoreTest, OcdbtOverGcsObjectStore) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  mock.ClearBucket("ocdbt-bucket");

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store,
      kvstore::Open({{"driver", "ocdbt"},
                     {"base",
                      {{"driver", "gcs_object_store"},
                       {"bucket", "ocdbt-bucket"},
                       {"path", "ocdbt/"}}}})
          .result());

  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResultNotFound());

  TENSORSTORE_ASSERT_OK(kvstore::Write(store, "key1", absl::Cord("value1")));
  TENSORSTORE_ASSERT_OK(kvstore::Write(store, "key2", absl::Cord("value2")));
  TENSORSTORE_ASSERT_OK(
      kvstore::Write(store, "prefix/key3", absl::Cord("value3")));

  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResult(absl::Cord("value1")));
  EXPECT_THAT(kvstore::Read(store, "key2").result(),
              MatchesKvsReadResult(absl::Cord("value2")));
  EXPECT_THAT(kvstore::Read(store, "prefix/key3").result(),
              MatchesKvsReadResult(absl::Cord("value3")));

  {
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto list_result,
                                     kvstore::ListFuture(store).result());
    EXPECT_THAT(list_result,
                UnorderedElementsAre(MatchesListEntry("key1"),
                                     MatchesListEntry("key2"),
                                     MatchesListEntry("prefix/key3")));
  }

  TENSORSTORE_ASSERT_OK(kvstore::Delete(store, "key1"));
  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResultNotFound());
}

TEST(GcsObjectStoreTest, CancellationAndDestroySafety) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  mock.ClearBucket("cancel-bucket");

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store,
      kvstore::Open(
          {{"driver", "gcs_object_store"}, {"bucket", "cancel-bucket"}})
          .result());

  const int cancels_before = mock.total_op_cancels();

  // 1. Blocked Read cancelled by dropping Future (racing with VALUE buffer
  // delivery — verifies buffer_free is invoked exactly once).
  const int buffers_freed_before = mock.total_buffers_freed();
  {
    absl::Notification started;
    absl::Notification release;
    mock.SetBlockOps(&started, &release,
                     /*deliver_value_even_if_cancelled=*/true);
    {
      auto future = kvstore::Read(store, "blocked_read");
      started.WaitForNotification();
      // Drop future mid-flight.
    }
    EXPECT_GT(mock.total_op_cancels(), cancels_before);
    release.Notify();
    mock.JoinWorkerThreads();
    mock.WaitForActiveOpsZero();
    mock.SetBlockOps(nullptr, nullptr);
  }
  EXPECT_EQ(mock.total_buffers_freed(), buffers_freed_before + 1);
  EXPECT_EQ(mock.active_buffers(), 0);
  EXPECT_EQ(mock.active_ops(), 0);

  // 2. Blocked Write cancelled by dropping Future (verifies release_fn runs
  // exactly once).
  const int cancels_before_write = mock.total_op_cancels();
  const int write_releases_before = mock.total_write_releases();
  {
    absl::Notification started;
    absl::Notification release;
    mock.SetBlockOps(&started, &release);
    {
      auto future = kvstore::Write(store, "blocked_write", absl::Cord("data"));
      started.WaitForNotification();
      // Drop future mid-flight.
    }
    EXPECT_GT(mock.total_op_cancels(), cancels_before_write);
    release.Notify();
    mock.JoinWorkerThreads();
    mock.WaitForActiveOpsZero();
    mock.SetBlockOps(nullptr, nullptr);
  }
  EXPECT_EQ(mock.total_write_releases(), write_releases_before + 1);
  EXPECT_EQ(mock.active_ops(), 0);

  // 3. Blocked List cancelled via receiver cancel callback.
  const int cancels_before_list = mock.total_op_cancels();
  {
    absl::Notification started;
    absl::Notification release;
    absl::Notification stopped;
    mock.SetBlockOps(&started, &release);

    absl::Mutex cancel_mu;
    tensorstore::AnyCancelReceiver cancel_fn;

    struct CancelReceiver {
      absl::Mutex* cancel_mu;
      tensorstore::AnyCancelReceiver* cancel_fn;
      absl::Notification* stopped;

      void set_starting(tensorstore::AnyCancelReceiver cancel) {
        absl::MutexLock lock(*cancel_mu);
        *cancel_fn = std::move(cancel);
      }
      void set_value(kvstore::ListEntry) {}
      void set_error(absl::Status) {}
      void set_done() {}
      void set_stopping() {
        {
          absl::MutexLock lock(*cancel_mu);
          *cancel_fn = {};
        }
        stopped->Notify();
      }
    };

    kvstore::ListOptions list_options;
    list_options.range = KeyRange::Prefix("a");
    store.driver->ListImpl(list_options,
                           CancelReceiver{&cancel_mu, &cancel_fn, &stopped});
    started.WaitForNotification();
    {
      absl::MutexLock lock(cancel_mu);
      ASSERT_TRUE(cancel_fn != nullptr);
      cancel_fn();
    }
    EXPECT_GT(mock.total_op_cancels(), cancels_before_list);
    release.Notify();
    stopped.WaitForNotification();
    mock.JoinWorkerThreads();
    mock.WaitForActiveOpsZero();
    mock.SetBlockOps(nullptr, nullptr);
  }

  // Verify no buffers or ops leaked.
  EXPECT_EQ(mock.active_buffers(), 0);
  EXPECT_EQ(mock.active_ops(), 0);
}

TEST(GcsObjectStoreTest, DeleteRangeCancelsListOnFirstDeleteError) {
  auto& mock = GetGlobalMock();
  ScopedTestFfiApi guard(mock.api());
  mock.ClearBucket("delrange-err-bucket");

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto store, kvstore::Open({{"driver", "gcs_object_store"},
                                 {"bucket", "delrange-err-bucket"}})
                      .result());

  for (int i = 0; i < 6; ++i) {
    TENSORSTORE_ASSERT_OK(
        kvstore::Write(store, absl::StrCat("k/", i), absl::Cord("v")).result());
  }

  const int cancels_before = mock.total_op_cancels();
  mock.SetFailDeletes(OBJECT_STORE_GCS_STATUS_PERMISSION_DENIED);
  mock.SetPauseListAfterFirstPage(true);

  auto status = kvstore::DeleteRange(store, KeyRange::Prefix("k/")).status();

  mock.JoinWorkerThreads();
  mock.WaitForActiveOpsZero();
  const int pages_delivered = mock.last_list_pages_delivered();
  mock.SetPauseListAfterFirstPage(false);
  mock.SetFailDeletes(OBJECT_STORE_GCS_STATUS_OK);

  EXPECT_THAT(status, StatusIs(absl::StatusCode::kPermissionDenied));
  EXPECT_GT(mock.total_op_cancels(), cancels_before);
  EXPECT_EQ(pages_delivered, 1);
  EXPECT_EQ(mock.active_ops(), 0);
}

TEST(GcsObjectStoreTest, MissingLibraryError) {
  struct ScopedEnvGuard {
    explicit ScopedEnvGuard(const char* name)
        : name(name), previous(tensorstore::internal::GetEnv(name)) {}
    ~ScopedEnvGuard() {
      if (previous.has_value()) {
        tensorstore::internal::SetEnv(name, previous->c_str());
      } else {
        tensorstore::internal::UnsetEnv(name);
      }
    }
    const char* name;
    std::optional<std::string> previous;
  };

  // No mock installed; point env var to a nonexistent shared library.
  ScopedTestFfiApi guard(nullptr);
  ScopedEnvGuard env_guard("OBJECT_STORE_GCS_FFI_LIB");
  tensorstore::internal::SetEnv("OBJECT_STORE_GCS_FFI_LIB",
                                "/nonexistent/libobject_store_gcs_ffi.so");
  auto result =
      kvstore::Open(
          {{"driver", "gcs_object_store"}, {"bucket", "my-test-bucket"}})
          .result();
  EXPECT_THAT(result, StatusIs(absl::StatusCode::kFailedPrecondition,
                               HasSubstr("OBJECT_STORE_GCS_FFI_LIB")));
}

TENSORSTORE_GLOBAL_INITIALIZER {
  KeyValueStoreOpsTestParameters params;
  params.test_name = "GcsObjectStore";
  params.get_store = [](auto callback) {
    auto& mock = GetGlobalMock();
    ScopedTestFfiApi guard(mock.api());
    mock.ClearBucket("conformance-bucket");
    auto store = kvstore::Open({{"driver", "gcs_object_store"},
                                {"bucket", "conformance-bucket"}})
                     .value();
    callback(store);
  };
  params.test_list_without_prefix = true;
  params.test_list_prefix = "p/";
  params.value_size = 1024;
  RegisterKeyValueStoreOpsTests(params);
}

}  // namespace
