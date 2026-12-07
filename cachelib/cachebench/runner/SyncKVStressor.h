/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <folly/TokenBucket.h>

#include <atomic>
#include <memory>
#include <string>
#include <string_view>

#include "cachelib/cachebench/cache/SyncKVCache.h"
#include "cachelib/cachebench/runner/CacheStressorBase.h"
#include "cachelib/cachebench/util/Request.h"
#include "cachelib/common/PercentileStats.h"

namespace facebook::cachelib::cachebench {

// Runs the workload generators against a SyncKVCache with plain synchronous
// calls, one thread per stressor thread. cache_config.allocator picks the
// cache: "LRU" for in-process CacheLib, or a name registered with
// registerSyncKVCacheFactory().
class SyncKVStressor : public CacheStressorBase {
 public:
  // Throws std::invalid_argument for options it does not support.
  SyncKVStressor(const CacheConfig& cacheConfig,
                 StressorConfig config,
                 std::unique_ptr<GeneratorBase>&& generator);

  // Stops the workers before the members they use are destroyed.
  ~SyncKVStressor() override {
    abort();
    finish();
  }

  SyncKVStressor(const SyncKVStressor&) = delete;
  SyncKVStressor& operator=(const SyncKVStressor&) = delete;
  SyncKVStressor(SyncKVStressor&&) = delete;
  SyncKVStressor& operator=(SyncKVStressor&&) = delete;

  void start() override;

  std::unique_ptr<StatsBase> getCacheStats() const override;

 private:
  // A thread's buffer for values that cannot point into hardcodedString_. It
  // holds the filler, and each set overwrites only its start.
  struct ValueBuffer {
    std::string bytes;
    // How many bytes at the start differ from the filler.
    size_t prefixSize{0};
  };

  void runThread(ThroughputStats& stats);

  OpResultType runOp(ThroughputStats& stats,
                     const Request& req,
                     PoolId pool,
                     ValueBuffer& buffer);

  OpResultType get(ThroughputStats& stats, std::string_view key);

  OpResultType set(ThroughputStats& stats,
                   std::string_view key,
                   const Request& req,
                   PoolId pool,
                   ValueBuffer& buffer);

  void remove(ThroughputStats& stats, std::string_view key);

  void onHit(std::string_view key, const folly::IOBuf& value);

  // Returns the bytes to store for a set. They point into hardcodedString_ or
  // into buffer.
  folly::ByteRange makeValue(std::string_view key,
                             size_t size,
                             const std::string& itemValue,
                             ValueBuffer& buffer) const;

  bool isExpectedValue(std::string_view key, const folly::IOBuf& value) const;

  void throttle(uint64_t& opsSinceDelay);

  std::unique_ptr<SyncKVCache> cache_;
  std::unique_ptr<folly::BasicTokenBucket<>> rateLimiter_;

  mutable util::PercentileStats getLatency_;
  mutable util::PercentileStats setLatency_;
  mutable util::PercentileStats removeLatency_;

  std::atomic<uint64_t> valueMismatches_{0};
  std::atomic<uint64_t> exceptions_{0};
};

} // namespace facebook::cachelib::cachebench
