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

#include <folly/Function.h>
#include <folly/Range.h>
#include <folly/io/IOBuf.h>

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>

#include "cachelib/allocator/memory/Slab.h"
#include "cachelib/cachebench/util/CacheConfig.h"

namespace facebook::cachelib::cachebench {

// A cache behind a plain synchronous key-value API, without handles or
// coroutines. The sync_kv stressor drives it, so caches outside the process
// (e.g. behind a client library) run the same workloads as in-process CacheLib.
//
// The stressor calls get(), set() and remove() concurrently from all of its
// threads, and getCounters() from a progress thread while they run. Report a
// failed operation through the return value: an exception stops the test and
// fails it.
class SyncKVCache {
 public:
  virtual ~SyncKVCache() = default;

  // On a hit, calls onHit with the value and returns true. The value is valid
  // only during the call.
  virtual bool get(std::string_view key,
                   folly::FunctionRef<void(const folly::IOBuf&)> onHit) = 0;

  // Stores a copy of value in the pool with this index in
  // cache_config.poolSizes. Returns false if it was not stored.
  virtual bool set(std::string_view key,
                   folly::ByteRange value,
                   uint32_t ttlSecs,
                   PoolId pool) = 0;

  // Returns true if the key was found and removed.
  virtual bool remove(std::string_view key) = 0;

  // Implementation-specific counters, e.g. "items" and "evictions".
  virtual std::map<std::string, double> getCounters() const = 0;
};

using SyncKVCacheFactory =
    std::function<std::unique_ptr<SyncKVCache>(const CacheConfig&)>;

// Name of the built-in in-process CacheLib implementation.
inline constexpr std::string_view kInProcessSyncKVCache = "LRU";

// Makes `name` usable as cache_config.allocator for the sync_kv stressor, so
// binaries outside cachebench can plug in their own caches. Factories can read
// their settings from cache_config.customConfigJson. Call it before creating
// the stressor. Throws std::invalid_argument if the name is empty or taken, or
// the factory is empty.
void registerSyncKVCacheFactory(std::string name, SyncKVCacheFactory factory);

// Creates the cache named by config.allocator. Throws std::invalid_argument
// for an unknown name, and std::runtime_error if the factory returns null.
std::unique_ptr<SyncKVCache> createSyncKVCache(const CacheConfig& config);

} // namespace facebook::cachelib::cachebench
