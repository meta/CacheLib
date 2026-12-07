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

#include <memory>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/cachebench/cache/SyncKVCache.h"

namespace facebook::cachelib::cachebench {

// SyncKVCache over an in-process LruAllocator (DRAM only). get() lends the
// item's memory without copying. A value that does not fit the largest
// allocation class is stored as a parent item plus chained items, where classic
// cachebench fails the set.
class InProcessSyncKVCache : public SyncKVCache {
 public:
  // Throws std::invalid_argument for settings it does not apply, such as NVM.
  explicit InProcessSyncKVCache(const CacheConfig& config);

  bool get(std::string_view key,
           folly::FunctionRef<void(const folly::IOBuf&)> onHit) override;

  bool set(std::string_view key,
           folly::ByteRange value,
           uint32_t ttlSecs,
           PoolId pool) override;

  bool remove(std::string_view key) override;

  std::map<std::string, double> getCounters() const override;

 private:
  bool setChained(LruAllocator::Key key,
                  folly::ByteRange value,
                  uint32_t ttlSecs,
                  PoolId pool);

  std::unique_ptr<LruAllocator> cache_;
  std::vector<PoolId> pools_;
  uint32_t maxAllocSize_{0};
};

} // namespace facebook::cachelib::cachebench
