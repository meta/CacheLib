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

#include "cachelib/cachebench/cache/InProcessSyncKVCache.h"

#include <fmt/core.h>

#include <cstring>
#include <set>
#include <stdexcept>
#include <string_view>

#include "cachelib/cachebench/cache/Cache.h"

namespace facebook::cachelib::cachebench {
namespace {

using Item = LruAllocator::Item;
using ChainedItem = LruAllocator::ChainedItem;

std::set<uint32_t> makeAllocSizes(const CacheConfig& config) {
  if (config.allocSizes.empty()) {
    return util::generateAllocSizes(config.allocFactor,
                                    static_cast<uint32_t>(config.maxAllocSize),
                                    static_cast<uint32_t>(config.minAllocSize),
                                    true);
  }
  return {config.allocSizes.begin(), config.allocSizes.end()};
}

LruAllocator::Config makeAllocatorConfig(const CacheConfig& config,
                                         std::set<uint32_t> allocSizes) {
  constexpr uint64_t kMB = 1024ULL * 1024ULL;
  LruAllocator::Config allocatorConfig;
  allocatorConfig.enablePoolRebalancing(
      config.getRebalanceStrategy(),
      std::chrono::seconds(config.poolRebalanceIntervalSec));
  allocatorConfig.setDefaultAllocSizes(std::move(allocSizes));
  allocatorConfig.setAccessConfig(
      LruAllocator::AccessConfig{static_cast<uint32_t>(config.htBucketPower),
                                 static_cast<uint32_t>(config.htLockPower)});
  allocatorConfig.configureChainedItems(LruAllocator::AccessConfig{
      static_cast<uint32_t>(config.chainedItemHtBucketPower),
      static_cast<uint32_t>(config.chainedItemHtLockPower)});
  allocatorConfig.setCacheSize(config.cacheSizeMB * kMB);
  return allocatorConfig;
}

void rejectIf(bool isSet, std::string_view setting) {
  if (isSet) {
    throw std::invalid_argument(fmt::format(
        "The in-process sync_kv cache does not support {}", setting));
  }
}

// Rejects the settings that classic cachebench applies and this cache does not.
void validate(const CacheConfig& config) {
  rejectIf(config.nvmCacheSizeMB > 0, "NVM");
  rejectIf(config.moveOnSlabRelease, "moveOnSlabRelease");
  rejectIf(config.memoryMonitorEnabled() || !config.memoryMonitorScript.empty(),
           "memory monitoring");
  rejectIf(!config.cacheDir.empty() || config.usePosixShm ||
               (!config.shmType.empty() && config.shmType != "none"),
           "shared memory");
  rejectIf(config.hugePageSize > 0 || config.slabHugePageSize > 0 ||
               config.accessHugePageSize > 0,
           "huge pages");
  rejectIf(config.lockMemory, "lockMemory");
  rejectIf(config.enableSlabAsanPoisoning, "enableSlabAsanPoisoning");
  rejectIf(!config.memoryTierConfigs.empty(), "memoryTierConfigs");
  rejectIf(config.enableItemDestructor || config.enableItemDestructorCheck,
           "item destructors");
  rejectIf(!config.eventTrackerFilePath.empty(), "eventTrackerFilePath");
  if (config.poolSizes.size() != config.numPools) {
    throw std::invalid_argument(
        fmt::format("numPools is {} but poolSizes has {} entries",
                    config.numPools,
                    config.poolSizes.size()));
  }
}

} // namespace

InProcessSyncKVCache::InProcessSyncKVCache(const CacheConfig& config) {
  validate(config);
  auto allocSizes = makeAllocSizes(config);
  maxAllocSize_ = *allocSizes.rbegin();
  cache_ = std::make_unique<LruAllocator>(
      makeAllocatorConfig(config, std::move(allocSizes)));

  const size_t cacheBytes = cache_->getCacheMemoryStats().ramCacheSize;
  for (uint64_t i = 0; i < config.numPools; ++i) {
    pools_.push_back(cache_->addPool(
        fmt::format("pool_{}", i),
        static_cast<size_t>(cacheBytes * config.poolSizes.at(i)),
        {} /* allocSizes */,
        makeMMConfig<LruAllocator::MMConfig>(config),
        nullptr /* rebalanceStrategy */,
        nullptr /* resizeStrategy */,
        true /* ensureSufficientMem */));
  }
}

bool InProcessSyncKVCache::get(
    std::string_view key, folly::FunctionRef<void(const folly::IOBuf&)> onHit) {
  auto handle = cache_->find(LruAllocator::Key{key.data(), key.size()});
  if (!handle) {
    return false;
  }
  folly::IOBuf value{folly::IOBuf::WRAP_BUFFER, handle->getMemory(),
                     handle->getSize()};
  if (!handle->hasChainedItem()) {
    onHit(value);
    return true;
  }
  // The chain view holds the chain's read lock while onHit reads it.
  auto chain = cache_->viewAsChainedAllocs(handle);
  for (const auto& child : chain.getChain()) {
    value.appendToChain(
        folly::IOBuf::wrapBuffer(child.getMemory(), child.getSize()));
  }
  onHit(value);
  return true;
}

bool InProcessSyncKVCache::set(std::string_view key,
                               folly::ByteRange value,
                               uint32_t ttlSecs,
                               PoolId pool) {
  const LruAllocator::Key cacheKey{key.data(), key.size()};
  const PoolId poolId = pools_.at(pool);
  const auto valueSize = static_cast<uint32_t>(value.size());
  // Like classic cachebench, count an item that CacheLib refuses to allocate
  // (e.g. for an empty key) as a failed set.
  try {
    if (Item::getRequiredSize(cacheKey, valueSize) > maxAllocSize_) {
      return setChained(cacheKey, value, ttlSecs, poolId);
    }
    auto handle = cache_->allocate(poolId, cacheKey, valueSize, ttlSecs);
    if (!handle) {
      return false;
    }
    std::memcpy(handle->getMemory(), value.data(), value.size());
    cache_->insertOrReplace(handle);
    return true;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

bool InProcessSyncKVCache::setChained(LruAllocator::Key key,
                                      folly::ByteRange value,
                                      uint32_t ttlSecs,
                                      PoolId pool) {
  const uint32_t parentHeaderBytes = Item::getRequiredSize(key, 0);
  if (parentHeaderBytes > maxAllocSize_) {
    return false;
  }
  const uint32_t parentBytes = maxAllocSize_ - parentHeaderBytes;
  const uint32_t childBytes = maxAllocSize_ - ChainedItem::getRequiredSize(0);

  auto parent = cache_->allocate(pool, key, parentBytes, ttlSecs);
  if (!parent) {
    return false;
  }
  std::memcpy(parent->getMemory(), value.data(), parentBytes);

  // get() reads the chain newest first, so add chunks from the end.
  const auto rest = value.subpiece(parentBytes);
  const size_t numChildren = (rest.size() + childBytes - 1) / childBytes;
  for (size_t i = numChildren; i-- > 0;) {
    const auto chunk = rest.subpiece(i * childBytes, childBytes);
    auto child = cache_->allocateChainedItem(
        parent, static_cast<uint32_t>(chunk.size()));
    if (!child) {
      return false;
    }
    std::memcpy(child->getMemory(), chunk.data(), chunk.size());
    cache_->addChainedItem(parent, std::move(child));
  }
  cache_->insertOrReplace(parent);
  return true;
}

bool InProcessSyncKVCache::remove(std::string_view key) {
  return cache_->remove(LruAllocator::Key{key.data(), key.size()}) ==
         LruAllocator::RemoveRes::kSuccess;
}

std::map<std::string, double> InProcessSyncKVCache::getCounters() const {
  const auto stats = cache_->getGlobalCacheStats();
  return {
      {"items", static_cast<double>(cache_->getAccessContainerNumKeys())},
      {"evictions", static_cast<double>(stats.numEvictions)},
  };
}

} // namespace facebook::cachelib::cachebench
