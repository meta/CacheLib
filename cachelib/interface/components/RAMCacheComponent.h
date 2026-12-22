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

#include <set>

#include "cachelib/allocator/MMLru.h"
#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/Descriptor.h"
#include "cachelib/interface/EvictionCallback.h"
#include "cachelib/interface/utils/Persistence.h"

namespace facebook::cachelib {
// Forward declare so we don't have to include headers
template <typename CacheTrait>
class CacheAllocator;
template <typename CacheAllocator>
class CacheAllocatorConfig;

struct LruCacheTrait;
using LruAllocator = CacheAllocator<LruCacheTrait>;
using LruAllocatorConfig = CacheAllocatorConfig<LruAllocator>;

namespace interface {

/**
 * A CacheComponent that uses Cachelib's LruAllocator RAM cache without the
 * flash/NVM cache.
 *
 * Although all APIs use coroutines (according to the CacheComponent interface),
 * they are synchronous under the hood.
 */
class RAMCacheComponent : public CacheComponentWithStats {
 public:
  using LatencySamplingConfig =
      CacheComponentStatsCollector::LatencySamplingConfig;

  /**
   * Configuration for cache persistence. If provided, the cache will use shared
   * memory so that state can be persisted across shutdown/recovery cycles.
   */
  class PersistenceConfig : public utils::PersistenceConfigBase {
   public:
    static PersistenceConfig noPersistenceOrRecovery();
    static PersistenceConfig persistenceAndRecovery(std::string cacheDir,
                                                    void* baseAddr = nullptr);
    static PersistenceConfig persistenceButNoRecovery(std::string cacheDir,
                                                      void* baseAddr = nullptr);

    FOLLY_ALWAYS_INLINE const std::string& cacheDir() const noexcept {
      return cacheDir_;
    }
    FOLLY_ALWAYS_INLINE void* baseAddr() const noexcept { return baseAddr_; }

   private:
    std::string cacheDir_;
    void* baseAddr_;

    PersistenceConfig(bool persist,
                      bool recover,
                      std::string&& cacheDir,
                      void* baseAddr)
        : PersistenceConfigBase(persist, recover),
          cacheDir_(std::move(cacheDir)),
          baseAddr_(baseAddr) {}
  };

  /**
   * Pool configuration. RAMCacheComponent includes only 1 pool - to add more
   * pools, create more RAMCacheComponents.
   */
  struct PoolConfig {
    folly::StringPiece name_{"default"};
    size_t size_;
    const std::set<uint32_t> allocSizes_;
    MMLru::Config mmConfig_;
    std::shared_ptr<RebalanceStrategy> rebalanceStrategy_{nullptr};
    std::shared_ptr<RebalanceStrategy> resizeStrategy_{nullptr};
    bool ensureProvisionable_{false};
  };

  /**
   * Factory method to create a new RAMCacheComponent. Validates the config
   * before actually creating the cache. Also creates a default pool used for
   * all caching in this component.
   *
   * Note: NVM caching or pool rebalancing *must not* be enabled in the config.
   * Returns an error if either are enabled in the config.
   *
   * @param allocConfig the LruAllocatorConfig to use for the cache
   * @param poolConfig the pool configuration for the cache's only pool
   * @param latencySamplingConfig the sampling config for latency cache counters
   * @param evictionCallback observer for live capacity evictions, invoked after
   * the item is unlinked and allocator index and eviction locks are released.
   * The item is borrowed until the callback returns. Expired items are not
   * reported. Any configured preRemoveCb is preserved and runs before this
   * observer, with its original allocator semantics.
   * @param evictionAdmissionCallback reserves forwarding while marking the
   * source, and returns a completion invoked before the observer. The callback
   * must call mark exactly once even if forwarding is rejected. It must not
   * throw or call component APIs, and may inspect only key and expiry metadata
   * until marking succeeds. Completion receives the borrowed item after unlink
   * and must copy any bytes needed by asynchronous work before returning.
   * @return RAMCacheComponent if the config is valid, an error otherwise
   */
  static Result<RAMCacheComponent> create(
      LruAllocatorConfig&& allocConfig,
      PoolConfig&& poolConfig,
      const PersistenceConfig& persistenceConfig =
          PersistenceConfig::noPersistenceOrRecovery(),
      const LatencySamplingConfig& latencySamplingConfig =
          {.find_ = 100, .findToWrite_ = 100},
      EvictionCallback evictionCallback = {},
      EvictionAdmissionCallback evictionAdmissionCallback = {}) noexcept;

  /**
   * Escape hatch to allow users to get the underlying LruAllocator. Should be
   * avoided, use the generic APIs if possible.
   *
   * @return the underlying LruAllocator
   */
  LruAllocator& get() const noexcept;

  // ------------------------------ Interface ------------------------------ //

  const std::string& getName() const noexcept override;
  bool supportsExclusiveTransfers() const noexcept override { return true; }
  folly::coro::movable_task<Result<AllocatedDescriptor>> allocate(
      Key key, uint32_t size, uint32_t creationTime, uint32_t ttlSecs) override;
  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&& handle) override;
  folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
  insertOrReplace(AllocatedHandle&& handle) override;
  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override;
  folly::coro::movable_task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override;
  folly::coro::AsyncGenerator<ReadDescriptor> iterator() override;
  folly::coro::movable_task<Result<bool>> remove(Key key) override;
  folly::coro::movable_task<Result<bool>> remove(ReadHandle&& handle) override;
  UnitResult shutdown() override;
  CacheComponentStats getStats() const noexcept override;

 private:
  std::unique_ptr<LruAllocator> cache_;
  PoolId defaultPool_;
  bool persist_;
  mutable std::chrono::steady_clock::time_point lastStatsCollectionTime_;

  RAMCacheComponent(LruAllocatorConfig&& config,
                    const PersistenceConfig& persistenceConfig,
                    const LatencySamplingConfig& latencySamplingConfig,
                    EvictionCallback evictionCallback,
                    EvictionAdmissionCallback evictionAdmissionCallback);

  // ------------------------------ Interface ------------------------------ //

  UnitResult writeBack(CacheItem& item) override;
  void release(CacheItem& item, bool inserted) override;
};

} // namespace interface
} // namespace facebook::cachelib
