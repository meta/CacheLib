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

#include <folly/coro/BlockingWait.h>
#include <folly/coro/GtestHelpers.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/DetachedItem.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"
#include "cachelib/interface/tests/Utils.h"

using namespace facebook::cachelib::interface;
using namespace facebook::cachelib::interface::test;

namespace {

constexpr uint32_t kEvictionAllocSize{8 * 1024};
constexpr uint32_t kEvictionValueSize{7 * 1024};

Result<RAMCacheComponent> createSmallRAMCache(
    EvictionCallback evictionCallback,
    facebook::cachelib::LruAllocator::ItemDestructor itemDestructor = {},
    facebook::cachelib::LruAllocator::RemoveCb removeCallback = {},
    facebook::cachelib::LruAllocator::PreRemoveCb preRemoveCallback = {},
    EvictionAdmissionCallback admissionCallback = {},
    size_t poolSlabs = 1) {
  facebook::cachelib::LruAllocatorConfig config;
  config.setCacheName("RAMCacheComponentEvictionTest");
  config.setCacheSize((poolSlabs + 1) * facebook::cachelib::Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;
  if (itemDestructor) {
    config.setItemDestructor(std::move(itemDestructor));
  }
  if (removeCallback) {
    config.setRemoveCallback(std::move(removeCallback));
  }
  if (preRemoveCallback) {
    config.setPreRemoveCallback(std::move(preRemoveCallback));
  }

  return RAMCacheComponent::create(
      std::move(config),
      RAMCacheComponent::PoolConfig{
          .name_ = "eviction_pool",
          .size_ = poolSlabs * facebook::cachelib::Slab::kSize,
          .allocSizes_ = std::set<uint32_t>{kEvictionAllocSize},
          .mmConfig_ = {},
          .ensureProvisionable_ = true,
      },
      RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery(),
      RAMCacheComponent::LatencySamplingConfig{}, std::move(evictionCallback),
      std::move(admissionCallback));
}

class RAMCacheComponentTest : public ::testing::Test {
 protected:
  void SetUp() override {
    factory_ = std::make_unique<RAMCacheFactory>();
    cache_ = factory_->create();
    ASSERT_NE(cache_, nullptr) << "Failed to create cache";
  }

  void TearDown() override { EXPECT_OK(cache_->shutdown()); }

  RAMCacheComponent& ramCache() {
    return static_cast<RAMCacheComponent&>(*cache_);
  }

  void checkNoOutstandingRefs(const std::vector<std::string>& keys) {
    auto& allocator = ramCache().get();
    for (const auto& key : keys) {
      auto implHandle = allocator.find(key);
      ASSERT_TRUE(implHandle) << "Item should still be in cache: " << key;
      EXPECT_EQ(implHandle->getRefCount(), 1u)
          << "Leaked refcount for key: " << key;
    }
  }

  std::unique_ptr<CacheComponent> cache_;

 private:
  std::unique_ptr<RAMCacheFactory> factory_;
};

CO_TEST_F(RAMCacheComponentTest, InsertRetainsExactItem) {
  const auto now = facebook::cachelib::util::getCurrentTimeSec();
  auto allocated =
      CO_ASSERT_OK(co_await cache_->allocate("retained", 3, now, 3600));
  const auto* memory = allocated.mutableData();
  std::memcpy(allocated.mutableData(), "old", 3);
  auto inserted =
      CO_ASSERT_OK(co_await cache_->insert(std::move(allocated).release()));
  CO_ASSERT_TRUE(inserted.has_value());
  EXPECT_TRUE(inserted->isHandleBacked());
  EXPECT_EQ(inserted->data(), memory);

  auto replacement =
      CO_ASSERT_OK(co_await cache_->allocate("retained", 3, now, 3600));
  std::memcpy(replacement.mutableData(), "new", 3);
  CO_ASSERT_OK(
      co_await cache_->insertOrReplace(std::move(replacement).release()));
  EXPECT_EQ(std::string(static_cast<const char*>(inserted->data()), 3), "old");

  auto current = CO_ASSERT_OK(co_await cache_->find("retained"));
  CO_ASSERT_TRUE(current.has_value());
  EXPECT_NE(current->data(), memory);
  EXPECT_EQ(std::string(static_cast<const char*>(current->data()), 3), "new");
  EXPECT_TRUE(CO_ASSERT_OK(co_await cache_->remove("retained")));
  EXPECT_EQ(std::string(static_cast<const char*>(inserted->data()), 3), "old");
}

CO_TEST_F(RAMCacheComponentTest, DuplicateInsertKeepsOriginalItem) {
  const auto now = facebook::cachelib::util::getCurrentTimeSec();
  auto first = CO_ASSERT_OK(co_await cache_->allocate("retained", 3, now, 0));
  std::memcpy(first.mutableData(), "old", 3);
  auto retained =
      CO_ASSERT_OK(co_await cache_->insert(std::move(first).release()));
  CO_ASSERT_TRUE(retained.has_value());

  auto duplicate =
      CO_ASSERT_OK(co_await cache_->allocate("retained", 3, now, 0));
  std::memcpy(duplicate.mutableData(), "new", 3);
  EXPECT_ERROR(co_await cache_->insert(std::move(duplicate).release()),
               Error::Code::ALREADY_INSERTED);
  auto current = CO_ASSERT_OK(co_await cache_->find("retained"));
  CO_ASSERT_TRUE(current.has_value());
  EXPECT_EQ(current->data(), retained->data());
}

CO_TEST_F(RAMCacheComponentTest, RemoveByHandleKeepsReplacement) {
  const auto now = facebook::cachelib::util::getCurrentTimeSec();
  auto first = CO_ASSERT_OK(co_await cache_->allocate("identity", 3, now, 0));
  std::memcpy(first.mutableData(), "old", 3);
  auto retained =
      CO_ASSERT_OK(co_await cache_->insert(std::move(first).release()));
  CO_ASSERT_TRUE(retained.has_value());
  auto stale = std::move(*retained).release();
  auto pinned = CO_ASSERT_OK(stale.clone());

  auto replacement =
      CO_ASSERT_OK(co_await cache_->allocate("identity", 3, now, 0));
  std::memcpy(replacement.mutableData(), "new", 3);
  CO_ASSERT_OK(
      co_await cache_->insertOrReplace(std::move(replacement).release()));
  EXPECT_FALSE(CO_ASSERT_OK(co_await cache_->remove(std::move(stale))));
  // NOLINTNEXTLINE(bugprone-use-after-move)
  EXPECT_FALSE(stale);
  EXPECT_EQ(std::string(pinned->getMemoryAs<const char>(), 3), "old");

  auto current = CO_ASSERT_OK(co_await cache_->find("identity"));
  CO_ASSERT_TRUE(current.has_value());
  EXPECT_EQ(std::string(static_cast<const char*>(current->data()), 3), "new");
  auto currentHandle = std::move(*current).release();
  auto removedHandle = CO_ASSERT_OK(currentHandle.clone());
  EXPECT_TRUE(CO_ASSERT_OK(co_await cache_->remove(std::move(currentHandle))));
  // NOLINTNEXTLINE(bugprone-use-after-move)
  EXPECT_FALSE(currentHandle);
  EXPECT_FALSE(CO_ASSERT_OK(co_await cache_->remove(std::move(removedHandle))));
  EXPECT_FALSE(CO_ASSERT_OK(co_await cache_->find("identity")).has_value());
}

// ============================================================================
// insertOrReplace() Tests
// ============================================================================

CO_TEST_F(RAMCacheComponentTest, InsertOrReplaceAlwaysReturnsReplacedItem) {
  const std::string key = "replace_key";
  const std::string data1 = "original_data";
  const std::string data2 = "replaced_data";
  const uint32_t now = facebook::cachelib::util::getCurrentTimeSec();

  auto handle1 =
      CO_ASSERT_OK(co_await cache_->allocate(key, data1.size(), now, 3600));
  std::memcpy(handle1.mutableData(), data1.c_str(), data1.size());
  auto result1 = CO_ASSERT_OK(
      co_await cache_->insertOrReplace(std::move(handle1).release()));
  EXPECT_FALSE(result1.has_value());

  // RAM cache must always return the replaced item
  auto handle2 =
      CO_ASSERT_OK(co_await cache_->allocate(key, data2.size(), now, 3600));
  std::memcpy(handle2.mutableData(), data2.c_str(), data2.size());
  auto result2 = CO_ASSERT_OK(
      co_await cache_->insertOrReplace(std::move(handle2).release()));
  CO_ASSERT_TRUE(result2.has_value());
  EXPECT_EQ(result2.value()->getKey(), Key{key});
  std::string replacedData(result2.value()->getMemoryAs<const char>(),
                           data1.size());
  EXPECT_EQ(replacedData, data1);
}

CO_TEST_F(RAMCacheComponentTest, FindDescriptorReturnsValue) {
  const std::string key = "descriptor_key";
  const std::string data = "descriptor_value";
  const uint32_t now = facebook::cachelib::util::getCurrentTimeSec();

  auto handle =
      CO_ASSERT_OK(co_await cache_->allocate(key, data.size(), now, 3600));
  std::memcpy(handle.mutableData(), data.data(), data.size());
  EXPECT_OK(co_await cache_->insert(std::move(handle).release()));

  {
    auto descriptor = CO_ASSERT_OK(co_await ramCache().find(key));
    CO_ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->size(), data.size());
    EXPECT_EQ(std::string(static_cast<const char*>(descriptor->data()),
                          descriptor->size()),
              data);
  }

  checkNoOutstandingRefs({key});
}

// ============================================================================
// iterator() Tests
// ============================================================================

CO_TEST_F(RAMCacheComponentTest, IteratorReleasesRefcounts) {
  const std::vector<std::string> keys = {"iter_ref_1", "iter_ref_2",
                                         "iter_ref_3"};
  const uint32_t now = facebook::cachelib::util::getCurrentTimeSec();

  for (const auto& key : keys) {
    auto handle = CO_ASSERT_OK(co_await cache_->allocate(key, 100, now, 3600));
    EXPECT_OK(co_await cache_->insert(std::move(handle).release()));
  }

  // Iterate and consume all descriptors
  {
    auto gen = cache_->iterator();
    while (auto item = co_await gen.next()) {
      // consume and discard
    }
  }

  checkNoOutstandingRefs(keys);
}

CO_TEST_F(RAMCacheComponentTest, ActiveHandleAccounting) {
  const uint32_t now = facebook::cachelib::util::getCurrentTimeSec();
  auto& allocator = ramCache().get();

  constexpr int kNumItems = 3;
  for (int i = 0; i < kNumItems; ++i) {
    auto key = "handle_count_" + std::to_string(i);
    auto handle = CO_ASSERT_OK(co_await cache_->allocate(key, 100, now, 3600));
    EXPECT_OK(co_await cache_->insert(std::move(handle).release()));
  }

  CO_ASSERT_EQ(allocator.getHandleCountForThread(), 0);

  {
    std::vector<ReadDescriptor> descriptors;
    for (int i = 0; i < kNumItems; ++i) {
      auto key = "handle_count_" + std::to_string(i);
      auto result = CO_ASSERT_OK(co_await cache_->find(key));
      CO_ASSERT_TRUE(result.has_value());
      descriptors.push_back(std::move(result).value());
    }
    EXPECT_EQ(allocator.getHandleCountForThread(), kNumItems);

    for (int i = kNumItems; i > 0; --i) {
      descriptors.pop_back();
      EXPECT_EQ(allocator.getHandleCountForThread(), i - 1);
    }
  }
}

CO_TEST_F(RAMCacheComponentTest, IteratorEarlyTerminationReleasesRefcounts) {
  constexpr int kNumItems = 10;
  std::vector<std::string> keys;
  const uint32_t now = facebook::cachelib::util::getCurrentTimeSec();

  for (int i = 0; i < kNumItems; ++i) {
    auto& key = keys.emplace_back("early_ref_" + std::to_string(i));
    auto handle = CO_ASSERT_OK(co_await cache_->allocate(key, 100, now, 3600));
    EXPECT_OK(co_await cache_->insert(std::move(handle).release()));
  }

  // Iterate but break early after 3 items
  {
    auto gen = cache_->iterator();
    int count = 0;
    while (auto item = co_await gen.next()) {
      if (++count >= 3) {
        break;
      }
    }
  }

  checkNoOutstandingRefs(keys);
}

CO_TEST(RAMCacheComponentEvictionTest, ReportsCapacityEviction) {
  // Capacity eviction is synchronous in this configuration, so the callback
  // and allocation loop run on the test thread.
  std::optional<DetachedItem> evicted;
  auto cache =
      std::make_unique<RAMCacheComponent>(ASSERT_OK(createSmallRAMCache(
          [&](const CacheItem& item) { evicted.emplace(item); })));

  const auto creationTime = facebook::cachelib::util::getCurrentTimeSec();
  constexpr uint32_t kTtlSecs{3600};
  const std::string value(kEvictionValueSize, 'x');
  const auto maxItems =
      facebook::cachelib::Slab::kSize / kEvictionAllocSize + 2;
  for (size_t i = 0; !evicted.has_value() && i < maxItems; ++i) {
    auto key = "eviction_key_" + std::to_string(i);
    auto allocated = CO_ASSERT_OK(
        co_await cache->allocate(key, value.size(), creationTime, kTtlSecs));
    std::memcpy(allocated.mutableData(), value.data(), value.size());
    CO_ASSERT_OK(co_await cache->insert(std::move(allocated).release()));
  }

  CO_ASSERT_TRUE(evicted.has_value());
  EXPECT_EQ(evicted->getCreationTime(), creationTime);
  EXPECT_EQ(evicted->getExpiryTime(), creationTime + kTtlSecs);
  EXPECT_EQ(evicted->getMemorySize(), value.size());
  EXPECT_EQ(std::string(static_cast<const char*>(evicted->getMemory()),
                        evicted->getMemorySize()),
            value);
  EXPECT_OK(cache->shutdown());
}

CO_TEST(RAMCacheComponentEvictionTest, IgnoresExpiredCapacityEviction) {
  std::atomic<bool> expiredItemEvicted{false};
  std::atomic<bool> expiredItemReported{false};
  auto cache =
      std::make_unique<RAMCacheComponent>(ASSERT_OK(createSmallRAMCache(
          [&expiredItemReported](const CacheItem& item) {
            if (item.getKey() == Key{"expired"}) {
              expiredItemReported = true;
            }
          },
          [&expiredItemEvicted](
              const facebook::cachelib::LruAllocator::DestructorData& data) {
            if (data.context ==
                    facebook::cachelib::DestructorContext::kEvictedFromRAM &&
                data.item.getKey() == Key{"expired"}) {
              expiredItemEvicted = true;
            }
          })));

  const auto now = facebook::cachelib::util::getCurrentTimeSec();
  const std::string value(kEvictionValueSize, 'x');
  auto expired = CO_ASSERT_OK(
      co_await cache->allocate("expired", value.size(), now - 2, 1));
  CO_ASSERT_OK(co_await cache->insert(std::move(expired).release()));

  const auto maxItems =
      facebook::cachelib::Slab::kSize / kEvictionAllocSize + 2;
  for (size_t i = 0; !expiredItemEvicted.load() && i < maxItems; ++i) {
    auto allocated = CO_ASSERT_OK(co_await cache->allocate(
        "live_" + std::to_string(i), value.size(), now, 3600));
    CO_ASSERT_OK(co_await cache->insert(std::move(allocated).release()));
  }

  CO_ASSERT_TRUE(expiredItemEvicted.load());
  EXPECT_FALSE(expiredItemReported.load());
  EXPECT_OK(cache->shutdown());
}

CO_TEST(RAMCacheComponentEvictionTest, IgnoresExplicitRemoval) {
  std::atomic<size_t> evictionCount{0};
  std::atomic<size_t> destructorCount{0};
  auto cache =
      std::make_unique<RAMCacheComponent>(ASSERT_OK(createSmallRAMCache(
          [&evictionCount](const CacheItem&) { ++evictionCount; },
          [&destructorCount](const auto&) { ++destructorCount; })));

  auto allocated = CO_ASSERT_OK(co_await cache->allocate(
      "removed", 16, facebook::cachelib::util::getCurrentTimeSec(), 0));
  CO_ASSERT_OK(co_await cache->insert(std::move(allocated).release()));
  CO_ASSERT_TRUE(CO_ASSERT_OK(co_await cache->remove("removed")));

  EXPECT_EQ(evictionCount.load(), 0);
  EXPECT_EQ(destructorCount.load(), 1);
  EXPECT_OK(cache->shutdown());
}

class EvictionPause {
 public:
  void pause() {
    std::unique_lock lock{mutex_};
    entered_ = true;
    cv_.notify_all();
    EXPECT_TRUE(cv_.wait_for(lock, std::chrono::seconds(10),
                             [&] { return released_; }));
  }

  bool waitUntilEntered() {
    std::unique_lock lock{mutex_};
    return cv_.wait_for(lock, std::chrono::seconds(5),
                        [&] { return entered_; });
  }

  void release() {
    std::lock_guard lock{mutex_};
    released_ = true;
    cv_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool entered_{false};
  bool released_{false};
};

enum class EvictionTrigger { Capacity, SlabRelease };

class RAMCacheComponentAdmissionTest
    : public ::testing::TestWithParam<EvictionTrigger> {
 protected:
  static void put(RAMCacheComponent& cache,
                  const std::string& key,
                  const std::string& value,
                  uint32_t creationTime,
                  uint32_t ttlSecs = 3600) {
    auto allocated = ASSERT_OK(folly::coro::blockingWait(
        cache.allocate(key, value.size(), creationTime, ttlSecs)));
    std::memcpy(allocated.mutableData(), value.data(), value.size());
    EXPECT_OK(folly::coro::blockingWait(
        cache.insert(std::move(allocated).release())));
  }

  static void fill(RAMCacheComponent& cache, uint32_t creationTime) {
    put(cache, "victim", std::string(kEvictionValueSize, 'v'), creationTime);
    constexpr auto capacity =
        facebook::cachelib::Slab::kSize / kEvictionAllocSize;
    for (size_t i = 1; i < capacity; ++i) {
      put(cache, "resident_" + std::to_string(i),
          std::string(kEvictionValueSize, 'r'), creationTime);
    }
  }

  void evict(RAMCacheComponent& cache) const {
    if (GetParam() == EvictionTrigger::Capacity) {
      put(cache, "pressure", std::string(kEvictionValueSize, 'p'),
          facebook::cachelib::util::getCurrentTimeSec());
    } else {
      auto& allocator = cache.get();
      const auto poolId = *allocator.getPoolIds().begin();
      const auto classId =
          allocator.getPool(poolId).getAllocationClassId(kEvictionAllocSize);
      const void* hint = nullptr;
      {
        auto victim = allocator.find("victim");
        ASSERT_TRUE(victim);
        hint = victim.get();
      }
      allocator.releaseSlab(poolId, classId,
                            facebook::cachelib::SlabReleaseMode::kRebalance,
                            hint);
    }
  }
};

TEST_P(RAMCacheComponentAdmissionTest,
       CompletionReleasesAllocatorLocksAndKeepsVictimAlive) {
  EvictionPause copying;
  std::optional<DetachedItem> copied;
  const size_t poolSlabs = GetParam() == EvictionTrigger::SlabRelease ? 2 : 1;
  auto cache = ASSERT_OK(createSmallRAMCache(
      [&](const CacheItem& item) {
        if (item.getKey().str() == "victim") {
          copying.pause();
          copied.emplace(item);
        }
      },
      {}, {}, {}, {}, poolSlabs));
  const auto creationTime = facebook::cachelib::util::getCurrentTimeSec();
  fill(cache, creationTime);
  if (GetParam() == EvictionTrigger::SlabRelease) {
    // Leave one allocation available outside the slab being released.
    constexpr auto capacity =
        facebook::cachelib::Slab::kSize / kEvictionAllocSize;
    for (size_t i = 0; i + 1 < capacity; ++i) {
      put(cache, "spare_" + std::to_string(i),
          std::string(kEvictionValueSize, 's'), creationTime);
    }
  }

  auto eviction = std::async(std::launch::async, [&] { evict(cache); });
  const bool paused = copying.waitUntilEntered();
  std::future<Result<std::optional<ReadDescriptor>>> lookup;
  std::future<void> pressure;
  bool lookupCompleted = false;
  bool pressureCompleted = false;
  if (paused) {
    // The victim's own key necessarily takes the same access-container lock.
    lookup = std::async(std::launch::async, [&] {
      return folly::coro::blockingWait(cache.find("victim"));
    });
    lookupCompleted =
        lookup.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    pressure = std::async(std::launch::async, [&] {
      put(cache, "concurrent_pressure", std::string(kEvictionValueSize, 'x'),
          creationTime);
    });
    pressureCompleted =
        pressure.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
  }
  copying.release();
  eviction.get();
  if (pressure.valid()) {
    pressure.get();
  }
  ASSERT_TRUE(paused);
  EXPECT_TRUE(lookupCompleted);
  EXPECT_FALSE(ASSERT_OK(lookup.get()).has_value());
  EXPECT_TRUE(pressureCompleted);
  ASSERT_TRUE(copied.has_value());
  EXPECT_EQ(copied->getKey().str(), "victim");
  EXPECT_EQ(copied->getCreationTime(), creationTime);
  EXPECT_EQ(copied->getExpiryTime(), creationTime + 3600);
  EXPECT_EQ(std::string(static_cast<const char*>(copied->getMemory()),
                        copied->getMemorySize()),
            std::string(kEvictionValueSize, 'v'));
  EXPECT_OK(cache.shutdown());
}

INSTANTIATE_TEST_SUITE_P(
    EvictionPaths,
    RAMCacheComponentAdmissionTest,
    ::testing::Values(EvictionTrigger::Capacity, EvictionTrigger::SlabRelease),
    [](const ::testing::TestParamInfo<EvictionTrigger>& info) {
      return info.param == EvictionTrigger::Capacity ? "Capacity"
                                                     : "SlabRelease";
    });

CO_TEST(RAMCacheComponentEvictionTest, PreservesConfiguredPreRemoveCallback) {
  std::vector<std::string> events;
  auto cache =
      std::make_unique<RAMCacheComponent>(ASSERT_OK(createSmallRAMCache(
          [&events](const CacheItem& item) {
            events.push_back("report " + item.getKey().str());
          },
          {}, {},
          [&events](facebook::cachelib::RemoveContext context,
                    const facebook::cachelib::LruAllocator::Item& item) {
            const auto* name =
                context == facebook::cachelib::RemoveContext::kEviction
                    ? "evict"
                    : "remove";
            events.push_back(std::string(name) + " " + item.getKey().str());
          })));

  auto removed = CO_ASSERT_OK(co_await cache->allocate("removed", 16, 0, 0));
  CO_ASSERT_OK(co_await cache->insert(std::move(removed).release()));
  CO_ASSERT_TRUE(CO_ASSERT_OK(co_await cache->remove("removed")));
  CO_ASSERT_EQ(events, std::vector<std::string>{"remove removed"});

  const std::string value(kEvictionValueSize, 'x');
  const auto maxItems =
      facebook::cachelib::Slab::kSize / kEvictionAllocSize + 2;
  for (size_t i = 0; events.size() == 1 && i < maxItems; ++i) {
    auto allocated = CO_ASSERT_OK(co_await cache->allocate(
        "key_" + std::to_string(i), value.size(), 0, 0));
    CO_ASSERT_OK(co_await cache->insert(std::move(allocated).release()));
  }

  const std::vector<std::string> expected{"remove removed", "evict key_0",
                                          "report key_0"};
  EXPECT_EQ(events, expected);
  EXPECT_OK(cache->shutdown());
}

TEST(RAMCacheComponentEvictionTest, AcceptsAllocatorRemoveCallback) {
  auto cache = ASSERT_OK(createSmallRAMCache(
      [](const CacheItem&) {}, {},
      [](const facebook::cachelib::LruAllocator::RemoveCbData&) {}));
  EXPECT_OK(cache.shutdown());
}

} // namespace
