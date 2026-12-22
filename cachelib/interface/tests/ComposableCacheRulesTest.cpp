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

#include <folly/ScopeGuard.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/interface/Cache.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/components/RAMCacheComponent.h"
#include "cachelib/interface/tests/Utils.h"

using namespace facebook::cachelib::interface;

namespace {

constexpr auto kKey = "versioned-key";
constexpr uint32_t kAllocationSize = 64 * 1024;
constexpr uint32_t kValueSize = 60 * 1024;
constexpr size_t kIngressItems =
    facebook::cachelib::Slab::kSize / kAllocationSize;

std::string payload(uint64_t version) {
  std::string value(kValueSize, static_cast<char>('a' + version));
  std::memcpy(value.data(), &version, sizeof(version));
  return value;
}

uint64_t versionOf(const void* data) {
  uint64_t version;
  std::memcpy(&version, data, sizeof(version));
  return version;
}

std::string valueOf(const ReadHandle& handle) {
  return {handle->getMemoryAs<const char>(), handle->getMemorySize()};
}

class Pause {
 public:
  folly::coro::movable_task<void> wait() {
    if (!entered_.exchange(true)) {
      started_.post();
    }
    co_await released_;
  }

  bool waitUntilStarted() {
    return started_.try_wait_for(std::chrono::seconds(10));
  }
  bool started() const { return entered_.load(); }
  void release() { released_.post(); }

 private:
  std::atomic<bool> entered_{false};
  folly::Baton<> started_;
  folly::coro::Baton released_;
};

// Records only the versioned key. Gates exclude concurrent changes to that key
// while a component records the completion of a real index operation.
class PublicationHistory {
 public:
  void publish(size_t tier, uint64_t version) {
    std::lock_guard lock(mutex_);
    if (findable_ & (1U << (1 - tier))) {
      ++overlaps_;
    }
    findable_ |= 1U << tier;
    events_.push_back("publish:" + std::to_string(tier) + ":" +
                      std::to_string(version));
  }

  void hide(size_t tier, uint64_t version) {
    std::lock_guard lock(mutex_);
    findable_ &= ~(1U << tier);
    events_.push_back("hide:" + std::to_string(tier) + ":" +
                      std::to_string(version));
  }

  size_t overlaps() const {
    std::lock_guard lock(mutex_);
    return overlaps_;
  }

  std::vector<std::string> events() const {
    std::lock_guard lock(mutex_);
    return events_;
  }

 private:
  mutable std::mutex mutex_;
  unsigned findable_{0};
  size_t overlaps_{0};
  std::vector<std::string> events_;
};

class ObservedRAM final : public RAMCacheComponent {
 public:
  using RAMCacheComponent::remove;

  ObservedRAM(RAMCacheComponent&& component,
              size_t tier,
              PublicationHistory& history)
      : RAMCacheComponent(std::move(component)),
        tier_(tier),
        history_(history) {}

  folly::coro::movable_task<Result<AllocatedDescriptor>> allocate(
      Key key, uint32_t size, uint32_t created, uint32_t ttl) override {
    if (key.str() == kKey && failAllocation.load()) {
      co_return makeError(Error::Code::NO_SPACE,
                          "injected ingress allocation failure");
    }
    co_return co_await RAMCacheComponent::allocate(key, size, created, ttl);
  }

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&& handle) override {
    const bool tracked = handle->getKey().str() == kKey;
    const auto version = tracked ? versionOf(handle->getMemory()) : 0;
    if (tracked) {
      if (auto* pause = nextPublication.exchange(nullptr)) {
        co_await pause->wait();
      }
    }
    if (tracked && failInsertion.load()) {
      co_return makeError(Error::Code::INSERT_FAILED,
                          "injected ingress insertion failure");
    }
    auto result = co_await RAMCacheComponent::insert(std::move(handle));
    if (tracked && result.hasValue()) {
      history_.publish(tier_, version);
      if (!hasPublished_.exchange(true)) {
        published_.post();
      }
    }
    co_return result;
  }

  folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
  insertOrReplace(AllocatedHandle&& handle) override {
    const bool tracked = handle->getKey().str() == kKey;
    const auto version = tracked ? versionOf(handle->getMemory()) : 0;
    auto result =
        co_await RAMCacheComponent::insertOrReplace(std::move(handle));
    if (tracked && result.hasValue()) {
      history_.publish(tier_, version);
      if (!hasPublished_.exchange(true)) {
        published_.post();
      }
    }
    co_return result;
  }

  folly::coro::movable_task<Result<bool>> remove(ReadHandle&& handle) override {
    const bool tracked = handle->getKey().str() == kKey;
    const auto version = tracked ? versionOf(handle->getMemory()) : 0;
    auto result = co_await RAMCacheComponent::remove(std::move(handle));
    if (tracked && result.hasValue() && result.value()) {
      history_.hide(tier_, version);
    }
    co_return result;
  }

  folly::coro::movable_task<Result<bool>> remove(Key key) override {
    std::optional<uint64_t> version;
    if (key.str() == kKey) {
      auto found = co_await RAMCacheComponent::find(key);
      if (found.hasValue() && found->has_value()) {
        version = versionOf(found->value().data());
      }
    }
    auto result = co_await RAMCacheComponent::remove(key);
    if (version && result.hasValue() && result.value()) {
      history_.hide(tier_, *version);
    }
    co_return result;
  }

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    auto result = co_await RAMCacheComponent::find(key);
    if (key.str() == kKey) {
      if (auto* pause = nextLookup.exchange(nullptr)) {
        co_await pause->wait();
      }
    }
    co_return result;
  }

  folly::coro::movable_task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override {
    ++writeLookups;
    co_return co_await RAMCacheComponent::findToWrite(key);
  }

  bool waitUntilPublished() {
    return published_.try_wait_for(std::chrono::seconds(10));
  }

  std::atomic<bool> failAllocation{false};
  std::atomic<bool> failInsertion{false};
  std::atomic<Pause*> nextPublication{nullptr};
  std::atomic<Pause*> nextLookup{nullptr};
  std::atomic<size_t> writeLookups{0};

 private:
  const size_t tier_;
  PublicationHistory& history_;
  std::atomic<bool> hasPublished_{false};
  folly::Baton<> published_;
};

std::unique_ptr<ObservedRAM> makeRAM(size_t tier, PublicationHistory& history) {
  const auto name = "rules-tier-" + std::to_string(tier);
  facebook::cachelib::LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize(2 * facebook::cachelib::Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;
  auto component = ASSERT_OK(RAMCacheComponent::create(
      std::move(config),
      RAMCacheComponent::PoolConfig{
          .name_ = name,
          .size_ = facebook::cachelib::Slab::kSize,
          .allocSizes_ = std::set<uint32_t>{kAllocationSize},
          .mmConfig_ = {},
          .ensureProvisionable_ = true,
      },
      RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery(),
      RAMCacheComponent::LatencySamplingConfig{},
      [&history, tier](const CacheItem& item) {
        if (item.getKey().str() == kKey) {
          history.hide(tier, versionOf(item.getMemory()));
        }
      }));
  return std::make_unique<ObservedRAM>(std::move(component), tier, history);
}

class GatedConnector final : public Connector {
 public:
  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    if (source.key().str() == kKey) {
      trackedCopies.fetch_add(1);
      if (!source.isHandleBacked()) {
        co_await eviction.wait();
      } else {
        co_await promotion.wait();
        if (throwPromotion.load()) {
          throw std::runtime_error("injected promotion copy exception");
        }
        if (failPromotion.load()) {
          co_return makeError(Error::Code::INVALID_ARGUMENTS,
                              "injected promotion copy failure");
        }
      }
    }
    co_return co_await memcpy_.transfer(std::move(source),
                                        std::move(destination));
  }

  Pause eviction;
  Pause promotion;
  std::atomic<size_t> trackedCopies{0};
  std::atomic<bool> failPromotion{false};
  std::atomic<bool> throwPromotion{false};

 private:
  MemcpyConnector memcpy_;
};

template <typename Predicate>
bool driveUntil(folly::ManualExecutor& executor, Predicate done) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!done() && std::chrono::steady_clock::now() < deadline) {
    executor.run();
    std::this_thread::yield();
  }
  return done();
}

class ComposableCacheRulesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto ingress = makeRAM(0, history_);
    auto lower = makeRAM(1, history_);
    ingress_ = ingress.get();
    lower_ = lower.get();
    std::vector<std::unique_ptr<CacheComponent>> components;
    components.push_back(std::move(ingress));
    components.push_back(std::move(lower));
    auto connector = std::make_unique<GatedConnector>();
    connector_ = connector.get();
    cache_ =
        std::make_unique<Cache>(std::move(components), std::move(connector));
  }

  void TearDown() override {
    connector_->eviction.release();
    connector_->promotion.release();
    publication_.release();
    cache_->drainTransfers();
    const auto ingress = indexed(*ingress_);
    const auto lower = indexed(*lower_);
    EXPECT_FALSE(ingress && lower);
    EXPECT_EQ(cache_->getCompositionStats().nonIngressHandles, 0);
    EXPECT_OK(cache_->shutdown());
  }

  AllocatedHandle allocate(const std::string& key, uint64_t version) {
    auto value = payload(version);
    auto handle = ASSERT_OK(
        folly::coro::blockingWait(cache_->allocate(key, value.size(), 100, 0)));
    std::memcpy(handle->getMemory(), value.data(), value.size());
    return handle;
  }

  UnitResult put(const std::string& key, uint64_t version) {
    auto handle = allocate(key, version);
    return folly::coro::blockingWait(cache_->insert(std::move(handle)));
  }

  bool fillIngress() {
    for (size_t i = 0; i < kIngressItems; ++i) {
      if (!put("filler-" + std::to_string(i), 0).hasValue()) {
        return false;
      }
    }
    return connector_->eviction.waitUntilStarted();
  }

  bool evict() { return put(kKey, 1).hasValue() && fillIngress(); }

  bool moveToLower() {
    if (!evict()) {
      return false;
    }
    connector_->eviction.release();
    if (!lower_->waitUntilPublished()) {
      return false;
    }
    cache_->drainTransfers();
    return true;
  }

  std::optional<ReadDescriptor> indexed(ObservedRAM& component) {
    return ASSERT_OK(
        folly::coro::blockingWait(component.RAMCacheComponent::find(kKey)));
  }

  void expectValue(ObservedRAM& component, std::optional<uint64_t> version) {
    auto found = indexed(component);
    ASSERT_EQ(found.has_value(), version.has_value());
    if (version) {
      EXPECT_EQ(
          std::string(static_cast<const char*>(found->data()), found->size()),
          payload(*version));
    }
  }

  void expectIngress(const ReadHandle& handle, uint64_t version) {
    auto found = indexed(*ingress_);
    ASSERT_TRUE(found);
    EXPECT_EQ(handle->getMemory(), found->data());
    EXPECT_EQ(valueOf(handle), payload(version));
  }

  PublicationHistory history_;
  ObservedRAM* ingress_{nullptr};
  ObservedRAM* lower_{nullptr};
  GatedConnector* connector_{nullptr};
  std::unique_ptr<Cache> cache_;
  Pause publication_;
};

TEST_F(ComposableCacheRulesTest,
       InsertWaitsForEvictionAndPreservesExistingItem) {
  ASSERT_TRUE(evict());
  auto candidate = allocate(kKey, 2);
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->eviction.release(); };
  auto insertion = folly::coro::co_withExecutor(
                       &executor, cache_->insert(std::move(candidate)))
                       .start();
  executor.drain();
  EXPECT_FALSE(insertion.isReady());
  expectValue(*ingress_, std::nullopt);
  expectValue(*lower_, std::nullopt);
  EXPECT_EQ(cache_->getCompositionStats().mutationTransferCancellations, 0);

  connector_->eviction.release();
  ASSERT_TRUE(driveUntil(executor, [&] { return insertion.isReady(); }));
  auto inserted = std::move(insertion).get();
  ASSERT_TRUE(inserted.hasError());
  EXPECT_EQ(inserted.error().code_, Error::Code::ALREADY_INSERTED);
  expectValue(*ingress_, std::nullopt);
  expectValue(*lower_, 1);
  EXPECT_EQ(connector_->trackedCopies.load(), 1);
  const auto stats = cache_->getCompositionStats();
  EXPECT_GE(stats.evictionsPublished, 1);
  EXPECT_EQ(stats.evictionsCancelled, 0);
  EXPECT_EQ(stats.mutationTransferCancellations, 0);
}

TEST_F(ComposableCacheRulesTest, StaleHandleRemovalWaitsForNewerEviction) {
  ASSERT_TRUE(put(kKey, 1).hasValue());
  auto stale = ASSERT_OK(folly::coro::blockingWait(cache_->find(kKey)));
  ASSERT_TRUE(stale);
  auto replacement = allocate(kKey, 2);
  {
    auto replaced = folly::coro::blockingWait(
        cache_->insertOrReplace(std::move(replacement)));
    ASSERT_TRUE(replaced.hasValue());
  }
  ASSERT_TRUE(fillIngress());

  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->eviction.release(); };
  auto removal =
      folly::coro::co_withExecutor(&executor, cache_->remove(std::move(*stale)))
          .start();
  executor.drain();
  EXPECT_FALSE(removal.isReady());
  EXPECT_EQ(cache_->getCompositionStats().mutationTransferCancellations, 0);

  connector_->eviction.release();
  ASSERT_TRUE(driveUntil(executor, [&] { return removal.isReady(); }));
  EXPECT_FALSE(ASSERT_OK(std::move(removal).get()));
  expectValue(*ingress_, std::nullopt);
  expectValue(*lower_, 2);
}

TEST_F(ComposableCacheRulesTest, WritableLookupWaitsForNewerEviction) {
  ASSERT_TRUE(put(kKey, 1).hasValue());
  Pause firstRead;
  folly::ManualExecutor executor;
  SCOPE_EXIT {
    firstRead.release();
    connector_->eviction.release();
    connector_->promotion.release();
  };
  ingress_->nextLookup = &firstRead;
  auto writable =
      folly::coro::co_withExecutor(&executor, cache_->findToWrite(kKey))
          .start();
  executor.drain();
  ASSERT_TRUE(firstRead.started());
  {
    auto replacement = allocate(kKey, 2);
    auto replaced = folly::coro::blockingWait(
        cache_->insertOrReplace(std::move(replacement)));
    ASSERT_TRUE(replaced.hasValue());
  }
  ASSERT_TRUE(fillIngress());
  firstRead.release();
  executor.drain();
  EXPECT_FALSE(writable.isReady());
  EXPECT_EQ(cache_->getCompositionStats().mutationTransferCancellations, 0);

  connector_->eviction.release();
  connector_->promotion.release();
  ASSERT_TRUE(driveUntil(executor, [&] { return writable.isReady(); }));
  auto handle = ASSERT_OK(std::move(writable).get());
  ASSERT_TRUE(handle);
  auto current = indexed(*ingress_);
  ASSERT_TRUE(current);
  EXPECT_EQ((*handle)->getMemory(), current->data());
  expectValue(*ingress_, 2);
  expectValue(*lower_, std::nullopt);
}

CO_TEST(ComposableCacheRulesControl, HistoryDetectsDuplicateLeftInBothTiers) {
  PublicationHistory history;
  auto ingress = makeRAM(0, history);
  auto lower = makeRAM(1, history);
  auto* lowerComponent = lower.get();
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.reserve(2);
  components.push_back(std::move(ingress));
  components.push_back(std::move(lower));
  Cache cache(std::move(components));
  const auto value = payload(1);
  auto source =
      CO_ASSERT_OK(co_await cache.allocate(kKey, value.size(), 100, 0));
  std::memcpy(source->getMemory(), value.data(), value.size());
  CO_ASSERT_TRUE((co_await cache.insert(std::move(source))).hasValue());

  // Bypass the framework to leave the key indexed in both tiers.
  auto destination = CO_ASSERT_OK(
      co_await lowerComponent->allocate(kKey, value.size(), 100, 0));
  std::memcpy(destination.mutableData(), value.data(), value.size());
  CO_ASSERT_TRUE(
      (co_await lowerComponent->insert(std::move(destination).release()))
          .hasValue());
  auto upper = CO_ASSERT_OK(co_await cache.find(kKey));
  auto lowerCopy = CO_ASSERT_OK(co_await lowerComponent->find(kKey));
  EXPECT_TRUE(upper.has_value());
  EXPECT_TRUE(lowerCopy.has_value());
  EXPECT_EQ(history.overlaps(), 1);
  EXPECT_EQ(history.events(),
            (std::vector<std::string>{"publish:0:1", "publish:1:1"}));
}

TEST_F(ComposableCacheRulesTest, LiveEvictionWaitersShareOneIngressPromotion) {
  ASSERT_TRUE(evict());
  expectValue(*ingress_, std::nullopt);
  expectValue(*lower_, std::nullopt);

  folly::ManualExecutor executor;
  SCOPE_EXIT {
    connector_->eviction.release();
    connector_->promotion.release();
    publication_.release();
  };
  auto lookup = [&] {
    return folly::coro::co_withExecutor(&executor, cache_->find(kKey)).start();
  };
  std::vector<decltype(lookup())> readers;
  constexpr size_t kReaders = 16;
  readers.reserve(kReaders + 1);
  for (size_t i = 0; i < kReaders; ++i) {
    readers.push_back(lookup());
  }
  executor.drain();
  for (const auto& reader : readers) {
    EXPECT_FALSE(reader.isReady());
  }
  auto waiting = cache_->getCompositionStats();
  EXPECT_EQ(waiting.lookupOwners, 1);
  EXPECT_EQ(waiting.lookupJoiners, kReaders - 1);
  EXPECT_GE(waiting.lookupTransferWaits, 1);
  EXPECT_EQ(waiting.mutationTransferCancellations, 0);
  EXPECT_EQ(waiting.evictionsCancelled, 0);
  EXPECT_EQ(waiting.promotionsStarted, 0);

  connector_->eviction.release();
  ASSERT_TRUE(
      driveUntil(executor, [&] { return connector_->promotion.started(); }));
  expectValue(*lower_, 1);
  expectValue(*ingress_, std::nullopt);
  EXPECT_EQ(connector_->trackedCopies.load(), 2);

  ingress_->nextPublication = &publication_;
  connector_->promotion.release();
  ASSERT_TRUE(driveUntil(executor, [&] { return publication_.started(); }));
  // The current contract retains the lower item until ingress insertion
  // succeeds, so an insertion failure cannot lose the item.
  expectValue(*lower_, 1);
  expectValue(*ingress_, std::nullopt);
  readers.push_back(lookup());
  executor.drain();
  for (const auto& reader : readers) {
    EXPECT_FALSE(reader.isReady());
  }
  publication_.release();

  for (auto& reader : readers) {
    ASSERT_TRUE(driveUntil(executor, [&] { return reader.isReady(); }));
  }
  std::vector<ReadHandle> handles;
  handles.reserve(readers.size());
  for (auto& reader : readers) {
    auto found = ASSERT_OK(std::move(reader).get());
    ASSERT_TRUE(found);
    expectIngress(*found, 1);
    handles.push_back(std::move(*found));
  }
  for (const auto& handle : handles) {
    EXPECT_EQ(handle.get(), handles.front().get());
  }
  const std::vector<std::string> expected{
      "publish:0:1", "hide:0:1", "publish:1:1", "publish:0:1", "hide:1:1"};
  EXPECT_EQ(history_.events(), expected);
  auto stats = cache_->getCompositionStats();
  EXPECT_GE(stats.evictionsPublished, 1);
  EXPECT_EQ(stats.promotionsStarted, 1);
  EXPECT_EQ(stats.promotionsPrepared, 1);
  EXPECT_EQ(stats.promotionsPublished, 1);
  EXPECT_EQ(stats.promotionBytes, kValueSize);
  EXPECT_EQ(stats.readIngressHandles, kReaders + 1);
  EXPECT_EQ(stats.lookupJoiners, kReaders);
  EXPECT_EQ(stats.mutationTransferCancellations, 0);
  expectValue(*lower_, std::nullopt);
}

TEST_F(ComposableCacheRulesTest, WritableLowerHitReturnsIngressAllocation) {
  ASSERT_TRUE(moveToLower());
  connector_->promotion.release();
  {
    auto writable =
        ASSERT_OK(folly::coro::blockingWait(cache_->findToWrite(kKey)));
    ASSERT_TRUE(writable);
    auto found = indexed(*ingress_);
    ASSERT_TRUE(found);
    EXPECT_EQ((*writable)->getMemory(), found->data());
    const auto updated = payload(2);
    std::memcpy((*writable)->getMemory(), updated.data(), updated.size());
    writable->markDirty();
  }
  expectValue(*ingress_, 2);
  expectValue(*lower_, std::nullopt);
  EXPECT_EQ(lower_->writeLookups.load(), 0);
  EXPECT_EQ(ingress_->writeLookups.load(), 1);
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.promotionsPublished, 1);
  EXPECT_EQ(stats.writeIngressHandles, 1);
}

class FailedPromotionRulesTest : public ComposableCacheRulesTest,
                                 public ::testing::WithParamInterface<int> {};

TEST_P(FailedPromotionRulesTest, FailurePreservesLowerSourceForReadAndWrite) {
  ASSERT_TRUE(moveToLower());
  auto original = indexed(*lower_);
  ASSERT_TRUE(original);
  ingress_->failAllocation = GetParam() == 0;
  connector_->failPromotion = GetParam() == 1;
  connector_->throwPromotion = GetParam() == 2;
  ingress_->failInsertion = GetParam() == 3;
  connector_->promotion.release();

  auto read = folly::coro::blockingWait(cache_->find(kKey));
  ASSERT_TRUE(read.hasError());
  auto write = folly::coro::blockingWait(cache_->findToWrite(kKey));
  ASSERT_TRUE(write.hasError());
  constexpr Error::Code codes[]{
      Error::Code::NO_SPACE, Error::Code::INVALID_ARGUMENTS,
      Error::Code::FIND_FAILED, Error::Code::INSERT_FAILED};
  EXPECT_EQ(read.error().code_, codes[GetParam()]);
  EXPECT_EQ(write.error().code_, codes[GetParam()]);
  auto retained = indexed(*lower_);
  ASSERT_TRUE(retained);
  EXPECT_EQ(retained->data(), original->data());
  expectValue(*lower_, 1);
  expectValue(*ingress_, std::nullopt);
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.promotionsFailed, 2);
  EXPECT_EQ(stats.promotionsPublished, 0);
  EXPECT_EQ(stats.readIngressHandles, 0);
  EXPECT_EQ(stats.writeIngressHandles, 0);
}

constexpr const char* kPromotionFaultNames[]{"Allocation", "Copy",
                                             "CopyException", "Insertion"};

INSTANTIATE_TEST_SUITE_P(PromotionFailures,
                         FailedPromotionRulesTest,
                         ::testing::Values(0, 1, 2, 3),
                         [](const ::testing::TestParamInfo<int>& info) {
                           return kPromotionFaultNames[info.param];
                         });

class MutationRulesTest : public ComposableCacheRulesTest,
                          public ::testing::WithParamInterface<int> {};

TEST_P(MutationRulesTest, ConflictingOlderWorkCannotPublishStaleVersion) {
  const bool duringPromotion = GetParam() & 1;
  const bool remove = GetParam() & 2;
  if (duringPromotion) {
    ASSERT_TRUE(moveToLower());
  } else {
    ASSERT_TRUE(evict());
  }
  auto replacement = allocate(kKey, 2);
  auto mutate = [&]() -> folly::coro::movable_task<UnitResult> {
    if (remove) {
      auto result = co_await cache_->remove(kKey);
      if (result.hasError()) {
        co_return folly::makeUnexpected(std::move(result).error());
      }
    } else {
      auto result = co_await cache_->insertOrReplace(std::move(replacement));
      if (result.hasError()) {
        co_return folly::makeUnexpected(std::move(result).error());
      }
    }
    co_return folly::unit;
  };
  folly::ManualExecutor executor;
  SCOPE_EXIT {
    connector_->eviction.release();
    connector_->promotion.release();
  };
  auto first =
      folly::coro::co_withExecutor(&executor, cache_->find(kKey)).start();
  executor.drain();
  if (duringPromotion) {
    ASSERT_TRUE(
        driveUntil(executor, [&] { return connector_->promotion.started(); }));
  }
  auto second =
      folly::coro::co_withExecutor(&executor, cache_->find(kKey)).start();
  auto mutation = folly::coro::co_withExecutor(&executor, mutate()).start();
  executor.drain();
  EXPECT_FALSE(first.isReady());
  EXPECT_FALSE(second.isReady());
  EXPECT_FALSE(mutation.isReady());
  auto paused = cache_->getCompositionStats();
  EXPECT_GE(paused.mutationWaits, 1);
  EXPECT_GE(paused.mutationTransferCancellations, 1);
  if (remove) {
    EXPECT_GE(paused.lookupInvalidations, 1);
  }

  connector_->eviction.release();
  connector_->promotion.release();
  ASSERT_TRUE(driveUntil(executor, [&] {
    return first.isReady() && second.isReady() && mutation.isReady();
  }));
  EXPECT_OK(std::move(mutation).get());
  for (auto* reader : {&first, &second}) {
    auto found = ASSERT_OK(std::move(*reader).get());
    if (remove) {
      EXPECT_FALSE(found);
    } else {
      ASSERT_TRUE(found);
      expectIngress(*found, 2);
    }
  }
  expectValue(*lower_, std::nullopt);
  expectValue(*ingress_, remove ? std::nullopt : std::optional<uint64_t>{2});
  auto current = ASSERT_OK(folly::coro::blockingWait(cache_->find(kKey)));
  if (remove) {
    EXPECT_FALSE(current);
  } else {
    ASSERT_TRUE(current);
    expectIngress(*current, 2);
  }
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.promotionsPublished, 0);
  if (duringPromotion) {
    EXPECT_GE(stats.promotionsSuperseded, 1);
  } else {
    EXPECT_GE(stats.evictionsCancelled, 1);
  }
  if (remove) {
    EXPECT_GE(stats.removeInvalidations, 1);
  }
}

INSTANTIATE_TEST_SUITE_P(Conflicts,
                         MutationRulesTest,
                         ::testing::Values(0, 1, 2, 3),
                         [](const ::testing::TestParamInfo<int>& info) {
                           return std::string(info.param & 2
                                                  ? "RemoveDuring"
                                                  : "ReplaceDuring") +
                                  (info.param & 1 ? "Promotion" : "Eviction");
                         });

} // namespace
