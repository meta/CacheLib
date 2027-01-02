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

#include <folly/coro/GtestHelpers.h>
#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/Cache.h"
#include "cachelib/interface/DetachedItem.h"
#include "cachelib/interface/components/RAMCacheComponent.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"
#include "cachelib/interface/tests/Utils.h"

using namespace ::testing;
using namespace facebook::cachelib;
using namespace facebook::cachelib::interface;
using namespace facebook::cachelib::interface::test;

namespace {

constexpr uint32_t kTtlSecs{3600};

class DetachedLookupRAM : public RAMCacheComponent {
 public:
  explicit DetachedLookupRAM(RAMCacheComponent&& component)
      : RAMCacheComponent(std::move(component)) {}

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    ++asyncFinds;
    if (key == Key{"error"}) {
      co_return makeError(Error::Code::FIND_FAILED, "injected lookup error");
    }
    auto result = co_await RAMCacheComponent::find(key);
    if (!result || !result->has_value()) {
      co_return result;
    }
    auto handle = std::move(**result).release();
    co_return ReadDescriptor(DetachedItem(*handle));
  }

  int asyncFinds{0};
};

class RejectingInsertRAM : public RAMCacheComponent {
 public:
  explicit RejectingInsertRAM(RAMCacheComponent&& component)
      : RAMCacheComponent(std::move(component)) {}

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&&) override {
    co_return makeError(Error::Code::INSERT_FAILED, "injected insert error");
  }
};

class ThrowingRemoveRAM : public RAMCacheComponent {
 public:
  explicit ThrowingRemoveRAM(RAMCacheComponent&& component)
      : RAMCacheComponent(std::move(component)) {}

  using RAMCacheComponent::remove;
  folly::coro::movable_task<Result<bool>> remove(ReadHandle&&) override {
    co_await folly::coro::co_safe_point;
    throw std::runtime_error("injected remove failure");
  }
};

TEST(CacheConfigurationTest, RejectsZeroTransferThreads) {
  RAMCacheFactory factory;
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.push_back(factory.create());
  components.push_back(factory.create());
  EXPECT_THROW((void)Cache(std::move(components), 0u), std::invalid_argument);
}

CO_TEST(CacheConfigurationTest, FailedPromotionInsertKeepsSourceIndexed) {
  RAMCacheFactory factory;
  auto native = factory.create();
  auto ingress = std::make_unique<RejectingInsertRAM>(
      std::move(static_cast<RAMCacheComponent&>(*native)));
  auto lower = factory.create();
  auto& source = *lower;
  auto item = CO_ASSERT_OK(co_await source.allocate("hit", 0, 0, 0));
  CO_ASSERT_OK(co_await source.insert(std::move(item).release()));
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.reserve(2);
  components.push_back(std::move(ingress));
  components.push_back(std::move(lower));
  Cache cache(std::move(components));

  auto result = co_await cache.find("hit");
  CO_ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code_, Error::Code::INSERT_FAILED);
  EXPECT_TRUE(CO_ASSERT_OK(co_await source.find("hit")).has_value());
  EXPECT_OK(cache.shutdown());
}

CO_TEST(CacheConfigurationTest, FailedSourceRemovalRollsBackPromotion) {
  RAMCacheFactory factory;
  auto ingress = factory.create();
  auto& ingressTier = *ingress;
  auto native = factory.create();
  auto lower = std::make_unique<ThrowingRemoveRAM>(
      std::move(static_cast<RAMCacheComponent&>(*native)));
  auto& source = *lower;
  auto item = CO_ASSERT_OK(co_await source.allocate("hit", 0, 0, 0));
  CO_ASSERT_OK(co_await source.insert(std::move(item).release()));
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.reserve(2);
  components.push_back(std::move(ingress));
  components.push_back(std::move(lower));
  Cache cache(std::move(components));

  auto result = co_await cache.find("hit");
  CO_ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code_, Error::Code::FIND_FAILED);
  EXPECT_EQ(result.error().error_, "injected remove failure");
  EXPECT_FALSE(CO_ASSERT_OK(co_await ingressTier.find("hit")).has_value());
  EXPECT_TRUE(CO_ASSERT_OK(co_await source.find("hit")).has_value());
  EXPECT_OK(cache.shutdown());
}

CO_TEST(CacheConfigurationTest, SingleComponentExistsAcceptsDetachedHits) {
  RAMCacheFactory factory;
  auto native = factory.create();
  auto component = std::make_unique<DetachedLookupRAM>(
      std::move(static_cast<RAMCacheComponent&>(*native)));
  auto& observed = *component;
  Cache cache(std::move(component));
  auto allocated = CO_ASSERT_OK(
      co_await cache.allocate("hit", 0, util::getCurrentTimeSec(), kTtlSecs));
  CO_ASSERT_OK(co_await cache.insert(std::move(allocated)));

  EXPECT_TRUE(CO_ASSERT_OK(co_await cache.exists("hit")));
  EXPECT_FALSE(CO_ASSERT_OK(co_await cache.exists("miss")));
  auto error = co_await cache.exists("error");
  CO_ASSERT_TRUE(error.hasError());
  EXPECT_EQ(error.error().code_, Error::Code::FIND_FAILED);
  EXPECT_EQ(error.error().error_, "injected lookup error");
  EXPECT_EQ(observed.asyncFinds, 3);
  auto found = co_await cache.find("hit");
  CO_ASSERT_TRUE(found.hasError());
  EXPECT_EQ(found.error().code_, Error::Code::UNIMPLEMENTED);
  EXPECT_OK(cache.shutdown());
}

CO_TEST(CacheConfigurationTest, IngressLookupErrorSkipsLowerTier) {
  RAMCacheFactory factory;
  auto makeTier = [&factory] {
    auto native = factory.create();
    return std::make_unique<DetachedLookupRAM>(
        std::move(static_cast<RAMCacheComponent&>(*native)));
  };
  auto lower = makeTier();
  auto& observedLower = *lower;
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.reserve(2);
  components.push_back(makeTier());
  components.push_back(std::move(lower));
  Cache cache(std::move(components));

  auto result = co_await cache.find("error");
  CO_ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code_, Error::Code::FIND_FAILED);
  EXPECT_EQ(result.error().error_, "injected lookup error");
  EXPECT_EQ(observedLower.asyncFinds, 0);
  EXPECT_OK(cache.shutdown());
}

CO_TEST(CacheConfigurationTest, IteratorLeavesItemsInTheirOriginalTiers) {
  RAMCacheFactory factory;
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.reserve(2);
  components.push_back(factory.create());
  components.push_back(factory.create());
  auto& ingress = *components[0];
  auto& lower = *components[1];
  auto seed = [](CacheComponent& tier,
                 Key key) -> folly::coro::movable_task<void> {
    auto item = CO_ASSERT_OK(
        co_await tier.allocate(key, 0, util::getCurrentTimeSec(), kTtlSecs));
    CO_ASSERT_OK(co_await tier.insert(std::move(item).release()));
  };
  co_await seed(ingress, "ingress");
  co_await seed(lower, "lower");
  Cache cache(std::move(components));

  {
    auto iterator = cache.iterator();
    std::vector<std::string> keys;
    while (auto item = co_await iterator.next()) {
      keys.push_back((*item)->getKey().str());
    }
    EXPECT_EQ(keys, (std::vector<std::string>{"ingress", "lower"}));
  }

  EXPECT_FALSE(CO_ASSERT_OK(co_await ingress.find("lower")).has_value());
  EXPECT_TRUE(CO_ASSERT_OK(co_await lower.find("lower")).has_value());
  EXPECT_OK(cache.shutdown());
}

TEST(CacheConfigurationTest, RejectsUnsupportedExclusiveTransferComponents) {
  for (bool flashIngress : {false, true}) {
    RAMCacheFactory ramFactory;
    FlashCacheFactory flashFactory;
    auto ram = ramFactory.create();
    auto flash = flashFactory.create();
    ASSERT_NE(ram, nullptr);
    ASSERT_NE(flash, nullptr);
    EXPECT_TRUE(ram->supportsExclusiveTransfers());
    EXPECT_FALSE(flash->supportsExclusiveTransfers());
    std::vector<std::unique_ptr<CacheComponent>> components;
    if (flashIngress) {
      components.push_back(std::move(flash));
      components.push_back(std::move(ram));
    } else {
      components.push_back(std::move(ram));
      components.push_back(std::move(flash));
    }
    EXPECT_THROW((void)Cache(std::move(components)), std::invalid_argument);
  }
}

TEST(CacheConfigurationTest, AcceptsSingleComponentWithoutExclusiveTransfers) {
  FlashCacheFactory factory;
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.push_back(factory.create());
  ASSERT_NE(components.front(), nullptr);
  Cache cache(std::move(components));
  EXPECT_OK(cache.shutdown());
}

template <typename FactoryType>
class CacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    factory_ = std::make_unique<FactoryType>();
    cache_ = std::make_unique<Cache>(factory_->create());
  }

  void TearDown() override { EXPECT_OK(cache_->shutdown()); }

  folly::coro::movable_task<void> insert(std::string key, std::string value) {
    auto handle = CO_ASSERT_OK(co_await cache_->allocate(
        key, value.size(), util::getCurrentTimeSec(), kTtlSecs));
    std::memcpy(handle->getMemory(), value.data(), value.size());
    EXPECT_OK(co_await cache_->insert(std::move(handle)));
  }

  std::unique_ptr<FactoryType> factory_;
  std::unique_ptr<Cache> cache_;
};

using FactoryTypes = ::testing::
    Types<RAMCacheFactory, FlashCacheFactory, ConsistentFlashCacheFactory>;
TYPED_TEST_SUITE(CacheTest, FactoryTypes);

CO_TYPED_TEST(CacheTest, AllocateInsertFindAndExists) {
  const std::string key = "key";
  const std::string value = "value";

  EXPECT_FALSE(CO_ASSERT_OK(co_await this->cache_->exists(key)));
  co_await this->insert(key, value);
  EXPECT_TRUE(CO_ASSERT_OK(co_await this->cache_->exists(key)));

  auto result = CO_ASSERT_OK(co_await this->cache_->find(key));
  CO_ASSERT_TRUE(result.has_value());
  auto handle = std::move(result).value();
  EXPECT_EQ(handle->getKey(), Key{key});
  EXPECT_EQ(std::string(static_cast<const char*>(handle->getMemory()),
                        handle->getMemorySize()),
            value);
}

CO_TYPED_TEST(CacheTest, FindMissCountsLookupOnly) {
  auto result = CO_ASSERT_OK(co_await this->cache_->find("missing"));
  EXPECT_FALSE(result.has_value());
  const auto stats = this->cache_->getCompositionStats();
  EXPECT_EQ(stats.readLookupCalls, 1);
  EXPECT_EQ(stats.readIngressHandles, 0);
}

CO_TYPED_TEST(CacheTest, InsertOrReplaceOverwritesExistingValue) {
  const std::string key = "key";
  const std::string replacement = "replacement";
  co_await this->insert(key, "original");

  auto handle = CO_ASSERT_OK(co_await this->cache_->allocate(
      key, replacement.size(), util::getCurrentTimeSec(), kTtlSecs));
  std::memcpy(handle->getMemory(), replacement.data(), replacement.size());
  // Only assert the replacement is visible: returning a handle to the
  // displaced item is optional, and flash components never do.
  EXPECT_OK(co_await this->cache_->insertOrReplace(std::move(handle)));

  auto result = CO_ASSERT_OK(co_await this->cache_->find(key));
  CO_ASSERT_TRUE(result.has_value());
  auto found = std::move(result).value();
  EXPECT_EQ(std::string(static_cast<const char*>(found->getMemory()),
                        found->getMemorySize()),
            replacement);
}

TEST(CacheConfigurationTest, RejectsNullSingleComponent) {
  EXPECT_THROW((void)Cache(std::unique_ptr<CacheComponent>{}),
               std::invalid_argument);
}

CO_TYPED_TEST(CacheTest, FindToWriteReturnsWritableHandle) {
  const std::string key = "key";
  const std::string original = "original";
  const std::string updated = "modified";
  CO_ASSERT_EQ(original.size(), updated.size());
  co_await this->insert(key, original);

  {
    auto result = CO_ASSERT_OK(co_await this->cache_->findToWrite(key));
    CO_ASSERT_TRUE(result.has_value());
    auto handle = std::move(result).value();
    std::memcpy(handle->getMemory(), updated.data(), updated.size());
    handle.markDirty();
  }

  auto result = CO_ASSERT_OK(co_await this->cache_->find(key));
  CO_ASSERT_TRUE(result.has_value());
  auto handle = std::move(result).value();
  EXPECT_EQ(std::string(static_cast<const char*>(handle->getMemory()),
                        handle->getMemorySize()),
            updated);
}

CO_TYPED_TEST(CacheTest, IteratorReturnsReadHandles) {
  const std::unordered_map<std::string, std::string> expected{
      {"first", "one"}, {"second", "two"}, {"third", "three"}};
  for (const auto& [key, value] : expected) {
    co_await this->insert(key, value);
  }

  std::unordered_map<std::string, std::string> actual;
  auto iterator = this->cache_->iterator();
  while (auto item = co_await iterator.next()) {
    auto handle = std::move(item).value();
    actual.emplace(handle->getKey(),
                   std::string(static_cast<const char*>(handle->getMemory()),
                               handle->getMemorySize()));
  }

  EXPECT_EQ(actual, expected);
}

CO_TYPED_TEST(CacheTest, RemoveByKeyAndHandle) {
  co_await this->insert("by_key", "one");
  co_await this->insert("by_handle", "two");

  EXPECT_TRUE(CO_ASSERT_OK(co_await this->cache_->remove("by_key")));
  EXPECT_FALSE(CO_ASSERT_OK(co_await this->cache_->exists("by_key")));

  auto result = CO_ASSERT_OK(co_await this->cache_->find("by_handle"));
  CO_ASSERT_TRUE(result.has_value());
  EXPECT_OK(co_await this->cache_->remove(std::move(result).value()));
  EXPECT_FALSE(CO_ASSERT_OK(co_await this->cache_->exists("by_handle")));
}

} // namespace
