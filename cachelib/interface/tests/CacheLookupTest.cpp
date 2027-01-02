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

#include <folly/CancellationToken.h>
#include <folly/OperationCancelled.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Coroutine.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/WithCancellation.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/Cache.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/components/RAMCacheComponent.h"
#include "cachelib/interface/tests/Utils.h"

using namespace facebook::cachelib::interface;

namespace {

class LookupPause {
 public:
  folly::coro::movable_task<void> wait() {
    started_.post();
    co_await released_;
  }

  bool waitUntilStarted() {
    return started_.try_wait_for(std::chrono::seconds(5));
  }

  void release() { released_.post(); }

 private:
  folly::Baton<> started_;
  folly::coro::Baton released_;
};

class MutationPause {
 public:
  folly::coro::movable_task<void> wait() {
    SCOPE_EXIT { ++exits; };
    co_await folly::coro::co_safe_point;
    entered = true;
    co_await release;
    co_await folly::coro::co_safe_point;
  }

  bool entered{false};
  int exits{0};
  folly::coro::Baton release;
};

class ObservedRAM final : public RAMCacheComponent {
 public:
  explicit ObservedRAM(RAMCacheComponent&& component)
      : RAMCacheComponent(std::move(component)) {}

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&& handle) override {
    ++publications;
    if (auto* pause = nextMutationPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    auto inserted = co_await RAMCacheComponent::insert(std::move(handle));
    if (auto* pause = nextInsertPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    co_return inserted;
  }

  folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
  insertOrReplace(AllocatedHandle&& handle) override {
    if (auto* pause = nextMutationPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    co_return co_await RAMCacheComponent::insertOrReplace(std::move(handle));
  }

  folly::coro::movable_task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override {
    if (auto* pause = nextMutationPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    co_return co_await RAMCacheComponent::findToWrite(key);
  }

  using RAMCacheComponent::remove;
  folly::coro::movable_task<Result<bool>> remove(Key key) override {
    if (auto* pause = nextMutationPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    co_return co_await RAMCacheComponent::remove(key);
  }

  std::atomic<MutationPause*> nextMutationPause{nullptr};

  folly::coro::movable_task<Result<bool>> remove(ReadHandle&& handle) override {
    ++conditionalRemovals;
    co_return co_await RAMCacheComponent::remove(std::move(handle));
  }

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    auto found = co_await RAMCacheComponent::find(key);
    if (auto* pause = nextFindPause.exchange(nullptr)) {
      co_await pause->wait();
    }
    co_return found;
  }

  std::atomic<size_t> publications{0};
  std::atomic<size_t> conditionalRemovals{0};
  std::atomic<LookupPause*> nextFindPause{nullptr};
  std::atomic<LookupPause*> nextInsertPause{nullptr};
};

std::unique_ptr<ObservedRAM> makeRAM(const std::string& name) {
  facebook::cachelib::LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize(2 * facebook::cachelib::Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;
  auto component = ASSERT_OK(
      RAMCacheComponent::create(std::move(config),
                                RAMCacheComponent::PoolConfig{
                                    .name_ = name,
                                    .size_ = facebook::cachelib::Slab::kSize,
                                    .allocSizes_ = std::set<uint32_t>{1024},
                                    .mmConfig_ = {},
                                    .ensureProvisionable_ = true,
                                }));
  return std::make_unique<ObservedRAM>(std::move(component));
}

class PausedConnector final : public Connector {
 public:
  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    ++copies;
    started_.post();
    co_await released_;
    if (throwCopy) {
      throw std::runtime_error("injected promotion copy exception");
    }
    if (failCopy) {
      co_return makeError(Error::Code::INVALID_ARGUMENTS,
                          "injected promotion copy failure");
    }
    co_return co_await copy_.transfer(std::move(source),
                                      std::move(destination));
  }

  bool waitUntilStarted() {
    return started_.try_wait_for(std::chrono::seconds(5));
  }

  void release() { released_.post(); }

  std::atomic<size_t> copies{0};
  bool failCopy{false};
  bool throwCopy{false};

 private:
  MemcpyConnector copy_;
  folly::Baton<> started_;
  folly::coro::Baton released_;
};

std::string valueOf(const ReadHandle& handle) {
  return std::string(handle->getMemoryAs<const char>(),
                     handle->getMemorySize());
}

std::optional<std::string> valueIn(CacheComponent& component) {
  auto found = ASSERT_OK(folly::coro::blockingWait(component.find("key")));
  if (!found) {
    return std::nullopt;
  }
  return std::string(static_cast<const char*>(found->data()), found->size());
}

class CacheLookupTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto ingress = makeRAM("ingress");
    auto lower = makeRAM("lower");
    ingress_ = ingress.get();
    lower_ = lower.get();
    std::vector<std::unique_ptr<CacheComponent>> components;
    components.push_back(std::move(ingress));
    components.push_back(std::move(lower));
    auto connector = std::make_unique<PausedConnector>();
    connector_ = connector.get();
    cache_ =
        std::make_unique<Cache>(std::move(components), std::move(connector));
  }

  void TearDown() override {
    connector_->release();
    EXPECT_OK(cache_->shutdown());
  }

  void put(CacheComponent& component, const std::string& value) {
    const auto created = facebook::cachelib::util::getCurrentTimeSec() - 30;
    auto allocated = ASSERT_OK(folly::coro::blockingWait(
        component.allocate("key", value.size(), created, 3600)));
    std::memcpy(allocated.mutableData(), value.data(), value.size());
    EXPECT_OK(folly::coro::blockingWait(
        component.insert(std::move(allocated).release())));
  }

  ObservedRAM* ingress_{nullptr};
  ObservedRAM* lower_{nullptr};
  PausedConnector* connector_{nullptr};
  std::unique_ptr<Cache> cache_;
};

enum class Mutation { Insert, Replace, Remove, FindToWrite };

folly::coro::movable_task<void> runCancellableMutation(Cache& cache,
                                                       Mutation mutation) {
  if (mutation == Mutation::Insert || mutation == Mutation::Replace) {
    auto handle = CO_ASSERT_OK(co_await cache.allocate("key", 1, 0, 0));
    if (mutation == Mutation::Insert) {
      CO_ASSERT_OK(co_await cache.insert(std::move(handle)));
    } else {
      CO_ASSERT_OK(co_await cache.insertOrReplace(std::move(handle)));
    }
  } else if (mutation == Mutation::Remove) {
    EXPECT_TRUE(CO_ASSERT_OK(co_await cache.remove("key")));
  } else {
    EXPECT_TRUE(CO_ASSERT_OK(co_await cache.findToWrite("key")));
  }
}

CO_TEST(CacheMutationCancellationTest, SingleAsyncMutationInheritsCallerToken) {
  for (auto operation : {Mutation::Insert, Mutation::Replace, Mutation::Remove,
                         Mutation::FindToWrite}) {
    for (bool preCancelled : {false, true}) {
      SCOPED_TRACE(static_cast<int>(operation));
      SCOPED_TRACE(preCancelled);
      auto ingress = makeRAM("single");
      auto& observed = *ingress;
      Cache cache(std::move(ingress));
      if (operation != Mutation::Insert) {
        auto item = CO_ASSERT_OK(co_await cache.allocate("key", 1, 0, 0));
        *item->getMemoryAs<char>() = 'x';
        CO_ASSERT_OK(co_await cache.insert(std::move(item)));
      }
      MutationPause pause;
      observed.nextMutationPause = &pause;
      folly::CancellationSource cancel;
      if (preCancelled) {
        cancel.requestCancellation();
      }
      folly::ManualExecutor executor;
      auto future =
          folly::coro::co_withExecutor(
              &executor,
              folly::coro::co_withCancellation(
                  cancel.getToken(), runCancellableMutation(cache, operation)))
              .start();
      SCOPE_EXIT {
        pause.release.post();
        executor.drain();
        observed.nextMutationPause = nullptr;
      };
      executor.drain();
      EXPECT_EQ(pause.entered, !preCancelled);
      EXPECT_EQ(future.isReady(), preCancelled);
      cancel.requestCancellation();
      pause.release.post();
      executor.drain();
      CO_ASSERT_TRUE(future.isReady());
      EXPECT_THROW(std::move(future).get(), folly::OperationCancelled);
      EXPECT_EQ(pause.exits, 1);

      auto current = CO_ASSERT_OK(co_await cache.find("key"));
      if (operation == Mutation::Insert) {
        EXPECT_FALSE(current);
      } else {
        CO_ASSERT_TRUE(current.has_value());
        EXPECT_EQ(*(*current)->getMemoryAs<const char>(), 'x');
        current.reset();
      }
      co_await runCancellableMutation(cache, operation);
      EXPECT_OK(cache.shutdown());
    }
  }
}

CO_TEST(CacheMutationCancellationTest,
        ComposedMutationFinishesAfterCancellation) {
  auto ingress = makeRAM("ingress");
  auto& observed = *ingress;
  std::vector<std::unique_ptr<CacheComponent>> components;
  components.push_back(std::move(ingress));
  components.push_back(makeRAM("lower"));
  Cache cache(std::move(components));
  co_await runCancellableMutation(cache, Mutation::Insert);

  MutationPause pause;
  observed.nextMutationPause = &pause;
  folly::CancellationSource cancel;
  folly::ManualExecutor executor;
  auto future = folly::coro::co_withExecutor(
                    &executor,
                    folly::coro::co_withCancellation(
                        cancel.getToken(),
                        runCancellableMutation(cache, Mutation::Remove)))
                    .start();
  SCOPE_EXIT {
    pause.release.post();
    executor.drain();
    observed.nextMutationPause = nullptr;
  };
  executor.drain();
  EXPECT_TRUE(pause.entered);
  EXPECT_FALSE(future.isReady());
  cancel.requestCancellation();
  pause.release.post();
  executor.drain();
  CO_ASSERT_TRUE(future.isReady());
  std::move(future).get();
  EXPECT_EQ(pause.exits, 1);
  EXPECT_FALSE(CO_ASSERT_OK(co_await cache.find("key")));
  co_await runCancellableMutation(cache, Mutation::Insert);
  EXPECT_TRUE(CO_ASSERT_OK(co_await cache.find("key")));
  EXPECT_OK(cache.shutdown());
}

TEST_F(CacheLookupTest, ConcurrentFindsShareOnePinnedIngressResult) {
  put(*lower_, "original");
  auto source = ASSERT_OK(folly::coro::blockingWait(lower_->find("key")));
  ASSERT_TRUE(source);
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->release(); };

  auto first =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  auto second =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();

  EXPECT_FALSE(first.isReady());
  EXPECT_FALSE(second.isReady());
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(ingress_->publications.load(), 0);
  EXPECT_EQ(lower_->conditionalRemovals.load(), 0);
  EXPECT_EQ(valueIn(*lower_), "original");
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);

  connector_->release();
  while (!first.isReady() || !second.isReady()) {
    executor.drive();
  }
  auto firstResult = ASSERT_OK(std::move(first).get());
  auto secondResult = ASSERT_OK(std::move(second).get());
  ASSERT_TRUE(firstResult);
  ASSERT_TRUE(secondResult);
  EXPECT_EQ(firstResult->get(), secondResult->get());
  EXPECT_NE((*firstResult)->getMemory(), source->data());
  EXPECT_EQ(valueOf(*firstResult), "original");
  EXPECT_EQ((*firstResult)->getCreationTime(), source->creationTime());
  EXPECT_EQ((*firstResult)->getExpiryTime(), source->expiryTime());
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(ingress_->publications.load(), 1);
  EXPECT_EQ(lower_->conditionalRemovals.load(), 1);
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  auto ingress = ASSERT_OK(folly::coro::blockingWait(ingress_->find("key")));
  ASSERT_TRUE(ingress);
  EXPECT_EQ(ingress->data(), (*firstResult)->getMemory());

  EXPECT_TRUE(ASSERT_OK(folly::coro::blockingWait(cache_->remove("key"))));
  firstResult.reset();
  EXPECT_EQ(valueOf(*secondResult), "original");
}

class CacheInsertDuringPromotionTest
    : public CacheLookupTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(CacheInsertDuringPromotionTest, WaitsThenRejectsExistingItem) {
  put(*lower_, "original");
  connector_->failCopy = GetParam();
  const std::string value = "new value";
  auto candidate = ASSERT_OK(folly::coro::blockingWait(cache_->allocate(
      "key", value.size(), facebook::cachelib::util::getCurrentTimeSec(), 0)));
  std::memcpy(candidate->getMemory(), value.data(), value.size());
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->release(); };
  auto lookup =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  auto insertion = folly::coro::co_withExecutor(
                       &executor, cache_->insert(std::move(candidate)))
                       .start();
  executor.drain();
  EXPECT_FALSE(insertion.isReady());
  EXPECT_EQ(valueIn(*lower_), "original");
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);

  connector_->release();
  while (!lookup.isReady() || !insertion.isReady()) {
    executor.drive();
  }
  auto inserted = std::move(insertion).get();
  ASSERT_TRUE(inserted.hasError());
  EXPECT_EQ(inserted.error().code_, Error::Code::ALREADY_INSERTED);
  auto found = std::move(lookup).get();
  if (GetParam()) {
    EXPECT_TRUE(found.hasError());
    EXPECT_EQ(valueIn(*lower_), "original");
    EXPECT_EQ(valueIn(*ingress_), std::nullopt);
    EXPECT_EQ(ingress_->publications.load(), 0);
  } else {
    auto handle = ASSERT_OK(std::move(found));
    ASSERT_TRUE(handle);
    EXPECT_EQ(valueOf(*handle), "original");
    EXPECT_EQ(valueIn(*lower_), std::nullopt);
    EXPECT_EQ(valueIn(*ingress_), "original");
  }
  EXPECT_EQ(connector_->copies.load(), 1);
}

INSTANTIATE_TEST_SUITE_P(TransferOutcome,
                         CacheInsertDuringPromotionTest,
                         ::testing::Bool());

class CacheLookupExceptionTest : public CacheLookupTest,
                                 public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    CacheLookupTest::SetUp();
    connector_->throwCopy = GetParam();
  }
};

TEST_P(CacheLookupExceptionTest, FailedCopyPreservesSourceAndSharesError) {
  put(*lower_, "original");
  connector_->failCopy = true;
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->release(); };
  auto first =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  auto second =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  EXPECT_FALSE(second.isReady());
  connector_->release();
  while (!first.isReady() || !second.isReady()) {
    executor.drive();
  }
  auto firstResult = std::move(first).get();
  auto secondResult = std::move(second).get();
  ASSERT_TRUE(firstResult.hasError());
  ASSERT_TRUE(secondResult.hasError());
  const auto expected =
      GetParam() ? Error::Code::FIND_FAILED : Error::Code::INVALID_ARGUMENTS;
  EXPECT_EQ(firstResult.error().code_, expected);
  EXPECT_EQ(secondResult.error().code_, expected);
  EXPECT_EQ(firstResult.error().error_, secondResult.error().error_);
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(ingress_->publications.load(), 0);
  EXPECT_EQ(lower_->conditionalRemovals.load(), 0);
  EXPECT_EQ(valueIn(*lower_), "original");
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);
}

TEST_P(CacheLookupExceptionTest,
       RemoveDuringCopyDrainsAndPreventsResurrection) {
  put(*lower_, "original");
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->release(); };
  auto first =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  auto second =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  auto removed =
      folly::coro::co_withExecutor(&executor, cache_->remove("key")).start();
  executor.drain();
  EXPECT_FALSE(removed.isReady());
  EXPECT_FALSE(first.isReady());
  EXPECT_FALSE(second.isReady());
  EXPECT_EQ(valueIn(*lower_), "original");

  connector_->release();
  while (!first.isReady() || !second.isReady() || !removed.isReady()) {
    executor.drive();
  }
  EXPECT_TRUE(ASSERT_OK(std::move(removed).get()));
  auto firstResult = ASSERT_OK(std::move(first).get());
  auto secondResult = ASSERT_OK(std::move(second).get());
  EXPECT_FALSE(firstResult);
  EXPECT_FALSE(secondResult);
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(ingress_->publications.load(), 0);
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);
  auto later = ASSERT_OK(folly::coro::blockingWait(cache_->find("key")));
  EXPECT_FALSE(later);
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.promotionsStarted, 1);
  EXPECT_EQ(stats.promotionsPublished, 0);
  EXPECT_EQ(stats.promotionsFailed, 0);
  EXPECT_EQ(stats.promotionsSuperseded, 1);
}

TEST_F(CacheLookupTest, RejectedLookupStillCountsCompletedIngressInsertion) {
  const std::string value = "original";
  put(*lower_, value);
  folly::ManualExecutor executor;
  LookupPause inserted;
  ingress_->nextInsertPause = &inserted;
  SCOPE_EXIT {
    connector_->release();
    inserted.release();
  };
  auto lookup =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  connector_->release();
  executor.drive();
  ASSERT_TRUE(inserted.waitUntilStarted());
  EXPECT_EQ(valueIn(*ingress_), value);

  auto removal =
      folly::coro::co_withExecutor(&executor, cache_->remove("key")).start();
  executor.drain();
  EXPECT_FALSE(removal.isReady());
  inserted.release();
  while (!lookup.isReady() || !removal.isReady()) {
    executor.drive();
  }
  EXPECT_FALSE(ASSERT_OK(std::move(lookup).get()));
  EXPECT_TRUE(ASSERT_OK(std::move(removal).get()));
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.promotionsStarted, 1);
  EXPECT_EQ(stats.promotionsPublished, 1);
  EXPECT_EQ(stats.promotionBytes, value.size());
  EXPECT_EQ(stats.promotionsFailed, 0);
  EXPECT_EQ(stats.promotionsSuperseded, 0);
}

TEST_P(CacheLookupExceptionTest,
       ReplacementDuringCopyReturnsCurrentValueToBothWaiters) {
  put(*lower_, "original");
  const std::string value = "replacement";
  auto replacement = ASSERT_OK(folly::coro::blockingWait(cache_->allocate(
      "key", value.size(), facebook::cachelib::util::getCurrentTimeSec(), 0)));
  std::memcpy(replacement->getMemory(), value.data(), value.size());
  folly::ManualExecutor executor;
  SCOPE_EXIT { connector_->release(); };
  auto first =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  executor.drain();
  ASSERT_TRUE(connector_->waitUntilStarted());
  auto second =
      folly::coro::co_withExecutor(&executor, cache_->find("key")).start();
  auto replaced =
      folly::coro::co_withExecutor(
          &executor, cache_->insertOrReplace(std::move(replacement)))
          .start();
  executor.drain();
  EXPECT_FALSE(replaced.isReady());
  EXPECT_FALSE(first.isReady());
  EXPECT_FALSE(second.isReady());

  connector_->release();
  while (!first.isReady() || !second.isReady() || !replaced.isReady()) {
    executor.drive();
  }
  EXPECT_OK(std::move(replaced).get());
  auto firstResult = ASSERT_OK(std::move(first).get());
  auto secondResult = ASSERT_OK(std::move(second).get());
  ASSERT_TRUE(firstResult);
  ASSERT_TRUE(secondResult);
  EXPECT_EQ(valueOf(*firstResult), value);
  EXPECT_EQ(valueOf(*secondResult), value);
  EXPECT_EQ(firstResult->get(), secondResult->get());
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(ingress_->publications.load(), 0);
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  EXPECT_EQ(valueIn(*ingress_), value);
}

INSTANTIATE_TEST_SUITE_P(CopyOutcomes,
                         CacheLookupExceptionTest,
                         ::testing::Values(false, true),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "WithException"
                                             : "WithoutException";
                         });

CO_TEST_F(CacheLookupTest, IngressHitSkipsCoordinatedLookup) {
  put(*ingress_, "ingress");
  EXPECT_TRUE(CO_ASSERT_OK(co_await cache_->find("key")));
  const auto stats = cache_->getCompositionStats();
  EXPECT_EQ(stats.readLookupCalls, 1);
  EXPECT_EQ(stats.readIngressHandles, 1);
  EXPECT_EQ(stats.nonIngressHandles, 0);
  EXPECT_EQ(stats.lookupOwners, 0);
}

TEST_F(CacheLookupTest, IngressHitReturnsWithoutPromotion) {
  put(*ingress_, "ingress");
  auto indexed = ASSERT_OK(folly::coro::blockingWait(ingress_->find("key")));
  ASSERT_TRUE(indexed);
  auto result = ASSERT_OK(folly::coro::blockingWait(cache_->find("key")));
  ASSERT_TRUE(result);
  EXPECT_EQ((*result)->getMemory(), indexed->data());
  EXPECT_EQ(valueOf(*result), "ingress");
  EXPECT_EQ(connector_->copies.load(), 0);
}

TEST_F(CacheLookupTest, FindToWriteRetriesAfterReplacementIsEvicted) {
  put(*ingress_, "original");
  LookupPause pause;
  ingress_->nextFindPause = &pause;
  folly::ManualExecutor executor;
  SCOPE_EXIT {
    pause.release();
    connector_->release();
  };
  auto writer =
      folly::coro::co_withExecutor(&executor, cache_->findToWrite("key"))
          .start();
  executor.drain();
  ASSERT_TRUE(pause.waitUntilStarted());
  EXPECT_FALSE(writer.isReady());

  const std::string value = "replacement";
  auto replacement = ASSERT_OK(folly::coro::blockingWait(cache_->allocate(
      "key", value.size(), facebook::cachelib::util::getCurrentTimeSec(), 0)));
  std::memcpy(replacement->getMemory(), value.data(), value.size());
  EXPECT_OK(folly::coro::blockingWait(
      cache_->insertOrReplace(std::move(replacement))));

  // Complete the replacement's eviction while the first lookup pins its
  // predecessor, leaving exactly one findable copy before lookup resumes.
  auto current = ASSERT_OK(folly::coro::blockingWait(ingress_->find("key")));
  ASSERT_TRUE(current);
  auto lower = ASSERT_OK(folly::coro::blockingWait(
      lower_->allocate("key", current->size(), current->creationTime(), 0)));
  std::memcpy(lower.mutableData(), current->data(), current->size());
  auto currentHandle = std::move(*current).release();
  EXPECT_TRUE(ASSERT_OK(
      folly::coro::blockingWait(ingress_->remove(std::move(currentHandle)))));
  EXPECT_OK(
      folly::coro::blockingWait(lower_->insert(std::move(lower).release())));
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);
  EXPECT_EQ(valueIn(*lower_), value);

  connector_->release();
  pause.release();
  while (!writer.isReady()) {
    executor.drive();
  }
  auto result = ASSERT_OK(std::move(writer).get());
  ASSERT_TRUE(result);
  EXPECT_EQ(std::string((*result)->getMemoryAs<const char>(),
                        (*result)->getMemorySize()),
            value);
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  auto ingress = ASSERT_OK(folly::coro::blockingWait(ingress_->find("key")));
  ASSERT_TRUE(ingress);
  EXPECT_EQ(ingress->data(), (*result)->getMemory());
}

TEST_F(CacheLookupTest, RemovesExactLowerTierItemFromIterator) {
  put(*lower_, "original");
  auto first = [&]() -> folly::coro::movable_task<std::optional<ReadHandle>> {
    auto iterator = cache_->iterator();
    auto item = co_await iterator.next();
    if (!item) {
      co_return std::nullopt;
    }
    co_return std::move(*item);
  };
  auto handle = folly::coro::blockingWait(first());
  ASSERT_TRUE(handle);
  EXPECT_EQ(valueOf(*handle), "original");
  EXPECT_TRUE(
      ASSERT_OK(folly::coro::blockingWait(cache_->remove(std::move(*handle)))));
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  EXPECT_EQ(valueIn(*ingress_), std::nullopt);
  EXPECT_EQ(connector_->copies.load(), 0);
}

TEST_F(CacheLookupTest, FindToWritePromotesAndUpdatesIngress) {
  put(*lower_, "original");
  connector_->release();
  {
    auto writable =
        ASSERT_OK(folly::coro::blockingWait(cache_->findToWrite("key")));
    ASSERT_TRUE(writable);
    auto indexed = ASSERT_OK(folly::coro::blockingWait(ingress_->find("key")));
    ASSERT_TRUE(indexed);
    EXPECT_EQ((*writable)->getMemory(), indexed->data());
    std::memcpy((*writable)->getMemory(), "modified", 8);
    writable->markDirty();
  }
  EXPECT_EQ(connector_->copies.load(), 1);
  EXPECT_EQ(valueIn(*lower_), std::nullopt);
  EXPECT_EQ(valueIn(*ingress_), "modified");
}

} // namespace
