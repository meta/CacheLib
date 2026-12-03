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
#include <folly/coro/Baton.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <folly/executors/ManualExecutor.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"

using namespace facebook::cachelib::interface;

namespace {
using LookupResult = InFlightTransfers::LookupResult;
using SharedLookupResult = InFlightTransfers::SharedLookupResult;
using LookupTask = folly::coro::Task<SharedLookupResult>;

using folly::coro::Task;

template <typename T>
auto start(folly::ManualExecutor& executor, Task<T> task) {
  return folly::coro::co_withExecutor(&executor, std::move(task)).start();
}

Task<LookupResult> miss() { co_return std::nullopt; }

Task<LookupResult> unexpectedLookup() {
  ADD_FAILURE() << "An unused lookup factory ran";
  return miss();
}

Task<LookupResult> missAfter(std::shared_ptr<folly::coro::Baton> gate) {
  co_await *gate;
  co_return std::nullopt;
}

[[noreturn]] Task<LookupResult> throwFromFactory() {
  throw std::runtime_error("factory threw");
}

void expectMiss(const SharedLookupResult& result) {
  ASSERT_NE(result, nullptr);
  ASSERT_TRUE(result->hasValue());
  EXPECT_FALSE(result->value());
}

Task<LookupResult> lookupOtherKey(
    std::shared_ptr<InFlightTransfers> transfers) {
  const auto result = co_await transfers->coalesceLookup("other", miss);
  expectMiss(result);
  co_return makeError(Error::Code::FIND_FAILED, "first key only");
}

void expectSharedFindFailure(InFlightTransfers::LookupFunction lookup,
                             std::string_view message = {}) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  auto first = transfers.coalesceLookup("key", std::move(lookup));
  auto second =
      start(executor, transfers.coalesceLookup("key", unexpectedLookup));
  executor.drain();
  EXPECT_FALSE(second.isReady());

  auto producer = start(executor, std::move(first));
  executor.drain();
  ASSERT_TRUE(producer.isReady());
  ASSERT_TRUE(second.isReady());
  const auto result = std::move(producer).get();
  EXPECT_EQ(result, std::move(second).get());
  ASSERT_NE(result, nullptr);
  ASSERT_TRUE(result->hasError());
  EXPECT_EQ(result->error().code_, Error::Code::FIND_FAILED);
  if (!message.empty()) {
    EXPECT_EQ(result->error().error_, message);
  }
}

void expectCancellationIgnored(bool precancel) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  folly::coro::Baton gate;
  folly::CancellationSource firstCancellation;
  folly::CancellationSource secondCancellation;
  if (precancel) {
    firstCancellation.requestCancellation();
    secondCancellation.requestCancellation();
  }
  auto first = transfers.coalesceLookup("key", [&gate]() -> Task<LookupResult> {
    co_await folly::coro::co_safe_point;
    co_await gate;
    co_await folly::coro::co_safe_point;
    co_return std::nullopt;
  });
  auto second = transfers.coalesceLookup("key", unexpectedLookup);
  auto producer = start(executor,
                        folly::coro::co_withCancellation(
                            firstCancellation.getToken(), std::move(first)));
  auto follower = start(executor,
                        folly::coro::co_withCancellation(
                            secondCancellation.getToken(), std::move(second)));
  executor.drain();
  EXPECT_FALSE(producer.isReady());
  EXPECT_FALSE(follower.isReady());

  if (!precancel) {
    firstCancellation.requestCancellation();
    secondCancellation.requestCancellation();
    executor.drain();
    EXPECT_FALSE(producer.isReady());
    EXPECT_FALSE(follower.isReady());
  }
  gate.post();
  executor.drain();
  ASSERT_TRUE(producer.isReady());
  ASSERT_TRUE(follower.isReady());
  auto result = std::move(producer).get();
  expectMiss(result);
  EXPECT_EQ(result, std::move(follower).get());
}
} // namespace

TEST(InFlightLookupsTest, ConcurrentAdmissionRunsOneFactoryWhenAwaited) {
  InFlightTransfers transfers;
  constexpr std::size_t count = 8;
  std::array<std::optional<LookupTask>, count> tasks;
  std::array<std::thread, count> threads;
  std::promise<void> startAdmission;
  const auto ready = startAdmission.get_future().share();
  std::atomic<int> calls{0};
  for (std::size_t i = 0; i < count; ++i) {
    threads[i] = std::thread([&, i] {
      ready.wait();
      tasks[i].emplace(transfers.coalesceLookup("key", [&] {
        ++calls;
        return miss();
      }));
    });
  }
  startAdmission.set_value();
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(calls.load(), 0);

  folly::ManualExecutor executor;
  std::vector<decltype(start(executor, std::move(*tasks.front())))> results;
  results.reserve(tasks.size());
  for (auto& task : tasks) {
    results.push_back(start(executor, std::move(*task)));
  }
  executor.drain();
  EXPECT_EQ(calls.load(), 1);
  ASSERT_TRUE(results.front().isReady());
  const auto shared = std::move(results.front()).get();
  expectMiss(shared);
  for (std::size_t i = 1; i < results.size(); ++i) {
    ASSERT_TRUE(results[i].isReady());
    EXPECT_EQ(shared, std::move(results[i]).get());
  }
}

CO_TEST(InFlightLookupsTest, FactoryCanReenterAndAwaitDifferentKey) {
  auto transfers = std::make_shared<InFlightTransfers>();
  auto first = transfers->coalesceLookup("key", [transfers] {
    // Acquiring a token for the same key exercises the very same entry mutex.
    EXPECT_TRUE(transfers->tryAcquireTransferToken("key"));
    return lookupOtherKey(transfers);
  });
  const auto result = (co_await std::move(first));
  CO_ASSERT_TRUE(result->hasError());
  EXPECT_EQ(result->error().error_, "first key only");
}

TEST(InFlightLookupsTest, SharesReturnedError) {
  expectSharedFindFailure(
      []() -> Task<LookupResult> {
        co_return makeError(Error::Code::FIND_FAILED, "lookup failed");
      },
      "lookup failed");
}

TEST(InFlightLookupsTest, SharesSynchronousFactoryException) {
  expectSharedFindFailure(throwFromFactory, "factory threw");
}

TEST(InFlightLookupsTest, SharesExceptionAfterSuspension) {
  expectSharedFindFailure(
      []() -> Task<LookupResult> {
        co_await folly::coro::co_reschedule_on_current_executor;
        throw std::runtime_error("task threw");
      },
      "task threw");
}

TEST(InFlightLookupsTest, SharesNonStandardException) {
  expectSharedFindFailure([]() -> Task<LookupResult> {
    co_await folly::coro::co_reschedule_on_current_executor;
    // Deliberately exercise the fallback for exceptions outside std::exception.
    // NOLINTNEXTLINE(facebook-hte-ThrowNonStdExceptionIssue)
    throw 1;
  });
}

TEST(InFlightLookupsTest, SharesEmptyFactoryError) {
  expectSharedFindFailure({});
}

TEST(InFlightLookupsTest,
     KeepsWinningCapturesAndDiscardsUnusedFactoryPromptly) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  auto gate = std::make_shared<folly::coro::Baton>();
  std::weak_ptr gateLifetime = gate;
  auto first = transfers.coalesceLookup(
      "key", [gate = std::move(gate)]() -> Task<LookupResult> {
        co_await *gate;
        EXPECT_TRUE(gate->ready());
        co_return std::nullopt;
      });
  bool discarded = false;
  auto capture = std::shared_ptr<void>{
      nullptr, [&](void*) {
        EXPECT_TRUE(transfers.tryAcquireTransferToken("key"));
        discarded = true;
      }};
  auto checkDiscarded = [&](LookupTask task) {
    EXPECT_TRUE(discarded);
    return task;
  };
  auto second = checkDiscarded(
      transfers.coalesceLookup("key", [capture = std::move(capture)] {
        (void)capture;
        return unexpectedLookup();
      }));

  auto producer = start(executor, std::move(first));
  auto follower = start(executor, std::move(second));
  executor.drain();
  EXPECT_FALSE(producer.isReady());
  EXPECT_FALSE(follower.isReady());
  {
    auto signal = gateLifetime.lock();
    ASSERT_NE(signal, nullptr);
    signal->post();
  }
  executor.drain();
  ASSERT_TRUE(producer.isReady());
  ASSERT_TRUE(follower.isReady());
  const auto result = std::move(producer).get();
  expectMiss(result);
  EXPECT_EQ(result, std::move(follower).get());
  EXPECT_TRUE(gateLifetime.expired());
}

CO_TEST(InFlightLookupsTest, TasksCanOutliveRegistryAndTemporaryKey) {
  std::optional<LookupTask> first;
  std::optional<LookupTask> second;
  {
    InFlightTransfers transfers;
    first.emplace(transfers.coalesceLookup(
        std::string(100, 'k'),
        []() -> Task<LookupResult> { co_return std::nullopt; }));
    second.emplace(
        transfers.coalesceLookup(std::string(100, 'k'), unexpectedLookup));
  }
  const auto result = (co_await std::move(*first));
  expectMiss(result);
  EXPECT_EQ(result, (co_await std::move(*second)));
}

CO_TEST(InFlightLookupsTest, DroppingUnstartedLookupUnblocksFollowersWithMiss) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  auto first =
      std::make_optional(transfers.coalesceLookup("key", unexpectedLookup));
  auto follower =
      start(executor, transfers.coalesceLookup("key", unexpectedLookup));
  executor.drain();
  EXPECT_FALSE(follower.isReady());

  first.reset();
  executor.drain();
  CO_ASSERT_TRUE(follower.isReady());
  auto abandoned = std::move(follower).get();
  expectMiss(abandoned);
  auto replacement = (co_await transfers.coalesceLookup(
      "key", []() -> Task<LookupResult> { co_return std::nullopt; }));
  expectMiss(replacement);
  EXPECT_NE(abandoned, replacement);
}

CO_TEST(InFlightLookupsTest, RetainedOldTasksAndResultsDoNotClearReplacement) {
  InFlightTransfers transfers;
  auto old = transfers.coalesceLookup(
      "key", []() -> Task<LookupResult> { co_return std::nullopt; });
  auto lateOld = transfers.coalesceLookup("key", unexpectedLookup);
  auto retained = (co_await std::move(old));
  auto replacement =
      transfers.coalesceLookup("key", []() -> Task<LookupResult> {
        co_return makeError(Error::Code::FIND_FAILED, "replacement");
      });

  EXPECT_EQ(retained, (co_await std::move(lateOld)));
  retained.reset();
  auto joined = transfers.coalesceLookup("key", unexpectedLookup);
  const auto result = (co_await std::move(replacement));
  EXPECT_EQ(result, (co_await std::move(joined)));
  CO_ASSERT_TRUE(result->hasError());
  EXPECT_EQ(result->error().error_, "replacement");
}

CO_TEST(InFlightLookupsTest, LookupSurvivesEvictionAndPromotion) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  const auto gate = std::make_shared<folly::coro::Baton>();
  auto eviction = transfers.tryAcquireTransferToken("key");
  CO_ASSERT_TRUE(eviction);
  auto lookup = start(executor, transfers.coalesceLookup(
                                    "key", [gate] { return missAfter(gate); }));
  auto evictionWait = start(executor, transfers.waitForTransfer("key"));
  executor.drain();
  EXPECT_FALSE(evictionWait.isReady());

  eviction.reset();
  executor.drain();
  CO_ASSERT_TRUE(evictionWait.isReady());
  std::move(evictionWait).get();
  EXPECT_FALSE(lookup.isReady());
  auto promotion = transfers.tryAcquireTransferToken("key");
  CO_ASSERT_TRUE(promotion);
  auto joined = transfers.coalesceLookup("key", unexpectedLookup);
  promotion.reset();
  executor.drain();
  EXPECT_FALSE(lookup.isReady());

  gate->post();
  executor.drain();
  CO_ASSERT_TRUE(lookup.isReady());
  EXPECT_EQ(std::move(lookup).get(), (co_await std::move(joined)));
}

CO_TEST(InFlightLookupsTest, PendingAndHeldMutationPreserveLookup) {
  folly::ManualExecutor executor;
  InFlightTransfers transfers;
  const auto gate = std::make_shared<folly::coro::Baton>();
  auto transfer = transfers.tryAcquireTransferToken("key");
  CO_ASSERT_TRUE(transfer);
  auto lookup = start(executor, transfers.coalesceLookup(
                                    "key", [gate] { return missAfter(gate); }));
  auto mutation =
      start(executor,
            transfers.lockForOperation(
                "key", InFlightTransfers::TransferPolicy::CancelAndWait));
  executor.drain();
  EXPECT_FALSE(mutation.isReady());
  auto pendingJoin = transfers.coalesceLookup("key", unexpectedLookup);

  transfer.reset();
  executor.drain();
  CO_ASSERT_TRUE(mutation.isReady());
  auto guard = std::move(mutation).get();
  EXPECT_FALSE(lookup.isReady());
  auto heldJoin = transfers.coalesceLookup("key", unexpectedLookup);
  EXPECT_FALSE(transfers.tryAcquireTransferToken("key"));

  gate->post();
  executor.drain();
  CO_ASSERT_TRUE(lookup.isReady());
  const auto result = std::move(lookup).get();
  EXPECT_EQ(result, (co_await std::move(pendingJoin)));
  EXPECT_EQ(result, (co_await std::move(heldJoin)));
  EXPECT_FALSE(transfers.tryAcquireTransferToken("key"));
  const auto independent = (co_await transfers.coalesceLookup(
      "key", []() -> Task<LookupResult> { co_return std::nullopt; }));
  expectMiss(independent);
  EXPECT_NE(result, independent);
  guard = {};
  EXPECT_TRUE(transfers.tryAcquireTransferToken("key"));
}

TEST(InFlightLookupsTest, IgnoresPrecancelledCallers) {
  expectCancellationIgnored(true);
}

TEST(InFlightLookupsTest, IgnoresCancellationAfterSuspension) {
  expectCancellationIgnored(false);
}

CO_TEST(InFlightLookupsTest, SharedHitPinsRemovedItemForLateAwait) {
  test::RAMCacheFactory factory;
  auto component = factory.create();
  CO_ASSERT_NE(component, nullptr);
  const std::string key = "key";
  constexpr std::string_view value = "pinned value";
  constexpr uint32_t valueSize{value.size()};
  {
    auto allocated = (co_await component->allocate(
        key, valueSize, facebook::cachelib::util::getCurrentTimeSec(), 0));
    CO_ASSERT_TRUE(allocated.hasValue());
    auto descriptor = std::move(allocated).value();
    std::memcpy(descriptor.mutableData(), value.data(), value.size());
    CO_ASSERT_TRUE((co_await component->insert(std::move(descriptor).release()))
                       .hasValue());
    auto found = (co_await component->find(key));
    CO_ASSERT_TRUE(found.hasValue());
    CO_ASSERT_TRUE(found.value());
    CO_ASSERT_TRUE(found.value()->isHandleBacked());

    SharedLookupResult retained;
    {
      InFlightTransfers transfers;
      auto first = transfers.coalesceLookup(
          key,
          [handle = std::move(*found.value()).release()]() mutable
              -> Task<LookupResult> {
            co_return std::optional{std::move(handle)};
          });
      auto late = transfers.coalesceLookup(key, unexpectedLookup);
      // Keep only the unawaited task alive across removal.
      auto result = (co_await std::move(first));
      std::weak_ptr identity = result;
      result.reset();
      auto removed = (co_await component->remove(key));
      CO_ASSERT_TRUE(removed.hasValue());
      EXPECT_TRUE(removed.value());
      auto missing = (co_await component->find(key));
      CO_ASSERT_TRUE(missing.hasValue());
      EXPECT_FALSE(missing.value());

      retained = (co_await std::move(late));
      EXPECT_EQ(retained, identity.lock());
    }
    CO_ASSERT_NE(retained, nullptr);
    CO_ASSERT_TRUE(retained->hasValue());
    CO_ASSERT_TRUE(retained->value());
    const auto& handle = *retained->value();
    EXPECT_EQ(handle->getKey().str(), key);
    EXPECT_EQ(std::string_view(static_cast<const char*>(handle->getMemory()),
                               handle->getMemorySize()),
              value);
  }
  EXPECT_TRUE(component->shutdown().hasValue());
}

namespace {

folly::coro::Task<UnitResult> insertLookupTestValue(
    CacheComponent& component,
    const std::string& key,
    const std::string& value,
    uint32_t creationTime = facebook::cachelib::util::getCurrentTimeSec(),
    uint32_t ttlSecs = 0) {
  auto allocated = co_await component.allocate(
      key, static_cast<uint32_t>(value.size()), creationTime, ttlSecs);
  if (allocated.hasError()) {
    co_return folly::makeUnexpected(std::move(allocated).error());
  }
  auto descriptor = std::move(allocated).value();
  std::memcpy(descriptor.mutableData(), value.data(), value.size());
  co_return co_await component.insert(std::move(descriptor).release());
}

template <typename Factory>
class ReadHandleCloneComponentTest : public ::testing::Test {
 protected:
  void SetUp() override {
    component_ = factory_.create();
    ASSERT_NE(component_, nullptr);
  }

  void TearDown() override { EXPECT_TRUE(component_->shutdown().hasValue()); }

  Factory factory_;
  std::unique_ptr<CacheComponent> component_;
};

using CloneFactories = ::testing::Types<test::RAMCacheFactory,
                                        test::FlashCacheFactory,
                                        test::ConsistentFlashCacheFactory>;
TYPED_TEST_SUITE(ReadHandleCloneComponentTest, CloneFactories);

std::string readLookupTestValue(const ReadHandle& handle) {
  return {static_cast<const char*>(handle->getMemory()),
          handle->getMemorySize()};
}

} // namespace

CO_TYPED_TEST(ReadHandleCloneComponentTest,
              ClonedSharedHitOutlivesLookupAndReplacement) {
  auto& component = *this->component_;
  const std::string key = "key";
  const std::string value = "original value";
  const std::string replacementValue = "replacement value";
  const auto creationTime = facebook::cachelib::util::getCurrentTimeSec();
  constexpr uint32_t ttlSecs = 3600;
  CO_ASSERT_TRUE((co_await insertLookupTestValue(component, key, value,
                                                 creationTime, ttlSecs))
                     .hasValue());

  std::array<std::optional<ReadHandle>, 2> clones;
  {
    InFlightTransfers transfers;
    auto found = co_await component.find(key);
    CO_ASSERT_TRUE(found.hasValue());
    CO_ASSERT_TRUE(found.value());
    CO_ASSERT_TRUE(found.value()->isHandleBacked());
    auto first = transfers.coalesceLookup(
        key,
        [handle = std::move(*found.value()).release()]() mutable
            -> Task<LookupResult> {
          co_return std::optional{std::move(handle)};
        });
    auto second = transfers.coalesceLookup(key, unexpectedLookup);

    auto firstResult = co_await std::move(first);
    CO_ASSERT_NE(firstResult, nullptr);
    CO_ASSERT_TRUE(firstResult->hasValue());
    CO_ASSERT_TRUE(firstResult->value());
    auto firstClone = firstResult->value()->clone();
    CO_ASSERT_TRUE(firstClone.hasValue());
    clones[0].emplace(std::move(firstClone).value());
    if constexpr (std::is_same_v<TypeParam, test::RAMCacheFactory>) {
      EXPECT_EQ(clones[0]->get(), firstResult->value()->get());
    } else {
      EXPECT_NE(clones[0]->get(), firstResult->value()->get());
    }

    auto removed = co_await component.remove(key);
    CO_ASSERT_TRUE(removed.hasValue());
    EXPECT_TRUE(removed.value());
    CO_ASSERT_TRUE(
        (co_await insertLookupTestValue(component, key, replacementValue))
            .hasValue());
    auto replacement = co_await component.find(key);
    CO_ASSERT_TRUE(replacement.hasValue());
    CO_ASSERT_TRUE(replacement.value());
    auto replacementHandle = std::move(*replacement.value()).release();
    EXPECT_NE(replacementHandle.get(), clones[0]->get());
    EXPECT_EQ(readLookupTestValue(replacementHandle), replacementValue);

    auto secondResult = co_await std::move(second);
    EXPECT_EQ(firstResult, secondResult);
    auto secondClone = secondResult->value()->clone();
    CO_ASSERT_TRUE(secondClone.hasValue());
    clones[1].emplace(std::move(secondClone).value());
    if constexpr (std::is_same_v<TypeParam, test::RAMCacheFactory>) {
      EXPECT_EQ(clones[0]->get(), clones[1]->get());
    } else {
      EXPECT_NE(clones[0]->get(), clones[1]->get());
    }
  }

  for (const auto& clone : clones) {
    CO_ASSERT_TRUE(clone);
    EXPECT_EQ((*clone)->getKey().str(), key);
    EXPECT_EQ(readLookupTestValue(*clone), value);
    EXPECT_EQ((*clone)->getCreationTime(), creationTime);
    EXPECT_EQ((*clone)->getExpiryTime(), creationTime + ttlSecs);
  }
  clones[0].reset();
  EXPECT_EQ(readLookupTestValue(*clones[1]), value);
  clones[1].reset();
}

CO_TYPED_TEST(ReadHandleCloneComponentTest,
              ClonesOutliveMovedSourceAndReleaseIndependently) {
  auto& component = *this->component_;
  for (size_t firstReleased : {0u, 1u}) {
    const std::string key = "independent_release";
    const std::string value = "clone value";
    CO_ASSERT_TRUE(
        (co_await insertLookupTestValue(component, key, value)).hasValue());
    std::array<std::optional<ReadHandle>, 2> clones;
    {
      auto found = co_await component.find(key);
      CO_ASSERT_TRUE(found.hasValue());
      CO_ASSERT_TRUE(found.value());
      auto source = std::move(*found.value()).release();
      auto firstClone = source.clone();
      CO_ASSERT_TRUE(firstClone.hasValue());
      clones[0].emplace(std::move(firstClone).value());
      auto moved = std::move(source);
      // NOLINTNEXTLINE(bugprone-use-after-move)
      auto movedFromClone = source.clone();
      CO_ASSERT_TRUE(movedFromClone.hasError());
      EXPECT_EQ(movedFromClone.error().code_, Error::Code::INVALID_ARGUMENTS);
      EXPECT_EQ(readLookupTestValue(moved), value);
      auto secondClone = moved.clone();
      CO_ASSERT_TRUE(secondClone.hasValue());
      clones[1].emplace(std::move(secondClone).value());
    }
    EXPECT_EQ(readLookupTestValue(*clones[0]), value);
    EXPECT_EQ(readLookupTestValue(*clones[1]), value);
    clones[firstReleased].reset();
    auto& retained = clones[1 - firstReleased];
    EXPECT_EQ(readLookupTestValue(*retained), value);
    EXPECT_TRUE((co_await component.remove(std::move(*retained))).hasValue());
    retained.reset();
    auto missing = co_await component.find(key);
    CO_ASSERT_TRUE(missing.hasValue());
    EXPECT_FALSE(missing.value());
  }
}

CO_TYPED_TEST(ReadHandleCloneComponentTest, EmptyClonePreservesKeyAndMetadata) {
  auto& component = *this->component_;
  const std::string key = "empty_clone";
  const auto creationTime = facebook::cachelib::util::getCurrentTimeSec();
  constexpr uint32_t ttlSecs = 3600;
  CO_ASSERT_TRUE((co_await insertLookupTestValue(component, key, "",
                                                 creationTime, ttlSecs))
                     .hasValue());
  std::optional<ReadHandle> retained;
  {
    auto found = co_await component.find(key);
    CO_ASSERT_TRUE(found.hasValue());
    CO_ASSERT_TRUE(found.value());
    const auto source = std::move(*found.value()).release();
    auto clone = source.clone();
    CO_ASSERT_TRUE(clone.hasValue());
    retained.emplace(std::move(clone).value());
  }
  CO_ASSERT_TRUE(*retained);
  EXPECT_EQ((*retained)->getMemorySize(), 0);
  EXPECT_EQ((*retained)->getKey().str(), key);
  EXPECT_EQ((*retained)->getCreationTime(), creationTime);
  EXPECT_EQ((*retained)->getExpiryTime(), creationTime + ttlSecs);
  retained.reset();
}

CO_TYPED_TEST(ReadHandleCloneComponentTest, ConcurrentClonesPreserveSource) {
  auto& component = *this->component_;
  const std::string key = "concurrent_clones";
  const std::string value(256, 'v');
  constexpr size_t iterations = 64;
  CO_ASSERT_TRUE(
      (co_await insertLookupTestValue(component, key, value)).hasValue());
  {
    auto found = co_await component.find(key);
    CO_ASSERT_TRUE(found.hasValue());
    CO_ASSERT_TRUE(found.value());
    const auto source = std::move(*found.value()).release();
    const auto lifecycleCount = [&] {
      if constexpr (std::is_same_v<TypeParam, test::RAMCacheFactory>) {
        return static_cast<RAMCacheComponent&>(component)
            .get()
            .getNumActiveHandles();
      } else {
        return component.getStats().release_.throughput_.calls_;
      }
    };
    const auto countBefore = lifecycleCount();
    struct WorkerResult {
      size_t completed{0};
      bool valid{true};
    };
    std::array<WorkerResult, 4> results{};
    std::array<std::thread, 4> threads;
    std::promise<void> start;
    auto ready = start.get_future().share();
    for (size_t worker = 0; worker < threads.size(); ++worker) {
      threads[worker] = std::thread([&, worker] {
        ready.wait();
        for (size_t iteration = 0; iteration < iterations; ++iteration) {
          auto clone = source.clone();
          if (clone.hasError() || !clone.value()) {
            results[worker].valid = false;
            return;
          }
          results[worker].valid &= clone.value()->getKey().str() == key &&
                                   readLookupTestValue(clone.value()) == value;
          ++results[worker].completed;
        }
      });
    }
    start.set_value();
    for (auto& thread : threads) {
      thread.join();
    }
    for (const auto& result : results) {
      EXPECT_EQ(result.completed, iterations);
      EXPECT_TRUE(result.valid);
    }
    EXPECT_EQ(readLookupTestValue(source), value);
    if constexpr (std::is_same_v<TypeParam, test::RAMCacheFactory>) {
      EXPECT_EQ(lifecycleCount(), countBefore);
    } else {
      EXPECT_EQ(lifecycleCount(), countBefore + threads.size() * iterations);
    }
  }
  EXPECT_TRUE((co_await component.remove(key)).hasValue());
}
