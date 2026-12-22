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
#include <folly/executors/ManualExecutor.h>
#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/interface/EvictionForwarder.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/TransferExecutor.h"
#include "cachelib/interface/components/RAMCacheComponent.h"
#include "cachelib/interface/tests/Utils.h"

using namespace facebook::cachelib::interface;

namespace {

constexpr uint32_t kAllocSize{8 * 1024};
constexpr uint32_t kValueSize{7 * 1024};
// Enough single-slab allocations to evict key_0 and key_1.
constexpr size_t kNumItems{facebook::cachelib::Slab::kSize / kAllocSize + 2};

std::unique_ptr<RAMCacheComponent> makeRAMCache(
    const std::string& name,
    EvictionAdmissionCallback evictionAdmissionCallback) {
  facebook::cachelib::LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize(2 * facebook::cachelib::Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;

  auto cache = RAMCacheComponent::create(
      std::move(config),
      RAMCacheComponent::PoolConfig{
          .name_ = name,
          .size_ = facebook::cachelib::Slab::kSize,
          .allocSizes_ = std::set<uint32_t>{kAllocSize},
          .mmConfig_ = {},
          .ensureProvisionable_ = true,
      },
      RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery(),
      RAMCacheComponent::LatencySamplingConfig{},
      {},
      std::move(evictionAdmissionCallback));
  return std::make_unique<RAMCacheComponent>(std::move(cache).value());
}

std::string keyOf(size_t i) { return "key_" + std::to_string(i); }

std::string valueOf(size_t i) {
  auto value = std::to_string(i);
  value.resize(kValueSize, 'x');
  return value;
}

class EvictionForwarderTest : public ::testing::Test {
 protected:
  void TearDown() override {
    EXPECT_OK(source_->shutdown());
    executor_.closeAndDrain();
    EXPECT_OK(destination_->shutdown());
  }

  // Fills the source past capacity; LRU evicts key_0 first, then key_1.
  folly::coro::movable_task<void> fillSource() {
    for (size_t i = 0; i < kNumItems; ++i) {
      const auto value = valueOf(i);
      auto allocated = CO_ASSERT_OK(
          co_await source_->allocate(keyOf(i), value.size(), 100, 0));
      std::memcpy(allocated.mutableData(), value.data(), value.size());
      CO_ASSERT_OK(co_await source_->insert(std::move(allocated).release()));
    }
  }

  std::optional<std::string> destinationValue(size_t i) {
    auto found =
        folly::coro::blockingWait(destination_->find(keyOf(i))).value();
    if (!found.has_value()) {
      return std::nullopt;
    }
    return std::string(static_cast<const char*>(found->data()), found->size());
  }

  std::shared_ptr<CompositionStatsCollector> stats_{
      std::make_shared<CompositionStatsCollector>()};
  InFlightTransfers transfers_{stats_};
  MemcpyConnector connector_;
  std::unique_ptr<RAMCacheComponent> destination_{
      makeRAMCache("EvictionForwarderDestination", {})};
  TransferExecutor executor_{1, stats_};
  EvictionForwarder forwarder_{transfers_, executor_, *destination_, connector_,
                               stats_};
  std::unique_ptr<RAMCacheComponent> source_{
      makeRAMCache("EvictionForwarderSource", forwarder_.callback())};
};

CO_TEST_F(EvictionForwarderTest, ForwardsEvictedItem) {
  co_await fillSource();
  executor_.closeAndDrain();

  EXPECT_EQ(destinationValue(0), valueOf(0));
  EXPECT_EQ(destinationValue(1), valueOf(1));
  EXPECT_EQ(stats_->evictionsDiscarded.get(), 0);
}

CO_TEST_F(EvictionForwarderTest, DropsEvictionWhileKeyIsMutating) {
  {
    auto guard = co_await transfers_.lockForOperation(
        keyOf(0), InFlightTransfers::TransferPolicy::CancelAndWait);
    co_await fillSource();
  }
  executor_.closeAndDrain();

  EXPECT_EQ(destinationValue(0), std::nullopt);
  EXPECT_EQ(destinationValue(1), valueOf(1));
}

CO_TEST_F(EvictionForwarderTest, DropsEvictionWhileTransferIsActive) {
  {
    auto active = transfers_.tryAcquireTransferToken(keyOf(0));
    CO_ASSERT_TRUE(active.has_value());
    co_await fillSource();
  }
  executor_.closeAndDrain();

  EXPECT_EQ(destinationValue(0), std::nullopt);
  EXPECT_EQ(destinationValue(1), valueOf(1));
}

CO_TEST_F(EvictionForwarderTest, FailedMarkDoesNotRetainToken) {
  const auto key = keyOf(0);
  auto allocated =
      CO_ASSERT_OK(co_await source_->allocate(key, kValueSize, 100, 0));
  auto handle = std::move(allocated).release();
  size_t markCalls = 0;
  auto completion = forwarder_.callback()(*handle, [&] {
    ++markCalls;
    return false;
  });

  EXPECT_FALSE(completion);
  EXPECT_EQ(markCalls, 1);
  EXPECT_TRUE(transfers_.tryAcquireTransferToken(key).has_value());
  EXPECT_EQ(destinationValue(0), std::nullopt);
}

CO_TEST_F(EvictionForwarderTest, CountsDiscardedCompletionExactlyOnce) {
  const auto key = keyOf(0);
  auto allocated =
      CO_ASSERT_OK(co_await source_->allocate(key, kValueSize, 100, 0));
  auto handle = std::move(allocated).release();
  auto completion = forwarder_.callback()(*handle, [] { return true; });
  CO_ASSERT_TRUE(completion);
  EXPECT_EQ(stats_->evictionsAdmitted.get(), 1);
  EXPECT_EQ(stats_->evictionsDiscarded.get(), 0);
  EXPECT_FALSE(transfers_.tryAcquireTransferToken(key).has_value());

  auto moved = std::move(completion);
  completion = nullptr;
  EXPECT_EQ(stats_->evictionsDiscarded.get(), 0);
  moved = nullptr;
  executor_.drain();
  EXPECT_TRUE(transfers_.tryAcquireTransferToken(key).has_value());
  EXPECT_EQ(stats_->evictionsDiscarded.get(), 1);
  EXPECT_EQ(stats_->evictionsSubmitted.get(), 0);
  EXPECT_EQ(stats_->evictionsPublished.get(), 0);
  EXPECT_EQ(stats_->evictionsCancelled.get(), 0);
  EXPECT_EQ(stats_->evictionsFailed.get(), 0);
  EXPECT_EQ(destinationValue(0), std::nullopt);
}

CO_TEST_F(EvictionForwarderTest, RejectedAdmissionStillMarksExactlyOnce) {
  const auto key = keyOf(0);
  auto allocated =
      CO_ASSERT_OK(co_await source_->allocate(key, kValueSize, 100, 0));
  auto handle = std::move(allocated).release();
  auto guard = co_await transfers_.lockForOperation(
      key, InFlightTransfers::TransferPolicy::CancelAndWait);
  size_t markCalls = 0;
  auto completion = forwarder_.callback()(*handle, [&] {
    ++markCalls;
    return true;
  });
  EXPECT_FALSE(completion);
  EXPECT_EQ(markCalls, 1);
  EXPECT_EQ(destinationValue(0), std::nullopt);
}

TEST_F(EvictionForwarderTest, MutationAfterSourceMarkCancelsOriginalTransfer) {
  struct AdmissionPause {
    std::mutex mutex;
    std::condition_variable cv;
    bool paused = false;
    bool resume = false;
  };
  auto pause = std::make_shared<AdmissionPause>();
  const auto key = keyOf(0);
  source_ = makeRAMCache(
      "EvictionForwarderPausedSource",
      [pause, key, admission = forwarder_.callback()](
          const CacheItem& item,
          const std::function<bool()>& mark) -> EvictionCompletion {
        auto completion = admission(item, mark);
        if (item.getKey().str() == key && completion) {
          std::unique_lock lock{pause->mutex};
          pause->paused = true;
          pause->cv.notify_all();
          EXPECT_TRUE(pause->cv.wait_for(lock, std::chrono::seconds(10),
                                         [&] { return pause->resume; }));
        }
        return completion;
      });

  auto filling = std::async(std::launch::async,
                            [&] { folly::coro::blockingWait(fillSource()); });
  bool sawPause;
  {
    std::unique_lock lock{pause->mutex};
    sawPause = pause->cv.wait_for(lock, std::chrono::seconds(5),
                                  [&] { return pause->paused; });
  }
  auto release = [pause] {
    {
      std::lock_guard lock{pause->mutex};
      pause->resume = true;
    }
    pause->cv.notify_all();
  };
  if (!sawPause) {
    release();
    filling.get();
    FAIL() << "source eviction did not reach admission pause";
  }

  folly::ManualExecutor mutationExecutor;
  auto mutation =
      folly::coro::co_withExecutor(
          &mutationExecutor,
          transfers_.lockForOperation(
              key, InFlightTransfers::TransferPolicy::CancelAndWait))
          .start();
  mutationExecutor.drain();
  EXPECT_FALSE(mutation.isReady())
      << "mutation must wait for the original eviction completion";
  release();
  filling.get();
  mutationExecutor.drain();
  ASSERT_TRUE(mutation.isReady());
  {
    auto guard = std::move(mutation).get();
    EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(source_->remove(key))));
    EXPECT_FALSE(
        ASSERT_OK(folly::coro::blockingWait(destination_->remove(key))));
  }
  executor_.closeAndDrain();

  EXPECT_EQ(destinationValue(0), std::nullopt);
  EXPECT_TRUE(transfers_.tryAcquireTransferToken(key).has_value());
}

TEST_F(EvictionForwarderTest,
       CancelledCompletionReleasesTokenBeforeDestruction) {
  const auto key = keyOf(0);
  auto allocated = ASSERT_OK(
      folly::coro::blockingWait(source_->allocate(key, kValueSize, 100, 0)));
  auto handle = std::move(allocated).release();
  auto completion = forwarder_.callback()(*handle, [] { return true; });
  ASSERT_TRUE(completion);

  folly::ManualExecutor mutationExecutor;
  auto mutation = folly::coro::co_withExecutor(&mutationExecutor,
                                               transfers_.cancelAndWait(key))
                      .start();
  mutationExecutor.drain();
  EXPECT_FALSE(mutation.isReady());

  completion(*handle);
  mutationExecutor.drain();
  EXPECT_TRUE(mutation.isReady());
  // Release the callback only after checking whether the mutation completed.
  completion = nullptr;
  mutationExecutor.drain();
  ASSERT_TRUE(mutation.isReady());
  std::move(mutation).get();

  executor_.closeAndDrain();
  EXPECT_EQ(destinationValue(0), std::nullopt);
  EXPECT_TRUE(transfers_.tryAcquireTransferToken(key).has_value());
}

CO_TEST_F(EvictionForwarderTest, ReleasesTokenWhenExecutorIsClosed) {
  executor_.closeAndDrain();
  co_await fillSource();

  EXPECT_TRUE(transfers_.tryAcquireTransferToken(keyOf(0)).has_value());
  EXPECT_EQ(destinationValue(0), std::nullopt);
}

} // namespace
