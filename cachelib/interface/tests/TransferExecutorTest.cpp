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
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <cstring>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include "cachelib/common/Time.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/TransferExecutor.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"
#include "cachelib/interface/tests/TransferTestUtils.h"
#include "cachelib/interface/tests/Utils.h"

using namespace facebook::cachelib::interface;
using namespace facebook::cachelib::interface::test;

namespace {

std::string valueOf(const ReadDescriptor& descriptor) {
  return std::string(static_cast<const char*>(descriptor.data()),
                     descriptor.size());
}

class BlockingConnector final : public Connector {
 public:
  explicit BlockingConnector(size_t expectedConcurrentTransfers)
      : expectedConcurrentTransfers_(expectedConcurrentTransfers) {}

  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    {
      std::unique_lock lock{mutex_};
      ++startedTransfers_;
      startedCv_.notify_all();
      releaseCv_.wait(lock, [this] { return released_; });
    }

    std::memcpy(destination.mutableData(), source.data(), source.size());
    co_return std::move(destination);
  }

  bool waitForConcurrentTransfers() {
    std::unique_lock lock{mutex_};
    return startedCv_.wait_for(lock, std::chrono::seconds(5), [this] {
      return startedTransfers_ >= expectedConcurrentTransfers_;
    });
  }

  void release() {
    {
      std::lock_guard lock{mutex_};
      released_ = true;
    }
    releaseCv_.notify_all();
  }

 private:
  const size_t expectedConcurrentTransfers_;
  std::mutex mutex_;
  std::condition_variable startedCv_;
  std::condition_variable releaseCv_;
  size_t startedTransfers_{0};
  bool released_{false};
};

// Suspend without blocking an executor thread. The host wait is bounded, and
// callers release the operation on assertion failures before draining work.
class TransferPause {
 public:
  folly::coro::movable_task<void> wait() {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    EXPECT_FALSE(token.canBeCancelled());
    started_.post();
    co_await released_;
    co_await folly::coro::co_safe_point;
  }

  bool waitUntilStarted() {
    return started_.try_wait_for(std::chrono::seconds(5));
  }

  void release() { released_.post(); }

 private:
  folly::Baton<> started_;
  folly::coro::Baton released_;
};

class PausingConnector final : public Connector {
 public:
  explicit PausingConnector(TransferPause* pause = nullptr, bool fail = false)
      : pause_(pause), fail_(fail) {}

  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    ++calls;
    if (pause_) {
      co_await pause_->wait();
    }
    if (fail_) {
      co_return makeError(Error::Code::INVALID_ARGUMENTS, "transfer failed");
    }
    co_return co_await connector_.transfer(std::move(source),
                                           std::move(destination));
  }

  size_t calls{0};

 private:
  TransferPause* pause_;
  bool fail_;
  MemcpyConnector connector_;
};

class ThrowingConnector final : public Connector {
 public:
  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor, AllocatedDescriptor) override {
    co_await folly::coro::co_safe_point;
    throw std::runtime_error("connector failed");
  }
};

class CascadingConnector final : public Connector {
 public:
  CascadingConnector(TransferExecutor& executor,
                     InFlightTransfers& transfers,
                     CacheComponent& destination,
                     TransferPause& childPause)
      : executor_(executor),
        transfers_(transfers),
        destination_(destination),
        childPause_(childPause) {}

  folly::coro::movable_task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    if (source.key().str() == "parent") {
      auto child = transfers_.tryAcquireTransferToken("child");
      EXPECT_TRUE(child.has_value());
      if (child) {
        EXPECT_OK(executor_.submit(makeDetachedItem("child", "child-value"),
                                   destination_, *this, std::move(*child)));
      }
    } else if (source.key().str() == "child") {
      co_await childPause_.wait();
    }
    co_return co_await connector_.transfer(std::move(source),
                                           std::move(destination));
  }

 private:
  TransferExecutor& executor_;
  InFlightTransfers& transfers_;
  CacheComponent& destination_;
  TransferPause& childPause_;
  MemcpyConnector connector_;
};

// Keep real RAM allocations and cleanup, pausing only the selected operation.
class PausingCacheComponent final : public CacheComponent {
 public:
  PausingCacheComponent(CacheComponent& component,
                        TransferPause* allocationPause,
                        TransferPause* insertionPause,
                        bool failAllocation = false,
                        bool failInsertion = false)
      : CacheComponent({}),
        component_(component),
        allocationPause_(allocationPause),
        insertionPause_(insertionPause),
        failAllocation_(failAllocation),
        failInsertion_(failInsertion) {}

  folly::coro::movable_task<Result<AllocatedDescriptor>> allocate(
      Key key,
      uint32_t size,
      uint32_t creationTime,
      uint32_t ttlSecs) override {
    if (failAllocation_) {
      co_return makeError(Error::Code::NO_SPACE, "allocation failed");
    }
    auto result =
        co_await component_.allocate(key, size, creationTime, ttlSecs);
    if (allocationPause_) {
      co_await allocationPause_->wait();
    }
    co_return result;
  }

  folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
  insertOrReplace(AllocatedHandle&& handle) override {
    if (insertionPause_) {
      co_await insertionPause_->wait();
    }
    if (failInsertion_) {
      co_return makeError(Error::Code::INSERT_FAILED, "insertion failed");
    }
    co_return co_await component_.insertOrReplace(std::move(handle));
  }

  const std::string& getName() const noexcept override {
    return component_.getName();
  }
  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&& handle) override {
    return component_.insert(std::move(handle));
  }
  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    return component_.find(key);
  }
  folly::coro::movable_task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override {
    return component_.findToWrite(key);
  }
  folly::coro::AsyncGenerator<ReadDescriptor> iterator() override {
    return component_.iterator();
  }
  folly::coro::movable_task<Result<bool>> remove(Key key) override {
    return component_.remove(key);
  }
  folly::coro::movable_task<Result<bool>> remove(ReadHandle&& handle) override {
    return component_.remove(std::move(handle));
  }
  UnitResult shutdown() override { return component_.shutdown(); }
  CacheComponentStats getStats() const noexcept override {
    return component_.getStats();
  }

 private:
  // Handles are owned by the underlying component, never this adapter.
  UnitResult writeBack(CacheItem&) override { std::terminate(); }
  void release(CacheItem&, bool) override { std::terminate(); }

  CacheComponent& component_;
  TransferPause* allocationPause_;
  TransferPause* insertionPause_;
  bool failAllocation_;
  bool failInsertion_;
};

ReadHandle insertSource(CacheComponent& source) {
  const auto now = facebook::cachelib::util::getCurrentTimeSec();
  auto allocated = ASSERT_OK(
      folly::coro::blockingWait(source.allocate("key", 5, now, 3600)));
  std::memcpy(allocated.mutableData(), "value", 5);
  auto retained = ASSERT_OK(
      folly::coro::blockingWait(source.insert(std::move(allocated).release())));
  return std::move(retained).value().release();
}

class TransferExecutorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    destination_ = factory_.create();
    ASSERT_NE(destination_, nullptr);
  }

  void TearDown() override { EXPECT_OK(destination_->shutdown()); }

  InFlightTransfers::TransferToken acquire(Key key) {
    return inFlight_.tryAcquireTransferToken(key).value();
  }

  CacheComponentStats componentStats() const {
    return static_cast<const CacheComponentWithStats&>(*destination_)
        .CacheComponentWithStats::getStats();
  }

  folly::coro::movable_task<void> cancelAndWaitForPausedTransfer(
      TransferPause& pause, CacheComponent& destination, Connector& connector) {
    folly::ManualExecutor waiterExecutor;
    TransferExecutor executor;
    SCOPE_EXIT { pause.release(); };

    EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), destination,
                              connector, acquire("key")));
    CO_ASSERT_TRUE(pause.waitUntilStarted());
    auto completed = folly::coro::co_withExecutor(
                         &waiterExecutor, inFlight_.cancelAndWait("key"))
                         .start();
    waiterExecutor.drain();
    EXPECT_FALSE(completed.isReady());
    EXPECT_FALSE(inFlight_.tryAcquireTransferToken("key").has_value());
    EXPECT_EQ(componentStats().release_.throughput_.calls_, 0);

    pause.release();
    while (!completed.isReady()) {
      waiterExecutor.drive();
    }
    EXPECT_NO_THROW(std::move(completed).get());
    EXPECT_TRUE(inFlight_.tryAcquireTransferToken("key").has_value());
    const auto stats = componentStats();
    EXPECT_EQ(stats.allocate_.throughput_.calls_, 1);
    EXPECT_EQ(stats.insertOrReplace_.throughput_.calls_, 0);
    EXPECT_EQ(stats.release_.throughput_.successes_, 1);
    auto found = CO_ASSERT_OK(co_await destination_->find("key"));
    EXPECT_FALSE(found.has_value());
    executor.closeAndDrain();
  }

  InFlightTransfers inFlight_;
  RAMCacheFactory factory_;
  std::unique_ptr<CacheComponent> destination_;
  MemcpyConnector connector_;
};

TEST_F(TransferExecutorTest, PreparesPromotionWithoutPublishingOrRemoving) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  TransferPause pause;
  PausingConnector connector(&pause);
  folly::ManualExecutor waiterExecutor;
  TransferExecutor executor;
  SCOPE_EXIT { pause.release(); };

  auto result = folly::coro::co_withExecutor(
                    &waiterExecutor,
                    executor.preparePromotion(ASSERT_OK(original.clone()),
                                              *destination_, connector))
                    .start();
  waiterExecutor.drain();
  ASSERT_TRUE(pause.waitUntilStarted());
  EXPECT_FALSE(result.isReady());
  auto before = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(before.has_value());
  EXPECT_EQ(before->data(), original->getMemory());
  EXPECT_EQ(valueOf(*before), "value");
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());

  pause.release();
  while (!result.isReady()) {
    waiterExecutor.drive();
  }
  auto prepared = ASSERT_OK(std::move(result).get());
  EXPECT_EQ(std::string(static_cast<const char*>(prepared.mutableData()),
                        prepared.capacity()),
            "value");
  EXPECT_EQ(prepared.creationTime(), original->getCreationTime());
  EXPECT_EQ(prepared.expiryTime(), original->getExpiryTime());
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
  auto after = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(after.has_value());
  EXPECT_EQ(after->data(), original->getMemory());

  auto published = ASSERT_OK(folly::coro::blockingWait(
      destination_->insert(std::move(prepared).release())));
  ASSERT_TRUE(published.has_value());
  EXPECT_EQ(valueOf(*published), "value");
  EXPECT_NE(published->data(), original->getMemory());
  executor.closeAndDrain();
}

TEST_F(TransferExecutorTest, PromotionAllocationFailurePreservesSource) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  PausingCacheComponent destination(*destination_, nullptr, nullptr, true);
  PausingConnector connector;
  TransferExecutor executor;

  auto clone = ASSERT_OK(original.clone());
  EXPECT_ERROR(folly::coro::blockingWait(executor.preparePromotion(
                   std::move(clone), destination, connector)),
               Error::Code::NO_SPACE);
  EXPECT_EQ(connector.calls, 0);
  auto found = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(found->data(), original->getMemory());
  EXPECT_EQ(valueOf(*found), "value");
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
}

TEST_F(TransferExecutorTest, PromotionCopyFailurePreservesSource) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  PausingConnector connector(nullptr, true);
  TransferExecutor executor;

  auto clone = ASSERT_OK(original.clone());
  EXPECT_ERROR(folly::coro::blockingWait(executor.preparePromotion(
                   std::move(clone), *destination_, connector)),
               Error::Code::INVALID_ARGUMENTS);
  auto found = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(found->data(), original->getMemory());
  EXPECT_EQ(valueOf(*found), "value");
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
  EXPECT_EQ(componentStats().release_.throughput_.successes_, 1);
}

TEST_F(TransferExecutorTest, PromotionCopyExceptionPreservesSource) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  ThrowingConnector connector;
  TransferExecutor executor;

  auto clone = ASSERT_OK(original.clone());
  EXPECT_ERROR(folly::coro::blockingWait(executor.preparePromotion(
                   std::move(clone), *destination_, connector)),
               Error::Code::FIND_FAILED);
  auto found = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(found->data(), original->getMemory());
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
  EXPECT_EQ(componentStats().release_.throughput_.successes_, 1);
}

TEST_F(TransferExecutorTest, EvictionCopyExceptionReleasesTransfer) {
  ThrowingConnector connector;
  TransferExecutor executor;

  EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), *destination_,
                            connector, acquire("key")));
  executor.closeAndDrain();

  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
  EXPECT_EQ(componentStats().release_.throughput_.successes_, 1);
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("key").has_value());
}

TEST_F(TransferExecutorTest, PromotionWaitsThroughCancellationAndDrain) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  TransferPause pause;
  PausingConnector connector(&pause);
  folly::ManualExecutor waiterExecutor;
  TransferExecutor executor;
  SCOPE_EXIT { pause.release(); };
  folly::CancellationSource cancellation;
  auto result = folly::coro::co_withExecutor(
                    &waiterExecutor,
                    folly::coro::co_withCancellation(
                        cancellation.getToken(),
                        executor.preparePromotion(ASSERT_OK(original.clone()),
                                                  *destination_, connector)))
                    .start();
  waiterExecutor.drain();
  ASSERT_TRUE(pause.waitUntilStarted());
  cancellation.requestCancellation();
  waiterExecutor.drain();
  EXPECT_FALSE(result.isReady());

  auto drained =
      std::async(std::launch::async, [&] { executor.closeAndDrain(); });
  EXPECT_EQ(drained.wait_for(std::chrono::milliseconds(20)),
            std::future_status::timeout);
  pause.release();
  drained.get();
  while (!result.isReady()) {
    waiterExecutor.drive();
  }
  auto prepared = ASSERT_OK(std::move(result).get());
  EXPECT_EQ(std::string(static_cast<const char*>(prepared.mutableData()),
                        prepared.capacity()),
            "value");
  EXPECT_EQ(connector.calls, 1);
}

TEST_F(TransferExecutorTest, RejectsPromotionAfterClose) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  TransferExecutor executor;
  executor.closeAndDrain();
  auto clone = ASSERT_OK(original.clone());
  EXPECT_ERROR(folly::coro::blockingWait(executor.preparePromotion(
                   std::move(clone), *destination_, connector_)),
               Error::Code::SHUTDOWN_FAILED);
  auto found = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(found->data(), original->getMemory());
  EXPECT_EQ(componentStats().allocate_.throughput_.calls_, 0);
}

TEST_F(TransferExecutorTest, TransfersItem) {
  TransferExecutor executor;

  EXPECT_OK(executor.submit(makeDetachedItem("key", "value", 100, 0),
                            *destination_, connector_, acquire("key")));
  executor.closeAndDrain();

  auto found = ASSERT_OK(folly::coro::blockingWait(destination_->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(found->key().str(), "key");
  EXPECT_EQ(valueOf(*found), "value");
  EXPECT_EQ(found->creationTime(), 100);
  EXPECT_EQ(found->expiryTime(), 0);
}

TEST_F(TransferExecutorTest, LateCancellationDoesNotHideInsertionFailure) {
  auto stats = std::make_shared<CompositionStatsCollector>();
  TransferPause pause;
  PausingCacheComponent destination(*destination_, nullptr, &pause, false,
                                    true);
  TransferExecutor executor(1, stats);
  SCOPE_EXIT { pause.release(); };
  EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), destination,
                            connector_, acquire("key")));
  ASSERT_TRUE(pause.waitUntilStarted());
  inFlight_.cancel("key");
  pause.release();
  executor.drain();

  EXPECT_EQ(stats->evictionsFailed.get(), 1);
  EXPECT_EQ(stats->evictionsCancelled.get(), 0);
  EXPECT_EQ(stats->evictionsPublished.get(), 0);
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key"))));
}

TEST_F(TransferExecutorTest, DrainWaitsForCascadesAndKeepsAdmissionOpen) {
  auto stats = std::make_shared<CompositionStatsCollector>();
  TransferExecutor executor(1, stats);
  TransferPause childPause;
  CascadingConnector connector(executor, inFlight_, *destination_, childPause);
  SCOPE_EXIT {
    childPause.release();
    executor.drain();
  };

  EXPECT_OK(executor.submit(makeDetachedItem("parent", "parent-value"),
                            *destination_, connector, acquire("parent")));
  ASSERT_TRUE(childPause.waitUntilStarted());
  auto drained = std::async(std::launch::async, [&] { executor.drain(); });
  SCOPE_EXIT { childPause.release(); };
  EXPECT_EQ(drained.wait_for(std::chrono::milliseconds(20)),
            std::future_status::timeout);
  childPause.release();
  drained.get();

  EXPECT_EQ(stats->evictionsSubmitted.get(), 2);
  EXPECT_EQ(stats->evictionsPublished.get(), 2);
  EXPECT_EQ(stats->evictionsFailed.get(), 0);
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("parent").has_value());
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("child").has_value());
  auto child =
      ASSERT_OK(folly::coro::blockingWait(destination_->find("child")));
  ASSERT_TRUE(child);
  EXPECT_EQ(valueOf(*child), "child-value");

  EXPECT_OK(executor.submit(makeDetachedItem("next", "next-value"),
                            *destination_, connector_, acquire("next")));
  executor.drain();
  EXPECT_EQ(stats->evictionsSubmitted.get(), 3);
  EXPECT_EQ(stats->evictionsPublished.get(), 3);
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("next").has_value());
  auto next = ASSERT_OK(folly::coro::blockingWait(destination_->find("next")));
  ASSERT_TRUE(next);
  EXPECT_EQ(valueOf(*next), "next-value");
}

TEST_F(TransferExecutorTest, DrainWaitsForPromotionPreparation) {
  auto source = factory_.create();
  ASSERT_NE(source, nullptr);
  SCOPE_EXIT { EXPECT_OK(source->shutdown()); };
  auto original = insertSource(*source);
  TransferPause pause;
  PausingConnector connector(&pause);
  folly::ManualExecutor waiterExecutor;
  TransferExecutor executor;
  SCOPE_EXIT {
    pause.release();
    executor.drain();
  };
  auto result = folly::coro::co_withExecutor(
                    &waiterExecutor,
                    executor.preparePromotion(ASSERT_OK(original.clone()),
                                              *destination_, connector))
                    .start();
  waiterExecutor.drain();
  ASSERT_TRUE(pause.waitUntilStarted());
  auto drained = std::async(std::launch::async, [&] { executor.drain(); });
  SCOPE_EXIT { pause.release(); };
  EXPECT_EQ(drained.wait_for(std::chrono::milliseconds(20)),
            std::future_status::timeout);

  pause.release();
  while (!result.isReady()) {
    waiterExecutor.drive();
  }
  auto prepared = ASSERT_OK(std::move(result).get());
  drained.get();
  EXPECT_EQ(std::string(static_cast<const char*>(prepared.mutableData()),
                        prepared.capacity()),
            "value");
  EXPECT_FALSE(ASSERT_OK(folly::coro::blockingWait(destination_->find("key")))
                   .has_value());
  auto found = ASSERT_OK(folly::coro::blockingWait(source->find("key")));
  ASSERT_TRUE(found);
  EXPECT_EQ(found->data(), original->getMemory());
}

TEST_F(TransferExecutorTest, UsesConfiguredThreadCount) {
  TransferExecutor executor(2);
  BlockingConnector connector(2);

  EXPECT_OK(executor.submit(makeDetachedItem("key1", "value1"), *destination_,
                            connector, acquire("key1")));
  EXPECT_OK(executor.submit(makeDetachedItem("key2", "value2"), *destination_,
                            connector, acquire("key2")));

  EXPECT_TRUE(connector.waitForConcurrentTransfers());
  connector.release();
  executor.closeAndDrain();
}

TEST(TransferExecutorConstructionTest, RejectsZeroThreads) {
  EXPECT_THROW((void)TransferExecutor(0), std::invalid_argument);
}

TEST_F(TransferExecutorTest, DropsItemWithInvalidExpiry) {
  TransferExecutor executor;

  EXPECT_OK(executor.submit(makeDetachedItem("key", "value", 100, 99),
                            *destination_, connector_, acquire("key")));
  executor.closeAndDrain();

  auto found = ASSERT_OK(folly::coro::blockingWait(destination_->find("key")));
  EXPECT_FALSE(found.has_value());
}

TEST_F(TransferExecutorTest, DestructorDrainsAcceptedWork) {
  {
    TransferExecutor executor;
    EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), *destination_,
                              connector_, acquire("key")));
  }

  auto found = ASSERT_OK(folly::coro::blockingWait(destination_->find("key")));
  ASSERT_TRUE(found.has_value());
  EXPECT_EQ(valueOf(*found), "value");
}

TEST_F(TransferExecutorTest, CancellationBeforeStartSkipsAllocation) {
  TransferExecutor executor;
  PausingConnector connector;
  auto transfer = acquire("key");
  inFlight_.cancel("key");

  EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), *destination_,
                            connector, std::move(transfer)));
  executor.closeAndDrain();

  EXPECT_EQ(componentStats().allocate_.throughput_.calls_, 0);
  EXPECT_EQ(connector.calls, 0);
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("key").has_value());
}

CO_TEST_F(TransferExecutorTest, CancelAndWaitDuringAllocationSkipsCopy) {
  TransferPause pause;
  PausingCacheComponent destination(*destination_, &pause, nullptr);
  PausingConnector connector;

  co_await cancelAndWaitForPausedTransfer(pause, destination, connector);
  EXPECT_EQ(connector.calls, 0);
}

CO_TEST_F(TransferExecutorTest, CancelAndWaitDuringCopySkipsInsertion) {
  TransferPause pause;
  PausingConnector connector(&pause);

  co_await cancelAndWaitForPausedTransfer(pause, *destination_, connector);
  EXPECT_EQ(connector.calls, 1);
}

CO_TEST_F(TransferExecutorTest, CancelAndWaitWaitsForCleanupAfterFailure) {
  TransferPause pause;
  PausingConnector connector(&pause, true);

  co_await cancelAndWaitForPausedTransfer(pause, *destination_, connector);
  EXPECT_EQ(connector.calls, 1);
}

CO_TEST_F(TransferExecutorTest, CancelAndWaitDuringInsertionLetsItFinish) {
  TransferPause pause;
  PausingCacheComponent destination(*destination_, nullptr, &pause);
  folly::ManualExecutor waiterExecutor;
  TransferExecutor executor;
  SCOPE_EXIT { pause.release(); };

  EXPECT_OK(executor.submit(makeDetachedItem("key", "value"), destination,
                            connector_, acquire("key")));
  CO_ASSERT_TRUE(pause.waitUntilStarted());
  auto completed = folly::coro::co_withExecutor(&waiterExecutor,
                                                inFlight_.cancelAndWait("key"))
                       .start();
  waiterExecutor.drain();
  EXPECT_FALSE(completed.isReady());
  EXPECT_FALSE(inFlight_.tryAcquireTransferToken("key").has_value());
  auto before = CO_ASSERT_OK(co_await destination_->find("key"));
  EXPECT_FALSE(before.has_value());

  pause.release();
  while (!completed.isReady()) {
    waiterExecutor.drive();
  }
  EXPECT_NO_THROW(std::move(completed).get());

  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("key").has_value());
  auto after = CO_ASSERT_OK(co_await destination_->find("key"));
  CO_ASSERT_TRUE(after.has_value());
  EXPECT_EQ(valueOf(*after), "value");
  executor.closeAndDrain();
}

TEST_F(TransferExecutorTest, RejectsWorkAfterClose) {
  folly::ManualExecutor waiterExecutor;
  TransferExecutor executor;
  executor.closeAndDrain();
  auto transfer = acquire("key");
  auto completed = folly::coro::co_withExecutor(&waiterExecutor,
                                                inFlight_.cancelAndWait("key"))
                       .start();
  waiterExecutor.drain();
  EXPECT_FALSE(completed.isReady());

  EXPECT_ERROR(executor.submit(makeDetachedItem("key", "value"), *destination_,
                               connector_, std::move(transfer)),
               Error::Code::SHUTDOWN_FAILED);
  waiterExecutor.drain();
  ASSERT_TRUE(completed.isReady());
  EXPECT_NO_THROW(std::move(completed).get());
  EXPECT_TRUE(inFlight_.tryAcquireTransferToken("key").has_value());

  auto found = ASSERT_OK(folly::coro::blockingWait(destination_->find("key")));
  EXPECT_FALSE(found.has_value());
}

} // namespace
