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

#include <folly/SharedMutex.h>
#include <folly/coro/AsyncScope.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include <condition_variable>
#include <cstddef>

#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/Connector.h"
#include "cachelib/interface/DetachedItem.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/Result.h"

namespace facebook::cachelib::interface {

/**
 * Asynchronously transfer items between CacheComponents for operations such as
 * eviction and promotion.
 */
class TransferExecutor {
 public:
  explicit TransferExecutor(size_t numThreads = 1,
                            std::shared_ptr<CompositionStatsCollector> stats =
                                std::make_shared<CompositionStatsCollector>());
  ~TransferExecutor();

  TransferExecutor(const TransferExecutor&) = delete;
  TransferExecutor& operator=(const TransferExecutor&) = delete;
  TransferExecutor(TransferExecutor&&) = delete;
  TransferExecutor& operator=(TransferExecutor&&) = delete;

  /**
   * Schedule an item transfer to the destination through the connector.
   * The destination and connector must remain alive until closeAndDrain()
   * returns. The token must belong to the item key and is consumed even if
   * submission fails. An accepted task retains it through resource cleanup.
   *
   * Cancellation is checked before allocation, after allocation, and after
   * copying. Each started component/connector operation finishes normally.
   * The final publication check rejects superseded transfers. A mutation
   * admitted afterward waits for insertion and resource cleanup to finish.
   *
   * @return success if the transfer was accepted for asynchronous execution,
   * or SHUTDOWN_FAILED if shutdown has begun
   */
  UnitResult submit(DetachedItem item,
                    CacheComponent& destination,
                    Connector& connector,
                    InFlightTransfers::TransferToken token) noexcept;

  /**
   * Allocate and copy a pinned source on the transfer executor without
   * publishing the destination or removing the source.
   *
   * The caller retains its own source reference for final identity validation.
   * Accepted preparation is drained by closeAndDrain(); awaiting it always
   * waits for the copy and source-reference cleanup, regardless of caller
   * cancellation. Allocation and copy failures, including exceptions from a
   * component or connector, are reported as errors. Components and connector
   * must outlive preparation and the returned destination allocation.
   */
  folly::coro::movable_task<Result<AllocatedDescriptor>> preparePromotion(
      ReadHandle source, CacheComponent& destination, Connector& connector);

  /**
   * Wait for accepted work, its cleanup, and any transfers it creates.
   * Admission remains open. Call only after external producers stop, from a
   * thread other than an executor worker.
   */
  void drain();

  /**
   * Stop accepting work. The first caller waits for every accepted transfer to
   * finish. Concurrent callers return once shutdown has begun.
   */
  void closeAndDrain() noexcept;

 private:
  struct Activity;
  struct Transfer;
  folly::coro::movable_task<void> transferItem(Transfer transfer,
                                               CacheComponent& destination,
                                               Connector& connector);

  std::shared_ptr<CompositionStatsCollector> stats_;
  std::mutex activityMutex_;
  std::condition_variable activityFinished_;
  size_t pendingWork_{0};

  // Coordinates admission with shutdown without serializing submissions.
  folly::SharedMutex admissionMutex_;
  bool accepting_{true};
  folly::CPUThreadPoolExecutor executor_;
  folly::coro::AsyncScope scope_;
};

} // namespace facebook::cachelib::interface
