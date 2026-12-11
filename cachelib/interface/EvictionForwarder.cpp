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

#include "cachelib/interface/EvictionForwarder.h"

#include <folly/logging/xlog.h>

#include <exception>
#include <optional>
#include <utility>

#include "cachelib/interface/DetachedItem.h"

namespace facebook::cachelib::interface {

namespace {

struct PendingEviction {
  PendingEviction(std::shared_ptr<CompositionStatsCollector> statsValue,
                  InFlightTransfers::TransferToken tokenValue)
      : stats(std::move(statsValue)), token(std::move(tokenValue)) {}
  PendingEviction(const PendingEviction&) = delete;
  PendingEviction& operator=(const PendingEviction&) = delete;
  PendingEviction(PendingEviction&& other) noexcept
      : stats(std::move(other.stats)),
        token(std::move(other.token)),
        pending(std::exchange(other.pending, false)) {}
  PendingEviction& operator=(PendingEviction&&) = delete;
  ~PendingEviction() {
    if (pending) {
      stats->evictionsDiscarded.inc();
    }
  }

  std::shared_ptr<CompositionStatsCollector> stats;
  InFlightTransfers::TransferToken token;
  bool pending{true};
};

} // namespace

EvictionForwarder::EvictionForwarder(
    InFlightTransfers& transfers,
    TransferExecutor& executor,
    CacheComponent& destination,
    Connector& connector,
    std::shared_ptr<CompositionStatsCollector> stats) noexcept
    : stats_(std::move(stats)),
      transfers_(transfers),
      executor_(executor),
      destination_(destination),
      connector_(connector) {}

EvictionAdmissionCallback EvictionForwarder::callback() noexcept {
  return [this](const CacheItem& item, const std::function<bool()>& mark) {
    return prepare(item, mark);
  };
}

EvictionCompletion EvictionForwarder::prepare(
    const CacheItem& item, const std::function<bool()>& mark) noexcept {
  bool markCalled = false;
  auto token = transfers_.tryAcquireTransferToken(item.getKey(), [&] {
    markCalled = true;
    return mark();
  });
  if (!token) {
    stats_->evictionsRejected.inc();
    if (!markCalled) {
      (void)mark();
    }
    return {};
  }

  stats_->evictionsAdmitted.inc();
  return [this, state = PendingEviction{stats_, std::move(*token)}](
             const CacheItem& evicted) mutable noexcept {
    if (!std::exchange(state.pending, false)) {
      return;
    }
    auto transfer = std::move(state.token);
    if (transfer.getCancellationToken().isCancellationRequested()) {
      stats_->evictionsCancelled.inc();
      return;
    }
    try {
      (void)executor_.submit(DetachedItem(evicted), destination_, connector_,
                             std::move(transfer));
    } catch (const std::exception& e) {
      stats_->evictionsFailed.inc();
      XLOG_EVERY_MS(WARN, 1000) << "Could not snapshot eviction: " << e.what();
    }
  };
}

} // namespace facebook::cachelib::interface
