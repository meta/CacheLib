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

#include "cachelib/interface/TransferExecutor.h"

#include <folly/ScopeGuard.h>
#include <folly/coro/Baton.h>
#include <folly/coro/ViaIfAsync.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <folly/logging/xlog.h>

#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>

namespace facebook::cachelib::interface {

namespace {

size_t validateNumThreads(size_t numThreads) {
  if (numThreads == 0) {
    throw std::invalid_argument("numThreads must be > 0");
  }
  return numThreads;
}

struct Preparation {
  std::optional<Result<AllocatedDescriptor>> result_;
  folly::coro::Baton finished_;
};

} // namespace

struct TransferExecutor::Activity {
  explicit Activity(TransferExecutor& owner) : executor(&owner) {
    std::lock_guard lock{executor->activityMutex_};
    ++executor->pendingWork_;
  }
  Activity(const Activity&) = delete;
  Activity& operator=(const Activity&) = delete;
  Activity(Activity&& other) noexcept
      : executor(std::exchange(other.executor, nullptr)) {}
  Activity& operator=(Activity&&) = delete;
  ~Activity() {
    if (executor) {
      std::lock_guard lock{executor->activityMutex_};
      if (--executor->pendingWork_ == 0) {
        executor->activityFinished_.notify_all();
      }
    }
  }

  TransferExecutor* executor;
};

struct TransferExecutor::Transfer {
  // Last to release, after payload cleanup and token waiter resumption.
  Activity activity;
  // Destroy the payload before releasing its registration.
  InFlightTransfers::TransferToken token;
  ReadDescriptor source;
  // Promotions return a prepared allocation to the lookup instead of
  // publishing it here.
  std::shared_ptr<Preparation> preparation;
};

TransferExecutor::TransferExecutor(
    size_t numThreads, std::shared_ptr<CompositionStatsCollector> stats)
    : stats_(std::move(stats)),
      executor_(validateNumThreads(numThreads),
                std::make_shared<folly::NamedThreadFactory>("transfer")) {}

TransferExecutor::~TransferExecutor() { closeAndDrain(); }

UnitResult TransferExecutor::submit(
    DetachedItem item,
    CacheComponent& destination,
    Connector& connector,
    InFlightTransfers::TransferToken token) noexcept {
  Transfer transfer{
      Activity{*this}, std::move(token), ReadDescriptor(std::move(item)), {}};
  std::shared_lock lock{admissionMutex_};
  if (!accepting_) {
    stats_->evictionsFailed.inc();
    return makeError(Error::Code::SHUTDOWN_FAILED,
                     "transfer executor is shutting down");
  }

  scope_.add(folly::coro::co_withExecutor(
      &executor_, transferItem(std::move(transfer), destination, connector)));
  stats_->evictionsSubmitted.inc();
  return folly::unit;
}

folly::coro::movable_task<Result<AllocatedDescriptor>>
TransferExecutor::preparePromotion(ReadHandle source,
                                   CacheComponent& destination,
                                   Connector& connector) {
  if (!source) {
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "empty promotion source");
  }
  auto preparation = std::make_shared<Preparation>();
  {
    std::shared_lock lock{admissionMutex_};
    if (!accepting_) {
      co_return makeError(Error::Code::SHUTDOWN_FAILED,
                          "transfer executor is shutting down");
    }
    scope_.add(folly::coro::co_withExecutor(
        &executor_,
        transferItem(Transfer{Activity{*this},
                              {},
                              ReadDescriptor(std::move(source)),
                              preparation},
                     destination, connector)));
  }
  co_await preparation->finished_;
  co_return std::move(*preparation->result_);
}

folly::coro::movable_task<void> TransferExecutor::transferItem(
    Transfer transfer, CacheComponent& destination, Connector& connector) {
  auto& preparation = transfer.preparation;
  auto& stats = *stats_;
  bool published = false;
  bool cancelled = false;
  bool publicationStarted = false;
  // Notify after the local source and any failed allocation are released.
  SCOPE_EXIT {
    if (preparation) {
      preparation->finished_.post();
    } else if (!published) {
      if (cancelled) {
        stats.evictionsCancelled.inc();
      } else {
        stats.evictionsFailed.inc();
      }
    }
  };

  // Submitted tasks do not inherit caller cancellation. Only eviction has a
  // cancellation token here, and it is checked between component operations.
  const auto cancellation = transfer.token.getCancellationToken();
  std::string evictionKey;
  auto reportFailure = [&](Error error) {
    if (preparation) {
      preparation->result_.emplace(folly::makeUnexpected(std::move(error)));
    } else {
      XLOG_EVERY_MS(WARN, 1000)
          << "Failed to transfer item " << evictionKey << ": " << error;
    }
  };

  auto reportException = [&](const char* message) {
    if (preparation) {
      reportFailure({Error::Code::FIND_FAILED, message});
    } else {
      XLOG_EVERY_MS(WARN, 1000)
          << "Exception transferring item " << evictionKey << ": " << message;
    }
  };

  try {
    auto source = std::move(transfer.source);
    if (cancellation.isCancellationRequested()) {
      cancelled = true;
      co_return;
    }
    const auto key = source.key();
    const auto size = source.size();
    if (!preparation) {
      evictionKey = key.str();
    }
    const auto creationTime = source.creationTime();
    const auto expiryTime = source.expiryTime();
    if (expiryTime != 0 && expiryTime <= creationTime) {
      reportFailure({Error::Code::INVALID_ARGUMENTS,
                     "transfer source has an invalid expiry time"});
      co_return;
    }
    const auto ttlSecs = expiryTime == 0 ? 0 : expiryTime - creationTime;
    auto allocated = co_await destination.allocate(key, source.size(),
                                                   creationTime, ttlSecs);
    if (cancellation.isCancellationRequested()) {
      cancelled = true;
      co_return;
    }
    if (allocated.hasError()) {
      reportFailure(std::move(allocated).error());
      co_return;
    }

    auto moved = co_await connector.transfer(std::move(source),
                                             std::move(allocated).value());
    if (cancellation.isCancellationRequested()) {
      cancelled = true;
      co_return;
    }
    if (moved.hasError()) {
      reportFailure(std::move(moved).error());
      co_return;
    }
    if (preparation) {
      preparation->result_.emplace(std::move(moved));
      co_return;
    }

    if (!transfer.token.tryStartPublication()) {
      cancelled = true;
      co_return;
    }
    publicationStarted = true;
    auto inserted = co_await destination.insertOrReplace(
        std::move(moved).value().release());
    if (inserted.hasError()) {
      reportFailure(std::move(inserted).error());
    } else {
      published = true;
      stats.evictionsPublished.inc();
      stats.evictionBytes.add(size);
    }
  } catch (const std::exception& error) {
    cancelled = !publicationStarted && cancellation.isCancellationRequested();
    reportException(error.what());
  } catch (...) {
    cancelled = !publicationStarted && cancellation.isCancellationRequested();
    reportException("unknown exception during transfer");
  }
}

void TransferExecutor::drain() {
  std::unique_lock lock{activityMutex_};
  activityFinished_.wait(lock, [this] { return pendingWork_ == 0; });
}

void TransferExecutor::closeAndDrain() noexcept {
  {
    std::unique_lock lock{admissionMutex_};
    if (!accepting_) {
      return;
    }
    accepting_ = false;
  }

  try {
    scope_.cleanup().get();
    executor_.join();
  } catch (const std::exception& e) {
    XLOG(ERR) << "Failed to drain transfer executor: " << e.what();
  }
}

} // namespace facebook::cachelib::interface
