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

struct TransferExecutor::Transfer {
  // Destroy the payload before releasing its registration.
  InFlightTransfers::TransferToken token;
  ReadDescriptor source;
  // Promotions return a prepared allocation to the lookup instead of
  // publishing it here.
  std::shared_ptr<Preparation> preparation;
};

TransferExecutor::TransferExecutor(size_t numThreads)
    : executor_(validateNumThreads(numThreads),
                std::make_shared<folly::NamedThreadFactory>("transfer")) {}

TransferExecutor::~TransferExecutor() { closeAndDrain(); }

UnitResult TransferExecutor::submit(
    DetachedItem item,
    CacheComponent& destination,
    Connector& connector,
    InFlightTransfers::TransferToken token) noexcept {
  Transfer transfer{std::move(token), ReadDescriptor(std::move(item)), {}};
  std::shared_lock lock{admissionMutex_};
  if (!accepting_) {
    return makeError(Error::Code::SHUTDOWN_FAILED,
                     "transfer executor is shutting down");
  }

  scope_.add(folly::coro::co_withExecutor(
      &executor_, transferItem(std::move(transfer), destination, connector)));
  return folly::unit;
}

folly::coro::Task<Result<AllocatedDescriptor>>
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
        transferItem(
            Transfer{{}, ReadDescriptor(std::move(source)), preparation},
            destination, connector)));
  }
  co_await preparation->finished_;
  co_return std::move(*preparation->result_);
}

folly::coro::Task<void> TransferExecutor::transferItem(
    Transfer transfer, CacheComponent& destination, Connector& connector) {
  auto& preparation = transfer.preparation;
  // Notify after the local source and any failed allocation are released.
  SCOPE_EXIT {
    if (preparation) {
      preparation->finished_.post();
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
      co_return;
    }
    const auto key = source.key();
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
      co_return;
    }
    if (allocated.hasError()) {
      reportFailure(std::move(allocated).error());
      co_return;
    }

    auto moved = co_await connector.transfer(std::move(source),
                                             std::move(allocated).value());
    if (cancellation.isCancellationRequested()) {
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
      co_return;
    }
    auto inserted = co_await destination.insertOrReplace(
        std::move(moved).value().release());
    if (inserted.hasError()) {
      reportFailure(std::move(inserted).error());
    }
  } catch (const std::exception& error) {
    reportException(error.what());
  } catch (...) {
    reportException("unknown exception during transfer");
  }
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
