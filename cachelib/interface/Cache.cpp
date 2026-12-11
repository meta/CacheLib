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

#include "cachelib/interface/Cache.h"

#include <folly/logging/xlog.h>

#include <stdexcept>
#include <utility>

#include "cachelib/interface/EvictionForwarder.h"
#include "cachelib/interface/MemcpyConnector.h"

namespace facebook::cachelib::interface {

Cache::Cache(std::unique_ptr<CacheComponent> component) {
  if (!component) {
    throw std::invalid_argument("Cache requires a non-null component");
  }
  components_.push_back(std::move(component));
}

Cache::Cache(std::vector<std::unique_ptr<CacheComponent>> components)
    : Cache(std::move(components), std::make_unique<MemcpyConnector>()) {}

Cache::Cache(std::vector<std::unique_ptr<CacheComponent>> components,
             std::unique_ptr<Connector> connector)
    : connector_(std::move(connector)), components_(std::move(components)) {
  if (components_.empty()) {
    throw std::invalid_argument("Cache requires at least one component");
  }
  for (const auto& component : components_) {
    if (!component) {
      throw std::invalid_argument("Cache requires non-null components");
    }
  }
  if (!connector_) {
    throw std::invalid_argument("Cache requires a non-null connector");
  }
  if (components_.size() > 1) {
    executor_.emplace();
    for (size_t i = 0; i + 1 < components_.size(); ++i) {
      forwarders_.push_back(std::make_unique<EvictionForwarder>(
          inFlight_, *executor_, *components_[i + 1], *connector_));
    }
    for (size_t i = 0; i < forwarders_.size(); ++i) {
      components_[i]->setFrameworkEvictionAdmissionCallback(
          forwarders_[i]->callback());
    }
  }
}

Cache::~Cache() {
  if (executor_) {
    executor_->closeAndDrain();
  }
}

folly::coro::Task<Result<AllocatedHandle>> Cache::allocate(
    Key key, uint32_t valueSize, uint32_t creationTime, uint32_t ttlSecs) {
  auto result = co_await components_.front()->allocate(key, valueSize,
                                                       creationTime, ttlSecs);
  co_return std::move(result).then([](AllocatedDescriptor descriptor) {
    return std::move(descriptor).release();
  });
}

folly::coro::Task<UnitResult> Cache::insert(AllocatedHandle&& handle) {
  auto inserted = co_await components_.front()->insert(std::move(handle));
  if (inserted.hasError()) {
    co_return folly::makeUnexpected(std::move(inserted).error());
  }
  co_return folly::unit;
}

folly::coro::Task<Result<std::optional<AllocatedHandle>>>
Cache::insertOrReplace(AllocatedHandle&& handle) {
  return components_.front()->insertOrReplace(std::move(handle));
}

folly::coro::Task<Result<bool>> Cache::exists(Key key) {
  if (components_.size() == 1) {
    auto result = co_await components_.front()->find(key);
    if (result.hasError()) {
      co_return folly::makeUnexpected(std::move(result).error());
    }
    co_return result->has_value();
  }
  auto result = co_await find(key);
  if (result.hasError()) {
    co_return folly::makeUnexpected(std::move(result).error());
  }
  co_return result->has_value();
}

folly::coro::Task<Cache::FindResult> Cache::findIngress(Key key) {
  auto found = co_await components_.front()->find(key);
  if (found.hasError()) {
    co_return folly::makeUnexpected(std::move(found).error());
  }
  if (!found->has_value()) {
    co_return std::nullopt;
  }
  if (!found->value().isHandleBacked()) {
    co_return makeError(Error::Code::UNIMPLEMENTED,
                        "ingress must return handle-backed descriptors");
  }
  co_return std::move(found).value().value().release();
}

folly::coro::Task<Cache::FindResult> Cache::find(Key key) {
  auto fast = co_await findIngress(key);
  if (components_.size() == 1 || fast.hasError() || fast->has_value()) {
    co_return std::move(fast);
  }
  auto result = co_await inFlight_.coalesceLookup(
      key, [this, key](const InFlightTransfers::LookupScan& scan) {
        return runLookup(key, scan);
      });
  if (result->hasError()) {
    co_return folly::makeUnexpected(result->error());
  }
  if (!result->value()) {
    co_return std::nullopt;
  }
  auto cloned = result->value()->clone();
  if (cloned.hasError()) {
    co_return folly::makeUnexpected(std::move(cloned).error());
  }
  co_return std::move(cloned).value();
}

folly::coro::Task<InFlightTransfers::LookupOutcome> Cache::runLookup(
    Key key, const InFlightTransfers::LookupScan& scan) {
  using Outcome = InFlightTransfers::LookupOutcome;
  for (size_t i = 0; i < components_.size(); ++i) {
    auto found = co_await components_[i]->find(key);
    if (found.hasError()) {
      co_return Outcome{folly::makeUnexpected(std::move(found).error())};
    }
    if (found->has_value()) {
      auto descriptor = std::move(found).value().value();
      if (!descriptor.isHandleBacked()) {
        co_return Outcome{makeError(Error::Code::UNIMPLEMENTED,
                                    "lookup requires a pinned source")};
      }
      if (i == 0) {
        co_return Outcome{
            std::optional<ReadHandle>{std::move(descriptor).release()}};
      }
      if (const auto* token = scan.tryAcquirePromotionToken()) {
        auto promoted = co_await folly::coro::co_awaitTry(
            promote(i, std::move(descriptor).release(), *token));
        if (promoted.hasValue()) {
          co_return std::move(promoted).value();
        }
        if (!scan.isCurrent()) {
          co_return Outcome::retry();
        }
        const auto* error = promoted.tryGetExceptionObject();
        co_return Outcome{
            makeError(Error::Code::FIND_FAILED,
                      error ? error->what() : "promotion failed")};
      }
      co_return Outcome::retry();
    }
    if (!scan.isCurrent()) {
      co_return Outcome::retry();
    }
  }
  co_return Outcome{std::nullopt};
}

folly::coro::Task<InFlightTransfers::LookupOutcome> Cache::promote(
    size_t sourceIndex,
    ReadHandle source,
    const InFlightTransfers::TransferToken& token) {
  using Outcome = InFlightTransfers::LookupOutcome;
  auto cloned = source.clone();
  if (cloned.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(cloned).error())};
  }
  if (!token.tryStartPublication()) {
    co_return Outcome::retry();
  }
  auto prepared = co_await executor_->preparePromotion(
      std::move(cloned).value(), *components_.front(), *connector_);
  if (!token.tryStartPublication()) {
    co_return Outcome::retry();
  }
  if (prepared.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(prepared).error())};
  }
  if (util::isExpired(source->getExpiryTime())) {
    co_return Outcome{std::nullopt};
  }
  auto inserted = co_await components_.front()->insert(
      std::move(prepared).value().release());
  if (inserted.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(inserted).error())};
  }
  if (!*inserted || !inserted->value().isHandleBacked()) {
    co_return Outcome{makeError(Error::Code::UNIMPLEMENTED,
                                "ingress insertion must retain a handle")};
  }
  auto destination = std::move(inserted->value()).release();
  auto removed = co_await folly::coro::co_awaitTry(
      components_[sourceIndex]->remove(std::move(source)));
  if (removed.hasValue() && removed->hasValue() && removed->value()) {
    co_return Outcome{std::optional<ReadHandle>{std::move(destination)}};
  }
  std::optional<Error> removalError;
  if (removed.hasException()) {
    const auto* exception = removed.tryGetExceptionObject();
    removalError.emplace(Error::Code::FIND_FAILED,
                         exception ? exception->what()
                                   : "promotion source removal failed");
  } else if (removed->hasError()) {
    removalError.emplace(std::move(*removed).error());
  }

  // Roll back only the ingress allocation that this promotion published.
  auto rolledBack =
      co_await components_.front()->remove(std::move(destination));
  if (rolledBack.hasError()) {
    if (removalError) {
      XLOG_EVERY_MS(WARN, 1000)
          << "Promotion source removal failed: " << *removalError;
    }
    co_return Outcome{folly::makeUnexpected(std::move(rolledBack).error())};
  }
  if (removalError) {
    co_return Outcome{folly::makeUnexpected(std::move(*removalError))};
  }
  co_return Outcome::retry();
}

folly::coro::Task<Result<std::optional<WriteHandle>>> Cache::findToWrite(
    Key key) {
  auto result = co_await components_.front()->findToWrite(key);
  if (result.hasError()) {
    co_return folly::makeUnexpected(std::move(result).error());
  }
  if (!result->has_value()) {
    co_return std::nullopt;
  }
  co_return std::move(result).value().value().release();
}

folly::coro::AsyncGenerator<ReadHandle> Cache::iterator() {
  for (const auto& component : components_) {
    auto iterator = component->iterator();
    while (auto item = co_await iterator.next()) {
      co_yield std::move(item).value().release();
    }
  }
}

folly::coro::Task<Result<bool>> Cache::remove(Key key) {
  return components_.front()->remove(key);
}

folly::coro::Task<Result<bool>> Cache::remove(ReadHandle&& handle) {
  return components_.front()->remove(std::move(handle));
}

UnitResult Cache::shutdown() {
  if (shutDown_) {
    return folly::unit;
  }
  shutDown_ = true;
  if (executor_) {
    executor_->closeAndDrain();
  }
  std::optional<Error> error;
  for (size_t i = 0; i < components_.size(); ++i) {
    auto result = components_[i]->shutdown();
    if (result.hasError()) {
      XLOG(ERR) << "Cache component " << i
                << " failed to shut down: " << result.error().error_;
      if (!error) {
        error.emplace(std::move(result).error());
      }
    }
  }
  if (error) {
    return folly::makeUnexpected(std::move(*error));
  }
  return folly::unit;
}

} // namespace facebook::cachelib::interface
