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

#include <folly/ScopeGuard.h>
#include <folly/coro/WithCancellation.h>
#include <folly/logging/xlog.h>

#include <algorithm>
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

Cache::Cache(std::vector<std::unique_ptr<CacheComponent>> components,
             size_t transferThreads)
    : Cache(std::move(components),
            std::make_unique<MemcpyConnector>(),
            transferThreads) {}

Cache::Cache(std::vector<std::unique_ptr<CacheComponent>> components,
             std::unique_ptr<Connector> connector,
             size_t transferThreads)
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
  if (transferThreads == 0) {
    throw std::invalid_argument("transferThreads must be positive");
  }
  if (components_.size() > 1) {
    for (const auto& component : components_) {
      if (!component->supportsExclusiveTransfers()) {
        throw std::invalid_argument(
            "composed components must support exclusive retained transfers");
      }
    }
    executor_.emplace(transferThreads, compositionStats_);
    for (size_t i = 0; i + 1 < components_.size(); ++i) {
      forwarders_.push_back(std::make_unique<EvictionForwarder>(
          inFlight_, *executor_, *components_[i + 1], *connector_,
          compositionStats_));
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

folly::coro::movable_task<Result<AllocatedHandle>> Cache::allocate(
    Key key, uint32_t valueSize, uint32_t creationTime, uint32_t ttlSecs) {
  auto result = co_await components_.front()->allocate(key, valueSize,
                                                       creationTime, ttlSecs);
  co_return std::move(result).then([this](AllocatedDescriptor descriptor) {
    auto handle = std::move(descriptor).release();
    if (isInIngress(handle)) {
      compositionStats_->allocatedIngressHandles.inc();
    } else {
      compositionStats_->nonIngressHandles.inc();
    }
    return handle;
  });
}

bool Cache::isInIngress(const Handle& handle) const noexcept {
  return handle && &handle.cache_ == components_.front().get();
}

folly::coro::movable_task<UnitResult> Cache::insert(AllocatedHandle&& handle) {
  if (!isInIngress(handle)) {
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "handle does not belong to Cache ingress");
  }
  auto& ingress = *components_.front();
  if (components_.size() == 1) {
    auto inserted = co_await ingress.insert(std::move(handle));
    co_return std::move(inserted).then([](auto) { return folly::unit; });
  }
  auto guard = co_await inFlight_.lockForOperation(
      handle->getKey(), InFlightTransfers::TransferPolicy::Wait);
  for (size_t i = 1; i < components_.size(); ++i) {
    auto found = co_await folly::coro::co_withCancellation(
        folly::CancellationToken{}, components_[i]->find(handle->getKey()));
    if (found.hasError()) {
      co_return folly::makeUnexpected(std::move(found).error());
    }
    if (found->has_value()) {
      co_return makeError(Error::Code::ALREADY_INSERTED,
                          "key exists in a lower component");
    }
  }
  auto inserted = co_await folly::coro::co_withCancellation(
      folly::CancellationToken{}, ingress.insert(std::move(handle)));
  co_return std::move(inserted).then([](auto) { return folly::unit; });
}

folly::coro::movable_task<Result<bool>> Cache::removeFromComponents(
    Key key, size_t first) {
  bool anyRemoved = false;
  std::optional<Error> error;
  for (size_t i = first; i < components_.size(); ++i) {
    auto removed = co_await folly::coro::co_withCancellation(
        folly::CancellationToken{}, components_[i]->remove(key));
    if (removed.hasError()) {
      if (!error) {
        error.emplace(std::move(removed).error());
      }
    } else {
      anyRemoved |= removed.value();
    }
  }
  if (error) {
    co_return folly::makeUnexpected(std::move(*error));
  }
  co_return anyRemoved;
}

folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
Cache::insertOrReplace(AllocatedHandle&& handle) {
  if (!isInIngress(handle)) {
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "handle does not belong to Cache ingress");
  }
  if (components_.size() == 1) {
    co_return co_await components_.front()->insertOrReplace(std::move(handle));
  }
  auto guard = co_await inFlight_.lockForOperation(
      handle->getKey(), InFlightTransfers::TransferPolicy::CancelAndWait);
  auto removed = co_await removeFromComponents(handle->getKey(), 1);
  if (removed.hasError()) {
    co_return folly::makeUnexpected(std::move(removed).error());
  }
  co_return co_await folly::coro::co_withCancellation(
      folly::CancellationToken{},
      components_.front()->insertOrReplace(std::move(handle)));
}

folly::coro::movable_task<Result<bool>> Cache::exists(Key key) {
  if (components_.size() == 1) {
    auto result = co_await components_.front()->find(key);
    if (result.hasError()) {
      co_return folly::makeUnexpected(std::move(result).error());
    }
    co_return result->has_value();
  }
  auto result = co_await findImpl(key);
  if (result.hasError()) {
    co_return folly::makeUnexpected(std::move(result).error());
  }
  co_return result->has_value();
}

Cache::FindResult Cache::toIngressResult(
    Result<std::optional<ReadDescriptor>> found) {
  if (found.hasError()) {
    return folly::makeUnexpected(std::move(found).error());
  }
  if (!found->has_value()) {
    return std::nullopt;
  }
  if (!found->value().isHandleBacked()) {
    return makeError(Error::Code::UNIMPLEMENTED,
                     "ingress must return handle-backed descriptors");
  }
  return std::move(found).value().value().release();
}

folly::coro::movable_task<Cache::FindResult> Cache::find(Key key) {
  compositionStats_->readLookupCalls.inc();
  auto ingress = toIngressResult(co_await components_.front()->find(key));
  if (ingress.hasValue() && ingress->has_value()) {
    compositionStats_->readIngressHandles.inc();
    co_return std::move(ingress);
  }
  if (components_.size() == 1 || ingress.hasError()) {
    co_return std::move(ingress);
  }
  auto result = co_await findCoalesced(key);
  if (result.hasValue() && result->has_value()) {
    if (isInIngress(result->value())) {
      compositionStats_->readIngressHandles.inc();
    } else {
      compositionStats_->nonIngressHandles.inc();
    }
  }
  co_return result;
}

folly::coro::movable_task<Cache::FindResult> Cache::findImpl(Key key) {
  auto ingress = toIngressResult(co_await components_.front()->find(key));
  if (components_.size() == 1 || ingress.hasError() || ingress->has_value()) {
    co_return std::move(ingress);
  }
  co_return co_await findCoalesced(key);
}

folly::coro::movable_task<Cache::FindResult> Cache::findCoalesced(Key key) {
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

folly::coro::movable_task<InFlightTransfers::LookupOutcome> Cache::runLookup(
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

folly::coro::movable_task<InFlightTransfers::LookupOutcome> Cache::promote(
    size_t sourceIndex,
    ReadHandle source,
    const InFlightTransfers::TransferToken& token) {
  using Outcome = InFlightTransfers::LookupOutcome;
  compositionStats_->promotionsStarted.inc();
  bool published = false;
  bool superseded = false;
  bool publicationStarted = false;
  SCOPE_EXIT {
    if (!published) {
      if (superseded || (!publicationStarted && !token.tryStartPublication())) {
        compositionStats_->promotionsSuperseded.inc();
      } else {
        compositionStats_->promotionsFailed.inc();
      }
    }
  };
  auto cloned = source.clone();
  if (cloned.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(cloned).error())};
  }
  if (!token.tryStartPublication()) {
    superseded = true;
    co_return Outcome::retry();
  }
  auto prepared = co_await executor_->preparePromotion(
      std::move(cloned).value(), *components_.front(), *connector_);
  if (prepared.hasValue()) {
    compositionStats_->promotionsPrepared.inc();
  }
  if (!token.tryStartPublication()) {
    superseded = true;
    co_return Outcome::retry();
  }
  if (prepared.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(prepared).error())};
  }
  if (util::isExpired(source->getExpiryTime())) {
    co_return Outcome{std::nullopt};
  }
  publicationStarted = true;
  auto inserted = co_await components_.front()->insert(
      std::move(prepared).value().release());
  if (inserted.hasError()) {
    co_return Outcome{folly::makeUnexpected(std::move(inserted).error())};
  }
  // Count the ingress insertion even if a later mutation rejects the lookup.
  published = true;
  compositionStats_->promotionsPublished.inc();
  compositionStats_->promotionBytes.add(source->getMemorySize());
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
  compositionStats_->promotionRollbacks.inc();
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

folly::coro::movable_task<Result<std::optional<WriteHandle>>>
Cache::findToWrite(Key key) {
  compositionStats_->writeLookupCalls.inc();
  for (;;) {
    std::optional<ReadHandle> pinned;
    InFlightTransfers::KeyOperationGuard guard;
    if (components_.size() > 1) {
      auto found = co_await findImpl(key);
      if (found.hasError()) {
        co_return folly::makeUnexpected(std::move(found).error());
      }
      if (!found->has_value()) {
        co_return std::nullopt;
      }
      pinned.emplace(std::move(found).value().value());
      // A replacement may already be on its way to a lower tier.
      guard = co_await inFlight_.lockForOperation(
          key, InFlightTransfers::TransferPolicy::Wait);
    }
    auto operation = components_.front()->findToWrite(key);
    auto result =
        co_await (components_.size() == 1
                      ? std::move(operation)
                      : folly::coro::co_withCancellation(
                            folly::CancellationToken{}, std::move(operation)));
    if (result.hasError()) {
      co_return folly::makeUnexpected(std::move(result).error());
    }
    if (result->has_value()) {
      auto handle = std::move(result).value().value().release();
      if (isInIngress(handle)) {
        compositionStats_->writeIngressHandles.inc();
      } else {
        compositionStats_->nonIngressHandles.inc();
      }
      co_return std::move(handle);
    }
    if (components_.size() == 1) {
      co_return std::nullopt;
    }
    // The pinned allocation may have been replaced and its successor evicted.
    // Drop the guard before re-entering lookup and promoting the current item.
  }
}

folly::coro::AsyncGenerator<ReadHandle> Cache::iterator() {
  for (const auto& component : components_) {
    auto iterator = component->iterator();
    while (auto item = co_await iterator.next()) {
      co_yield std::move(item).value().release();
    }
  }
}

folly::coro::movable_task<Result<bool>> Cache::remove(Key key) {
  if (components_.size() == 1) {
    co_return co_await components_.front()->remove(key);
  }
  auto guard = co_await inFlight_.lockForOperation(
      key, InFlightTransfers::TransferPolicy::CancelAndWait,
      InFlightTransfers::MutationKind::Remove);
  co_return co_await removeFromComponents(key, 0);
}

folly::coro::movable_task<Result<bool>> Cache::remove(ReadHandle&& handle) {
  if (!handle || std::none_of(components_.begin(), components_.end(),
                              [&handle](const auto& component) {
                                return component.get() == &handle.cache_;
                              })) {
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "handle does not belong to this Cache");
  }
  auto& component = handle.cache_;
  if (components_.size() == 1) {
    co_return co_await component.remove(std::move(handle));
  }
  const auto key = handle->getKey().str();
  auto guard = co_await inFlight_.lockForOperation(
      key, InFlightTransfers::TransferPolicy::Wait);
  auto removed = co_await folly::coro::co_withCancellation(
      folly::CancellationToken{}, component.remove(std::move(handle)));
  if (removed.hasError() || !removed.value()) {
    co_return removed;
  }
  guard.invalidateLookup();
  if (&component == components_.front().get()) {
    auto cleanedUp = co_await removeFromComponents(key, 1);
    if (cleanedUp.hasError()) {
      co_return folly::makeUnexpected(std::move(cleanedUp).error());
    }
  }
  co_return true;
}

void Cache::drainTransfers() {
  if (executor_) {
    executor_->drain();
  }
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
