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

namespace facebook::cachelib::interface {

Cache::Cache(std::unique_ptr<CacheComponent> component) {
  if (!component) {
    throw std::invalid_argument("Cache requires a non-null component");
  }
  components_.push_back(std::move(component));
}

Cache::Cache(std::vector<std::unique_ptr<CacheComponent>> components)
    : components_(std::move(components)) {
  if (components_.empty()) {
    throw std::invalid_argument("Cache requires at least one component");
  }
  for (const auto& component : components_) {
    if (!component) {
      throw std::invalid_argument("Cache requires non-null components");
    }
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
  auto result = co_await components_.front()->find(key);
  if (result.hasError()) {
    co_return folly::makeUnexpected(std::move(result).error());
  }
  co_return result->has_value();
}

folly::coro::Task<Result<std::optional<ReadHandle>>> Cache::find(Key key) {
  auto result = co_await components_.front()->find(key);
  if (result.hasError()) {
    co_return folly::makeUnexpected(std::move(result).error());
  }
  if (!result->has_value()) {
    co_return std::nullopt;
  }
  co_return std::move(result).value().value().release();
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
  auto iterator = components_.front()->iterator();
  while (auto item = co_await iterator.next()) {
    co_yield std::move(item).value().release();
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
