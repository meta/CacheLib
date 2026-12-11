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

EvictionForwarder::EvictionForwarder(InFlightTransfers& transfers,
                                     TransferExecutor& executor,
                                     CacheComponent& destination,
                                     Connector& connector) noexcept
    : transfers_(transfers),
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
    if (!markCalled) {
      (void)mark();
    }
    return {};
  }

  return [this,
          token = std::move(token)](const CacheItem& evicted) mutable noexcept {
    auto transfer = std::exchange(token, std::nullopt);
    if (!transfer ||
        transfer->getCancellationToken().isCancellationRequested()) {
      return;
    }
    try {
      (void)executor_.submit(DetachedItem(evicted), destination_, connector_,
                             std::move(*transfer));
    } catch (const std::exception& e) {
      XLOG_EVERY_MS(WARN, 1000) << "Could not snapshot eviction: " << e.what();
    }
  };
}

} // namespace facebook::cachelib::interface
