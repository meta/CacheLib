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

#include <functional>

#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/Connector.h"
#include "cachelib/interface/EvictionCallback.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/TransferExecutor.h"

namespace facebook::cachelib::interface {

/**
 * Forwards a component's capacity evictions to a destination component.
 *
 * Admission acquires a transfer token while marking the source unavailable.
 * After unlinking, a completion copies the item and submits that same token.
 * The completion releases the token before returning if forwarding is skipped.
 * A mutation cancels that token and drains forwarding before changing the key.
 * Rejected admission still permits eviction without forwarding the item.
 */
class EvictionForwarder {
 public:
  /**
   * All references must outlive every component using callback(). The
   * destination and connector must also remain alive until
   * executor.closeAndDrain() returns.
   */
  EvictionForwarder(InFlightTransfers& transfers,
                    TransferExecutor& executor,
                    CacheComponent& destination,
                    Connector& connector,
                    std::shared_ptr<CompositionStatsCollector> stats =
                        std::make_shared<CompositionStatsCollector>()) noexcept;

  // Not movable: callback() captures this.
  EvictionForwarder(const EvictionForwarder&) = delete;
  EvictionForwarder& operator=(const EvictionForwarder&) = delete;
  EvictionForwarder(EvictionForwarder&&) = delete;
  EvictionForwarder& operator=(EvictionForwarder&&) = delete;
  ~EvictionForwarder() = default;

  /** Return a callback for the source component's eviction admission hook. */
  EvictionAdmissionCallback callback() noexcept;

 private:
  EvictionCompletion prepare(const CacheItem& item,
                             const std::function<bool()>& mark) noexcept;

  std::shared_ptr<CompositionStatsCollector> stats_;
  InFlightTransfers& transfers_;
  TransferExecutor& executor_;
  CacheComponent& destination_;
  Connector& connector_;
};

} // namespace facebook::cachelib::interface
