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

#include <chrono>
#include <memory>

#include "cachelib/navy/block_cache/Region.h"
#include "cachelib/navy/block_cache/Types.h"
#include "cachelib/navy/common/Types.h"
#include "cachelib/navy/serialization/gen-cpp2/objects_types.h"

namespace facebook {
namespace cachelib {
namespace navy {
// Abstract base class of an eviction policy.
class EvictionPolicy {
 public:
  virtual ~EvictionPolicy() = default;

  // Adds a new region for tracking.
  // @param region    region to be tracked
  virtual void track(const Region& region) = 0;

  // Touches (record a hit) this region.
  virtual void touch(RegionId id) = 0;

  // Returns false if touch() is a no-op, so callers can skip it.
  virtual bool usesTouch() const { return true; }

  // Evicts a region and stops tracking.
  virtual RegionId evict() = 0;

  // Resets policy to the initial state.
  virtual void reset() = 0;

  // Gets memory used by the policy.
  virtual size_t memorySize() const = 0;

  // Exports policy stats via CounterVisitor.
  virtual void getCounters(const CounterVisitor&) const = 0;

  // Persists metadata associated with this policy into the typed Thrift
  // union. Implementations must populate the variant member that matches
  // their policy type. The default implementation throws — override only
  // in policies that support persistence. Caller is expected to handle the
  // exception and fall back.
  virtual void persist(serialization::EvictionPolicyData& /* out */) const {
    throw std::runtime_error("EvictionPolicy::persist not implemented");
  }

  // Estimated bytes persist() would add to the RegionData record. Zero if the
  // policy does not persist.
  virtual uint64_t estimatePersistSize() const { return 0; }

  // Recovers from previously persisted metadata. Implementations must read
  // the variant member that matches their policy type. The default
  // implementation throws — override only in policies that support recovery.
  virtual void recover(const serialization::EvictionPolicyData& /* in */) {
    throw std::runtime_error("EvictionPolicy::recover not implemented");
  }
};
} // namespace navy
} // namespace cachelib
} // namespace facebook
