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

#include <memory>
#include <vector>

#include "cachelib/cachebench/util/CacheConfig.h"
#include "cachelib/interface/Cache.h"
#include "cachelib/interface/CacheComponent.h"

namespace facebook::cachelib::cachebench {

constexpr uint64_t KB = 1024ULL;
constexpr uint64_t MB = KB * 1024ULL;

std::unique_ptr<interface::CacheComponent> createCacheComponent(
    const CacheConfig& config);

// An assembled user-facing Cache together with non-owning pointers to the
// components it owns. The component pointers are retained for statistics;
// cache operations must go through cache_.
struct CacheFrameworkInstance {
  std::unique_ptr<interface::Cache> cache_;
  std::vector<interface::CacheComponent*> components_;
};

// Build the configured components in order, with component zero as the top
// cache. Cache owns the components and the routes between adjacent components.
// If cacheFrameworkComponents is absent, wrap the one configured component.
CacheFrameworkInstance createCacheFramework(const CacheConfig& config);

} // namespace facebook::cachelib::cachebench
