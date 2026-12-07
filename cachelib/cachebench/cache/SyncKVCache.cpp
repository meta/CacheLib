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

#include "cachelib/cachebench/cache/SyncKVCache.h"

#include <fmt/core.h>
#include <folly/Indestructible.h>
#include <folly/Synchronized.h>

#include <stdexcept>

#include "cachelib/cachebench/cache/InProcessSyncKVCache.h"

namespace facebook::cachelib::cachebench {
namespace {

using FactoryMap = std::map<std::string, SyncKVCacheFactory, std::less<>>;

folly::Synchronized<FactoryMap>& registeredFactories() {
  static folly::Indestructible<folly::Synchronized<FactoryMap>> factories;
  return *factories;
}

} // namespace

void registerSyncKVCacheFactory(std::string name, SyncKVCacheFactory factory) {
  if (name.empty() || !factory) {
    throw std::invalid_argument(
        "A sync_kv cache factory needs a name and a function");
  }
  if (name == kInProcessSyncKVCache) {
    throw std::invalid_argument(
        fmt::format("sync_kv cache name '{}' is reserved", name));
  }
  auto factories = registeredFactories().wlock();
  if (factories->find(name) != factories->end()) {
    throw std::invalid_argument(
        fmt::format("sync_kv cache '{}' is already registered", name));
  }
  factories->emplace(std::move(name), std::move(factory));
}

std::unique_ptr<SyncKVCache> createSyncKVCache(const CacheConfig& config) {
  if (config.allocator == kInProcessSyncKVCache) {
    return std::make_unique<InProcessSyncKVCache>(config);
  }
  auto factory = registeredFactories().withRLock(
      [&](const FactoryMap& factories) -> SyncKVCacheFactory {
        auto it = factories.find(config.allocator);
        return it == factories.end() ? nullptr : it->second;
      });
  if (!factory) {
    throw std::invalid_argument(fmt::format(
        "Unknown sync_kv cache '{}'. Use \"{}\" or a name passed to "
        "registerSyncKVCacheFactory().",
        config.allocator,
        kInProcessSyncKVCache));
  }
  auto cache = factory(config);
  if (!cache) {
    throw std::runtime_error(fmt::format(
        "The factory for sync_kv cache '{}' returned null", config.allocator));
  }
  return cache;
}

} // namespace facebook::cachelib::cachebench
