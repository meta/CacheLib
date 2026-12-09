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

#include <folly/Function.h>

#include <functional>

#include "cachelib/interface/CacheItem.h"

namespace facebook::cachelib::interface {

/**
 * Receives a borrowed item when a component evicts it for capacity. The item
 * is valid only for the duration of the callback. A callback that retains or
 * asynchronously transfers the item must convert it to an owning reference or
 * copy it before returning. The callback may be invoked concurrently, must
 * return promptly, and must not throw. It may run while the component holds
 * internal locks, so it must not call back into the component or block on a
 * lock that may be held while calling it. RAM components invoke observers
 * after unlinking and releasing their index and eviction locks; other sources
 * may have different locking semantics.
 */
using EvictionCallback = std::function<void(const CacheItem&)>;

/**
 * Runs after the marked item has been unlinked and its index and eviction
 * locks have been released. The borrowed item remains valid until this returns;
 * asynchronous work must first copy it into owned storage. Must not throw.
 */
using EvictionCompletion = folly::Function<void(const CacheItem&)>;

/**
 * Reserves forwarding while the source item can still be marked for eviction.
 * The callback must invoke mark exactly once, including when forwarding is
 * rejected. A false result means the item could not be evicted. Only key and
 * expiry metadata may be inspected before marking succeeds.
 *
 * Return an optional completion to receive the item after unlinking. The
 * admission callback and mark are synchronous, must not escape this call, and
 * must not throw or call component APIs. Admission may run under internal
 * locks, so it must not wait for work that can call component APIs.
 */
using EvictionAdmissionCallback = std::function<EvictionCompletion(
    const CacheItem&, const std::function<bool()>& mark)>;

} // namespace facebook::cachelib::interface
