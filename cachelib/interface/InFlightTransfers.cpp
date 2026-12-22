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

#include "cachelib/interface/InFlightTransfers.h"

#include <folly/Utility.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/coro/Baton.h>
#include <folly/coro/WithCancellation.h>

#include <exception>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace facebook::cachelib::interface {

struct InFlightTransfers::State {
  explicit State(std::shared_ptr<CompositionStatsCollector> statsValue)
      : stats(std::move(statsValue)) {}

  std::shared_ptr<CompositionStatsCollector> stats;
  folly::ConcurrentHashMapSIMD<
      std::string,
      std::weak_ptr<Entry>,
      folly::transparent<std::hash<std::string_view>>,
      folly::transparent<std::equal_to<std::string_view>>>
      entries_;
};

struct InFlightTransfers::Entry {
  Entry(std::shared_ptr<State> state, std::string key)
      : state_(std::move(state)), key_(std::move(key)) {}
  ~Entry() {
    state_->entries_.erase_key_if(key_, [this](const auto& registered) {
      return !registered.owner_before(self) && !self.owner_before(registered);
    });
  }
  Entry(const Entry&) = delete;
  Entry& operator=(const Entry&) = delete;
  Entry(Entry&&) = delete;
  Entry& operator=(Entry&&) = delete;

  std::shared_ptr<State> state_;
  std::string key_;
  std::weak_ptr<Entry> self;
  std::mutex mutex;
  std::weak_ptr<Registration> current;
  std::weak_ptr<GetCtx> lookup;
  uint64_t version{0};
};

struct InFlightTransfers::Registration {
  explicit Registration(std::shared_ptr<Entry> entryValue,
                        folly::CancellationSource cancellation =
                            folly::CancellationSource::invalid())
      : entry(std::move(entryValue)), cancellation_(std::move(cancellation)) {}
  ~Registration() = default;
  Registration(const Registration&) = delete;
  Registration& operator=(const Registration&) = delete;
  Registration(Registration&&) = delete;
  Registration& operator=(Registration&&) = delete;

  std::shared_ptr<Entry> entry;
  // Live only for transfers; key operation guards never expose a cancellation
  // token.
  folly::CancellationSource cancellation_;
  folly::coro::Baton finished_;
  std::shared_ptr<Registration> next_;
  // Protected by entry->mutex.
  bool superseded{false};

  bool isTransfer() const noexcept { return cancellation_.canBeCancelled(); }

  void recordLookupWait() const noexcept {
    if (!finished_.ready()) {
      auto& stats = *entry->state_->stats;
      if (isTransfer()) {
        stats.lookupTransferWaits.inc();
      } else {
        stats.lookupMutationWaits.inc();
      }
    }
  }
};

struct InFlightTransfers::GetCtx {
  explicit GetCtx(std::shared_ptr<Entry> entryValue)
      : entry(std::move(entryValue)) {}
  ~GetCtx() = default;
  GetCtx(const GetCtx&) = delete;
  GetCtx& operator=(const GetCtx&) = delete;
  GetCtx(GetCtx&&) = delete;
  GetCtx& operator=(GetCtx&&) = delete;

  static SharedLookupResult shareResult(
      std::shared_ptr<GetCtx> context) noexcept {
    const auto* result = &*context->result;
    return {std::move(context), result};
  }

  std::shared_ptr<Entry> entry;
  bool removed{false};
  std::optional<LookupResult> result{std::in_place, std::nullopt};
  folly::coro::Baton finished_;
};

struct InFlightTransfers::LookupAttempt {
  GetCtx* context;
  uint64_t version;
  std::optional<TransferToken> promotion;

  bool isIdleScanLocked() const noexcept {
    const auto& entry = *context->entry;
    return !context->removed && entry.version == version &&
           entry.current.expired();
  }

  bool canPublishLocked() const noexcept {
    if (!promotion) {
      return isIdleScanLocked();
    }
    // A wait-only successor can replace the entry tail without revoking this
    // attempt's promotion.
    const auto& node = promotion->registration_.node_;
    return !context->removed && !node->superseded &&
           !node->cancellation_.getToken().isCancellationRequested();
  }
};

class InFlightTransfers::LookupOwner {
 public:
  explicit LookupOwner(std::shared_ptr<GetCtx> context) noexcept
      : context_(std::move(context)) {}
  ~LookupOwner() {
    if (context_) {
      finish(nullptr);
    }
  }
  LookupOwner(const LookupOwner&) = delete;
  LookupOwner& operator=(const LookupOwner&) = delete;
  LookupOwner(LookupOwner&&) noexcept = default;
  LookupOwner& operator=(LookupOwner&&) = delete;

  GetCtx* context() const noexcept { return context_.get(); }

  SharedLookupResult complete(LookupResult result) noexcept {
    return finish(&result);
  }

  SharedLookupResult finish(LookupResult* result,
                            const LookupAttempt* attempt = nullptr) noexcept {
    static_assert(std::is_nothrow_move_constructible_v<LookupResult>);
    auto& entry = *context_->entry;
    std::shared_ptr<GetCtx> completed;
    {
      std::lock_guard lock{entry.mutex};
      const bool registered = !entry.lookup.owner_before(context_) &&
                              !context_.owner_before(entry.lookup);
      const bool live = registered && !context_->removed;
      if (live && attempt && !attempt->canPublishLocked()) {
        return {};
      }
      if (result &&
          (live || ((!attempt || !attempt->promotion) && result->hasError()))) {
        context_->result.emplace(std::move(*result));
      }
      if (registered) {
        entry.lookup.reset();
      }
      completed = std::move(context_);
    }
    // An invalidated lookup can't publish a hit or disturb its replacement.
    // Keep this context alive across inline waiter resumption.
    completed->finished_.post();
    return GetCtx::shareResult(std::move(completed));
  }

 private:
  std::shared_ptr<GetCtx> context_;
};

bool InFlightTransfers::LookupScan::isCurrent() const noexcept {
  std::lock_guard lock{attempt_.context->entry->mutex};
  return attempt_.canPublishLocked();
}

// A null token reports that the attempt cannot reserve a promotion.
// NOLINTNEXTLINE(facebook-hte-NullableReturn)
const InFlightTransfers::TransferToken*
InFlightTransfers::LookupScan::tryAcquirePromotionToken() const {
  const auto& entry = attempt_.context->entry;
  auto node =
      std::make_shared<Registration>(entry, folly::CancellationSource{});
  {
    std::lock_guard lock{entry->mutex};
    if (attempt_.promotion || !attempt_.isIdleScanLocked()) {
      return nullptr;
    }
    entry->current = node;
    ++entry->version;
    return &attempt_.promotion.emplace(TransferToken{std::move(node)});
  }
}

InFlightTransfers::InFlightTransfers(
    std::shared_ptr<CompositionStatsCollector> stats)
    : state_(std::make_shared<State>(std::move(stats))) {}

std::shared_ptr<InFlightTransfers::Entry> InFlightTransfers::getOrCreateEntry(
    std::shared_ptr<State> state, std::string key) {
  auto it = state->entries_.find(std::string_view{key});
  if (it != state->entries_.end()) {
    if (auto entry = it->second.lock()) {
      return entry;
    }
  }
  auto entry = std::make_shared<Entry>(state, std::move(key));
  entry->self = entry;
  // Keep the existing entry alive until after the map lock is released.
  std::shared_ptr<Entry> existing;
  state->entries_.insert_or_assign_if(entry->key_, std::weak_ptr<Entry>{entry},
                                      [&](const auto& current) {
                                        existing = current.lock();
                                        return !existing;
                                      });
  return existing ? std::move(existing) : std::move(entry);
}

folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::waitForLookup(std::shared_ptr<GetCtx> context) {
  co_await context->finished_;
  co_return GetCtx::shareResult(std::move(context));
}

namespace {
InFlightTransfers::LookupResult lookupFailure(const char* message) noexcept {
  try {
    return makeError(Error::Code::FIND_FAILED, message);
  } catch (...) {
    // A failure to allocate the diagnostic must not prevent publication.
    return makeError(Error::Code::FIND_FAILED, {});
  }
}
} // namespace

folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::runLookup(LookupOwner owner, LookupFunction lookup) {
  if (!lookup) {
    co_return owner.complete(lookupFailure("lookup factory is empty"));
  }
  // Own the callable in this frame through the await: the child coroutine may
  // refer to the callable's captures.
  try {
    co_return owner.complete(co_await lookup());
  } catch (const std::exception& ex) {
    co_return owner.complete(lookupFailure(ex.what()));
  } catch (...) {
    co_return owner.complete(
        lookupFailure("lookup threw an unknown exception"));
  }
}

folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::runLookup(LookupOwner owner,
                             ValidatedLookupFunction lookup) {
  if (!lookup) {
    co_return owner.complete(lookupFailure("lookup factory is empty"));
  }
  auto* context = owner.context();
  auto& entry = *context->entry;
  for (;;) {
    std::shared_ptr<Registration> pending;
    std::optional<uint64_t> version;
    {
      std::lock_guard lock{entry.mutex};
      pending = entry.current.lock();
      if (!pending && !context->removed) {
        version = entry.version;
      }
    }
    if (pending) {
      pending->recordLookupWait();
      co_await pending->finished_;
      continue;
    }
    if (!version) {
      co_return owner.finish(nullptr);
    }

    // Destroy a rejected result before the token releases a waiting mutation.
    LookupAttempt attempt{context, *version, std::nullopt};
    try {
      const LookupScan scan{attempt};
      auto outcome = co_await lookup(scan);
      if (outcome.result_) {
        if (auto completed = owner.finish(&*outcome.result_, &attempt)) {
          co_return completed;
        }
      }
    } catch (const std::exception& ex) {
      co_return owner.complete(lookupFailure(ex.what()));
    } catch (...) {
      co_return owner.complete(
          lookupFailure("lookup threw an unknown exception"));
    }
  }
}

folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::coalesceLookup(Key key, LookupFunction lookup) {
  // The helper consumes the callable before returning its task.
  // NOLINTNEXTLINE(facebook-folly-coro-return-captures-local-var)
  return coalesceLookupImpl(key, lookup);
}

folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::coalesceLookup(Key key, ValidatedLookupFunction lookup) {
  // The helper consumes the callable before returning its task.
  // NOLINTNEXTLINE(facebook-folly-coro-return-captures-local-var)
  return coalesceLookupImpl(key, lookup);
}

template <typename Function>
folly::coro::movable_task<InFlightTransfers::SharedLookupResult>
InFlightTransfers::coalesceLookupImpl(Key key, Function& lookup) {
  auto entry = getOrCreateEntry(state_, std::string{key.data(), key.size()});
  std::shared_ptr<GetCtx> context;
  bool first = false;
  {
    std::lock_guard lock{entry->mutex};
    context = entry->lookup.lock();
    if (!context || context->removed) {
      context = std::make_shared<GetCtx>(entry);
      entry->lookup = context;
      first = true;
    }
  }
  // Neither path inherits the awaiting caller's cancellation token.
  if (first) {
    entry->state_->stats->lookupOwners.inc();
    return folly::coro::co_withCancellation(
        folly::CancellationToken{},
        runLookup(LookupOwner{std::move(context)}, std::move(lookup)));
  }
  entry->state_->stats->lookupJoiners.inc();
  lookup = nullptr;
  return folly::coro::co_withCancellation(folly::CancellationToken{},
                                          waitForLookup(std::move(context)));
}

InFlightTransfers::RegistrationGuard::RegistrationGuard(
    std::shared_ptr<Registration> node) noexcept
    : node_(std::move(node)) {}

InFlightTransfers::RegistrationGuard&
InFlightTransfers::RegistrationGuard::operator=(
    RegistrationGuard&& other) noexcept {
  if (this == &other) {
    return *this;
  }
  RegistrationGuard previous{std::move(*this)};
  node_ = std::move(other.node_);
  return *this;
}

InFlightTransfers::RegistrationGuard::~RegistrationGuard() {
  auto node = std::move(node_);
  if (!node) {
    return;
  }
  auto& entry = *node->entry;
  {
    std::lock_guard lock{entry.mutex};
    if (!entry.current.owner_before(node) &&
        !node.owner_before(entry.current)) {
      entry.current.reset();
    }
    ++entry.version;
  }
  // Signal completion; post() may immediately resume waiters on this thread.
  // Post after releasing the entry mutex. Otherwise, a resumed waiter
  // could re-enter InFlightTransfers and try to acquire the same lock,
  // deadlocking because this thread cannot release it until post() returns.
  node->finished_.post();
}

InFlightTransfers::TransferToken::TransferToken(
    std::shared_ptr<Registration> node) noexcept
    : registration_(std::move(node)) {}

InFlightTransfers::KeyOperationGuard::KeyOperationGuard(
    std::shared_ptr<Registration> node) noexcept
    : registration_(std::move(node)) {}

void InFlightTransfers::KeyOperationGuard::invalidateLookup() const noexcept {
  const auto& node = registration_.node_;
  if (!node) {
    return;
  }
  auto& entry = *node->entry;
  std::lock_guard lock{entry.mutex};
  ++entry.version;
  entry.state_->stats->removeInvalidations.inc();
  if (auto lookup = entry.lookup.lock(); lookup && !lookup->removed) {
    lookup->removed = true;
    entry.state_->stats->lookupInvalidations.inc();
  }
}

folly::CancellationToken
InFlightTransfers::TransferToken::getCancellationToken() const noexcept {
  const auto& node = registration_.node_;
  return node ? node->cancellation_.getToken() : folly::CancellationToken{};
}

bool InFlightTransfers::TransferToken::tryStartPublication() const noexcept {
  const auto& node = registration_.node_;
  if (!node) {
    return false;
  }
  std::lock_guard lock{node->entry->mutex};
  return !node->superseded &&
         !node->cancellation_.getToken().isCancellationRequested();
}

std::optional<InFlightTransfers::TransferToken>
InFlightTransfers::tryAcquireTransferToken(Key key) {
  return tryAcquireTransferToken(key, [] { return true; });
}

std::optional<InFlightTransfers::TransferToken>
InFlightTransfers::tryAcquireTransferToken(Key key,
                                           const std::function<bool()>& mark) {
  auto entry = getOrCreateEntry(state_, std::string{key.data(), key.size()});
  auto node =
      std::make_shared<Registration>(entry, folly::CancellationSource{});
  {
    std::lock_guard lock{entry->mutex};
    if (!entry->current.expired() || !mark()) {
      return std::nullopt;
    }
    entry->current = node;
    ++entry->version;
  }
  return TransferToken{std::move(node)};
}

std::shared_ptr<InFlightTransfers::Registration>
InFlightTransfers::findRegistration(Key key) const {
  auto it = state_->entries_.find(std::string_view{key.data(), key.size()});
  if (it == state_->entries_.end()) {
    return nullptr;
  }
  auto entry = it->second.lock();
  if (!entry) {
    return nullptr;
  }
  std::shared_ptr<Registration> current;
  {
    std::lock_guard lock{entry->mutex};
    current = entry->current.lock();
  }
  return current;
}

void InFlightTransfers::cancel(Key key) {
  if (auto node = findRegistration(key); node && node->isTransfer()) {
    node->cancellation_.requestCancellation();
  }
}

folly::coro::movable_task<void> InFlightTransfers::cancelAndWait(Key key) {
  auto node = findRegistration(key);
  if (node && node->isTransfer()) {
    node->cancellation_.requestCancellation();
  }
  return waitForCompletion(std::move(node));
}

folly::coro::movable_task<void> InFlightTransfers::waitForTransfer(Key key) {
  auto node = findRegistration(key);
  if (node && !node->cancellation_.canBeCancelled()) {
    node.reset();
  }
  return waitForCompletion(std::move(node), true);
}

folly::coro::movable_task<void> InFlightTransfers::waitForOperation(Key key) {
  return waitForCompletion(findRegistration(key), true);
}

folly::coro::movable_task<void> InFlightTransfers::waitForCompletion(
    std::shared_ptr<Registration> node, bool lookupWait) {
  if (node) {
    if (lookupWait) {
      node->recordLookupWait();
    }
    co_await node->finished_;
  }
}

folly::coro::movable_task<InFlightTransfers::KeyOperationGuard>
InFlightTransfers::lockForOperation(Key key,
                                    TransferPolicy policy,
                                    MutationKind kind) {
  return lockForOperationImpl(state_, std::string{key.data(), key.size()},
                              policy, kind);
}

folly::coro::movable_task<InFlightTransfers::KeyOperationGuard>
InFlightTransfers::lockForOperationImpl(std::shared_ptr<State> state,
                                        std::string key,
                                        TransferPolicy policy,
                                        MutationKind kind) {
  auto entry = getOrCreateEntry(std::move(state), std::move(key));
  auto& stats = *entry->state_->stats;
  stats.mutations.inc();
  auto node = std::make_shared<Registration>(entry);
  KeyOperationGuard guard{node};
  {
    std::lock_guard lock{entry->mutex};
    node->next_ = entry->current.lock();
    if (policy == TransferPolicy::CancelAndWait && node->next_ &&
        node->next_->cancellation_.canBeCancelled()) {
      node->next_->superseded = true;
    }
    entry->current = node;
    ++entry->version;
    if (kind == MutationKind::Remove) {
      stats.removeInvalidations.inc();
      if (auto lookup = entry->lookup.lock(); lookup && !lookup->removed) {
        lookup->removed = true;
        stats.lookupInvalidations.inc();
      }
    }
  }
  if (const auto& previous = node->next_) {
    if (policy == TransferPolicy::CancelAndWait && previous->isTransfer()) {
      if (!previous->cancellation_.requestCancellation()) {
        stats.mutationTransferCancellations.inc();
      }
    }
    if (!previous->finished_.ready()) {
      stats.mutationWaits.inc();
    }
    co_await previous->finished_;
    node->next_.reset();
  }
  co_return std::move(guard);
}

} // namespace facebook::cachelib::interface
