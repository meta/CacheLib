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

#include <folly/CancellationToken.h>
#include <folly/Function.h>
#include <folly/coro/Task.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "cachelib/interface/CacheItem.h"
#include "cachelib/interface/CompositionStats.h"
#include "cachelib/interface/Handle.h"
#include "cachelib/interface/Result.h"

namespace facebook::cachelib::interface {

/**
 * Registers one transfer per key and provides cooperative cancellation.
 * Callers own execution and retain the transfer token until their work ends.
 * A key operation guard waits for the key's transfer and earlier guards,
 * optionally requests transfer cancellation, and keeps new transfers out
 * until it is released.
 * Lookups coalesce independently of transfer and mutation reservations.
 */
class InFlightTransfers {
 private:
  struct Entry;
  struct GetCtx;
  struct LookupAttempt;
  class LookupOwner;
  struct Registration;
  struct State;

  struct RegistrationGuard {
    RegistrationGuard() = default;
    explicit RegistrationGuard(std::shared_ptr<Registration> node) noexcept;
    ~RegistrationGuard();
    RegistrationGuard(const RegistrationGuard&) = delete;
    RegistrationGuard& operator=(const RegistrationGuard&) = delete;
    RegistrationGuard(RegistrationGuard&&) noexcept = default;
    RegistrationGuard& operator=(RegistrationGuard&& other) noexcept;

    std::shared_ptr<Registration> node_;
  };

 public:
  enum class TransferPolicy { Wait, CancelAndWait };
  class KeyOperationGuard;
  class LookupScan;
  enum class MutationKind { Update, Remove };

  class TransferToken {
   public:
    TransferToken() = default;
    ~TransferToken() = default;
    TransferToken(const TransferToken&) = delete;
    TransferToken& operator=(const TransferToken&) = delete;
    TransferToken(TransferToken&&) noexcept = default;
    TransferToken& operator=(TransferToken&&) noexcept = default;

    // Retaining a cancellation token does not retain the registration.
    folly::CancellationToken getCancellationToken() const noexcept;

    // Admit publication unless a cancelling operation has superseded it.
    // Wait-only guards allow publication and wait for execution and cleanup.
    bool tryStartPublication() const noexcept;

   private:
    friend InFlightTransfers;
    friend struct LookupAttempt;
    friend class LookupScan;
    friend class KeyOperationGuard;
    explicit TransferToken(std::shared_ptr<Registration> node) noexcept;

    RegistrationGuard registration_;
  };

  class KeyOperationGuard {
   public:
    KeyOperationGuard() = default;
    ~KeyOperationGuard() = default;
    KeyOperationGuard(const KeyOperationGuard&) = delete;
    KeyOperationGuard& operator=(const KeyOperationGuard&) = delete;
    KeyOperationGuard(KeyOperationGuard&&) noexcept = default;
    KeyOperationGuard& operator=(KeyOperationGuard&&) noexcept = default;

    // Invalidate the pending lookup after a conditional removal succeeds.
    // An Update guard alone leaves the lookup eligible to retry.
    void invalidateLookup() const noexcept;

   private:
    friend InFlightTransfers;
    explicit KeyOperationGuard(std::shared_ptr<Registration> node) noexcept;

    RegistrationGuard registration_;
  };

  using LookupResult = Result<std::optional<ReadHandle>>;
  using SharedLookupResult = std::shared_ptr<const LookupResult>;

  using LookupFunction = folly::Function<folly::coro::Task<LookupResult>()>;

  // A snapshot for one attempt, not a registration or completion handle.
  // Do not retain a reference to it or a token it lends beyond the callback.
  class LookupScan {
   public:
    ~LookupScan() = default;
    LookupScan(const LookupScan&) = delete;
    LookupScan& operator=(const LookupScan&) = delete;
    LookupScan(LookupScan&&) = delete;
    LookupScan& operator=(LookupScan&&) = delete;

    // Recheck the version or the admitted promotion. Publication rechecks
    // atomically.
    bool isCurrent() const noexcept;

    // Reserve a promotion only if the scan is current and the key is idle.
    // Returns nullptr if admission fails. A successful token is borrowed; the
    // registry retains it through publication and releases it after the work's
    // resources have been cleaned up. Request at most one token per attempt.
    const TransferToken* tryAcquirePromotionToken() const;

   private:
    friend InFlightTransfers;
    explicit LookupScan(LookupAttempt& attempt) noexcept : attempt_(attempt) {}
    LookupAttempt& attempt_;
  };

  class LookupOutcome {
   public:
    // Offers a hit, miss, or error for validation. Does not publish it.
    explicit LookupOutcome(LookupResult result) noexcept
        : result_(std::in_place, std::move(result)) {}
    static LookupOutcome retry() noexcept { return LookupOutcome{}; }

   private:
    friend InFlightTransfers;
    LookupOutcome() noexcept = default;
    std::optional<LookupResult> result_;
  };

  using ValidatedLookupFunction =
      folly::Function<folly::coro::Task<LookupOutcome>(const LookupScan&)>;

  explicit InFlightTransfers(std::shared_ptr<CompositionStatsCollector> stats =
                                 std::make_shared<CompositionStatsCollector>());
  ~InFlightTransfers() = default;
  InFlightTransfers(const InFlightTransfers&) = delete;
  InFlightTransfers& operator=(const InFlightTransfers&) = delete;
  InFlightTransfers(InFlightTransfers&&) = delete;
  InFlightTransfers& operator=(InFlightTransfers&&) = delete;

  // Snapshots the key and joins or registers a lookup synchronously. Await the
  // returned task for the shared hit, miss, or error. Only the first call's
  // factory runs, when its task is awaited, outside registry locks. Other
  // factories are discarded before this call returns. A thrown exception or
  // an empty first factory produces a shared FIND_FAILED error.
  //
  // Caller cancellation is ignored both while running the lookup and while
  // waiting for it. Dropping the first task without starting it completes the
  // lookup with a miss. Completion allows a new lookup to start before waking
  // existing callers. Do not recursively await a lookup of the same key from
  // the factory or its task: that lookup would wait for itself.
  //
  // The task can outlive the registry and key storage. The factory is retained
  // until its work ends; anything it borrows must remain alive until then. A
  // hit must contain an ingress ReadHandle for this key. It pins the item as
  // long as a task or result retains it; the component must outlive them.
  // This one-shot overload does not validate a tier scan. Use the validated
  // form for work that must coordinate with transfers and mutations. Calls
  // for a key must represent the same logical operation and validation mode.
  folly::coro::Task<SharedLookupResult> coalesceLookup(Key key,
                                                       LookupFunction lookup);

  // Like the one-shot overload, but waits for earlier operations before each
  // attempt and validates the outcome against the scan or borrowed promotion
  // token. The selected factory may run again if an attempt requests retry or
  // loses validation; its captures must be usable for each attempt. An empty
  // factory or thrown exception is a terminal FIND_FAILED. An invalidating
  // removal discards any promotion outcome or scan hit. A result independent
  // of a promotion can still report an error to the original callers, never
  // to a replacement lookup.
  folly::coro::Task<SharedLookupResult> coalesceLookup(
      Key key, ValidatedLookupFunction lookup);

  // Returns nullopt while a transfer is registered or a key operation guard is
  // pending or held for this key. Destroying the owning token releases the
  // registration without cancelling. Tokens may outlive this registry.
  std::optional<TransferToken> tryAcquireTransferToken(Key key);

  // Runs mark under the entry mutex only when admission is possible. A true
  // result makes the source unfindable and registers the transfer atomically
  // with respect to lookups and mutations. mark must not re-enter this
  // registry.
  std::optional<TransferToken> tryAcquireTransferToken(
      Key key, const std::function<bool()>& mark);

  // Requests cancellation only if the current tail is a transfer. Does not
  // cancel through queued guards or block new registrations. Callbacks may run
  // inline and re-enter this registry.
  void cancel(Key key);

  // Snapshots the current tail and cancels it only if it is a transfer.
  // Await for that token/guard's release, including all earlier work. Does not
  // reserve the key or wait for later registrations. Do not await while holding
  // work that this tail depends on. Caller cancellation is ignored; the task
  // may outlive this registry.
  folly::coro::Task<void> cancelAndWait(Key key);

  // Snapshots the current tail only if it is a transfer, without cancelling.
  // A queued guard hides earlier transfers and is not waited for. The task
  // does not reserve the key, ignores caller cancellation, and may outlive
  // this registry. Recheck cache state after waiting.
  folly::coro::Task<void> waitForTransfer(Key key);

  // Also waits for a pending/held mutation, without cancelling it. Snapshot
  // immediately, then recheck tiers and the lookup version after completion.
  folly::coro::Task<void> waitForOperation(Key key);

  // When awaited, reserves the key and waits for its transfer and earlier
  // guards in registration order. New transfers stay blocked until release.
  // CancelAndWait requests cancellation only when the immediate predecessor
  // is a transfer; it does not cancel through queued guards. Wait never
  // cancels.
  //
  // Hold Wait through insert's presence check and insertion. Waiting behind a
  // transfer is conservative: the item already exists, so insert would fail
  // once the transfer publishes, and callers may fail early instead. Waiting
  // is required behind a removal or a transfer it cancels. For findToWrite,
  // find/promote and pin first, then hold CancelAndWait while acquiring the
  // write handle. Hold CancelAndWait through insertOrReplace/remove. Recheck
  // component state under the guard.
  //
  // Do not await while holding this key's guard or transfer token, or locks
  // needed by earlier work. Caller cancellation is ignored; the task and guard
  // may outlive the registry.
  folly::coro::Task<KeyOperationGuard> lockForOperation(
      Key key, TransferPolicy policy, MutationKind kind = MutationKind::Update);

 private:
  static std::shared_ptr<Entry> getOrCreateEntry(std::shared_ptr<State> state,
                                                 std::string key);
  std::shared_ptr<Registration> findRegistration(Key key) const;
  static folly::coro::Task<void> waitForCompletion(
      std::shared_ptr<Registration> node, bool lookupWait = false);
  static folly::coro::Task<KeyOperationGuard> lockForOperationImpl(
      std::shared_ptr<State> state,
      std::string key,
      TransferPolicy policy,
      MutationKind kind);

  static folly::coro::Task<SharedLookupResult> runLookup(LookupOwner owner,
                                                         LookupFunction lookup);
  static folly::coro::Task<SharedLookupResult> runLookup(
      LookupOwner owner, ValidatedLookupFunction lookup);
  template <typename Function>
  folly::coro::Task<SharedLookupResult> coalesceLookupImpl(Key key,
                                                           Function& lookup);
  static folly::coro::Task<SharedLookupResult> waitForLookup(
      std::shared_ptr<GetCtx> context);

  std::shared_ptr<State> state_;
};

} // namespace facebook::cachelib::interface
