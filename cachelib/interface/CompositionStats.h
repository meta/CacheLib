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

#include <cstdint>

#include "cachelib/common/AtomicCounter.h"

namespace facebook::cachelib::interface {
namespace detail {

// Each field is counted per thread and summed when read. Conservation checks
// require quiescent work; a snapshot taken during activity can straddle
// several events.
template <typename Counter>
struct CompositionStatsImpl {
  Counter allocatedIngressHandles{0};
  Counter readLookupCalls{0};
  Counter readIngressHandles{0};
  Counter writeLookupCalls{0};
  Counter writeIngressHandles{0};
  Counter nonIngressHandles{0};
  Counter lookupOwners{0};
  Counter lookupJoiners{0};
  Counter lookupTransferWaits{0};
  Counter lookupMutationWaits{0};
  Counter mutations{0};
  Counter mutationWaits{0};
  Counter mutationTransferCancellations{0};
  Counter removeInvalidations{0};
  Counter lookupInvalidations{0};
  Counter promotionsStarted{0};
  Counter promotionsPrepared{0};
  Counter promotionsPublished{0};
  Counter promotionsFailed{0};
  Counter promotionsSuperseded{0};
  Counter promotionBytes{0};
  Counter promotionRollbacks{0};
  Counter evictionsAdmitted{0};
  Counter evictionsRejected{0};
  Counter evictionsSubmitted{0};
  Counter evictionsPublished{0};
  Counter evictionsCancelled{0};
  Counter evictionsDiscarded{0};
  Counter evictionsFailed{0};
  Counter evictionBytes{0};

  CompositionStatsImpl() = default;

  template <typename Other>
  explicit CompositionStatsImpl(const CompositionStatsImpl<Other>& other)
      : allocatedIngressHandles(other.allocatedIngressHandles.get()),
        readLookupCalls(other.readLookupCalls.get()),
        readIngressHandles(other.readIngressHandles.get()),
        writeLookupCalls(other.writeLookupCalls.get()),
        writeIngressHandles(other.writeIngressHandles.get()),
        nonIngressHandles(other.nonIngressHandles.get()),
        lookupOwners(other.lookupOwners.get()),
        lookupJoiners(other.lookupJoiners.get()),
        lookupTransferWaits(other.lookupTransferWaits.get()),
        lookupMutationWaits(other.lookupMutationWaits.get()),
        mutations(other.mutations.get()),
        mutationWaits(other.mutationWaits.get()),
        mutationTransferCancellations(
            other.mutationTransferCancellations.get()),
        removeInvalidations(other.removeInvalidations.get()),
        lookupInvalidations(other.lookupInvalidations.get()),
        promotionsStarted(other.promotionsStarted.get()),
        promotionsPrepared(other.promotionsPrepared.get()),
        promotionsPublished(other.promotionsPublished.get()),
        promotionsFailed(other.promotionsFailed.get()),
        promotionsSuperseded(other.promotionsSuperseded.get()),
        promotionBytes(other.promotionBytes.get()),
        promotionRollbacks(other.promotionRollbacks.get()),
        evictionsAdmitted(other.evictionsAdmitted.get()),
        evictionsRejected(other.evictionsRejected.get()),
        evictionsSubmitted(other.evictionsSubmitted.get()),
        evictionsPublished(other.evictionsPublished.get()),
        evictionsCancelled(other.evictionsCancelled.get()),
        evictionsDiscarded(other.evictionsDiscarded.get()),
        evictionsFailed(other.evictionsFailed.get()),
        evictionBytes(other.evictionBytes.get()) {}

  template <typename Function>
  void forEachCounter(Function&& function) const {
    function("allocated_ingress_handles", allocatedIngressHandles);
    function("read_lookup_calls", readLookupCalls);
    function("read_ingress_handles", readIngressHandles);
    function("write_lookup_calls", writeLookupCalls);
    function("write_ingress_handles", writeIngressHandles);
    function("non_ingress_handles", nonIngressHandles);
    function("lookup_owners", lookupOwners);
    function("lookup_joiners", lookupJoiners);
    function("lookup_transfer_waits", lookupTransferWaits);
    function("lookup_mutation_waits", lookupMutationWaits);
    function("mutations", mutations);
    function("mutation_waits", mutationWaits);
    function("mutation_transfer_cancellations", mutationTransferCancellations);
    function("remove_invalidations", removeInvalidations);
    function("lookup_invalidations", lookupInvalidations);
    function("promotions_started", promotionsStarted);
    function("promotions_prepared", promotionsPrepared);
    function("promotions_published", promotionsPublished);
    function("promotions_failed", promotionsFailed);
    function("promotions_superseded", promotionsSuperseded);
    function("promotion_bytes", promotionBytes);
    function("promotion_rollbacks", promotionRollbacks);
    function("evictions_admitted", evictionsAdmitted);
    function("evictions_rejected", evictionsRejected);
    function("evictions_submitted", evictionsSubmitted);
    function("evictions_published", evictionsPublished);
    function("evictions_cancelled", evictionsCancelled);
    function("evictions_discarded", evictionsDiscarded);
    function("evictions_failed", evictionsFailed);
    function("eviction_bytes", evictionBytes);
  }

  CompositionStatsImpl& operator+=(const CompositionStatsImpl& other) {
    allocatedIngressHandles += other.allocatedIngressHandles;
    readLookupCalls += other.readLookupCalls;
    readIngressHandles += other.readIngressHandles;
    writeLookupCalls += other.writeLookupCalls;
    writeIngressHandles += other.writeIngressHandles;
    nonIngressHandles += other.nonIngressHandles;
    lookupOwners += other.lookupOwners;
    lookupJoiners += other.lookupJoiners;
    lookupTransferWaits += other.lookupTransferWaits;
    lookupMutationWaits += other.lookupMutationWaits;
    mutations += other.mutations;
    mutationWaits += other.mutationWaits;
    mutationTransferCancellations += other.mutationTransferCancellations;
    removeInvalidations += other.removeInvalidations;
    lookupInvalidations += other.lookupInvalidations;
    promotionsStarted += other.promotionsStarted;
    promotionsPrepared += other.promotionsPrepared;
    promotionsPublished += other.promotionsPublished;
    promotionsFailed += other.promotionsFailed;
    promotionsSuperseded += other.promotionsSuperseded;
    promotionBytes += other.promotionBytes;
    promotionRollbacks += other.promotionRollbacks;
    evictionsAdmitted += other.evictionsAdmitted;
    evictionsRejected += other.evictionsRejected;
    evictionsSubmitted += other.evictionsSubmitted;
    evictionsPublished += other.evictionsPublished;
    evictionsCancelled += other.evictionsCancelled;
    evictionsDiscarded += other.evictionsDiscarded;
    evictionsFailed += other.evictionsFailed;
    evictionBytes += other.evictionBytes;
    return *this;
  }
};

} // namespace detail

// Calls and handles count public find/findToWrite, excluding their internal
// lookups. nonIngressHandles counts returned handles with a different owner.
// Waits count an unfinished operation observed at the await, which may finish
// concurrently; no-op waits are excluded. Cancellation counts first requests.
// removeInvalidations counts remove reservations and successful conditional
// removals; lookupInvalidations counts contexts first invalidated by them.
// Published events and bytes count successful destination insertions, even if
// a subsequent mutation supersedes delivery to lookup waiters. Rollbacks are
// a subset of published promotions, not a second terminal outcome.
// Every promotion attempt ends published, failed, or superseded. Every admitted
// eviction ends published, failed, cancelled, or discarded after forwarding
// is drained. Discarded means its completion was destroyed without invocation,
// for example because the source expired after admission.
using CompositionStats = detail::CompositionStatsImpl<uint64_t>;
using CompositionStatsCollector = detail::CompositionStatsImpl<TLCounter>;

} // namespace facebook::cachelib::interface
