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

#include <gtest/gtest.h>

#include <limits>
#include <sstream>
#include <string>
#include <vector>

#include "cachelib/cachebench/cache/CacheStats.h"

namespace facebook::cachelib::cachebench {
namespace {

FrameworkStats makeFrameworkStats(uint64_t gets,
                                  uint64_t misses,
                                  bool singleComponent = false) {
  interface::CacheComponentStats top;
  top.find_.throughput_.calls_ = gets;
  top.find_.throughput_.hits_ = singleComponent ? gets - misses : 0;
  top.find_.throughput_.misses_ = singleComponent ? misses : gets;
  interface::CacheComponentStats lower;
  lower.find_.throughput_.calls_ = gets;
  lower.find_.throughput_.hits_ = gets - misses;
  lower.find_.throughput_.misses_ = misses;
  std::vector<ComponentStats> components;
  components.emplace_back(std::move(top));
  if (!singleComponent) {
    components.emplace_back(std::move(lower));
  }
  return FrameworkStats{std::move(components), gets, misses};
}

TEST(CacheStatsTest, FrameworkCountsLowerComponentHitAsOnePublicHit) {
  const auto before = makeFrameworkStats(0, 0);
  const auto current = makeFrameworkStats(1, 0);

  const auto rates = current.getHitRatios(before);
  EXPECT_DOUBLE_EQ(100, rates.at("overall"));
  EXPECT_DOUBLE_EQ(0, rates.at("component_0"));
  EXPECT_DOUBLE_EQ(100, rates.at("component_1"));

  folly::UserCounters counters;
  current.render(counters);
  EXPECT_EQ(1, counters.at("find_calls"));
  EXPECT_EQ(10000, counters.at("hit_rate"));
  EXPECT_EQ(1, counters.at("component_0_find_calls"));
  EXPECT_EQ(1, counters.at("component_1_find_calls"));

  std::ostringstream output;
  current.render(output);
  EXPECT_NE(std::string::npos, output.str().find("Component[0]"));
  EXPECT_NE(std::string::npos, output.str().find("Component[1]"));
}

TEST(CacheStatsTest, FrameworkAggregatesVerifiedPayloadCounts) {
  FrameworkStats current{{}, 5, 2, 3};
  current += FrameworkStats{{}, 4, 1, 3};

  folly::UserCounters counters;
  current.render(counters);
  EXPECT_EQ(6, counters.at("verified_payloads"));
  std::ostringstream output;
  current.render(output);
  EXPECT_NE(std::string::npos, output.str().find("Verified payloads: 6"));
}

interface::CompositionStats validMovementStats() {
  interface::CompositionStats stats;
  stats.readLookupCalls = 4;
  stats.readIngressHandles = 3;
  stats.promotionsStarted = 2;
  stats.promotionsPublished = 2;
  stats.evictionsAdmitted = 4;
  stats.evictionsPublished = 4;
  stats.promotionBytes = 128;
  stats.evictionBytes = 256;
  return stats;
}

TEST(CacheStatsTest, FrameworkReportsAndAggregatesDirectCompositionCounters) {
  const auto composition = validMovementStats();
  FrameworkStats current{{}, 4, 1, 3, composition, 0, "tier_movement"};
  current += FrameworkStats{{}, 4, 1, 3, composition, 0, "tier_movement"};

  folly::UserCounters counters;
  current.render(counters);
  EXPECT_EQ(8, counters.at("composition_evictions_published"));
  EXPECT_EQ(4, counters.at("composition_promotions_published"));
  EXPECT_EQ(512, counters.at("composition_eviction_bytes"));
  EXPECT_EQ(256, counters.at("composition_promotion_bytes"));
  EXPECT_EQ(0, counters.at("framework_errors"));

  std::ostringstream output;
  current.render(output);
  EXPECT_NE(std::string::npos,
            output.str().find("composition_evictions_published=8"));
  EXPECT_TRUE(current.renderIsTestPassed(output));
  EXPECT_NE(std::string::npos,
            output.str().find(
                "Composition validation passed: all validated instances"));
}

TEST(CacheStatsTest, FrameworkAggregationCannotMaskFailedInstance) {
  interface::CompositionStats noMovement;
  noMovement.readLookupCalls = 4;
  noMovement.readIngressHandles = 3;
  for (const auto* policy : {"tier_movement", "ingress"}) {
    FrameworkStats missingMovement{{}, 4, 1, 3, noMovement, 0, "tier_movement"};
    auto other = std::string_view{policy} == "ingress" ? noMovement
                                                       : validMovementStats();
    missingMovement += FrameworkStats{{}, 4, 1, 3, other, 0, policy};

    std::ostringstream output;
    EXPECT_FALSE(missingMovement.renderIsTestPassed(output));
    EXPECT_NE(std::string::npos, output.str().find("at least one instance"));
  }
}

TEST(CacheStatsTest, FrameworkRejectsOwnershipAndTransferFailures) {
  for (const auto member : {&interface::CompositionStats::nonIngressHandles,
                            &interface::CompositionStats::promotionRollbacks,
                            &interface::CompositionStats::promotionsFailed,
                            &interface::CompositionStats::evictionsFailed,
                            &interface::CompositionStats::evictionsDiscarded}) {
    auto composition = validMovementStats();
    composition.*member = 1;
    if (member == &interface::CompositionStats::evictionsDiscarded) {
      ++composition.evictionsAdmitted;
    }
    const FrameworkStats current{{}, 4, 1, 3, composition, 0, "tier_movement"};
    std::ostringstream output;
    EXPECT_FALSE(current.renderIsTestPassed(output));
    EXPECT_NE(std::string::npos,
              output.str().find("Composition validation failed"));
  }
}

TEST(CacheStatsTest, FrameworkRejectsUnexercisedMovementAndPayloadValidation) {
  for (const auto member : {&interface::CompositionStats::readLookupCalls,
                            &interface::CompositionStats::readIngressHandles,
                            &interface::CompositionStats::promotionsStarted,
                            &interface::CompositionStats::evictionsAdmitted,
                            &interface::CompositionStats::promotionsPublished,
                            &interface::CompositionStats::evictionsPublished,
                            &interface::CompositionStats::promotionBytes,
                            &interface::CompositionStats::evictionBytes}) {
    auto composition = validMovementStats();
    composition.*member = 0;
    const FrameworkStats current{{}, 4, 1, 3, composition, 0, "tier_movement"};
    std::ostringstream output;
    EXPECT_FALSE(current.renderIsTestPassed(output));
  }
  std::ostringstream output;
  EXPECT_FALSE(
      (FrameworkStats{{}, 4, 1, 2, validMovementStats(), 0, "tier_movement"}
           .renderIsTestPassed(output)));
  EXPECT_FALSE(
      (FrameworkStats{{}, 0, 0, 0, validMovementStats(), 0, "tier_movement"}
           .renderIsTestPassed(output)));
  EXPECT_FALSE(
      (FrameworkStats{{}, 4, 1, 3, validMovementStats(), 1, "tier_movement"}
           .renderIsTestPassed(output)));
}

TEST(CacheStatsTest, FrameworkRejectsTierMovementInIngressBaseline) {
  std::ostringstream output;
  EXPECT_FALSE((FrameworkStats{{}, 4, 1, 3, validMovementStats(), 0, "ingress"}
                    .renderIsTestPassed(output)));
  interface::CompositionStats resident;
  resident.readLookupCalls = 4;
  resident.readIngressHandles = 3;
  EXPECT_TRUE(
      (FrameworkStats{{}, 4, 1, 3, resident, 0, "ingress"}.renderIsTestPassed(
          output)));
}

TEST(CacheStatsTest, FrameworkAggregatesInstancesAndCalculatesDeltas) {
  const auto previous = makeFrameworkStats(1, 0);
  auto current = makeFrameworkStats(2, 1);
  current += makeFrameworkStats(1, 0);

  EXPECT_DOUBLE_EQ(50, current.getHitRatios(previous).at("overall"));
  folly::UserCounters counters;
  current.render(counters);
  EXPECT_EQ(3, counters.at("find_calls"));
  EXPECT_EQ(3, counters.at("component_0_find_calls"));
  EXPECT_EQ(3, counters.at("component_1_find_calls"));
}

TEST(CacheStatsTest, FrameworkAggregatesDifferentComponentCountsInEitherOrder) {
  for (bool singleFirst : {false, true}) {
    auto aggregate =
        singleFirst ? makeFrameworkStats(1, 0, true) : makeFrameworkStats(2, 1);
    const auto other =
        singleFirst ? makeFrameworkStats(2, 1) : makeFrameworkStats(1, 0, true);
    aggregate += other;

    folly::UserCounters counters;
    aggregate.render(counters);
    EXPECT_EQ(3, counters.at("find_calls"));
    EXPECT_EQ(6666, counters.at("hit_rate"));
    EXPECT_EQ(3, counters.at("component_0_find_calls"));
    EXPECT_EQ(2, counters.at("component_1_find_calls"));
  }
}

TEST(CacheStatsTest, FrameworkUsesZeroBaselineForAdditionalComponents) {
  const auto previous = makeFrameworkStats(1, 0, true);
  auto current = makeFrameworkStats(1, 0, true);
  current += makeFrameworkStats(2, 1);

  const auto rates = current.getHitRatios(previous);
  EXPECT_DOUBLE_EQ(50, rates.at("overall"));
  EXPECT_DOUBLE_EQ(50, rates.at("component_1"));
  std::ostringstream output;
  current.render(previous, output);
  EXPECT_NE(std::string::npos, output.str().find("Component[1]"));
}

TEST(CacheStatsTest, AggregationKeepsOnlyAggregatableDramIteratorStats) {
  Stats aggregate;
  aggregate.dramIteratorStats.mode = "regular";
  aggregate.dramIteratorStats.stats.sweeps = 2;
  aggregate.dramIteratorStats.stats.sweepExceptions = 1;
  aggregate.dramIteratorStats.stats.totalItems = 20;
  aggregate.dramIteratorStats.stats.lastItems = 12;
  aggregate.dramIteratorStats.stats.totalKeyBytes = 200;
  aggregate.dramIteratorStats.stats.lastKeyBytes = 120;
  aggregate.dramIteratorStats.stats.totalValueBytes = 2000;
  aggregate.dramIteratorStats.stats.lastValueBytes = 1200;
  aggregate.dramIteratorStats.stats.totalElapsedNs = 100;
  aggregate.dramIteratorStats.stats.lastElapsedNs = 60;
  aggregate.dramIteratorStats.stats.latencyNs.p99 = 90;

  Stats empty;
  aggregate += empty;

  EXPECT_EQ(0, aggregate.dramIteratorStats.stats.lastItems);
  EXPECT_EQ(0, aggregate.dramIteratorStats.stats.lastKeyBytes);
  EXPECT_EQ(0, aggregate.dramIteratorStats.stats.lastValueBytes);
  EXPECT_EQ(0, aggregate.dramIteratorStats.stats.lastElapsedNs);
  EXPECT_EQ(0, aggregate.dramIteratorStats.stats.latencyNs.p99);

  Stats other;
  other.dramIteratorStats.mode = "regular";
  other.dramIteratorStats.stats.sweeps = 3;
  other.dramIteratorStats.stats.sweepExceptions = 2;
  other.dramIteratorStats.stats.totalItems = 30;
  other.dramIteratorStats.stats.lastItems = 13;
  other.dramIteratorStats.stats.totalKeyBytes = 300;
  other.dramIteratorStats.stats.lastKeyBytes = 130;
  other.dramIteratorStats.stats.totalValueBytes = 3000;
  other.dramIteratorStats.stats.lastValueBytes = 1300;
  other.dramIteratorStats.stats.totalElapsedNs = 200;
  other.dramIteratorStats.stats.lastElapsedNs = 70;
  other.dramIteratorStats.stats.latencyNs.p99 = 190;

  aggregate += other;

  const auto& stats = aggregate.dramIteratorStats.stats;
  EXPECT_EQ(5, stats.sweeps);
  EXPECT_EQ(3, stats.sweepExceptions);
  EXPECT_EQ(50, stats.totalItems);
  EXPECT_EQ(500, stats.totalKeyBytes);
  EXPECT_EQ(5000, stats.totalValueBytes);
  EXPECT_EQ(300, stats.totalElapsedNs);
  EXPECT_EQ(0, stats.lastItems);
  EXPECT_EQ(0, stats.lastKeyBytes);
  EXPECT_EQ(0, stats.lastValueBytes);
  EXPECT_EQ(0, stats.lastElapsedNs);
  EXPECT_EQ(0, stats.latencyNs.p99);

  std::ostringstream output;
  aggregate.render(output);
  EXPECT_NE(std::string::npos,
            output.str().find("sweeps: 5, sweep exceptions: 3"));
  EXPECT_EQ(std::string::npos, output.str().find("last items"));
  EXPECT_EQ(std::string::npos, output.str().find("latency p50"));
}

TEST(CacheStatsTest, ProgressReportsDramIteratorSweepExceptionDelta) {
  Stats previous;
  previous.dramIteratorStats.mode = "regular";
  previous.dramIteratorStats.stats.sweeps = 4;
  previous.dramIteratorStats.stats.sweepExceptions = 3;

  Stats current;
  current.dramIteratorStats.mode = "regular";
  current.dramIteratorStats.stats.sweeps = 6;
  current.dramIteratorStats.stats.sweepExceptions = 5;
  current.dramIteratorStats.stats.lastItems = 42;

  EXPECT_NE(std::string::npos,
            current.progress(previous).find(
                "DRAM iterator regular: +2 sweeps, most recent sweep: 42 "
                "items, 2 sweep exceptions."));
}

TEST(CacheStatsTest, ProgressOmitsLastSweepForExceptionOnlyInterval) {
  Stats previous;
  previous.dramIteratorStats.mode = "regular";
  previous.dramIteratorStats.stats.sweeps = 4;
  previous.dramIteratorStats.stats.sweepExceptions = 3;

  Stats current;
  current.dramIteratorStats.mode = "regular";
  current.dramIteratorStats.stats.sweeps = 4;
  current.dramIteratorStats.stats.sweepExceptions = 5;
  current.dramIteratorStats.stats.lastItems = 42;

  const auto progress = current.progress(previous);
  EXPECT_NE(
      std::string::npos,
      progress.find("DRAM iterator regular: +0 sweeps, 2 sweep exceptions."));
  EXPECT_EQ(std::string::npos, progress.find("most recent sweep"));
}

TEST(CacheStatsTest, DramIteratorCountersSaturateAtSignedMaximum) {
  Stats stats;
  stats.dramIteratorStats.mode = "regular";
  stats.dramIteratorStats.stats.sweeps = std::numeric_limits<uint64_t>::max();

  folly::UserCounters counters;
  stats.render(counters);

  EXPECT_EQ(std::numeric_limits<int64_t>::max(),
            counters.at("dram_iterator_sweeps"));
}

TEST(CacheStatsTest, RendersHitRatesAsPercentages) {
  Stats stats;
  stats.numCacheGets = 200;
  stats.numCacheGetMiss = 80;
  stats.numNvmGets = 80;
  stats.numNvmGetMiss = 20;

  folly::UserCounters counters;
  stats.render(counters);

  EXPECT_EQ(folly::UserMetric(9000), counters.at("hit_rate"));
  EXPECT_EQ(folly::UserMetric(6000), counters.at("ram_hit_rate"));
  EXPECT_EQ(folly::UserMetric(7500), counters.at("nvm_hit_rate"));
  EXPECT_EQ(folly::UserMetric(90.0), counters.at("hit_rate_pct"));
  EXPECT_EQ(folly::UserMetric(60.0), counters.at("ram_hit_rate_pct"));
  EXPECT_EQ(folly::UserMetric(75.0), counters.at("nvm_hit_rate_pct"));
}

TEST(CacheStatsTest, RendersNvmOperationLatenciesInMicroseconds) {
  Stats stats;
  stats.nvmLookupLatencyNs.p50 = 1500;
  stats.nvmLookupLatencyNs.p99 = 2500;
  stats.nvmInsertLatencyNs.p50 = 3500;
  stats.nvmInsertLatencyNs.p99 = 4500;

  folly::UserCounters counters;
  stats.render(counters);

  EXPECT_EQ(folly::UserMetric(1.5), counters.at("nvm_lookup_latency_us_p50"));
  EXPECT_EQ(folly::UserMetric(2.5), counters.at("nvm_lookup_latency_us_p99"));
  EXPECT_EQ(folly::UserMetric(3.5), counters.at("nvm_insert_latency_us_p50"));
  EXPECT_EQ(folly::UserMetric(4.5), counters.at("nvm_insert_latency_us_p99"));
}

TEST(CacheStatsTest, ParsesBlockCacheLatencyCountersForMultipleArenas) {
  const std::unordered_map<std::string, double> navyStats{
      {"navy_bc_insert_latency_us_p50_0", 10.5},
      {"navy_bc_insert_latency_us_max_0", 19.5},
      {"navy_bc_insert_latency_us_p50_1", 20.5},
      {"navy_bc_insert_latency_us_max_1", 29.5},
      {"navy_bc_lookup_latency_us_p99_1", 25.5},
      {"navy_bc_remove_latency_us_p999_0", 15.5},
  };

  const auto latencyStats = getBlockCacheLatencyStats(navyStats, 2);

  ASSERT_EQ(2, latencyStats.size());
  EXPECT_DOUBLE_EQ(10.5, latencyStats[0].insert.p50);
  EXPECT_DOUBLE_EQ(19.5, latencyStats[0].insert.p100);
  EXPECT_DOUBLE_EQ(20.5, latencyStats[1].insert.p50);
  EXPECT_DOUBLE_EQ(29.5, latencyStats[1].insert.p100);
  EXPECT_DOUBLE_EQ(25.5, latencyStats[1].lookup.p99);
  EXPECT_DOUBLE_EQ(15.5, latencyStats[0].remove.p999);
}

TEST(CacheStatsTest, RendersBlockCacheLatencyForEachArena) {
  Stats stats;
  stats.numNvmGets = 1;
  stats.blockCacheLatencyStats = {
      {.insert = {.p50 = 10.5}},
      {.insert = {.p50 = 20.5}},
  };

  std::ostringstream output;
  stats.render(output);

  EXPECT_NE(std::string::npos,
            output.str().find("BlockCache[0] Insert Latency"));
  EXPECT_NE(std::string::npos,
            output.str().find("BlockCache[1] Insert Latency"));
  EXPECT_NE(std::string::npos, output.str().find("10.50 us"));
  EXPECT_NE(std::string::npos, output.str().find("20.50 us"));
}

TEST(CacheStatsTest, PreservesSingleArenaBlockCacheLatencyLabels) {
  const std::unordered_map<std::string, double> navyStats{
      {"navy_bc_lookup_latency_us_max", 42.5},
  };
  Stats stats;
  stats.numNvmGets = 1;
  stats.blockCacheLatencyStats = getBlockCacheLatencyStats(navyStats, 1);

  std::ostringstream output;
  stats.render(output);

  EXPECT_NE(std::string::npos, output.str().find("BlockCache Lookup Latency"));
  EXPECT_EQ(std::string::npos, output.str().find("BlockCache[0]"));
  EXPECT_NE(std::string::npos, output.str().find("42.50 us"));
}

} // namespace
} // namespace facebook::cachelib::cachebench
