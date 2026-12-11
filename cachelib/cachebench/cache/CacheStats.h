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
#include <fmt/core.h>
#include <folly/Benchmark.h>
#include <folly/Range.h>
#include <gflags/gflags.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "cachelib/allocator/memory/MemoryAllocatorStats.h"
#include "cachelib/allocator/memory/Slab.h"
#include "cachelib/cachebench/cache/StatsBase.h"
#include "cachelib/common/PercentileStats.h"
#include "cachelib/interface/CompositionStats.h"
#include "cachelib/interface/Stats.h"

DECLARE_bool(report_api_latency);
DECLARE_string(report_ac_memory_usage_stats);

namespace facebook {
namespace cachelib {
namespace cachebench {

struct BackgroundEvictionStats {
  // the number of items this worker evicted by looking at pools/classes stats
  uint64_t nEvictedItems{0};

  // number of times we went executed the thread //TODO: is this def correct?
  uint64_t nTraversals{0};

  // number of classes
  uint64_t nClasses{0};

  // size of evicted items
  uint64_t evictionSize{0};
};

struct BackgroundPromotionStats {
  // the number of items this worker evicted by looking at pools/classes stats
  uint64_t nPromotedItems{0};

  // number of times we went executed the thread //TODO: is this def correct?
  uint64_t nTraversals{0};
};

struct DramIteratorLatencyEstimates {
  uint64_t p50{0};
  uint64_t p99{0};
  uint64_t p100{0};
};

struct DramIteratorImplementationStats {
  uint64_t sweeps{0};
  uint64_t sweepExceptions{0};
  uint64_t totalItems{0};
  uint64_t lastItems{0};
  uint64_t totalKeyBytes{0};
  uint64_t lastKeyBytes{0};
  uint64_t totalValueBytes{0};
  uint64_t lastValueBytes{0};
  uint64_t totalElapsedNs{0};
  uint64_t lastElapsedNs{0};
  DramIteratorLatencyEstimates latencyNs;

  bool empty() const { return sweeps == 0 && sweepExceptions == 0; }
};

struct DramIteratorStats {
  std::string mode;
  DramIteratorImplementationStats stats;

  bool empty() const { return stats.empty(); }
};

struct LatencyPercentiles {
  double p50{0};
  double p90{0};
  double p99{0};
  double p999{0};
  double p9999{0};
  double p99999{0};
  double p999999{0};
  double p100{0};
};

struct BlockCacheLatencyStats {
  LatencyPercentiles insert;
  LatencyPercentiles lookup;
  LatencyPercentiles remove;
};

inline std::vector<BlockCacheLatencyStats> getBlockCacheLatencyStats(
    const std::unordered_map<std::string, double>& navyStats,
    size_t numArenas) {
  std::vector<BlockCacheLatencyStats> result;
  result.reserve(numArenas);

  for (size_t arena = 0; arena < numArenas; ++arena) {
    auto getLatencyPercentiles = [&](folly::StringPiece operation) {
      auto lookup = [&](folly::StringPiece percentile) {
        auto key =
            fmt::format("navy_bc_{}_latency_us_{}", operation, percentile);
        if (numArenas > 1) {
          key = fmt::format("{}_{}", key, arena);
        }
        const auto it = navyStats.find(key);
        return it == navyStats.end() ? 0 : it->second;
      };

      return LatencyPercentiles{
          .p50 = lookup("p50"),
          .p90 = lookup("p90"),
          .p99 = lookup("p99"),
          .p999 = lookup("p999"),
          .p9999 = lookup("p9999"),
          .p99999 = lookup("p99999"),
          .p999999 = lookup("p999999"),
          .p100 = lookup("max"),
      };
    };

    result.push_back({
        .insert = getLatencyPercentiles("insert"),
        .lookup = getLatencyPercentiles("lookup"),
        .remove = getLatencyPercentiles("remove"),
    });
  }
  return result;
}

class Stats : public StatsBase {
 public:
  BackgroundEvictionStats backgndEvicStats;
  BackgroundPromotionStats backgndPromoStats;
  DramIteratorStats dramIteratorStats;

  uint64_t numEvictions{0};
  uint64_t numItems{0};

  uint64_t evictAttempts{0};
  uint64_t allocAttempts{0};
  uint64_t allocFailures{0};

  std::vector<double> poolUsageFraction;

  uint64_t numCacheGets{0};
  uint64_t numCacheGetMiss{0};
  uint64_t numCacheEvictions{0};
  uint64_t numRamDestructorCalls{0};
  uint64_t numNvmGets{0};
  uint64_t numNvmGetMiss{0};
  uint64_t numNvmGetCoalesced{0};

  uint64_t numNvmItems{0};
  uint64_t numNvmPuts{0};
  uint64_t numNvmPutErrs{0};
  uint64_t numNvmAbortedPutOnTombstone{0};
  uint64_t numNvmAbortedPutOnInflightGet{0};
  uint64_t numNvmPutFromClean{0};
  uint64_t numNvmUncleanEvict{0};
  uint64_t numNvmCleanEvict{0};
  uint64_t numNvmCleanDoubleEvict{0};
  uint64_t numNvmDestructorCalls{0};
  uint64_t numNvmEvictions{0};
  uint64_t numNvmBytesWritten{0};
  uint64_t numNvmNandBytesWritten{0};
  uint64_t numNvmLogicalBytesWritten{0};

  uint64_t numNvmItemRemovedSetSize{0};

  util::PercentileStats::Estimates cacheAllocateLatencyNs;
  util::PercentileStats::Estimates cacheFindLatencyNs;
  util::PercentileStats::Estimates nvmLookupLatencyNs;
  util::PercentileStats::Estimates nvmInsertLatencyNs;

  double nvmReadLatencyMicrosP50{0};
  double nvmReadLatencyMicrosP90{0};
  double nvmReadLatencyMicrosP99{0};
  double nvmReadLatencyMicrosP999{0};
  double nvmReadLatencyMicrosP9999{0};
  double nvmReadLatencyMicrosP99999{0};
  double nvmReadLatencyMicrosP999999{0};
  double nvmReadLatencyMicrosP100{0};
  double nvmWriteLatencyMicrosP50{0};
  double nvmWriteLatencyMicrosP90{0};
  double nvmWriteLatencyMicrosP99{0};
  double nvmWriteLatencyMicrosP999{0};
  double nvmWriteLatencyMicrosP9999{0};
  double nvmWriteLatencyMicrosP99999{0};
  double nvmWriteLatencyMicrosP999999{0};
  double nvmWriteLatencyMicrosP100{0};

  std::vector<BlockCacheLatencyStats> blockCacheLatencyStats;

  uint64_t numNvmExceededMaxRetry{0};

  uint64_t numNvmDeletes{0};
  uint64_t numNvmSkippedDeletes{0};

  uint64_t slabsReleased{0};
  uint64_t slabsReleasedForAdvise{0};
  uint64_t advisedSlabs{0};
  uint64_t numAbortedSlabReleases{0};
  uint64_t numReaperSkippedSlabs{0};
  uint64_t moveAttemptsForSlabRelease{0};
  uint64_t moveSuccessesForSlabRelease{0};
  uint64_t evictionAttemptsForSlabRelease{0};
  uint64_t evictionSuccessesForSlabRelease{0};
  uint64_t numNvmRejectsByExpiry{0};
  uint64_t numNvmRejectsByClean{0};

  uint64_t inconsistencyCount{0};
  bool isNvmCacheDisabled{false};
  uint64_t invalidDestructorCount{0};
  int64_t unDestructedItemCount{0};

  std::map<PoolId, std::map<ClassId, ACStats>> allocationClassStats;

  // populate the counters related to nvm usage. Cache implementation can decide
  // what to populate since not all of those are interesting when running
  // cachebench.
  std::unordered_map<std::string, double> nvmCounters;

  std::unordered_map<std::string, uint64_t> eventTrackerCounters;

  std::map<PoolId, std::map<ClassId, uint64_t>> backgroundEvictionClasses;
  std::map<PoolId, std::map<ClassId, uint64_t>> backgroundPromotionClasses;

  // errors from the nvm engine.
  std::unordered_map<std::string, double> nvmErrors;

  // Aggregate throughput stats from another instance. DOES NOT HANDLE
  // LATENCY STATS!
  Stats& operator+=(const StatsBase& otherBase) override {
    aggregated_ = true;
    auto& other = otherBase.as<Stats>();

    backgndEvicStats.nEvictedItems += other.backgndEvicStats.nEvictedItems;
    backgndEvicStats.nTraversals += other.backgndEvicStats.nTraversals;
    backgndEvicStats.nClasses += other.backgndEvicStats.nClasses;
    backgndEvicStats.evictionSize += other.backgndEvicStats.evictionSize;
    backgndPromoStats.nPromotedItems += other.backgndPromoStats.nPromotedItems;
    backgndPromoStats.nTraversals += other.backgndPromoStats.nTraversals;
    accumulateDramIteratorStats(dramIteratorStats, other.dramIteratorStats);

    numEvictions += other.numEvictions;
    numItems += other.numItems;
    evictAttempts += other.evictAttempts;
    allocAttempts += other.allocAttempts;
    allocFailures += other.allocFailures;

    numCacheGets += other.numCacheGets;
    numCacheGetMiss += other.numCacheGetMiss;
    numCacheEvictions += other.numCacheEvictions;
    numRamDestructorCalls += other.numRamDestructorCalls;
    numNvmGets += other.numNvmGets;
    numNvmGetMiss += other.numNvmGetMiss;
    numNvmGetCoalesced += other.numNvmGetCoalesced;

    numNvmItems += other.numNvmItems;
    numNvmPuts += other.numNvmPuts;
    numNvmPutErrs += other.numNvmPutErrs;
    numNvmAbortedPutOnTombstone += other.numNvmAbortedPutOnTombstone;
    numNvmAbortedPutOnInflightGet += other.numNvmAbortedPutOnInflightGet;
    numNvmPutFromClean += other.numNvmPutFromClean;
    numNvmUncleanEvict += other.numNvmUncleanEvict;
    numNvmCleanEvict += other.numNvmCleanEvict;
    numNvmCleanDoubleEvict += other.numNvmCleanDoubleEvict;
    numNvmDestructorCalls += other.numNvmDestructorCalls;
    numNvmEvictions += other.numNvmEvictions;
    numNvmBytesWritten += other.numNvmBytesWritten;
    numNvmNandBytesWritten += other.numNvmNandBytesWritten;
    numNvmLogicalBytesWritten += other.numNvmLogicalBytesWritten;

    numNvmItemRemovedSetSize += other.numNvmItemRemovedSetSize;
    numNvmExceededMaxRetry += other.numNvmExceededMaxRetry;
    numNvmDeletes += other.numNvmDeletes;
    numNvmSkippedDeletes += other.numNvmSkippedDeletes;

    slabsReleased += other.slabsReleased;
    slabsReleasedForAdvise += other.slabsReleasedForAdvise;
    advisedSlabs += other.advisedSlabs;
    numAbortedSlabReleases += other.numAbortedSlabReleases;
    numReaperSkippedSlabs += other.numReaperSkippedSlabs;
    moveAttemptsForSlabRelease += other.moveAttemptsForSlabRelease;
    moveSuccessesForSlabRelease += other.moveSuccessesForSlabRelease;
    evictionAttemptsForSlabRelease += other.evictionAttemptsForSlabRelease;
    evictionSuccessesForSlabRelease += other.evictionSuccessesForSlabRelease;
    numNvmRejectsByExpiry += other.numNvmRejectsByExpiry;
    numNvmRejectsByClean += other.numNvmRejectsByClean;

    inconsistencyCount += other.inconsistencyCount;
    // doesn't make sense to combine isNvmCacheDisabled since different test
    // configs may or may not have NVM disabled
    invalidDestructorCount += other.invalidDestructorCount;
    unDestructedItemCount += other.unDestructedItemCount;

    // doesn't make sense to combine pool/allocation class stats since different
    // test setups may have different pool/allocation class configs

    auto accumulateMap = [](auto& mapA, const auto& mapB) {
      for (const auto& [key, otherVal] : mapB) {
        mapA[key] += otherVal;
      }
    };
    accumulateMap(nvmCounters, other.nvmCounters);
    accumulateMap(nvmErrors, other.nvmErrors);
    accumulateMap(eventTrackerCounters, other.eventTrackerCounters);

    return *this;
  }

  std::string progress(const StatsBase& prevStatsBase) const override {
    const auto& prevStats = prevStatsBase.as<Stats>();
    auto hitRates = getHitRatios(prevStats);
    const auto iteratorProgress =
        renderDramIteratorProgress(prevStats.dramIteratorStats);
    return fmt::format(
        "{} items in cache. {} items in nvm cache. {} items evicted from nvm "
        "cache. Hit Ratio {:6.2f}% (RAM {:6.2f}%, NVM {:6.2f}%).{}",
        numItems,
        numNvmItems,
        numNvmEvictions,
        hitRates["overall"],
        hitRates["ram"],
        hitRates["nvm"],
        iteratorProgress);
  }

  void render(std::ostream& out) const override {
    auto totalMisses = getTotalMisses();
    const double overallHitRatio = invertPctFn(totalMisses, numCacheGets);
    out << fmt::format("Items in RAM  : {}", numItems) << std::endl;
    out << fmt::format("Items in NVM  : {}", numNvmItems) << std::endl;

    out << fmt::format("Alloc Attempts: {} Success: {:.2f}%",
                       allocAttempts,
                       invertPctFn(allocFailures, allocAttempts))
        << std::endl;
    out << fmt::format("Evict Attempts: {} Success: {:.2f}%",
                       evictAttempts,
                       pctFn(numEvictions, evictAttempts))
        << std::endl;
    out << fmt::format("RAM Evictions : {}", numEvictions) << std::endl;

    auto foreachAC = [](const auto& map, auto cb) {
      for (auto& pidStat : map) {
        for (auto& cidStat : pidStat.second) {
          cb(pidStat.first, cidStat.first, cidStat.second);
        }
      }
    };

    if (!aggregated_) {
      for (auto pid = 0U; pid < poolUsageFraction.size(); pid++) {
        out << fmt::format("Fraction of pool {} used : {:.2f}", pid,
                           poolUsageFraction[pid])
            << std::endl;
      }

      if (FLAGS_report_ac_memory_usage_stats != "") {
        auto formatMemory =
            [&](size_t bytes) -> std::tuple<std::string, double> {
          if (FLAGS_report_ac_memory_usage_stats == "raw") {
            return {"B", bytes};
          }

          constexpr double KB = 1024.0;
          constexpr double MB = 1024.0 * 1024;
          constexpr double GB = 1024.0 * 1024 * 1024;

          if (bytes >= GB) {
            return {"GB", static_cast<double>(bytes) / GB};
          } else if (bytes >= MB) {
            return {"MB", static_cast<double>(bytes) / MB};
          } else if (bytes >= KB) {
            return {"KB", static_cast<double>(bytes) / KB};
          } else {
            return {"B", bytes};
          }
        };

        foreachAC(allocationClassStats, [&](auto pid, auto cid, auto stats) {
          auto [allocSizeSuffix, allocSize] = formatMemory(stats.allocSize);
          auto [memorySizeSuffix, memorySize] =
              formatMemory(stats.activeAllocs * stats.allocSize);
          out << fmt::format("pid{:2} cid{:4} {:8.2f}{} memorySize: {:8.2f}{}",
                             pid, cid, allocSize, allocSizeSuffix, memorySize,
                             memorySizeSuffix)
              << std::endl;
        });

        foreachAC(allocationClassStats, [&](auto pid, auto cid, auto stats) {
          auto [allocSizeSuffix, allocSize] = formatMemory(stats.allocSize);

          // If the pool is not full, extrapolate usageFraction for AC assuming
          // it will grow at the same rate. This value will be the same for all
          // ACs.
          double acUsageFraction;
          if (poolUsageFraction[pid] < 1.0) {
            acUsageFraction = poolUsageFraction[pid];
          } else if (stats.usedSlabs == 0) {
            acUsageFraction = 0.0;
          } else {
            acUsageFraction =
                stats.activeAllocs / (stats.usedSlabs * stats.allocsPerSlab);
          }

          out << fmt::format("pid{:2} cid{:4} {:8.2f}{} usageFraction: {:4.2f}",
                             pid, cid, allocSize, allocSizeSuffix,
                             acUsageFraction)
              << std::endl;
        });
      }
    }

    if (numCacheGets > 0) {
      out << fmt::format("Cache Gets    : {}", numCacheGets) << std::endl;
      out << fmt::format("Hit Ratio     : {:6.2f}%", overallHitRatio)
          << std::endl;

      if (FLAGS_report_api_latency && !aggregated_) {
        auto printLatencies =
            [&out](folly::StringPiece cat,
                   const util::PercentileStats::Estimates& latency) {
              auto fmtLatency = [&out, &cat](folly::StringPiece pct,
                                             double val) {
                out << fmt::format("{:20} {:8} : {:>10.2f} ns\n", cat, pct,
                                   val);
              };

              fmtLatency("p50", latency.p50);
              fmtLatency("p90", latency.p90);
              fmtLatency("p99", latency.p99);
              fmtLatency("p999", latency.p999);
              fmtLatency("p9999", latency.p9999);
              fmtLatency("p99999", latency.p99999);
              fmtLatency("p999999", latency.p999999);
              fmtLatency("p100", latency.p100);
            };

        printLatencies("Cache Find API latency", cacheFindLatencyNs);
        printLatencies("Cache Allocate API latency", cacheAllocateLatencyNs);
      }
    }

    if (!backgroundEvictionClasses.empty() &&
        backgndEvicStats.nEvictedItems > 0) {
      out << "== Class Background Eviction Counters Map ==" << std::endl;
      if (!aggregated_) {
        foreachAC(backgroundEvictionClasses,
                  [&](auto pid, auto cid, auto evicted) {
                    out << fmt::format("pid{:2} cid{:4} evicted: {:4}", pid,
                                       cid, evicted)
                        << std::endl;
                  });
      }

      out << fmt::format("Background Evicted Items : {}",
                         backgndEvicStats.nEvictedItems)
          << std::endl;
      out << fmt::format("Background Evictor Traversals : {}",
                         backgndEvicStats.nTraversals)
          << std::endl;
    }

    if (!backgroundPromotionClasses.empty() &&
        backgndPromoStats.nPromotedItems > 0) {
      out << "== Class Background Promotion Counters Map ==" << std::endl;
      if (!aggregated_) {
        foreachAC(backgroundPromotionClasses,
                  [&](auto pid, auto cid, auto promoted) {
                    out << fmt::format("pid{:2} cid{:4} promoted: {:4}", pid,
                                       cid, promoted)
                        << std::endl;
                  });
      }

      out << fmt::format("Background Promoted Items : {}",
                         backgndPromoStats.nPromotedItems)
          << std::endl;
      out << fmt::format("Background Promoter Traversals : {}",
                         backgndPromoStats.nTraversals)
          << std::endl;
    }

    if (!dramIteratorStats.empty()) {
      out << "== DRAM Iterator Stats ==" << std::endl;
      renderDramIteratorStats(out, dramIteratorStats, !aggregated_,
                              !aggregated_);
    }

    if (numNvmGets > 0 || numNvmDeletes > 0 || numNvmPuts > 0) {
      const double ramHitRatio = invertPctFn(numCacheGetMiss, numCacheGets);
      const double nvmHitRatio = invertPctFn(numNvmGetMiss, numNvmGets);

      out << fmt::format(
          "RAM Hit Ratio : {:6.2f}%\n"
          "NVM Hit Ratio : {:6.2f}%\n",
          ramHitRatio, nvmHitRatio);

      out << fmt::format(
          "RAM eviction rejects expiry : {}\nRAM eviction rejects clean : "
          "{}\n",
          numNvmRejectsByExpiry, numNvmRejectsByClean);

      if (!aggregated_) {
        folly::StringPiece readCat = "NVM Read  Latency";
        folly::StringPiece writeCat = "NVM Write Latency";
        auto fmtLatency = [&](folly::StringPiece cat, folly::StringPiece pct,
                              double val) {
          out << fmt::format("{:20} {:8} : {:>10.2f} us\n", cat, pct, val);
        };

        fmtLatency(readCat, "p50", nvmReadLatencyMicrosP50);
        fmtLatency(readCat, "p90", nvmReadLatencyMicrosP90);
        fmtLatency(readCat, "p99", nvmReadLatencyMicrosP99);
        fmtLatency(readCat, "p999", nvmReadLatencyMicrosP999);
        fmtLatency(readCat, "p9999", nvmReadLatencyMicrosP9999);
        fmtLatency(readCat, "p99999", nvmReadLatencyMicrosP99999);
        fmtLatency(readCat, "p999999", nvmReadLatencyMicrosP999999);
        fmtLatency(readCat, "p100", nvmReadLatencyMicrosP100);

        fmtLatency(writeCat, "p50", nvmWriteLatencyMicrosP50);
        fmtLatency(writeCat, "p90", nvmWriteLatencyMicrosP90);
        fmtLatency(writeCat, "p99", nvmWriteLatencyMicrosP99);
        fmtLatency(writeCat, "p999", nvmWriteLatencyMicrosP999);
        fmtLatency(writeCat, "p9999", nvmWriteLatencyMicrosP9999);
        fmtLatency(writeCat, "p99999", nvmWriteLatencyMicrosP99999);
        fmtLatency(writeCat, "p999999", nvmWriteLatencyMicrosP999999);
        fmtLatency(writeCat, "p100", nvmWriteLatencyMicrosP100);

        auto renderLatencyPercentiles = [&](folly::StringPiece category,
                                            const auto& latency) {
          fmtLatency(category, "p50", latency.p50);
          fmtLatency(category, "p90", latency.p90);
          fmtLatency(category, "p99", latency.p99);
          fmtLatency(category, "p999", latency.p999);
          fmtLatency(category, "p9999", latency.p9999);
          fmtLatency(category, "p99999", latency.p99999);
          fmtLatency(category, "p999999", latency.p999999);
          fmtLatency(category, "p100", latency.p100);
        };

        for (size_t arena = 0; arena < blockCacheLatencyStats.size(); ++arena) {
          const auto category = [&](folly::StringPiece operation) {
            return blockCacheLatencyStats.size() == 1
                       ? fmt::format("BlockCache {} Latency", operation)
                       : fmt::format("BlockCache[{}] {} Latency", arena,
                                     operation);
          };
          const auto& latency = blockCacheLatencyStats[arena];
          renderLatencyPercentiles(category("Insert"), latency.insert);
          renderLatencyPercentiles(category("Lookup"), latency.lookup);
          renderLatencyPercentiles(category("Remove"), latency.remove);
        }
      }

      constexpr double GB = 1024.0 * 1024 * 1024;
      double appWriteAmp =
          pctFn(numNvmBytesWritten, numNvmLogicalBytesWritten) / 100.0;

      double devWriteAmp =
          pctFn(numNvmNandBytesWritten, numNvmBytesWritten) / 100.0;
      out << fmt::format("NVM bytes written (physical)  : {:6.2f} GB\n",
                         numNvmBytesWritten / GB);
      out << fmt::format("NVM bytes written (logical)   : {:6.2f} GB\n",
                         numNvmLogicalBytesWritten / GB);
      out << fmt::format("NVM bytes written (nand)      : {:6.2f} GB\n",
                         numNvmNandBytesWritten / GB);
      out << fmt::format("NVM app write amplification   : {:6.2f}\n",
                         appWriteAmp);
      out << fmt::format("NVM dev write amplification   : {:6.2f}\n",
                         devWriteAmp);
    }
    const double putSuccessPct =
        invertPctFn(numNvmPutErrs + numNvmAbortedPutOnInflightGet +
                        numNvmAbortedPutOnTombstone,
                    numNvmPuts);
    const double cleanEvictPct = pctFn(numNvmCleanEvict, numNvmEvictions);
    const double getCoalescedPct = pctFn(numNvmGetCoalesced, numNvmGets);
    out << fmt::format("{:14}: {:15}, {:10}: {:6.2f}%",
                       "NVM Gets",
                       numNvmGets,
                       "Coalesced",
                       getCoalescedPct)
        << std::endl;
    out << fmt::format(
               "{:14}: {:15}, {:10}: {:6.2f}%, {:8}: {:6.2f}%, {:16}: "
               "{:8}, {:16}: {:8}",
               "NVM Puts",
               numNvmPuts,
               "Success",
               putSuccessPct,
               "Clean",
               pctFn(numNvmPutFromClean, numNvmPuts),
               "AbortsFromDel",
               numNvmAbortedPutOnTombstone,
               "AbortsFromGet",
               numNvmAbortedPutOnInflightGet)
        << std::endl;
    out << fmt::format(
               "{:14}: {:15}, {:10}: {:6.2f}%, {:8}: {:7},"
               " {:16}: {:8}",
               "NVM Evicts",
               numNvmEvictions,
               "Clean",
               cleanEvictPct,
               "Unclean",
               numNvmUncleanEvict,
               "Double",
               numNvmCleanDoubleEvict)
        << std::endl;
    const double skippedDeletesPct = pctFn(numNvmSkippedDeletes, numNvmDeletes);
    out << fmt::format("{:14}: {:15} {:14}: {:6.2f}%",
                       "NVM Deletes",
                       numNvmDeletes,
                       "Skipped Deletes",
                       skippedDeletesPct)
        << std::endl;
    if (numNvmExceededMaxRetry > 0) {
      out << fmt::format("{}: {}", "NVM max read retry reached",
                         numNvmExceededMaxRetry)
          << std::endl;
    }

    if (slabsReleased > 0) {
      out << fmt::format(
                 "Released {} slabs\n"
                 "  Moves     : attempts: {:10}, success: {:6.2f}%\n"
                 "  Evictions : attempts: {:10}, success: {:6.2f}%",
                 slabsReleased,
                 moveAttemptsForSlabRelease,
                 pctFn(moveSuccessesForSlabRelease, moveAttemptsForSlabRelease),
                 evictionAttemptsForSlabRelease,
                 pctFn(evictionSuccessesForSlabRelease,
                       evictionAttemptsForSlabRelease))
          << std::endl;
    }

    if (slabsReleasedForAdvise > 0 || advisedSlabs > 0) {
      out << fmt::format(
                 "Memory monitor: {} slabs released for advising, {} "
                 "currently advised",
                 slabsReleasedForAdvise,
                 advisedSlabs)
          << std::endl;
    }

    if (!nvmCounters.empty()) {
      out << "== NVM Counters Map ==" << std::endl;
      for (const auto& it : nvmCounters) {
        out << it.first << "  :  " << it.second << std::endl;
      }
    }

    if (!eventTrackerCounters.empty()) {
      out << "== Event Tracker Counters Map ==" << std::endl;
      for (const auto& it : eventTrackerCounters) {
        out << it.first << "  :  " << it.second << std::endl;
      }
    }

    if (numRamDestructorCalls > 0 || numNvmDestructorCalls > 0) {
      out << fmt::format("Destructor executed from RAM {}, from NVM {}",
                         numRamDestructorCalls, numNvmDestructorCalls)
          << std::endl;
    }

    if (numCacheEvictions > 0) {
      out << fmt::format("Total eviction executed {}", numCacheEvictions)
          << std::endl;
    }
  }

  uint64_t getTotalMisses() const {
    return numNvmGets > 0 ? numNvmGetMiss : numCacheGetMiss;
  }

  std::map<std::string, double> getHitRatios(
      const StatsBase& prevStatsBase) const override {
    auto& prevStats = prevStatsBase.as<Stats>();
    std::map<std::string, double> rates;
    rates["overall"] = 0.0;
    rates["ram"] = 0.0;
    rates["nvm"] = 0.0;

    if (numCacheGets > prevStats.numCacheGets) {
      auto totalMisses = getTotalMisses();
      auto prevTotalMisses = prevStats.getTotalMisses();

      rates["overall"] = invertPctFn(totalMisses - prevTotalMisses,
                                     numCacheGets - prevStats.numCacheGets);

      rates["ram"] = invertPctFn(numCacheGetMiss - prevStats.numCacheGetMiss,
                                 numCacheGets - prevStats.numCacheGets);
    }

    if (numNvmGets > prevStats.numNvmGets) {
      rates["nvm"] = invertPctFn(numNvmGetMiss - prevStats.numNvmGetMiss,
                                 numNvmGets - prevStats.numNvmGets);
    }

    return rates;
  }

  // Render the stats based on the delta between overall stats and previous
  // stats. It can be used to render the stats in the last time period.
  void render(const StatsBase& prevStatsBase,
              std::ostream& out) const override {
    auto& prevStats = prevStatsBase.as<Stats>();

    if (numCacheGets > prevStats.numCacheGets) {
      auto rates = getHitRatios(prevStatsBase);
      out << fmt::format("Cache Gets    : {}",
                         numCacheGets - prevStats.numCacheGets)
          << std::endl;
      out << fmt::format("Hit Ratio     : {:6.2f}%", rates["overall"])
          << std::endl;

      out << fmt::format(
          "RAM Hit Ratio : {:6.2f}%\n"
          "NVM Hit Ratio : {:6.2f}%\n",
          rates["ram"], rates["nvm"]);
    }

    renderDramIteratorDeltaStats(prevStats.dramIteratorStats, out);
  }

  void render(folly::UserCounters& counters) const override {
    auto totalMisses = getTotalMisses();
    const auto hitRate = invertPctFn(totalMisses, numCacheGets);
    const auto ramHitRate = invertPctFn(numCacheGetMiss, numCacheGets);
    const auto nvmHitRate =
        numNvmGets == 0 ? 0.0 : invertPctFn(numNvmGetMiss, numNvmGets);
    const auto scaledPct = [](double pct) {
      return static_cast<int64_t>(pct * 100);
    };

    counters["num_items"] = numItems;
    counters["num_nvm_items"] = numNvmItems;

    // Preserve the scaled counters for existing consumers.
    counters["hit_rate"] = scaledPct(hitRate);
    counters["ram_hit_rate"] = scaledPct(ramHitRate);
    counters["nvm_hit_rate"] = scaledPct(nvmHitRate);

    counters["hit_rate_pct"] = folly::UserMetric(hitRate);
    counters["ram_hit_rate_pct"] = folly::UserMetric(ramHitRate);
    counters["nvm_hit_rate_pct"] = folly::UserMetric(nvmHitRate);

    counters["find_latency_p99"] = cacheFindLatencyNs.p99;
    counters["alloc_latency_p99"] = cacheAllocateLatencyNs.p99;

    constexpr double kNanosPerMicrosecond = 1000.0;
    counters["nvm_lookup_latency_us_p50"] = folly::UserMetric(
        static_cast<double>(nvmLookupLatencyNs.p50) / kNanosPerMicrosecond);
    counters["nvm_lookup_latency_us_p99"] = folly::UserMetric(
        static_cast<double>(nvmLookupLatencyNs.p99) / kNanosPerMicrosecond);
    counters["nvm_insert_latency_us_p50"] = folly::UserMetric(
        static_cast<double>(nvmInsertLatencyNs.p50) / kNanosPerMicrosecond);
    counters["nvm_insert_latency_us_p99"] = folly::UserMetric(
        static_cast<double>(nvmInsertLatencyNs.p99) / kNanosPerMicrosecond);

    counters["nvm_read_latency_p99"] =
        static_cast<int64_t>(nvmReadLatencyMicrosP99);
    counters["nvm_write_latency_p99"] =
        static_cast<int64_t>(nvmWriteLatencyMicrosP99);

    constexpr double MB = 1024.0 * 1024;
    double appWriteAmp =
        pctFn(numNvmBytesWritten, numNvmLogicalBytesWritten) / 100.0;

    double devWriteAmp =
        pctFn(numNvmNandBytesWritten, numNvmBytesWritten) / 100.0;

    counters["nvm_bytes_written_physical_mb"] =
        static_cast<int64_t>(numNvmBytesWritten / MB);
    counters["nvm_bytes_written_logical_mb"] =
        static_cast<int64_t>(numNvmLogicalBytesWritten / MB);
    counters["nvm_bytes_written_nand_mb"] =
        static_cast<int64_t>(numNvmNandBytesWritten / MB);
    counters["nvm_app_write_amp"] = static_cast<int64_t>(appWriteAmp);
    counters["nvm_dev_write_amp"] = static_cast<int64_t>(devWriteAmp);
    counters["memory_monitor_slabs_released_for_advise"] =
        slabsReleasedForAdvise;
    counters["memory_monitor_advised_slabs"] = advisedSlabs;

    renderDramIteratorCounters(counters, dramIteratorStats);
  }

  bool renderIsTestPassed(std::ostream& out) const override {
    bool pass = true;

    if (isNvmCacheDisabled) {
      out << "NVM Cache was disabled during test!" << std::endl;
      pass = false;
    }

    if (inconsistencyCount) {
      out << "Found " << inconsistencyCount << " inconsistent cases"
          << std::endl;
      pass = false;
    }

    if (invalidDestructorCount) {
      out << "Found " << invalidDestructorCount
          << " invalid item destructor cases" << std::endl;
      pass = false;
    }

    if (unDestructedItemCount) {
      out << "Found " << unDestructedItemCount
          << " items missing destructor cases" << std::endl;
      pass = false;
    }

    if (dramIteratorStats.stats.sweepExceptions > 0) {
      out << "Found DRAM iterator sweep exceptions. mode: "
          << dramIteratorStats.mode
          << ", exceptions: " << dramIteratorStats.stats.sweepExceptions
          << std::endl;
      pass = false;
    }

    for (const auto& kv : nvmErrors) {
      std::cout << "NVM error. " << kv.first << " : " << kv.second << std::endl;
      pass = false;
    }

    if (numNvmItemRemovedSetSize != 0) {
      std::cout << "NVM error. ItemRemoved not empty: "
                << numNvmItemRemovedSetSize << std::endl;
      pass = false;
    }

    return pass;
  }

 private:
  bool aggregated_{false};

  static double pctFn(uint64_t ops, uint64_t total) {
    return total == 0
               ? 0
               : 100.0 * static_cast<double>(ops) / static_cast<double>(total);
  }

  static double invertPctFn(uint64_t ops, uint64_t total) {
    return 100 - pctFn(ops, total);
  }

  static void accumulateDramIteratorStats(DramIteratorStats& stats,
                                          const DramIteratorStats& other) {
    if (!other.empty()) {
      if (stats.mode.empty()) {
        stats.mode = other.mode;
      } else if (!other.mode.empty() && stats.mode != other.mode) {
        stats.mode = "mixed";
      }
      stats.stats.sweeps += other.stats.sweeps;
      stats.stats.sweepExceptions += other.stats.sweepExceptions;
      stats.stats.totalItems += other.stats.totalItems;
      stats.stats.totalKeyBytes += other.stats.totalKeyBytes;
      stats.stats.totalValueBytes += other.stats.totalValueBytes;
      stats.stats.totalElapsedNs += other.stats.totalElapsedNs;
    }
    // Last-sweep values have no single meaning across instances, and
    // percentiles cannot be combined without their underlying samples. Clear
    // both on every aggregation, even if the incoming instance has no iterator
    // samples.
    clearDramIteratorPerInstanceStats(stats);
  }

  static void clearDramIteratorPerInstanceStats(DramIteratorStats& stats) {
    stats.stats.lastItems = 0;
    stats.stats.lastKeyBytes = 0;
    stats.stats.lastValueBytes = 0;
    stats.stats.lastElapsedNs = 0;
    stats.stats.latencyNs = {};
  }

  static double dramIteratorItemsPerSec(
      const DramIteratorImplementationStats& stats) {
    if (stats.totalElapsedNs == 0) {
      return 0.0;
    }
    return static_cast<double>(stats.totalItems) * 1e9 /
           static_cast<double>(stats.totalElapsedNs);
  }

  static uint64_t dramIteratorAverageElapsedNs(
      const DramIteratorImplementationStats& stats) {
    return stats.sweeps == 0 ? 0 : stats.totalElapsedNs / stats.sweeps;
  }

  static uint64_t dramIteratorCounterDelta(uint64_t current,
                                           uint64_t previous) {
    return current >= previous ? current - previous : 0;
  }

  std::string renderDramIteratorProgress(
      const DramIteratorStats& prevStats) const {
    const auto deltaSweeps = dramIteratorCounterDelta(
        dramIteratorStats.stats.sweeps, prevStats.stats.sweeps);
    const auto deltaSweepExceptions =
        dramIteratorCounterDelta(dramIteratorStats.stats.sweepExceptions,
                                 prevStats.stats.sweepExceptions);
    if (deltaSweeps == 0 && deltaSweepExceptions == 0) {
      return "";
    }
    const auto lastSweepProgress =
        deltaSweeps == 0 ? ""
                         : fmt::format(", most recent sweep: {} items",
                                       dramIteratorStats.stats.lastItems);
    return fmt::format(" DRAM iterator {}: +{} sweeps{}, {} sweep exceptions.",
                       dramIteratorStats.mode,
                       deltaSweeps,
                       lastSweepProgress,
                       deltaSweepExceptions);
  }

  static void renderDramIteratorStats(std::ostream& out,
                                      const DramIteratorStats& iteratorStats,
                                      bool renderLatency,
                                      bool renderLastSweep) {
    const auto& stats = iteratorStats.stats;
    if (stats.empty()) {
      return;
    }
    out << fmt::format("DRAM iterator {:10}: sweeps: {}, sweep exceptions: {}",
                       iteratorStats.mode,
                       stats.sweeps,
                       stats.sweepExceptions);
    if (renderLastSweep) {
      out << fmt::format(", last items: {}, last bytes: {}",
                         stats.lastItems,
                         stats.lastKeyBytes + stats.lastValueBytes);
    }
    out << fmt::format(", avg sweep: {} ns, items/s: {:.2f}",
                       dramIteratorAverageElapsedNs(stats),
                       dramIteratorItemsPerSec(stats))
        << std::endl;
    if (renderLatency) {
      out << fmt::format(
                 "DRAM iterator {:10} latency p50: {} ns, p99: {} ns, "
                 "p100: {} ns",
                 iteratorStats.mode,
                 stats.latencyNs.p50,
                 stats.latencyNs.p99,
                 stats.latencyNs.p100)
          << std::endl;
    }
  }

  void renderDramIteratorDeltaStats(const DramIteratorStats& prevStats,
                                    std::ostream& out) const {
    const auto deltaSweeps = dramIteratorCounterDelta(
        dramIteratorStats.stats.sweeps, prevStats.stats.sweeps);
    const auto deltaSweepExceptions =
        dramIteratorCounterDelta(dramIteratorStats.stats.sweepExceptions,
                                 prevStats.stats.sweepExceptions);
    if (deltaSweeps == 0 && deltaSweepExceptions == 0) {
      return;
    }
    out << fmt::format("DRAM iterator {:10}: sweeps: {}, sweep exceptions: {}",
                       dramIteratorStats.mode,
                       deltaSweeps,
                       deltaSweepExceptions)
        << std::endl;
  }

  static void renderDramIteratorCounters(folly::UserCounters& counters,
                                         const DramIteratorStats& stats) {
    counters["dram_iterator_sweeps"] =
        toDramIteratorUserCounter(stats.stats.sweeps);
    counters["dram_iterator_sweep_exceptions"] =
        toDramIteratorUserCounter(stats.stats.sweepExceptions);
    counters["dram_iterator_last_items"] =
        toDramIteratorUserCounter(stats.stats.lastItems);
    counters["dram_iterator_last_bytes"] = toDramIteratorUserCounter(
        stats.stats.lastKeyBytes + stats.stats.lastValueBytes);
    counters["dram_iterator_avg_elapsed_ns"] =
        toDramIteratorUserCounter(dramIteratorAverageElapsedNs(stats.stats));
    counters["dram_iterator_items_per_sec"] =
        static_cast<int64_t>(dramIteratorItemsPerSec(stats.stats));
    counters["dram_iterator_latency_p99_ns"] =
        toDramIteratorUserCounter(stats.stats.latencyNs.p99);
  }

  static int64_t toDramIteratorUserCounter(uint64_t value) {
    constexpr auto kMaxCounter = std::numeric_limits<int64_t>::max();
    return value > static_cast<uint64_t>(kMaxCounter)
               ? kMaxCounter
               : static_cast<int64_t>(value);
  }
};

class ObjectCacheStats : public Stats {
 public:
  std::unordered_map<std::string, double> objectCacheCounters;

  ObjectCacheStats& operator+=(const StatsBase& otherBase) override {
    Stats::operator+=(otherBase);
    const auto& other = otherBase.as<ObjectCacheStats>();
    for (const auto& [key, value] : other.objectCacheCounters) {
      objectCacheCounters[key] += value;
    }
    return *this;
  }

  void render(std::ostream& out) const override {
    Stats::render(out);
    renderObjectCacheCounters(out, objectCacheCounters,
                              "== Object Cache Counters ==");
  }

  void render(const StatsBase& prevStatsBase,
              std::ostream& out) const override {
    Stats::render(prevStatsBase, out);

    const auto& prevStats = prevStatsBase.as<ObjectCacheStats>();
    std::unordered_map<std::string, double> deltas;
    for (const auto& [key, value] : objectCacheCounters) {
      double delta = value;
      if (const auto it = prevStats.objectCacheCounters.find(key);
          it != prevStats.objectCacheCounters.end()) {
        delta -= it->second;
      }
      if (delta != 0) {
        deltas[key] = delta;
      }
    }
    renderObjectCacheCounters(out, deltas, "== Object Cache Counters Delta ==");
  }

 private:
  static void renderObjectCacheCounters(
      std::ostream& out,
      const std::unordered_map<std::string, double>& counters,
      const char* header) {
    if (counters.empty()) {
      return;
    }
    out << header << std::endl;
    for (const auto& [key, value] : counters) {
      out << key << "  :  " << value << std::endl;
    }
  }
};

class ComponentStats : public StatsBase {
 public:
  interface::CacheComponentStats stats_;

  explicit ComponentStats(interface::CacheComponentStats&& stats)
      : stats_(std::move(stats)) {}

  // Aggregate throughput stats from another instance. DOES NOT HANDLE
  // LATENCY STATS!
  ComponentStats& operator+=(const StatsBase& otherBase) override {
    auto& other = otherBase.as<ComponentStats>();

    auto addOpCounters = [](auto& dst, const auto& src) {
      dst.throughput_.calls_ += src.throughput_.calls_;
      dst.throughput_.successes_ += src.throughput_.successes_;
      dst.throughput_.errors_ += src.throughput_.errors_;
    };

    auto addFindOpCounters = [&addOpCounters](auto& dst, const auto& src) {
      addOpCounters(dst, src);
      dst.throughput_.hits_ += src.throughput_.hits_;
      dst.throughput_.misses_ += src.throughput_.misses_;
    };

    addOpCounters(stats_.allocate_, other.stats_.allocate_);
    addOpCounters(stats_.insert_, other.stats_.insert_);
    addOpCounters(stats_.insertOrReplace_, other.stats_.insertOrReplace_);
    addFindOpCounters(stats_.find_, other.stats_.find_);
    addFindOpCounters(stats_.findToWrite_, other.stats_.findToWrite_);
    addFindOpCounters(stats_.removeByKey_, other.stats_.removeByKey_);
    addOpCounters(stats_.removeByHandle_, other.stats_.removeByHandle_);
    addOpCounters(stats_.writeBack_, other.stats_.writeBack_);
    addOpCounters(stats_.release_, other.stats_.release_);

    stats_.numItems += other.stats_.numItems;

    return *this;
  }

  std::string progress(const StatsBase& prevStatsBase) const override {
    auto& prevStats = prevStatsBase.as<ComponentStats>();
    auto hitRates = getHitRatios(prevStats);
    uint64_t totalOps = getTotalCalls();
    return fmt::format(
        "{} items in cache. "
        "{:>5} total cache operations (including support ops, e.g., "
        "writeBack()). Hit Ratio {:6.2f}%.",
        stats_.numItems,
        prettyPrintOps(totalOps),
        hitRates["overall"]);
  }

  void render(std::ostream& out) const override {
    out << "== Cache Component Stats ==" << std::endl << stats_;
  }

  void render(const StatsBase& prevStatsBase,
              std::ostream& out) const override {
    auto& prevStats = prevStatsBase.as<ComponentStats>();

    auto printOpDelta = [&out](const char* name, const auto& curr,
                               const auto& prev) {
      auto dCalls = curr.throughput_.calls_ - prev.throughput_.calls_;
      if (dCalls == 0) {
        return;
      }
      auto dSucc = curr.throughput_.successes_ - prev.throughput_.successes_;
      auto dErr = curr.throughput_.errors_ - prev.throughput_.errors_;
      out << fmt::format("{:15}: calls={:<8} succ={:<8} err={}\n", name, dCalls,
                         dSucc, dErr);
    };

    auto printFindOpDelta = [&out](const char* name, const auto& curr,
                                   const auto& prev) {
      auto dCalls = curr.throughput_.calls_ - prev.throughput_.calls_;
      if (dCalls == 0) {
        return;
      }
      auto dSucc = curr.throughput_.successes_ - prev.throughput_.successes_;
      auto dErr = curr.throughput_.errors_ - prev.throughput_.errors_;
      auto dHits = curr.throughput_.hits_ - prev.throughput_.hits_;
      auto dMiss = curr.throughput_.misses_ - prev.throughput_.misses_;
      out << fmt::format(
          "{:15}: calls={:<8} succ={:<8} err={:<6} hits={:<8} miss={}\n", name,
          dCalls, dSucc, dErr, dHits, dMiss);
    };

    auto rates = getHitRatios(prevStatsBase);
    out << fmt::format("Hit Ratio: {:6.2f}%\n", rates["overall"]);
    printOpDelta("allocate", stats_.allocate_, prevStats.stats_.allocate_);
    printOpDelta("insert", stats_.insert_, prevStats.stats_.insert_);
    printOpDelta("insertOrReplace", stats_.insertOrReplace_,
                 prevStats.stats_.insertOrReplace_);
    printFindOpDelta("find", stats_.find_, prevStats.stats_.find_);
    printFindOpDelta("findToWrite", stats_.findToWrite_,
                     prevStats.stats_.findToWrite_);
    printFindOpDelta("removeByKey", stats_.removeByKey_,
                     prevStats.stats_.removeByKey_);
    printOpDelta("removeByHandle", stats_.removeByHandle_,
                 prevStats.stats_.removeByHandle_);
    printOpDelta("writeBack", stats_.writeBack_, prevStats.stats_.writeBack_);
    printOpDelta("release", stats_.release_, prevStats.stats_.release_);
  }

  void render(folly::UserCounters& counters) const override {
    counters["total_calls"] = static_cast<int64_t>(getTotalCalls());
    counters["find_calls"] =
        static_cast<int64_t>(stats_.find_.throughput_.calls_);

    auto hits =
        stats_.find_.throughput_.hits_ + stats_.findToWrite_.throughput_.hits_;
    auto calls = stats_.find_.throughput_.calls_ +
                 stats_.findToWrite_.throughput_.calls_;
    counters["hit_rate"] =
        calls > 0 ? static_cast<int64_t>(hits * 10000 / calls) : 0;
    counters["num_items"] = static_cast<int64_t>(stats_.numItems);
  }

  std::map<std::string, double> getHitRatios(
      const StatsBase& prevStatsBase) const override {
    auto& prevStats = prevStatsBase.as<ComponentStats>();
    std::map<std::string, double> rates;
    rates["overall"] = 0.0;

    uint64_t hits =
        stats_.find_.throughput_.hits_ + stats_.findToWrite_.throughput_.hits_;
    uint64_t calls = stats_.find_.throughput_.calls_ +
                     stats_.findToWrite_.throughput_.calls_;

    uint64_t prevHits = prevStats.stats_.find_.throughput_.hits_ +
                        prevStats.stats_.findToWrite_.throughput_.hits_;
    uint64_t prevCalls = prevStats.stats_.find_.throughput_.calls_ +
                         prevStats.stats_.findToWrite_.throughput_.calls_;

    uint64_t deltaHits = hits - prevHits;
    uint64_t deltaTotal = calls - prevCalls;
    if (deltaTotal > 0) {
      rates["overall"] = 100.0 * static_cast<double>(deltaHits) /
                         static_cast<double>(deltaTotal);
    }

    return rates;
  }

  bool renderIsTestPassed(std::ostream& /* out */) const override {
    // ComponentStats doesn't track error conditions that would fail a test
    return true;
  }

 private:
  // Pretty-print a number with K/M/G/T suffix, keeping to ~3 characters
  static std::string prettyPrintOps(uint64_t ops) {
    if (ops < 1000) {
      return std::to_string(ops);
    } else if (ops < 1000000) {
      return std::to_string(ops / 1000) + "K";
    } else if (ops < 1000000000) {
      return std::to_string(ops / 1000000) + "M";
    } else if (ops < 1000000000000ULL) {
      return std::to_string(ops / 1000000000) + "G";
    } else {
      return std::to_string(ops / 1000000000000ULL) + "T";
    }
  }

  uint64_t getTotalCalls() const {
    return stats_.allocate_.throughput_.calls_ +
           stats_.insert_.throughput_.calls_ +
           stats_.insertOrReplace_.throughput_.calls_ +
           stats_.find_.throughput_.calls_ +
           stats_.findToWrite_.throughput_.calls_ +
           stats_.removeByKey_.throughput_.calls_ +
           stats_.removeByHandle_.throughput_.calls_ +
           stats_.writeBack_.throughput_.calls_ +
           stats_.release_.throughput_.calls_;
  }
};

// Stats of the sync_kv stressor: hits, value checks and exceptions counted by
// the stressor, latencies measured around each call (with
// --report_api_latency), and the counters the SyncKVCache implementation
// reports.
class SyncKVStats : public StatsBase {
 public:
  uint64_t gets{0};
  uint64_t getMisses{0};
  uint64_t valueMismatches{0};
  uint64_t exceptions{0};
  std::map<std::string, double> counters;
  std::vector<std::pair<std::string, util::PercentileStats::Estimates>>
      latencies;

  // Latency percentiles cannot be added, so the sum has none.
  SyncKVStats& operator+=(const StatsBase& otherBase) override {
    const auto& other = otherBase.as<SyncKVStats>();
    gets += other.gets;
    getMisses += other.getMisses;
    valueMismatches += other.valueMismatches;
    exceptions += other.exceptions;
    for (const auto& [name, value] : other.counters) {
      counters[name] += value;
    }
    latencies.clear();
    return *this;
  }

  std::string progress(const StatsBase& prevStats) const override {
    auto it = counters.find("items");
    return fmt::format("{} items in cache. Hit Ratio {:6.2f}%.",
                       formatCounter(it == counters.end() ? 0 : it->second),
                       getHitRatios(prevStats).at("overall"));
  }

  void render(std::ostream& out) const override {
    out << "== Sync KV Stats ==\n";
    out << fmt::format("Hit Ratio     : {:6.2f}%\n", hitRatio(gets, getMisses));
    for (const auto& [name, value] : counters) {
      out << fmt::format("{:14}: {}\n", name, formatCounter(value));
    }
    for (const auto& [op, latency] : latencies) {
      renderLatency(out, op, latency);
    }
    if (valueMismatches > 0) {
      out << fmt::format("Value mismatches: {}\n", valueMismatches);
    }
    if (exceptions > 0) {
      out << fmt::format("Exceptions: {}\n", exceptions);
    }
  }

  void render(const StatsBase& prevStats, std::ostream& out) const override {
    out << fmt::format("Hit Ratio: {:6.2f}%\n",
                       getHitRatios(prevStats).at("overall"));
  }

  void render(folly::UserCounters& out) const override {
    out["hit_rate"] = static_cast<int64_t>(hitRatio(gets, getMisses) * 100);
    out["value_mismatches"] = static_cast<int64_t>(valueMismatches);
    out["exceptions"] = static_cast<int64_t>(exceptions);
    for (const auto& [name, value] : counters) {
      out[name] = static_cast<int64_t>(value);
    }
  }

  std::map<std::string, double> getHitRatios(
      const StatsBase& prevStatsBase) const override {
    const auto& prev = prevStatsBase.as<SyncKVStats>();
    return {
        {"overall", hitRatio(gets - prev.gets, getMisses - prev.getMisses)}};
  }

  bool renderIsTestPassed(std::ostream& out) const override {
    if (valueMismatches > 0) {
      out << fmt::format("{} values did not match their key\n",
                         valueMismatches);
    }
    if (exceptions > 0) {
      out << fmt::format("{} operations threw and stopped the test\n",
                         exceptions);
    }
    return valueMismatches == 0 && exceptions == 0;
  }

 private:
  static std::string formatCounter(double value) {
    if (value >= 0 && value < 1e15 && value == std::floor(value)) {
      return fmt::format("{}", static_cast<uint64_t>(value));
    }
    return fmt::format("{:.3f}", value);
  }

  // Progress snapshots taken while gets are in flight can see more misses than
  // gets.
  static double hitRatio(uint64_t gets, uint64_t misses) {
    return misses >= gets ? 0.0
                          : 100.0 * static_cast<double>(gets - misses) /
                                static_cast<double>(gets);
  }

  static void renderLatency(std::ostream& out,
                            const std::string& op,
                            const util::PercentileStats::Estimates& latency) {
    const auto label = fmt::format("{} latency", op);
    for (const auto& [pct, value] :
         {std::pair{"p50", latency.p50}, std::pair{"p90", latency.p90},
          std::pair{"p99", latency.p99}, std::pair{"p999", latency.p999},
          std::pair{"p9999", latency.p9999}, std::pair{"p100", latency.p100}}) {
      out << fmt::format("{:20} {:8} : {:>10} ns\n", label, pct, value);
    }
  }
};

// Keeps component-level operations separate from the user-facing hit ratio:
// a miss in the top component followed by a lower-component hit is one hit.
class FrameworkStats : public StatsBase {
 public:
  FrameworkStats(std::vector<ComponentStats> components,
                 uint64_t gets,
                 uint64_t misses,
                 uint64_t verifiedPayloads = 0,
                 interface::CompositionStats composition = {},
                 uint64_t errors = 0,
                 std::string validationMode = {})
      : components_(std::move(components)),
        gets_(gets),
        misses_(misses),
        verifiedPayloads_(verifiedPayloads),
        composition_(std::move(composition)),
        errors_(errors),
        validationMode_(std::move(validationMode)) {}

  FrameworkStats& operator+=(const StatsBase& otherBase) override {
    const auto& other = otherBase.as<FrameworkStats>();
    if (hasValidation() || other.hasValidation()) {
      std::ostringstream ignored;
      combinedValidationPassed_ =
          renderIsTestPassed(ignored) && other.renderIsTestPassed(ignored);
      hasCombinedValidation_ = true;
      validationMode_.clear();
    }
    while (components_.size() < other.components_.size()) {
      components_.emplace_back(interface::CacheComponentStats{});
    }
    for (size_t i = 0; i < other.components_.size(); ++i) {
      components_[i] += other.components_[i];
    }
    gets_ += other.gets_;
    misses_ += other.misses_;
    verifiedPayloads_ += other.verifiedPayloads_;
    composition_ += other.composition_;
    errors_ += other.errors_;
    return *this;
  }

  std::string progress(const StatsBase& prevStats) const override {
    return fmt::format("{} cache components. Hit Ratio {:6.2f}%.",
                       components_.size(),
                       getHitRatios(prevStats).at("overall"));
  }

  void render(std::ostream& out) const override {
    out << fmt::format("Cache Framework Hit Ratio: {:6.2f}%\n",
                       hitRatio(gets_, misses_));
    out << fmt::format("Verified payloads: {}\n", verifiedPayloads_);
    out << fmt::format("framework_errors={}\n", errors_);
    composition_.forEachCounter([&out](std::string_view name, uint64_t value) {
      out << fmt::format("composition_{}={}\n", name, value);
    });
    for (size_t i = 0; i < components_.size(); ++i) {
      if (components_.size() > 1) {
        out << fmt::format("Component[{}]\n", i);
      }
      components_[i].render(out);
    }
  }

  void render(const StatsBase& prevStatsBase,
              std::ostream& out) const override {
    const auto& previous = prevStatsBase.as<FrameworkStats>();
    const ComponentStats empty{interface::CacheComponentStats{}};
    out << progress(previous) << '\n';
    for (size_t i = 0; i < components_.size(); ++i) {
      if (components_.size() > 1) {
        out << fmt::format("Component[{}]\n", i);
      }
      components_[i].render(
          i < previous.components_.size() ? previous.components_[i] : empty,
          out);
    }
  }

  void render(folly::UserCounters& counters) const override {
    ComponentStats aggregate{interface::CacheComponentStats{}};
    for (size_t i = 0; i < components_.size(); ++i) {
      aggregate += components_[i];
      folly::UserCounters componentCounters;
      components_[i].render(componentCounters);
      for (const auto& [name, value] : componentCounters) {
        counters[fmt::format("component_{}_{}", i, name)] = value;
      }
    }
    aggregate.render(counters);
    counters["find_calls"] = static_cast<int64_t>(gets_);
    counters["verified_payloads"] = static_cast<int64_t>(verifiedPayloads_);
    counters["framework_errors"] = static_cast<int64_t>(errors_);
    composition_.forEachCounter(
        [&counters](std::string_view name, uint64_t value) {
          counters[fmt::format("composition_{}", name)] =
              static_cast<int64_t>(value);
        });
    counters["hit_rate"] = static_cast<int64_t>(100 * hitRatio(gets_, misses_));
  }

  std::map<std::string, double> getHitRatios(
      const StatsBase& prevStatsBase) const override {
    const auto& previous = prevStatsBase.as<FrameworkStats>();
    const ComponentStats empty{interface::CacheComponentStats{}};
    std::map<std::string, double> rates{
        {"overall",
         hitRatio(gets_ - previous.gets_, misses_ - previous.misses_)}};
    for (size_t i = 0; i < components_.size(); ++i) {
      rates[fmt::format("component_{}", i)] =
          components_[i]
              .getHitRatios(i < previous.components_.size()
                                ? previous.components_[i]
                                : empty)
              .at("overall");
    }
    return rates;
  }

  bool renderIsTestPassed(std::ostream& out) const override {
    bool passed = true;
    for (const auto& component : components_) {
      passed &= component.renderIsTestPassed(out);
    }
    if (hasCombinedValidation_) {
      out << (combinedValidationPassed_
                  ? "Composition validation passed: all validated instances\n"
                  : "Composition validation failed: at least one instance\n");
      return passed && combinedValidationPassed_;
    }
    if (validationMode_.empty()) {
      return passed;
    }
    const auto check = [&out, &passed](bool condition, std::string_view rule) {
      if (!condition) {
        out << fmt::format("Composition validation failed: {}\n", rule);
        passed = false;
      }
    };
    check(errors_ == 0, "no framework or worker errors");
    check(misses_ <= gets_ && verifiedPayloads_ == gets_ - misses_,
          "every GET hit has a verified payload");
    check(verifiedPayloads_ > 0, "at least one GET payload was verified");
    check(composition_.nonIngressHandles == 0,
          "all public lookup handles originate at ingress");
    check(composition_.readIngressHandles == verifiedPayloads_,
          "every verified GET has an ingress handle ownership check");
    check(composition_.readLookupCalls == gets_,
          "every workload GET reached the public Cache API");
    check(composition_.promotionRollbacks == 0, "no rolled back promotions");
    check(composition_.promotionsFailed == 0, "no failed promotions");
    check(composition_.evictionsFailed == 0, "no failed evictions");
    check(composition_.evictionsDiscarded == 0,
          "no discarded eviction completions in non-expiring workloads");
    check(composition_.promotionsStarted ==
              composition_.promotionsPublished + composition_.promotionsFailed +
                  composition_.promotionsSuperseded,
          "every promotion reached one terminal outcome");
    check(composition_.evictionsAdmitted ==
              composition_.evictionsPublished + composition_.evictionsFailed +
                  composition_.evictionsCancelled +
                  composition_.evictionsDiscarded,
          "every admitted eviction reached one terminal outcome");
    if (validationMode_ == "ingress") {
      check(composition_.evictionsAdmitted == 0 &&
                composition_.promotionsStarted == 0,
            "ingress-resident workload attempts no tier movement");
    } else if (validationMode_ == "tier_movement") {
      check(composition_.evictionsPublished > 0 &&
                composition_.promotionsPublished > 0 &&
                composition_.evictionBytes > 0 &&
                composition_.promotionBytes > 0,
            "payloads moved to the lower tier and back to ingress");
    } else {
      check(false, "recognized validation mode");
    }
    if (passed) {
      out << fmt::format("Composition validation passed: {}\n",
                         validationMode_);
    }
    return passed;
  }

 private:
  static double hitRatio(uint64_t gets, uint64_t misses) {
    return gets == 0 ? 0.0 : 100.0 * (gets - std::min(gets, misses)) / gets;
  }

  std::vector<ComponentStats> components_;
  uint64_t gets_;
  uint64_t misses_;
  uint64_t verifiedPayloads_;
  interface::CompositionStats composition_;
  uint64_t errors_;
  std::string validationMode_;
  bool hasCombinedValidation_{false};
  bool combinedValidationPassed_{true};

  bool hasValidation() const {
    return hasCombinedValidation_ || !validationMode_.empty();
  }
};

} // namespace cachebench
} // namespace cachelib
} // namespace facebook
