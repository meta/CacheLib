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
#include <folly/Random.h>
#include <folly/TokenBucket.h>
#include <folly/executors/FunctionScheduler.h>
#include <folly/stats/QuantileEstimator.h>
#include <folly/system/ThreadName.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "cachelib/cachebench/cache/Cache.h"
#include "cachelib/cachebench/cache/TimeStampTicker.h"
#include "cachelib/cachebench/runner/CacheStressorBase.h"
#include "cachelib/cachebench/runner/Stressor.h"
#include "cachelib/cachebench/util/Config.h"
#include "cachelib/cachebench/util/Exceptions.h"
#include "cachelib/cachebench/util/Parallel.h"
#include "cachelib/cachebench/util/Request.h"
#include "cachelib/cachebench/util/Sleep.h"
#include "cachelib/cachebench/workload/GeneratorBase.h"

namespace facebook {
namespace cachelib {
namespace cachebench {

constexpr uint32_t kNvmCacheWarmUpCheckRate = 1000;

// Implementation of stressor that uses a workload generator to stress an
// instance of the cache.  All item's value in CacheStressor follows CacheValue
// schema, which contains a few integers for sanity checks use. So it is invalid
// to use item.getMemory and item.getSize APIs.
template <typename Allocator>
class CacheStressor : public CacheStressorBase {
 public:
  using CacheT = Cache<Allocator>;
  using Key = typename CacheT::Key;
  using WriteHandle = typename CacheT::WriteHandle;

  // @param cacheConfig   the config to instantiate the cache instance
  // @param config        stress test config
  // @param generator     workload  generator
  CacheStressor(CacheConfig cacheConfig,
                StressorConfig config,
                std::unique_ptr<GeneratorBase>&& generator)
      : CacheStressorBase(std::move(config), std::move(generator)) {
    // if either consistency check is enabled or if we want to move
    // items during slab release, we want readers and writers of chained
    // allocs to be synchronized
    typename CacheT::ChainedItemMovingSync movingSync;
    if (config_.usesChainedItems() &&
        (cacheConfig.moveOnSlabRelease || config_.checkConsistency)) {
      lockEnabled_ = true;

      struct CacheStressorSyncObj : public CacheT::SyncObj {
        std::unique_lock<folly::SharedMutex> lock;

        CacheStressorSyncObj(CacheStressor& s, const std::string& itemKey)
            : lock{s.chainedItemAcquireUniqueLock(itemKey)} {}
      };
      movingSync = [this](typename CacheT::Item::Key key) {
        return std::make_unique<CacheStressorSyncObj>(*this, key.str());
      };
    }

    if (cacheConfig.useTraceTimeStamp &&
        cacheConfig.tickerSynchingSeconds > 0) {
      // When using trace based replay for generating the workload,
      // TimeStampTicker allows syncing the notion of time between the
      // cache and the workload generator based on timestamps in the trace.
      ticker_ = std::make_shared<TimeStampTicker>(
          config_.numThreads, cacheConfig.tickerSynchingSeconds,
          [wg = wg_.get()](double elapsedSecs) {
            wg->renderWindowStats(elapsedSecs, std::cout);
          });
      cacheConfig.ticker = ticker_;
    }
    cacheConfig.nvmWriteBytesCallback =
        std::bind(&CacheStressor<Allocator>::getNvmBytesWritten, this);
    try {
      cache_ = std::make_unique<CacheT>(
          cacheConfig, movingSync, cacheConfig.cacheDir, config_.touchValue);
    } catch (const std::exception& e) {
      XLOG(INFO) << "Exception while creating cache: " << e.what();
      throw;
    }

    if (config_.opPoolDistribution.size() > cache_->numPools()) {
      throw std::invalid_argument(
          fmt::format("more pools specified in the test than in the cache. "
                      "test: {}, cache: {}",
                      config_.opPoolDistribution.size(), cache_->numPools()));
    }
    if (config_.keyPoolDistribution.size() != cache_->numPools()) {
      throw std::invalid_argument(fmt::format(
          "different number of pools in the test from in the cache. "
          "test: {}, cache: {}",
          config_.keyPoolDistribution.size(), cache_->numPools()));
    }

    if (config_.checkConsistency) {
      cache_->enableConsistencyCheck(wg_->getAllKeys());
    }
    if (config_.opRatePerSec > 0) {
      // opRateBurstSize is default to opRatePerSec if not specified
      rateLimiter_ = std::make_unique<folly::BasicTokenBucket<>>(
          config_.opRatePerSec, config_.opRateBurstSize > 0
                                    ? config_.opRateBurstSize
                                    : config_.opRatePerSec);
    }
  }

  CacheStressor(const CacheStressor&) = delete;
  CacheStressor& operator=(const CacheStressor&) = delete;
  CacheStressor(CacheStressor&&) = delete;
  CacheStressor& operator=(CacheStressor&&) = delete;

  // Start the stress test by spawning the worker threads and waiting for them
  // to finish the stress operations.
  void start() override {
    setStartTime();
    std::cout << fmt::format("Total {:.2f}M ops to be run",
                             config_.numThreads * config_.numOps / 1e6)
              << std::endl;

    startDramIteratorScheduler();

    stressWorker_ = std::thread([this] {
      std::vector<std::thread> workers;
      workers.reserve(config_.numThreads);

      for (uint64_t i = 0; i < config_.numThreads; ++i) {
        workers.push_back(
            std::thread([this, throughputStats = &throughputStats_.at(i),
                         latency = latencyRecorder(i),
                         threadName = fmt::format("cb_stressor_{}", i)]() {
              folly::setThreadName(threadName);
              stressByDiscreteDistribution(*throughputStats, latency);
            }));
      }
      for (auto& worker : workers) {
        worker.join();
      }
      setEndTime();
    });
  }

  double getNvmBytesWritten() {
    double bytesWritten = 0;
    if (cache_) {
      bytesWritten = cache_->getNvmBytesWritten();
      XLOG_EVERY_MS(INFO, 60000) << "NVM bytes written: " << bytesWritten;
    } else {
      XLOG_EVERY_MS(INFO, 60000) << "Error, allocator not set";
    }
    return bytesWritten;
  }

  // Block until all stress workers are finished.
  void finish() override {
    CacheStressorBase::finish();
    stopDramIteratorScheduler();
    cache_->clearCache(config_.maxInvalidDestructorCount);
  }

  void abort() override {
    CacheStressorBase::abort();
    requestDramIteratorSchedulerStop();
  }

  // obtain stats from the cache instance.
  std::unique_ptr<StatsBase> getCacheStats() const override {
    auto stats = cache_->getStats();
    auto* cacheStats = static_cast<Stats*>(stats.get());
    cacheStats->dramIteratorStats = getDramIteratorStats();
    return stats;
  }

 private:
  folly::SharedMutex& getLock(Key key) {
    auto bucket = MurmurHash2{}(key.data(), key.size()) % locks_.size();
    return locks_[bucket];
  }

  // TODO maintain state on whether key has chained allocs and use it to only
  // lock for keys with chained items.
  auto chainedItemAcquireSharedLock(Key key) {
    using Lock = std::shared_lock<folly::SharedMutex>;
    return lockEnabled_ ? Lock{getLock(key)} : Lock{};
  }
  auto chainedItemAcquireUniqueLock(Key key) {
    using Lock = std::unique_lock<folly::SharedMutex>;
    return lockEnabled_ ? Lock{getLock(key)} : Lock{};
  }

  // populate the input item handle according to the stress setup.
  void populateItem(WriteHandle& handle, const std::string& itemValue = "") {
    if (!config_.populateItem) {
      return;
    }
    XDCHECK(handle);
    XDCHECK_LE(cache_->getSize(handle), 4ULL * 1024 * 1024);
    if (cache_->consistencyCheckEnabled()) {
      cache_->setUint64ToItem(handle, folly::Random::rand64(rng));
    }

    if (!itemValue.empty()) {
      cache_->setStringItem(handle, itemValue);
    } else {
      cache_->setStringItem(handle, hardcodedString_);
    }
  }

  // Runs a number of operations on the cache allocator. The actual
  // operations and key/value used are determined by the workload generator
  // initialized.
  //
  // Throughput and Hit/Miss rates are tracked here as well
  //
  // @param stats       Throughput stats
  // @param latency     Samples operation latency; may be null
  void stressByDiscreteDistribution(ThroughputStats& stats,
                                    OpLatencyRecorder* latency) {
    std::mt19937_64 gen(folly::Random::rand64());
    std::discrete_distribution<> opPoolDist(config_.opPoolDistribution.begin(),
                                            config_.opPoolDistribution.end());
    const uint64_t opDelayBatch = config_.opDelayBatch;
    const uint64_t opDelayNs = config_.opDelayNs;
    const std::chrono::nanoseconds opDelay(opDelayNs);

    const bool needDelay = opDelayBatch != 0 && opDelayNs != 0;
    uint64_t opCounter = 0;
    auto throttleFn = [&] {
      if (needDelay && ++opCounter == opDelayBatch) {
        opCounter = 0;
        highPrecisionSleep(opDelay);
      }
      // Limit the rate if specified.
      limitRate();
    };

    std::optional<uint64_t> lastRequestId = std::nullopt;
    for (uint64_t i = 0;
         i < config_.numOps &&
         cache_->getInconsistencyCount() < config_.maxInconsistencyCount &&
         cache_->getInvalidDestructorCount() <
             config_.maxInvalidDestructorCount &&
         !cache_->isNvmCacheDisabled() && !shouldTestStop();
         ++i) {
      try {
        // at the end of every operation, throttle per the config.
        SCOPE_EXIT { throttleFn(); };
        // detect refcount leaks when run in  debug mode.
#ifndef NDEBUG
        auto checkCnt = [useCombinedLockForIterators =
                             config_.useCombinedLockForIterators](int64_t cnt) {
          // if useCombinedLockForIterators is set handle count can be modified
          // by a different thread
          if (!useCombinedLockForIterators && cnt != 0) {
            throw std::runtime_error(fmt::format("Refcount leak {}", cnt));
          }
        };
        checkCnt(cache_->getHandleCountForThread());
        SCOPE_EXIT { checkCnt(cache_->getHandleCountForThread()); };
#endif
        ++stats.ops;

        const auto pid = static_cast<PoolId>(opPoolDist(gen));
        const Request& req(getReq(pid, gen, lastRequestId));
        OpType op = req.getOp();
        std::string_view key = req.key;
        std::string oneHitKey;
        if (op == OpType::kLoneGet || op == OpType::kLoneSet) {
          oneHitKey = Request::getUniqueKey();
          key = oneHitKey;
        }

        const bool sampled = latency != nullptr && latency->shouldSample();
        const auto opStart = sampled ? std::chrono::steady_clock::now()
                                     : std::chrono::steady_clock::time_point{};
        OpResultType result(OpResultType::kNop);
        switch (op) {
        case OpType::kLoneSet:
        case OpType::kSet: {
          if (config_.onlySetIfMiss) {
            auto it = cache_->find(key);
            if (it != nullptr) {
              continue;
            }
          }
          auto lock = chainedItemAcquireUniqueLock(key);
          result = setKey(pid, stats, key, *(req.sizeBegin), req.ttlSecs,
                          req.getAdmFeatureMap(), req.itemValue);

          break;
        }
        case OpType::kLoneGet:
        case OpType::kGet: {
          ++stats.get;

          auto slock = chainedItemAcquireSharedLock(key);
          auto xlock = decltype(chainedItemAcquireUniqueLock(key)){};

          if (ticker_) {
            ticker_->updateTimeStamp(req.timestamp);
          }
          // TODO currently pure lookaside, we should
          // add a distribution over sequences of requests/access patterns
          // e.g. get-no-set and set-no-get
          cache_->recordAccess(key);
          auto it = cache_->find(key);
          if (it == nullptr) {
            ++stats.getMiss;
            result = OpResultType::kGetMiss;

            if (config_.enableLookaside) {
              // allocate and insert on miss
              // upgrade access privledges, (lock_upgrade is not
              // appropriate here)
              slock = {};
              xlock = chainedItemAcquireUniqueLock(key);
              setKey(pid, stats, key, *(req.sizeBegin), req.ttlSecs,
                     req.getAdmFeatureMap(), req.itemValue);
            }
          } else {
            result = OpResultType::kGetHit;
          }

          break;
        }
        case OpType::kDel: {
          ++stats.del;
          auto lock = chainedItemAcquireUniqueLock(key);
          auto res = cache_->remove(key);
          if (res == CacheT::RemoveRes::kNotFoundInRam) {
            ++stats.delNotFound;
          }
          break;
        }
        case OpType::kAddChained: {
          ++stats.get;
          auto lock = chainedItemAcquireUniqueLock(key);
          auto it = cache_->findToWrite(key);
          if (!it) {
            ++stats.getMiss;

            ++stats.set;
            it = cache_->allocate(pid, key, *(req.sizeBegin), req.ttlSecs);
            if (!it) {
              ++stats.setFailure;
              break;
            }
            populateItem(it);
            cache_->insertOrReplace(it);
          }
          XDCHECK(req.sizeBegin + 1 != req.sizeEnd);
          bool chainSuccessful = false;
          for (auto j = req.sizeBegin + 1; j != req.sizeEnd; j++) {
            ++stats.addChained;

            const auto size = *j;
            auto child = cache_->allocateChainedItem(it, size);
            if (!child) {
              ++stats.addChainedFailure;
              continue;
            }
            chainSuccessful = true;
            populateItem(child);
            cache_->addChainedItem(it, std::move(child));
          }
          if (chainSuccessful && cache_->consistencyCheckEnabled()) {
            cache_->trackChainChecksum(it);
          }
          break;
        }
        case OpType::kUpdate: {
          ++stats.get;
          ++stats.update;
          auto lock = chainedItemAcquireUniqueLock(key);
          if (ticker_) {
            ticker_->updateTimeStamp(req.timestamp);
          }
          auto it = cache_->findToWrite(key);
          if (it == nullptr) {
            ++stats.getMiss;
            ++stats.updateMiss;
            break;
          }
          cache_->updateItemRecordVersion(it);
          break;
        }
        case OpType::kCouldExist: {
          ++stats.couldExistOp;
          if (!cache_->couldExist(key)) {
            ++stats.couldExistOpFalse;
          }
          break;
        }
        case OpType::kSize:
        default:
          throw std::runtime_error(
              fmt::format("invalid operation generated: {}", (int)op));
        }
        if (sampled) {
          latency->record(op, std::chrono::steady_clock::now() - opStart);
        }

        lastRequestId = req.requestId;
        if (req.requestId) {
          // req might be deleted after calling notifyResult()
          wg_->notifyResult(*req.requestId, result);
        }
      } catch (const cachebench::EndOfTrace&) {
        break;
      }
    }
    wg_->markFinish();
  }

  // inserts key into the cache if the admission policy also indicates the
  // key is worthy to be cached.
  //
  // @param pid         pool id to insert the key
  // @param stats       reference to the stats structure.
  // @param key         the key to be inserted
  // @param size        size of the cache value
  // @param ttlSecs     ttl for the value
  // @param featureMap  feature map for admission policy decisions.
  OpResultType setKey(
      PoolId pid,
      ThroughputStats& stats,
      const std::string_view key,
      size_t size,
      uint32_t ttlSecs,
      const std::unordered_map<std::string, std::string>& featureMap,
      const std::string& itemValue) {
    // check the admission policy first, and skip the set operation
    // if the policy returns false
    if (config_.admPolicy && !config_.admPolicy->accept(featureMap)) {
      return OpResultType::kSetSkip;
    }

    ++stats.set;
    auto it = cache_->allocate(pid, key, size, ttlSecs);
    if (it == nullptr) {
      ++stats.setFailure;
      return OpResultType::kSetFailure;
    } else {
      populateItem(it, itemValue);
      cache_->insertOrReplace(it);
      return OpResultType::kSetSuccess;
    }
  }

  // fetch a request from the workload generator for a particular pool
  // @param pid             the pool id chosen for the request.
  // @param gen             the thread local random number generator to be
  // fed
  //                        to the workload generator  for constructing the
  //                        request.
  // @param lastRequestId   optional information about the last request id
  // that
  //                        was given to this thread by the workload
  //                        generator. This is used to provide continuity by
  //                        some generator implementations.

  const Request& getReq(const PoolId& pid,
                        std::mt19937_64& gen,
                        std::optional<uint64_t>& lastRequestId) {
    while (true) {
      const Request& req(wg_->getReq(pid, gen, lastRequestId));
      if (config_.checkConsistency && cache_->isInvalidKey(req.key)) {
        continue;
      }
      // TODO: allow callback on nvm eviction instead of checking it
      // repeatedly.
      if (config_.checkNvmCacheWarmUp &&
          folly::Random::oneIn(kNvmCacheWarmUpCheckRate)) {
        checkNvmCacheWarmedUp(req.timestamp);
      }
      return req;
    }
  }

  void limitRate() {
    if (!rateLimiter_) {
      return;
    }
    rateLimiter_->consumeWithBorrowAndWait(1);
  }

  void checkNvmCacheWarmedUp(uint64_t requestTimestamp) {
    if (hasNvmCacheWarmedUp_) {
      // already notified, nothing to do
      return;
    }
    if (cache_->isNvmCacheDisabled()) {
      return;
    }
    const auto& policy = config_.nvmCacheWarmupCheckPolicy;
    if ((policy.requestTimestampThreshold > 0 &&
         requestTimestamp >= policy.requestTimestampThreshold) ||
        (policy.evictionCountThreshold > 0 &&
         cache_->getNvmEvictionRate() >= policy.evictionCountThreshold)) {
      wg_->setNvmCacheWarmedUp(requestTimestamp);
      XLOG(INFO) << "NVM cache has been warmed up";
      hasNvmCacheWarmedUp_ = true;
    }
  }

  void startDramIteratorScheduler() {
    if (!config_.usesDramIterator()) {
      return;
    }
    const auto interval =
        std::chrono::milliseconds{config_.dramIteratorIntervalMs};
    dramIteratorScheduler_.setThreadName("cb_dram_iter");
    dramIteratorScheduler_.setSteady(true);
    dramIteratorScheduler_.addFunction(
        [this] { runDramIteratorSweep(config_.dramIteratorMode); },
        interval,
        "dram_iterator",
        interval);
    XCHECK(dramIteratorScheduler_.start());
  }

  void stopDramIteratorScheduler() {
    requestDramIteratorSchedulerStop();
    dramIteratorScheduler_.shutdown();
  }

  void requestDramIteratorSchedulerStop() {
    dramIteratorScheduler_.cancelAllFunctions();
  }

  void runDramIteratorSweep(DramIteratorMode implementation) {
    const auto begin = std::chrono::steady_clock::now();
    try {
      const auto throttlerConfig = getDramIteratorThrottlerConfig();
      typename CacheT::DramIteratorSweepResult result;
      switch (implementation) {
      case DramIteratorMode::kRegular:
        result = cache_->runRegularDramIteratorSweep(throttlerConfig);
        break;
      case DramIteratorMode::kLockGroup:
        result = cache_->runLockGroupDramIteratorSweep(throttlerConfig);
        break;
      case DramIteratorMode::kDisabled:
        throw std::invalid_argument(
            "cannot run a disabled DRAM iterator sweep");
      }
      const auto elapsedNs =
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count();
      recordDramIteratorSweep(implementation, result, elapsedNs);
    } catch (const std::exception& ex) {
      XLOGF(ERR,
            "DRAM iterator sweep failed for {}: {}",
            dramIteratorImplementationName(implementation),
            ex.what());
      recordDramIteratorSweepException(implementation);
    }
  }

  std::optional<util::Throttler::Config> getDramIteratorThrottlerConfig()
      const {
    if (config_.dramIteratorSleepMs == 0) {
      return std::nullopt;
    }
    return util::Throttler::Config{
        .sleepMs = config_.dramIteratorSleepMs,
        .workMs = config_.dramIteratorWorkMs,
    };
  }

  void recordDramIteratorSweep(
      DramIteratorMode implementation,
      const typename CacheT::DramIteratorSweepResult& result,
      uint64_t elapsedNs) {
    std::lock_guard l{dramIteratorStatsMutex_};
    dramIteratorStats_.mode = dramIteratorImplementationName(implementation);
    auto& stats = dramIteratorStats_.stats;
    ++stats.sweeps;
    stats.totalItems += result.items;
    stats.lastItems = result.items;
    stats.totalKeyBytes += result.keyBytes;
    stats.lastKeyBytes = result.keyBytes;
    stats.totalValueBytes += result.valueBytes;
    stats.lastValueBytes = result.valueBytes;
    stats.totalElapsedNs += elapsedNs;
    stats.lastElapsedNs = elapsedNs;
    dramIteratorLatency_.addValue(static_cast<double>(elapsedNs));
  }

  void recordDramIteratorSweepException(DramIteratorMode implementation) {
    std::lock_guard l{dramIteratorStatsMutex_};
    dramIteratorStats_.mode = dramIteratorImplementationName(implementation);
    ++dramIteratorStats_.stats.sweepExceptions;
  }

  static uint64_t estimatePercentileNs(const folly::TDigest& digest,
                                       uint8_t percentile) {
    XDCHECK_LE(percentile, 100);
    return static_cast<uint64_t>(
        percentile == 100
            ? digest.max()
            : digest.estimateQuantile(static_cast<double>(percentile) / 100));
  }

  DramIteratorStats getDramIteratorStats() const {
    std::lock_guard l{dramIteratorStatsMutex_};
    auto stats = dramIteratorStats_;
    const auto latencyDigest = dramIteratorLatency_.getDigest();
    if (!latencyDigest.empty()) {
      stats.stats.latencyNs.p50 = estimatePercentileNs(latencyDigest, 50);
      stats.stats.latencyNs.p99 = estimatePercentileNs(latencyDigest, 99);
      stats.stats.latencyNs.p100 = estimatePercentileNs(latencyDigest, 100);
    }
    return stats;
  }

  static folly::StringPiece dramIteratorImplementationName(
      DramIteratorMode implementation) {
    switch (implementation) {
    case DramIteratorMode::kDisabled:
      return "disabled";
    case DramIteratorMode::kRegular:
      return "regular";
    case DramIteratorMode::kLockGroup:
      return "lock_group";
    }
    XDCHECK(false);
    return "unknown";
  }

  // locks when using chained item and moving.
  std::array<folly::SharedMutex, 1024> locks_;

  // if locking is enabled.
  std::atomic<bool> lockEnabled_{false};

  // memorize rng to improve random performance
  folly::ThreadLocalPRNG rng;

  std::unique_ptr<CacheT> cache_;

  // Ticker that syncs the time according to trace timestamp.
  std::shared_ptr<TimeStampTicker> ticker_;

  // Token bucket used to limit the operations per second.
  std::unique_ptr<folly::BasicTokenBucket<>> rateLimiter_;

  // Whether flash cache has been warmed up
  bool hasNvmCacheWarmedUp_{false};

  mutable std::mutex dramIteratorStatsMutex_;
  DramIteratorStats dramIteratorStats_;
  mutable folly::SimpleQuantileEstimator<> dramIteratorLatency_;

  // Keep the scheduler last so its callback is stopped before captured state
  // is destroyed.
  folly::FunctionScheduler dramIteratorScheduler_;
};
} // namespace cachebench
} // namespace cachelib
} // namespace facebook
