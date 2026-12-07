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

#include "cachelib/cachebench/runner/SyncKVStressor.h"

#include <fmt/core.h>
#include <folly/Benchmark.h>
#include <folly/Random.h>
#include <folly/hash/SpookyHashV2.h>
#include <folly/logging/xlog.h>
#include <folly/system/ThreadName.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <iostream>
#include <numeric>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

#include "cachelib/cachebench/cache/CacheStats.h"
#include "cachelib/cachebench/util/Exceptions.h"
#include "cachelib/cachebench/util/Sleep.h"

namespace facebook::cachelib::cachebench {
namespace {

// With checkValues, a value starts with a hash of its key and length, then the
// length, followed by the same filler as other values.
constexpr size_t kHeaderSize = 2 * sizeof(uint64_t);
using ValueHeader = std::array<uint8_t, kHeaderSize>;

ValueHeader makeHeader(std::string_view key, size_t length) {
  const std::array<uint64_t, 2> fields{
      folly::hash::SpookyHashV2::Hash64(key.data(), key.size(), length),
      length};
  ValueHeader header;
  std::memcpy(header.data(), fields.data(), kHeaderSize);
  return header;
}

// Writes the first size bytes of the repeating pattern to out.
void writePattern(char* out, size_t size, std::string_view pattern) {
  for (size_t offset = 0; offset < size; offset += pattern.size()) {
    std::memcpy(
        out + offset, pattern.data(), std::min(pattern.size(), size - offset));
  }
}

// Compares bytes at [offset, offset + actual.size()) of a value with the
// expected header followed by the repeating pattern.
bool matchesExpected(folly::ByteRange actual,
                     size_t offset,
                     const ValueHeader& header,
                     std::string_view pattern) {
  size_t i = 0;
  while (i < actual.size()) {
    const size_t pos = offset + i;
    const uint8_t* expected;
    size_t n;
    if (pos < kHeaderSize) {
      expected = header.data() + pos;
      n = std::min(kHeaderSize - pos, actual.size() - i);
    } else {
      const size_t patternPos = pos % pattern.size();
      expected = reinterpret_cast<const uint8_t*>(pattern.data()) + patternPos;
      n = std::min(pattern.size() - patternPos, actual.size() - i);
    }
    if (std::memcmp(actual.data() + i, expected, n) != 0) {
      return false;
    }
    i += n;
  }
  return true;
}

util::LatencyTracker trackLatency(util::PercentileStats& stats) {
  return FLAGS_report_api_latency ? util::LatencyTracker{stats}
                                  : util::LatencyTracker{};
}

void rejectIf(bool isSet, std::string_view setting) {
  if (isSet) {
    throw std::invalid_argument(
        fmt::format("sync_kv stressor does not support {}", setting));
  }
}

void validate(const CacheConfig& cacheConfig, const StressorConfig& config) {
  rejectIf(config.checkConsistency, "checkConsistency; use checkValues");
  rejectIf(config.usesChainedItems(), "chained item operations");
  rejectIf(std::ranges::any_of(config.poolDistributions,
                               [](const DistributionConfig& dist) {
                                 return dist.updateRatio > 0 ||
                                        dist.couldExistRatio > 0;
                               }),
           "update or couldExist operations");
  rejectIf(!config.populateItem, "populateItem: false");
  rejectIf(config.usesDramIterator(), "dramIteratorMode");
  rejectIf(config.checkNvmCacheWarmUp, "checkNvmCacheWarmUp");
  rejectIf(cacheConfig.useTraceTimeStamp, "trace timestamps");
  if (config.opPoolDistribution.size() > cacheConfig.numPools ||
      config.keyPoolDistribution.size() != cacheConfig.numPools) {
    throw std::invalid_argument(fmt::format(
        "opPoolDistribution ({}) needs at most one entry per pool and "
        "keyPoolDistribution ({}) exactly one, for {} pools",
        config.opPoolDistribution.size(),
        config.keyPoolDistribution.size(),
        cacheConfig.numPools));
  }
}

} // namespace

SyncKVStressor::SyncKVStressor(const CacheConfig& cacheConfig,
                               StressorConfig config,
                               std::unique_ptr<GeneratorBase>&& generator)
    : CacheStressorBase(std::move(config), std::move(generator)) {
  validate(cacheConfig, config_);
  cache_ = createSyncKVCache(cacheConfig);
  if (config_.opRatePerSec > 0) {
    rateLimiter_ = std::make_unique<folly::BasicTokenBucket<>>(
        config_.opRatePerSec,
        config_.opRateBurstSize > 0 ? config_.opRateBurstSize
                                    : config_.opRatePerSec);
  }
}

void SyncKVStressor::start() {
  setStartTime();
  std::cout << fmt::format("Total {:.2f}M ops to be run",
                           config_.numThreads * config_.numOps / 1e6)
            << std::endl;

  stressWorker_ = std::thread([this] {
    std::vector<std::thread> workers;
    workers.reserve(config_.numThreads);
    for (uint64_t i = 0; i < config_.numThreads; ++i) {
      workers.emplace_back([this, &stats = throughputStats_.at(i), i] {
        folly::setThreadName(fmt::format("cb_sync_kv_{}", i));
        runThread(stats);
      });
    }
    for (auto& worker : workers) {
      worker.join();
    }
    setEndTime();
  });
}

std::unique_ptr<StatsBase> SyncKVStressor::getCacheStats() const {
  auto stats = std::make_unique<SyncKVStats>();
  const auto throughput = aggregateThroughputStats();
  stats->gets = throughput.get;
  stats->getMisses = throughput.getMiss;
  stats->valueMismatches = valueMismatches_.load(std::memory_order_relaxed);
  stats->exceptions = exceptions_.load(std::memory_order_relaxed);
  stats->counters = cache_->getCounters();
  if (FLAGS_report_api_latency) {
    if (throughput.get > 0) {
      stats->latencies.emplace_back("get", getLatency_.estimate());
    }
    if (throughput.set > 0) {
      stats->latencies.emplace_back("set", setLatency_.estimate());
    }
    if (throughput.del > 0) {
      stats->latencies.emplace_back("remove", removeLatency_.estimate());
    }
  }
  return stats;
}

void SyncKVStressor::runThread(ThroughputStats& stats) {
  std::mt19937_64 gen(folly::Random::rand64());
  std::discrete_distribution<> poolDist(config_.opPoolDistribution.begin(),
                                        config_.opPoolDistribution.end());
  std::optional<uint64_t> lastRequestId;
  ValueBuffer buffer;
  uint64_t opsSinceDelay = 0;

  for (uint64_t i = 0; i < config_.numOps && !shouldTestStop(); ++i) {
    try {
      ++stats.ops;
      const auto pool = static_cast<PoolId>(poolDist(gen));
      const Request& req = wg_->getReq(pool, gen, lastRequestId);
      const auto result = runOp(stats, req, pool, buffer);
      // Read the id before notifyResult(), which may free the request.
      lastRequestId = req.requestId;
      if (lastRequestId) {
        wg_->notifyResult(*lastRequestId, result);
      }
    } catch (const EndOfTrace&) {
      break;
    } catch (const std::exception& e) {
      XLOGF(ERR, "Stopping the sync_kv test: {}", e.what());
      exceptions_.fetch_add(1, std::memory_order_relaxed);
      abort();
      break;
    }
    throttle(opsSinceDelay);
  }
  wg_->markFinish();
}

OpResultType SyncKVStressor::runOp(ThroughputStats& stats,
                                   const Request& req,
                                   PoolId pool,
                                   ValueBuffer& buffer) {
  const OpType op = req.getOp();
  std::string_view key = req.key;
  std::string loneKey;
  if (op == OpType::kLoneGet || op == OpType::kLoneSet) {
    loneKey = Request::getUniqueKey();
    key = loneKey;
  }

  switch (op) {
  case OpType::kLoneSet:
  case OpType::kSet:
    // Like classic's find(): a hit is checked and touched, but not counted as
    // a get.
    if (config_.onlySetIfMiss &&
        cache_->get(key,
                    [&](const folly::IOBuf& value) { onHit(key, value); })) {
      return OpResultType::kNop;
    }
    return set(stats, key, req, pool, buffer);
  case OpType::kLoneGet:
  case OpType::kGet: {
    const auto result = get(stats, key);
    if (result == OpResultType::kGetMiss && config_.enableLookaside) {
      set(stats, key, req, pool, buffer);
    }
    return result;
  }
  case OpType::kDel:
    remove(stats, key);
    return OpResultType::kNop;
  case OpType::kAddChained:
  case OpType::kUpdate:
  case OpType::kCouldExist:
  case OpType::kSize:
    break;
  }
  throw std::invalid_argument(fmt::format(
      "sync_kv stressor does not support operation {}", static_cast<int>(op)));
}

OpResultType SyncKVStressor::get(ThroughputStats& stats, std::string_view key) {
  ++stats.get;
  const auto tracker = trackLatency(getLatency_);
  const bool hit =
      cache_->get(key, [&](const folly::IOBuf& value) { onHit(key, value); });
  if (!hit) {
    ++stats.getMiss;
    return OpResultType::kGetMiss;
  }
  return OpResultType::kGetHit;
}

OpResultType SyncKVStressor::set(ThroughputStats& stats,
                                 std::string_view key,
                                 const Request& req,
                                 PoolId pool,
                                 ValueBuffer& buffer) {
  if (config_.admPolicy && !config_.admPolicy->accept(req.getAdmFeatureMap())) {
    return OpResultType::kSetSkip;
  }
  ++stats.set;
  const auto value = makeValue(key, *req.sizeBegin, req.itemValue, buffer);
  const auto tracker = trackLatency(setLatency_);
  if (!cache_->set(key, value, req.ttlSecs, pool)) {
    ++stats.setFailure;
    return OpResultType::kSetFailure;
  }
  return OpResultType::kSetSuccess;
}

void SyncKVStressor::remove(ThroughputStats& stats, std::string_view key) {
  ++stats.del;
  const auto tracker = trackLatency(removeLatency_);
  if (!cache_->remove(key)) {
    ++stats.delNotFound;
  }
}

void SyncKVStressor::onHit(std::string_view key, const folly::IOBuf& value) {
  if (config_.checkValues) {
    if (!isExpectedValue(key, value)) {
      valueMismatches_.fetch_add(1, std::memory_order_relaxed);
    }
    return;
  }
  if (config_.touchValue) {
    uint64_t sum = 0;
    for (const auto range : value) {
      sum = std::accumulate(range.begin(), range.end(), sum);
    }
    folly::doNotOptimizeAway(sum);
  }
}

folly::ByteRange SyncKVStressor::makeValue(std::string_view key,
                                           size_t size,
                                           const std::string& itemValue,
                                           ValueBuffer& buffer) const {
  if (!config_.checkValues && itemValue.empty() &&
      size <= hardcodedString_.size()) {
    return {reinterpret_cast<const uint8_t*>(hardcodedString_.data()), size};
  }
  auto& bytes = buffer.bytes;
  if (bytes.size() < size) {
    bytes.resize(size);
    writePattern(bytes.data(), size, hardcodedString_);
  } else {
    writePattern(bytes.data(), buffer.prefixSize, hardcodedString_);
  }
  if (config_.checkValues) {
    const auto header = makeHeader(key, size);
    buffer.prefixSize = std::min(size, kHeaderSize);
    std::memcpy(bytes.data(), header.data(), buffer.prefixSize);
  } else {
    buffer.prefixSize = std::min(size, itemValue.size());
    std::memcpy(bytes.data(), itemValue.data(), buffer.prefixSize);
  }
  return {reinterpret_cast<const uint8_t*>(bytes.data()), size};
}

bool SyncKVStressor::isExpectedValue(std::string_view key,
                                     const folly::IOBuf& value) const {
  const auto header = makeHeader(key, value.computeChainDataLength());
  size_t offset = 0;
  for (const auto range : value) {
    if (!matchesExpected(range, offset, header, hardcodedString_)) {
      return false;
    }
    offset += range.size();
  }
  return true;
}

void SyncKVStressor::throttle(uint64_t& opsSinceDelay) {
  if (config_.opDelayBatch > 0 && config_.opDelayNs > 0 &&
      ++opsSinceDelay == config_.opDelayBatch) {
    opsSinceDelay = 0;
    highPrecisionSleep(std::chrono::nanoseconds{config_.opDelayNs});
  }
  if (rateLimiter_) {
    rateLimiter_->consumeWithBorrowAndWait(1);
  }
}

} // namespace facebook::cachelib::cachebench
