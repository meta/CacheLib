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

#include "cachelib/cachebench/runner/CacheFrameworkStressor.h"

#include <fmt/core.h>
#include <folly/Random.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future.h>
#include <folly/lang/Align.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <functional>
#include <random>
#include <sstream>

#include "cachelib/cachebench/cache/CacheStats.h"
#include "cachelib/cachebench/cache/components/Components.h"
#include "cachelib/cachebench/util/Exceptions.h"

using namespace facebook::cachelib::interface;

namespace facebook::cachelib::cachebench {

namespace {

struct PayloadHeader {
  uint64_t generation;
  uint64_t size;
};

constexpr size_t kMinVerifiedPayloadSize =
    sizeof(PayloadHeader) + sizeof(uint64_t);

std::mt19937_64 payloadGenerator(std::string_view key, uint64_t generation) {
  return std::mt19937_64{std::hash<std::string_view>{}(key) ^ generation};
}

[[noreturn]] void failPayloadVerification(std::string_view key) {
  throw std::runtime_error(
      fmt::format("Cache payload mismatch for key {}", key));
}

} // namespace

// One worker writes these counters; the progress thread may sample them at
// any time. Count completed outcomes separately so a live snapshot cannot
// report more failures than attempts. Workers' counters sit on separate cache
// lines.
struct alignas(folly::hardware_destructive_interference_size)
    CacheFrameworkStressor::WorkerStats {
  struct Counter {
    std::atomic<uint64_t> value{0};

    void increment() noexcept {
      value.store(load() + 1, std::memory_order_relaxed);
    }

    uint64_t load() const noexcept {
      return value.load(std::memory_order_relaxed);
    }
  };

  Counter ops;
  Counter setSuccess;
  Counter setFailure;
  Counter getHit;
  Counter getMiss;
  Counter delFound;
  Counter delNotFound;

  ThroughputStats snapshot() const {
    ThroughputStats stats;
    stats.ops = ops.load();
    stats.setFailure = setFailure.load();
    stats.set = setSuccess.load() + stats.setFailure;
    stats.getMiss = getMiss.load();
    stats.get = getHit.load() + stats.getMiss;
    stats.delNotFound = delNotFound.load();
    stats.del = delFound.load() + stats.delNotFound;
    return stats;
  }
};

struct CacheFrameworkStressor::CacheFrameworkState {
  CacheFrameworkState(const CacheConfig& config, size_t numThreads)
      : instance_(createCacheFramework(config)), workers_(numThreads) {}

  CacheFrameworkInstance instance_;
  std::vector<WorkerStats> workers_;
};

CacheFrameworkStressor::CacheFrameworkStressor(
    const CacheConfig& cacheConfig,
    StressorConfig config,
    std::unique_ptr<GeneratorBase>&& generator)
    : CacheStressorBase(std::move(config), std::move(generator)),
      state_(std::make_unique<CacheFrameworkState>(validate(cacheConfig),
                                                   config_.numThreads)) {}

CacheFrameworkStressor::~CacheFrameworkStressor() {
  CacheStressorBase::finish();
}

void CacheFrameworkStressor::start() {
  setStartTime();
  std::cout << fmt::format("Total {:.2f}M ops to be run",
                           config_.numThreads * config_.numOps / 1e6)
            << std::endl;

  stressWorker_ = std::thread([this] {
    try {
      std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> workers;
      std::vector<folly::SemiFuture<folly::Unit>> results;
      workers.reserve(config_.numThreads);
      results.reserve(config_.numThreads);
      auto threadFactory = std::make_shared<folly::NamedThreadFactory>(
          "cache_framework_stressor_");
      // Keep each replay shard on its original worker across suspension.
      for (uint64_t i = 0; i < config_.numThreads; ++i) {
        workers.push_back(
            std::make_unique<folly::CPUThreadPoolExecutor>(1, threadFactory));
      }
      for (uint64_t i = 0; i < config_.numThreads; ++i) {
        results.push_back(
            folly::coro::co_withExecutor(
                workers[i].get(),
                stressCoroutine(state_->workers_[i], latencyRecorder(i)))
                .start());
      }
      for (auto& result : results) {
        auto completed = std::move(result).getTry();
        if (completed.hasException()) {
          workerErrors_.fetch_add(1, std::memory_order_relaxed);
          if (!workerException_) {
            workerException_ = completed.exception().to_exception_ptr();
          }
        }
      }
      for (auto& worker : workers) {
        worker->join();
      }
    } catch (...) {
      workerErrors_.fetch_add(1, std::memory_order_relaxed);
      workerException_ = std::current_exception();
    }

    setEndTime();
  });
}

void CacheFrameworkStressor::finish() {
  CacheStressorBase::finish();
  if (!config_.cacheFrameworkValidation.empty()) {
    state_->instance_.cache_->drainTransfers();
  }
  if (workerException_) {
    std::rethrow_exception(workerException_);
  }
  if (config_.cacheFrameworkVerifyPayload && !shouldTestStop() &&
      verifiedPayloads_.load(std::memory_order_relaxed) == 0) {
    throw std::runtime_error(
        "No GET hits were available for payload verification");
  }
  if (!config_.cacheFrameworkValidation.empty()) {
    if (shouldTestStop()) {
      throw std::runtime_error(
          "Composition validation stopped before completion");
    }
    std::ostringstream validation;
    if (!getCacheStats()->renderIsTestPassed(validation)) {
      throw std::runtime_error(validation.str());
    }
  }
}

ThroughputStats CacheFrameworkStressor::aggregateThroughputStats() const {
  ThroughputStats stats;
  for (const auto& worker : state_->workers_) {
    stats += worker.snapshot();
  }
  return stats;
}

std::unique_ptr<StatsBase> CacheFrameworkStressor::getCacheStats() const {
  std::vector<ComponentStats> components;
  for (const auto* component : state_->instance_.components_) {
    components.emplace_back(component->getStats());
  }
  const auto throughput = aggregateThroughputStats();
  return std::make_unique<FrameworkStats>(
      std::move(components), throughput.get, throughput.getMiss,
      verifiedPayloads_.load(std::memory_order_relaxed),
      state_->instance_.cache_->getCompositionStats(),
      throughput.setFailure + workerErrors_.load(std::memory_order_relaxed),
      config_.cacheFrameworkValidation);
}

const CacheConfig& CacheFrameworkStressor::validate(
    const CacheConfig& cacheConfig) const {
  if (!config_.cacheFrameworkValidation.empty() &&
      (!config_.cacheFrameworkVerifyPayload || config_.onlySetIfMiss ||
       cacheConfig.cacheFrameworkComponents.size() != 2 ||
       (config_.cacheFrameworkValidation != "ingress" &&
        config_.cacheFrameworkValidation != "tier_movement"))) {
    throw std::invalid_argument(
        "cacheFrameworkValidation requires two RAM tiers, payload "
        "verification, and an ingress or tier_movement policy; "
        "onlySetIfMiss must be disabled");
  }
  if (config_.usesChainedItems()) {
    throw std::invalid_argument(
        "CacheFrameworkStressor does not support chained items");
  } else if (config_.opRatePerSec > 0 || config_.opDelayBatch > 0 ||
             config_.opDelayNs > 0) {
    throw std::invalid_argument(
        "CacheFrameworkStressor does not support rate limiting");
  } else if (config_.checkConsistency) {
    throw std::invalid_argument(
        "CacheFrameworkStressor does not support consistency checking");
  }
  const auto validateComponent = [](const CacheConfig& component) {
    if (component.useTraceTimeStamp) {
      throw std::invalid_argument(
          "CacheFrameworkStressor does not support trace timestamps");
    }
    if (component.nvmCacheSizeMB > 0) {
      throw std::invalid_argument(
          "Use cacheSizeMB to set cache size, even for flash caching");
    }
    if (component.enableItemDestructorCheck) {
      throw std::invalid_argument(
          "CacheFrameworkStressor does not support item destructor checking");
    }
  };
  validateComponent(cacheConfig);
  const auto& components = cacheConfig.cacheFrameworkComponents;
  for (const auto& component : components) {
    validateComponent(component);
    if (components.size() > 1 && component.allocator != "RAM") {
      throw std::invalid_argument(
          "Multi-tier cache_framework workloads require RAM components");
    }
  }
  return cacheConfig;
}

folly::coro::movable_task<void> CacheFrameworkStressor::stressCoroutine(
    WorkerStats& stats, OpLatencyRecorder* latency) {
  try {
    std::mt19937_64 gen(folly::Random::rand64());
    std::discrete_distribution<> opPoolDist(config_.opPoolDistribution.begin(),
                                            config_.opPoolDistribution.end());
    std::optional<uint64_t> lastRequestId = std::nullopt;

    for (uint64_t i = 0; i < config_.numOps && !shouldTestStop(); ++i) {
      try {
        stats.ops.increment();

        const auto pid = static_cast<PoolId>(opPoolDist(gen));
        const auto& req = wg_->getReq(pid, gen, lastRequestId);
        // Keep the request ID across suspension; the generator owns the
        // request.
        auto requestId = req.requestId;
        const auto op = req.getOp();
        const bool sampled = latency != nullptr && latency->shouldSample();
        const auto opStart = sampled ? std::chrono::steady_clock::now()
                                     : std::chrono::steady_clock::time_point{};

        auto result = co_await executeOperation(stats, req, op);
        if (sampled) {
          latency->record(op, std::chrono::steady_clock::now() - opStart);
        }

        lastRequestId = requestId;
        if (requestId) {
          wg_->notifyResult(*requestId, result);
        }
      } catch (const cachebench::EndOfTrace&) {
        break;
      }
    }
  } catch (...) {
    auto exception = std::current_exception();
    try {
      wg_->markFinish();
    } catch (...) {
    }
    std::rethrow_exception(exception);
  }
  wg_->markFinish();
}

folly::coro::movable_task<OpResultType>
CacheFrameworkStressor::executeOperation(WorkerStats& stats,
                                         const Request& req,
                                         OpType op) {
  // The request stays valid until this worker asks the generator for its next
  // request, and the worker resumes only on its own thread, so views into the
  // request remain valid across suspension.
  std::string_view key = req.key;
  std::string loneKey;
  if (op == OpType::kLoneGet || op == OpType::kLoneSet) {
    loneKey = Request::getUniqueKey();
    key = loneKey;
  }

  const size_t size = *req.sizeBegin;
  const uint32_t ttlSecs = req.ttlSecs;
  if (!config_.cacheFrameworkValidation.empty() && ttlSecs != 0) {
    throw std::invalid_argument(
        "Composition validation requires non-expiring requests");
  }
  const auto admFeatureMap =
      config_.admPolicy ? req.getAdmFeatureMap() : AdmissionFeatures{};
  const std::string& itemValue = req.itemValue;

  switch (op) {
  case OpType::kLoneSet:
  case OpType::kSet: {
    if (config_.onlySetIfMiss) {
      auto exists = co_await state_->instance_.cache_->exists(Key{key});
      if (exists.hasError()) {
        throw std::runtime_error(fmt::format("Cache exists failed for {}: {}",
                                             key, exists.error().error_));
      }
      if (exists.value()) {
        co_return OpResultType::kNop;
      }
    }
    co_return co_await setKey(stats, key, size, ttlSecs, admFeatureMap,
                              itemValue);
  }

  case OpType::kLoneGet:
  case OpType::kGet:
    co_return co_await getKey(stats, key, size, ttlSecs, admFeatureMap,
                              itemValue);

  case OpType::kDel:
    co_return co_await deleteKey(stats, key);

  case OpType::kAddChained:
  case OpType::kUpdate:
  case OpType::kCouldExist:
  case OpType::kSize:
  default:
    throw std::runtime_error(
        fmt::format("invalid operation generated: {}", (int)op));
  }
}

folly::coro::movable_task<OpResultType> CacheFrameworkStressor::setKey(
    WorkerStats& stats,
    const std::string_view key,
    size_t size,
    uint32_t ttlSecs,
    const AdmissionFeatures& featureMap,
    const std::string& itemValue) {
  if (config_.admPolicy && !config_.admPolicy->accept(featureMap)) {
    co_return OpResultType::kSetSkip;
  }

  const uint32_t creationTime = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());

  auto allocResult = co_await state_->instance_.cache_->allocate(
      Key{key}, util::narrow_cast<uint32_t>(size), creationTime, ttlSecs);
  if (!allocResult.hasValue()) {
    stats.setFailure.increment();
    co_return OpResultType::kSetFailure;
  }

  auto handle = std::move(allocResult.value());
  if (config_.cacheFrameworkVerifyPayload) {
    populateVerifiedItem(handle);
  } else if (config_.populateItem) {
    populateItem(handle, itemValue);
  }

  auto insertResult =
      co_await state_->instance_.cache_->insertOrReplace(std::move(handle));
  if (!insertResult.hasValue()) {
    stats.setFailure.increment();
    co_return OpResultType::kSetFailure;
  }

  stats.setSuccess.increment();
  co_return OpResultType::kSetSuccess;
}

folly::coro::movable_task<OpResultType> CacheFrameworkStressor::getKey(
    WorkerStats& stats,
    const std::string_view key,
    size_t size,
    uint32_t ttlSecs,
    const AdmissionFeatures& featureMap,
    const std::string& itemValue) {
  auto result = co_await state_->instance_.cache_->find(Key{key});
  if (result.hasError()) {
    throw std::runtime_error(fmt::format("Cache find failed for {}: {}", key,
                                         result.error().error_));
  }
  if (!result.value().has_value()) {
    stats.getMiss.increment();
    if (config_.enableLookaside) {
      co_await setKey(stats, key, size, ttlSecs, featureMap, itemValue);
    }
    co_return OpResultType::kGetMiss;
  }
  if (config_.cacheFrameworkVerifyPayload) {
    verifyPayload(result.value().value(), key);
    verifiedPayloads_.fetch_add(1, std::memory_order_relaxed);
  }
  stats.getHit.increment();
  co_return OpResultType::kGetHit;
}

folly::coro::movable_task<OpResultType> CacheFrameworkStressor::deleteKey(
    WorkerStats& stats, const std::string_view key) {
  auto result = co_await state_->instance_.cache_->remove(Key{key});
  if (result.hasError()) {
    throw std::runtime_error(fmt::format("Cache remove failed for {}: {}", key,
                                         result.error().error_));
  }
  if (result.value()) {
    stats.delFound.increment();
  } else {
    stats.delNotFound.increment();
  }

  co_return OpResultType::kNop;
}

void CacheFrameworkStressor::populateVerifiedItem(AllocatedHandle& handle) {
  const size_t size = handle->getMemorySize();
  if (size < kMinVerifiedPayloadSize) {
    throw std::invalid_argument(
        "cacheFrameworkVerifyPayload requires values of at least 24 bytes");
  }
  const PayloadHeader header{folly::Random::rand64(), size};
  auto* data = static_cast<char*>(handle->getMemory());
  std::memcpy(data, &header, sizeof(header));
  auto generator = payloadGenerator(handle->getKey().str(), header.generation);
  for (size_t offset = sizeof(header); offset < size;
       offset += sizeof(uint64_t)) {
    const uint64_t value = generator();
    std::memcpy(data + offset, &value, std::min(sizeof(value), size - offset));
  }
}

void CacheFrameworkStressor::verifyPayload(const ReadHandle& handle,
                                           std::string_view key) const {
  const size_t size = handle->getMemorySize();
  const auto* data = static_cast<const char*>(handle->getMemory());
  if (size < kMinVerifiedPayloadSize) {
    failPayloadVerification(key);
  }
  PayloadHeader header{};
  std::memcpy(&header, data, sizeof(header));
  if (header.size != size) {
    failPayloadVerification(key);
  }
  auto generator = payloadGenerator(key, header.generation);
  for (size_t offset = sizeof(header); offset < size;
       offset += sizeof(uint64_t)) {
    const uint64_t value = generator();
    if (std::memcmp(data + offset, &value,
                    std::min(sizeof(value), size - offset)) != 0) {
      failPayloadVerification(key);
    }
  }
}

void CacheFrameworkStressor::populateItem(AllocatedHandle& handle,
                                          const std::string& itemValue) {
  char* data = reinterpret_cast<char*>(handle->getMemory());
  const uint32_t dataSize = handle->getMemorySize();
  if (dataSize == 0) {
    return;
  }

  const auto& value = itemValue.empty() ? hardcodedString_ : itemValue;
  const size_t copySize =
      std::min(value.size(), static_cast<size_t>(dataSize - 1));
  std::memcpy(data, value.data(), copySize);
  data[copySize] = '\0';
}

} // namespace facebook::cachelib::cachebench
