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

#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "cachelib/cachebench/cache/CacheStats.h"
#include "cachelib/cachebench/cache/components/Components.h"
#include "cachelib/cachebench/runner/CacheFrameworkStressor.h"
#include "cachelib/cachebench/runner/ProgressTracker.h"
#include "cachelib/cachebench/runner/Runner.h"
#include "cachelib/cachebench/runner/Stressor.h"
#include "cachelib/cachebench/util/Exceptions.h"

namespace facebook::cachelib::cachebench {

struct CacheFrameworkStressorTestPeer {
  static void populateItem(CacheFrameworkStressor& stressor,
                           interface::AllocatedHandle& handle,
                           const std::string& value) {
    stressor.populateItem(handle, value);
  }

  static void populateVerifiedItem(CacheFrameworkStressor& stressor,
                                   interface::AllocatedHandle& handle) {
    stressor.populateVerifiedItem(handle);
  }

  static void verifyPayload(const CacheFrameworkStressor& stressor,
                            const interface::ReadHandle& handle,
                            std::string_view key) {
    stressor.verifyPayload(handle, key);
  }
};

namespace {

class DeterministicGenerator : public GeneratorBase {
 public:
  explicit DeterministicGenerator(const std::vector<OpType>& ops = {
                                      OpType::kSet, OpType::kGet, OpType::kDel,
                                      OpType::kGet}) {
    requests_.reserve(ops.size());
    sizes_.reserve(ops.size());
    for (const auto op : ops) {
      addRequest(op);
    }
  }

  const Request& getReq(uint8_t,
                        std::mt19937_64&,
                        std::optional<uint64_t>) override {
    return requests_.at(nextReq_++);
  }

  const std::vector<std::string>& getAllKeys() const override { return keys_; }

 private:
  void addRequest(OpType op) {
    sizes_.push_back({64});
    auto& valueSizes = sizes_.back();
    requests_.emplace_back(keys_.front(), valueSizes.begin(), valueSizes.end(),
                           op);
  }

  std::vector<std::string> keys_{"alpha"};
  std::vector<std::vector<size_t>> sizes_;
  std::vector<Request> requests_;
  size_t nextReq_{0};
};

class FailingFinishGenerator : public DeterministicGenerator {
 public:
  using DeterministicGenerator::DeterministicGenerator;

  [[noreturn]] void markFinish() override {
    throw std::logic_error("completion failed");
  }
};

class FailingGenerator : public GeneratorBase {
 public:
  const Request& getReq(uint8_t,
                        std::mt19937_64&,
                        std::optional<uint64_t>) override {
    if (requests_.fetch_add(1) == 0) {
      throw std::runtime_error("generator failed");
    }
    throw EndOfTrace("trace complete");
  }

  const std::vector<std::string>& getAllKeys() const override { return keys_; }

  void markFinish() override { ++finished_; }

  size_t finished() const { return finished_.load(); }

 private:
  std::vector<std::string> keys_;
  std::atomic<size_t> requests_{0};
  std::atomic<size_t> finished_{0};
};

class EvictionGenerator : public GeneratorBase {
 public:
  explicit EvictionGenerator(const std::string& keyPrefix = "") {
    for (auto& key : keys_) {
      key = keyPrefix + key;
      requests_.emplace_back(key, sizes_.begin(), sizes_.end(), OpType::kSet);
    }
    for (const auto op :
         {OpType::kGet, OpType::kGet, OpType::kDel, OpType::kGet}) {
      requests_.emplace_back(keys_.front(), sizes_.begin(), sizes_.end(), op);
    }
  }

  const Request& getReq(uint8_t,
                        std::mt19937_64&,
                        std::optional<uint64_t>) override {
    if (nextReq_ == keys_.size()) {
      setsComplete_.post();
      continueGet_.wait();
    }
    return requests_.at(nextReq_++);
  }

  const std::vector<std::string>& getAllKeys() const override { return keys_; }

  bool waitForSets() {
    return setsComplete_.try_wait_for(std::chrono::seconds{10});
  }

  void releaseGet() { continueGet_.post(); }

 private:
  std::vector<std::string> keys_{"first",  "second", "third",
                                 "fourth", "fifth",  "sixth"};
  std::vector<size_t> sizes_{64};
  std::vector<Request> requests_;
  size_t nextReq_{0};
  folly::Baton<> setsComplete_;
  folly::Baton<> continueGet_;
};

CacheConfig makeCacheConfig() {
  CacheConfig config;
  config.allocator = "RAM";
  config.cacheSizeMB = 8;
  config.htBucketPower = 10;
  config.htLockPower = 10;
  config.allocSizes = {128};
  return config;
}

StressorConfig makeWorkloadStressorConfig() {
  StressorConfig config;
  config.name = "cache_framework";
  config.numOps = 1;
  config.numThreads = 1;
  config.numKeys = 4;
  config.poolDistributions.emplace_back();
  auto& workloadConfig = config.poolDistributions.back();
  workloadConfig.keySizeRange = std::vector<double>{8, 9};
  workloadConfig.keySizeRangeProbability = std::vector<double>{1.0};
  workloadConfig.valSizeRange = std::vector<double>{64};
  workloadConfig.valSizeRangeProbability = std::vector<double>{1.0};
  workloadConfig.popularityBuckets = std::vector<size_t>{1};
  workloadConfig.popularityWeights = std::vector<double>{1.0};
  workloadConfig.setRatio = 1.0;
  return config;
}

StressorConfig makeDeterministicStressorConfig() {
  StressorConfig config;
  config.name = "cache_framework";
  config.numOps = 4;
  config.numThreads = 1;
  return config;
}

TEST(CacheFrameworkStressorTest, DispatchesFromFactory) {
  auto stressor =
      Stressor::makeStressor(makeCacheConfig(), makeWorkloadStressorConfig());

  ASSERT_NE(nullptr, stressor);
  EXPECT_NE(nullptr, dynamic_cast<CacheFrameworkStressor*>(stressor.get()));
}

TEST(CacheFrameworkStressorTest, RunsWorkloadThroughCacheFramework) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<DeterministicGenerator>()};

  stressor.start();
  stressor.finish();

  const auto throughput = stressor.aggregateThroughputStats();
  EXPECT_EQ(4, throughput.ops);
  EXPECT_EQ(1, throughput.set);
  EXPECT_EQ(0, throughput.setFailure);
  EXPECT_EQ(2, throughput.get);
  EXPECT_EQ(1, throughput.getMiss);
  EXPECT_EQ(1, throughput.del);
  EXPECT_EQ(0, throughput.delNotFound);
  const auto stats = stressor.getCacheStats();
  EXPECT_NE(nullptr, stats->asPtr<const FrameworkStats>());
  folly::UserCounters counters;
  stats->render(counters);
  EXPECT_EQ(5000, counters.at("hit_rate"));
}

TEST(CacheFrameworkStressorTest, RunsWorkloadThroughTwoComponents) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  CacheFrameworkStressor stressor{config, makeDeterministicStressorConfig(),
                                  std::make_unique<DeterministicGenerator>()};
  auto before = stressor.getCacheStats();

  stressor.start();
  stressor.finish();

  const auto throughput = stressor.aggregateThroughputStats();
  EXPECT_EQ(4, throughput.ops);
  EXPECT_EQ(1, throughput.set);
  EXPECT_EQ(0, throughput.setFailure);
  EXPECT_EQ(2, throughput.get);
  EXPECT_EQ(1, throughput.getMiss);
  EXPECT_EQ(1, throughput.del);
  EXPECT_EQ(0, throughput.delNotFound);

  const auto stats = stressor.getCacheStats();
  EXPECT_NE(nullptr, stats->asPtr<const FrameworkStats>());
  EXPECT_DOUBLE_EQ(50, stats->getHitRatios(*before).at("overall"));
  folly::UserCounters counters;
  stats->render(counters);
  EXPECT_GT(std::get<int64_t>(counters.at("component_1_find_calls").value), 0);
}

TEST(CacheFrameworkStressorTest, VerifiesPayloadsThroughPublicFind) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  auto workload = makeDeterministicStressorConfig();
  workload.cacheFrameworkVerifyPayload = true;
  workload.populateItem = false;
  CacheFrameworkStressor stressor{config, workload,
                                  std::make_unique<DeterministicGenerator>()};

  stressor.start();
  stressor.finish();

  const auto throughput = stressor.aggregateThroughputStats();
  EXPECT_EQ(1, throughput.set);
  EXPECT_EQ(0, throughput.setFailure);
  EXPECT_EQ(1, throughput.get - throughput.getMiss);
  folly::UserCounters counters;
  stressor.getCacheStats()->render(counters);
  EXPECT_EQ(1, counters.at("verified_payloads"));
}

TEST(CacheFrameworkStressorTest, ValidatesIngressResidentWorkload) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  auto workload = makeDeterministicStressorConfig();
  workload.cacheFrameworkVerifyPayload = true;
  workload.cacheFrameworkValidation = "ingress";
  CacheFrameworkStressor stressor{config, workload,
                                  std::make_unique<DeterministicGenerator>()};

  stressor.start();
  EXPECT_NO_THROW(stressor.finish());
  folly::UserCounters counters;
  stressor.getCacheStats()->render(counters);
  EXPECT_EQ(1, counters.at("verified_payloads"));
  EXPECT_EQ(0, counters.at("framework_errors"));
  EXPECT_EQ(0, counters.at("composition_non_ingress_handles"));
  EXPECT_EQ(0, counters.at("composition_evictions_published"));
  EXPECT_EQ(0, counters.at("composition_promotions_published"));
}

TEST(CacheFrameworkStressorTest, FailsWhenRequestedTierMovementNeverHappens) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  auto workload = makeDeterministicStressorConfig();
  workload.cacheFrameworkVerifyPayload = true;
  workload.cacheFrameworkValidation = "tier_movement";
  CacheFrameworkStressor stressor{config, workload,
                                  std::make_unique<DeterministicGenerator>()};

  stressor.start();
  EXPECT_THROW(stressor.finish(), std::runtime_error);
}

TEST(CacheFrameworkStressorTest, DetectsWrongKeysAndEveryCorruptedPayloadByte) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<DeterministicGenerator>()};
  auto instance = createCacheFramework(makeCacheConfig());
  const std::string key = "payload";
  for (uint32_t size : {24, 25, 64}) {
    auto allocated =
        folly::coro::blockingWait(instance.cache_->allocate(key, size, 0, 0));
    ASSERT_TRUE(allocated.hasValue());
    CacheFrameworkStressorTestPeer::populateVerifiedItem(stressor,
                                                         allocated.value());
    ASSERT_TRUE(folly::coro::blockingWait(instance.cache_->insertOrReplace(
                                              std::move(allocated).value()))
                    .hasValue());
    auto found = folly::coro::blockingWait(instance.cache_->find(key));
    ASSERT_TRUE(found.hasValue());
    ASSERT_TRUE(found->has_value());
    auto& handle = found->value();
    EXPECT_NO_THROW(
        CacheFrameworkStressorTestPeer::verifyPayload(stressor, handle, key));
    EXPECT_THROW(CacheFrameworkStressorTestPeer::verifyPayload(stressor, handle,
                                                               "different-key"),
                 std::runtime_error);

    auto* data = static_cast<char*>(handle->getMemory());
    for (size_t offset = 0; offset < size; ++offset) {
      SCOPED_TRACE(::testing::Message()
                   << "size=" << size << ", offset=" << offset);
      data[offset] ^= 1;
      EXPECT_THROW(
          CacheFrameworkStressorTestPeer::verifyPayload(stressor, handle, key),
          std::runtime_error);
      data[offset] ^= 1;
    }
    EXPECT_NO_THROW(
        CacheFrameworkStressorTestPeer::verifyPayload(stressor, handle, key));
  }

  auto tooSmall =
      folly::coro::blockingWait(instance.cache_->allocate("small", 23, 0, 0));
  ASSERT_TRUE(tooSmall.hasValue());
  EXPECT_THROW(CacheFrameworkStressorTestPeer::populateVerifiedItem(
                   stressor, tooSmall.value()),
               std::invalid_argument);
}

TEST(CacheFrameworkStressorTest, FactoryPromotesLowerHitThroughPublicCache) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  auto instance = createCacheFramework(config);
  ASSERT_EQ(2, instance.components_.size());

  const std::string key = "lower_key";
  const std::string value = "lower_value";
  auto allocated = folly::coro::blockingWait(instance.components_[1]->allocate(
      key, static_cast<uint32_t>(value.size()), util::getCurrentTimeSec(),
      3600));
  ASSERT_TRUE(allocated.hasValue());
  std::memcpy(allocated->mutableData(), value.data(), value.size());
  ASSERT_TRUE(
      folly::coro::blockingWait(instance.components_[1]->insert(
                                    std::move(allocated).value().release()))
          .hasValue());

  {
    auto found = folly::coro::blockingWait(instance.cache_->find(key));
    ASSERT_TRUE(found.hasValue());
    ASSERT_TRUE(found->has_value());
    const auto& handle = found->value();
    EXPECT_EQ(value, std::string(static_cast<const char*>(handle->getMemory()),
                                 handle->getMemorySize()));
  }
  {
    auto promoted =
        folly::coro::blockingWait(instance.components_[0]->find(key));
    ASSERT_TRUE(promoted.hasValue());
    ASSERT_TRUE(promoted->has_value());
    EXPECT_EQ(value,
              std::string(static_cast<const char*>(promoted->value().data()),
                          promoted->value().size()));
  }
  {
    auto source = folly::coro::blockingWait(instance.components_[1]->find(key));
    ASSERT_TRUE(source.hasValue());
    EXPECT_FALSE(source->has_value());
  }
  EXPECT_TRUE(instance.cache_->shutdown().hasValue());
}

TEST(CacheFrameworkStressorTest, ValidatesEveryConfiguredComponent) {
  CacheConfig config;
  config.cacheFrameworkComponents = {makeCacheConfig(), makeCacheConfig()};
  config.cacheFrameworkComponents[1].nvmCacheSizeMB = 1;

  EXPECT_THROW(
      (CacheFrameworkStressor{config, makeDeterministicStressorConfig(),
                              std::make_unique<DeterministicGenerator>()}),
      std::invalid_argument);
}

void verifyEvictionAndPromotion(const CacheConfig& lower,
                                const std::string& keyPrefix = "") {
  auto top = makeCacheConfig();
  // The four-MB pool has only four slots in this allocation class. Six sets
  // evict the first key before the reads and removal.
  top.allocSizes = {1024 * 1024};

  CacheConfig config;
  config.cacheFrameworkComponents = {top, lower};
  auto workload = makeDeterministicStressorConfig();
  workload.numOps = 10;
  workload.cacheFrameworkVerifyPayload = true;
  workload.cacheFrameworkValidation = "tier_movement";
  auto generator = std::make_unique<EvictionGenerator>(keyPrefix);
  auto* gate = generator.get();
  CacheFrameworkStressor stressor{config, workload, std::move(generator)};
  auto releaseGet = folly::makeGuard([gate] { gate->releaseGet(); });

  stressor.start();
  ASSERT_TRUE(gate->waitForSets());
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds{10};
  folly::UserCounters counters;
  do {
    stressor.getCacheStats()->render(counters);
    if (std::get<int64_t>(counters.at("component_1_num_items").value) >= 2) {
      break;
    }
    // This synchronous test polls completion with a deadline, not a fixed
    // delay that assumes the background transfer has completed.
    // NOLINTNEXTLINE(facebook-hte-BadCall-sleep_for)
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
  } while (std::chrono::steady_clock::now() < deadline);
  ASSERT_GE(std::get<int64_t>(counters.at("component_1_num_items").value), 2);
  gate->releaseGet();
  releaseGet.dismiss();
  stressor.finish();

  const auto throughput = stressor.aggregateThroughputStats();
  EXPECT_EQ(10, throughput.ops);
  EXPECT_EQ(6, throughput.set);
  EXPECT_EQ(0, throughput.setFailure);
  EXPECT_EQ(3, throughput.get);
  EXPECT_EQ(1, throughput.getMiss);
  EXPECT_EQ(1, throughput.del);
  EXPECT_EQ(0, throughput.delNotFound);

  stressor.getCacheStats()->render(counters);
  EXPECT_GE(std::get<int64_t>(counters.at("component_0_find_calls").value), 3);
  EXPECT_GE(std::get<int64_t>(counters.at("component_1_find_calls").value), 2);
  EXPECT_GT(std::get<int64_t>(counters.at("component_0_hit_rate").value), 0);
  EXPECT_GT(std::get<int64_t>(counters.at("component_1_hit_rate").value), 0);
  EXPECT_EQ(2, counters.at("verified_payloads"));
  EXPECT_GT(
      std::get<int64_t>(counters.at("composition_evictions_published").value),
      0);
  EXPECT_GT(
      std::get<int64_t>(counters.at("composition_promotions_published").value),
      0);
  EXPECT_EQ(0, counters.at("composition_non_ingress_handles"));
}

TEST(CacheFrameworkStressorTest, EvictsToRamAndPromotesOnPublicFind) {
  verifyEvictionAndPromotion(makeCacheConfig());
}

TEST(CacheFrameworkStressorTest, PromotesHeapAllocatedKeysAcrossSuspension) {
  auto lower = makeCacheConfig();
  lower.allocSizes = {256};
  verifyEvictionAndPromotion(lower, std::string(24, 'k'));
}

interface::UnitResult setValue(interface::Cache& cache,
                               const std::string& key,
                               const std::string& value) {
  auto allocated = folly::coro::blockingWait(
      cache.allocate(key, static_cast<uint32_t>(value.size()),
                     util::getCurrentTimeSec(), 3600));
  if (allocated.hasError()) {
    return folly::makeUnexpected(std::move(allocated).error());
  }
  std::memcpy(allocated->get()->getMemory(), value.data(), value.size());
  auto inserted = folly::coro::blockingWait(
      cache.insertOrReplace(std::move(allocated).value()));
  if (inserted.hasError()) {
    return folly::makeUnexpected(std::move(inserted).error());
  }
  return folly::unit;
}

std::string valueOf(const interface::ReadHandle& handle) {
  return {static_cast<const char*>(handle->getMemory()),
          handle->getMemorySize()};
}

TEST(CacheFrameworkStressorTest,
     RamRamPreservesValuesAcrossEvictionAndPromotion) {
  auto top = makeCacheConfig();
  top.allocSizes = {1024 * 1024};
  CacheConfig config;
  config.cacheFrameworkComponents = {top, makeCacheConfig()};
  auto instance = createCacheFramework(config);
  auto& cache = *instance.cache_;
  const std::string key = "first";
  const std::string value = "first value survives eviction and promotion";
  ASSERT_TRUE(setValue(cache, key, value).hasValue());
  for (size_t i = 0; i < 5; ++i) {
    ASSERT_TRUE(
        setValue(cache, "filler_" + std::to_string(i), "filler").hasValue());
  }

  bool foundInLower = false;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds{10};
  do {
    auto lower = folly::coro::blockingWait(instance.components_[1]->find(key));
    ASSERT_TRUE(lower.hasValue());
    if (lower->has_value()) {
      EXPECT_EQ(value,
                std::string(static_cast<const char*>(lower->value().data()),
                            lower->value().size()));
      foundInLower = true;
      break;
    }
    // NOLINTNEXTLINE(facebook-hte-BadCall-sleep_for)
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
  } while (std::chrono::steady_clock::now() < deadline);
  ASSERT_TRUE(foundInLower);
  {
    auto ingress =
        folly::coro::blockingWait(instance.components_[0]->find(key));
    ASSERT_TRUE(ingress.hasValue());
    ASSERT_FALSE(ingress->has_value());
  }

  {
    auto found = folly::coro::blockingWait(cache.find(key));
    ASSERT_TRUE(found.hasValue());
    ASSERT_TRUE(found->has_value());
    EXPECT_EQ(value, valueOf(found->value()));
    auto ingress =
        folly::coro::blockingWait(instance.components_[0]->find(key));
    ASSERT_TRUE(ingress.hasValue());
    ASSERT_TRUE(ingress->has_value());
    EXPECT_EQ(found->value()->getMemory(), ingress->value().data());
    auto lower = folly::coro::blockingWait(instance.components_[1]->find(key));
    ASSERT_TRUE(lower.hasValue());
    EXPECT_FALSE(lower->has_value());

    const std::string replacement = "the replacement is the current value";
    ASSERT_TRUE(setValue(cache, key, replacement).hasValue());
    EXPECT_EQ(value, valueOf(found->value()));
    auto current = folly::coro::blockingWait(cache.find(key));
    ASSERT_TRUE(current.hasValue());
    ASSERT_TRUE(current->has_value());
    EXPECT_EQ(replacement, valueOf(current->value()));
    auto removed = folly::coro::blockingWait(cache.remove(key));
    ASSERT_TRUE(removed.hasValue());
    EXPECT_TRUE(removed.value());
    EXPECT_EQ(replacement, valueOf(current->value()));
  }
  auto missing = folly::coro::blockingWait(cache.find(key));
  ASSERT_TRUE(missing.hasValue());
  EXPECT_FALSE(missing->has_value());
  EXPECT_TRUE(cache.shutdown().hasValue());
}

TEST(CacheFrameworkStressorTest, RamRamConcurrentMutationsPreserveValues) {
  constexpr size_t kThreads = 4;
  constexpr size_t kKeysPerThread = 8;
  constexpr size_t kRounds = 64;
  auto top = makeCacheConfig();
  top.cacheSizeMB = 16;
  top.allocSizes = {1024 * 1024};
  CacheConfig config{
      folly::dynamic::object("cacheFrameworkTransferThreads", 4)};
  config.cacheFrameworkComponents = {top, makeCacheConfig()};
  auto instance = createCacheFramework(config);
  auto& cache = *instance.cache_;
  const auto keyFor = [](size_t worker, size_t index) {
    return "key_" + std::to_string(worker) + "_" + std::to_string(index);
  };
  for (size_t worker = 0; worker < kThreads; ++worker) {
    for (size_t i = 0; i < kKeysPerThread; ++i) {
      ASSERT_TRUE(
          setValue(cache, keyFor(worker, i), "initial value").hasValue());
    }
  }

  {
    auto found = folly::coro::blockingWait(cache.find(keyFor(0, 0)));
    ASSERT_TRUE(found.hasValue());
    ASSERT_TRUE(found->has_value());
    EXPECT_EQ("initial value", valueOf(found->value()));
  }
  std::barrier<> start{static_cast<ptrdiff_t>(kThreads)};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (size_t worker = 0; worker < kThreads; ++worker) {
    workers.emplace_back([&, worker] {
      start.arrive_and_wait();
      for (size_t round = 0; round < kRounds; ++round) {
        const auto key = keyFor(worker, round % kKeysPerThread);
        const auto value = key + "_generation_" + std::to_string(round);
        ASSERT_TRUE(setValue(cache, key, value).hasValue());
        {
          auto found = folly::coro::blockingWait(cache.find(key));
          ASSERT_TRUE(found.hasValue());
          ASSERT_TRUE(found->has_value());
          EXPECT_EQ(value, valueOf(found->value()));
        }
        {
          const auto otherKey =
              keyFor((worker + 1) % kThreads, round % kKeysPerThread);
          auto snapshot = folly::coro::blockingWait(cache.find(otherKey));
          ASSERT_TRUE(snapshot.hasValue());
          if (snapshot->has_value()) {
            const auto observed = valueOf(snapshot->value());
            bool completeValue = observed == "initial value";
            for (size_t generation = round % kKeysPerThread;
                 generation < kRounds;
                 generation += kKeysPerThread) {
              completeValue |= observed == otherKey + "_generation_" +
                                               std::to_string(generation);
            }
            EXPECT_TRUE(completeValue) << observed;
          }
        }
        if (round % 4 == 0) {
          auto removed = folly::coro::blockingWait(cache.remove(key));
          ASSERT_TRUE(removed.hasValue());
          EXPECT_TRUE(removed.value());
          auto missing = folly::coro::blockingWait(cache.find(key));
          ASSERT_TRUE(missing.hasValue());
          EXPECT_FALSE(missing->has_value());
        }
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
  const auto lowerStats = instance.components_[1]->getStats();
  EXPECT_GT(lowerStats.insertOrReplace_.throughput_.successes_, 0);
  EXPECT_GT(lowerStats.find_.throughput_.hits_, 0);
  for (size_t worker = 0; worker < kThreads; ++worker) {
    for (size_t i = 0; i < kKeysPerThread; ++i) {
      const auto key = keyFor(worker, i);
      ASSERT_TRUE(folly::coro::blockingWait(cache.remove(key)).hasValue());
      auto missing = folly::coro::blockingWait(cache.find(key));
      ASSERT_TRUE(missing.hasValue());
      EXPECT_FALSE(missing->has_value());
    }
  }
  EXPECT_TRUE(cache.shutdown().hasValue());
}

TEST(CacheFrameworkStressorTest, PropagatesUnsupportedOperation) {
  auto stressor = std::make_unique<CacheFrameworkStressor>(
      makeCacheConfig(), makeDeterministicStressorConfig(),
      std::make_unique<DeterministicGenerator>(
          std::vector<OpType>{OpType::kUpdate}));
  Stressor& base = *stressor;

  base.start();
  EXPECT_THROW(base.finish(), std::runtime_error);
  EXPECT_EQ(1, base.aggregateThroughputStats().ops);
  EXPECT_THROW(base.finish(), std::runtime_error);
  stressor.reset();
}

TEST(CacheFrameworkStressorTest, JoinsAllWorkersBeforePropagatingFailure) {
  auto config = makeDeterministicStressorConfig();
  config.numThreads = 4;
  auto generator = std::make_unique<FailingGenerator>();
  auto* generatorPtr = generator.get();
  CacheFrameworkStressor stressor{makeCacheConfig(), config,
                                  std::move(generator)};

  stressor.start();
  try {
    stressor.finish();
    FAIL() << "Expected the generator failure";
  } catch (const std::runtime_error& error) {
    EXPECT_STREQ("generator failed", error.what());
  }
  EXPECT_EQ(config.numThreads, generatorPtr->finished());
  EXPECT_EQ(config.numThreads, stressor.aggregateThroughputStats().ops);
}

TEST(CacheFrameworkStressorTest, PropagatesCompletionFailure) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<FailingFinishGenerator>()};
  stressor.start();
  EXPECT_THROW(stressor.finish(), std::logic_error);
  EXPECT_EQ(4, stressor.aggregateThroughputStats().ops);
}

TEST(CacheFrameworkStressorTest, PreservesOperationFailureWhenCompletionFails) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<FailingFinishGenerator>(
                                      std::vector<OpType>{OpType::kUpdate})};
  stressor.start();
  EXPECT_THROW(stressor.finish(), std::runtime_error);
  EXPECT_EQ(1, stressor.aggregateThroughputStats().ops);
}

TEST(CacheFrameworkStressorTest, DestructionJoinsFailedWorkers) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<FailingGenerator>()};
  stressor.start();
}

TEST(CacheFrameworkStressorTest, RejectsVerificationWithNoHits) {
  auto config = makeDeterministicStressorConfig();
  config.numOps = 1;
  config.cacheFrameworkVerifyPayload = true;
  CacheFrameworkStressor stressor{makeCacheConfig(), config,
                                  std::make_unique<DeterministicGenerator>(
                                      std::vector<OpType>{OpType::kSet})};

  stressor.start();
  try {
    stressor.finish();
    FAIL() << "Expected zero verified hits to fail the workload";
  } catch (const std::runtime_error& error) {
    EXPECT_STREQ("No GET hits were available for payload verification",
                 error.what());
  }
  const auto stats = stressor.aggregateThroughputStats();
  EXPECT_EQ(1, stats.set);
  EXPECT_EQ(0, stats.setFailure);
}

TEST(CacheFrameworkStressorTest, RejectsMultiTierFlashBeforeConstruction) {
  auto ram = makeCacheConfig();
  CacheConfig flash;
  flash.allocator = "flash";
  CacheConfig config;
  config.cacheFrameworkComponents = {ram, flash};

  try {
    CacheFrameworkStressor stressor{config, makeDeterministicStressorConfig(),
                                    std::make_unique<DeterministicGenerator>()};
    FAIL() << "Expected multi-tier Flash to be rejected";
  } catch (const std::invalid_argument& error) {
    EXPECT_STREQ("Multi-tier cache_framework workloads require RAM components",
                 error.what());
  }
}

TEST(CacheFrameworkStressorTest, FailingInstanceDoesNotAbortOtherRunner) {
  auto config = makeDeterministicStressorConfig();
  Runner failed{0, std::make_unique<CacheFrameworkStressor>(
                       makeCacheConfig(), config,
                       std::make_unique<FailingFinishGenerator>())};
  Runner healthy{1, std::make_unique<CacheFrameworkStressor>(
                        makeCacheConfig(), config,
                        std::make_unique<DeterministicGenerator>())};
  bool failedResult = true;
  bool healthyResult = false;
  std::jthread failedThread{
      [&] { failedResult = failed.run(std::chrono::seconds{0}, ""); }};
  std::jthread healthyThread{
      [&] { healthyResult = healthy.run(std::chrono::seconds{0}, ""); }};
  failedThread.join();
  healthyThread.join();

  EXPECT_FALSE(failedResult);
  EXPECT_EQ(nullptr, failed.getCacheStats());
  EXPECT_TRUE(healthyResult);
  EXPECT_NE(nullptr, healthy.getCacheStats());
  EXPECT_EQ(4, healthy.getThroughputStats().ops);
}

TEST(CacheFrameworkStressorTest, ReportsProgressWhileWorkersRun) {
  auto config = makeWorkloadStressorConfig();
  config.numOps = 10000;
  config.numThreads = 4;
  auto& distribution = config.poolDistributions.front();
  distribution.getRatio = 0.5;
  distribution.setRatio = 0.5;
  auto stressor = Stressor::makeStressor(makeCacheConfig(), config);
  ProgressTracker progress{0, *stressor, ""};

  stressor->start();
  ASSERT_TRUE(progress.start(std::chrono::milliseconds{10}));
  stressor->finish();
  ASSERT_TRUE(progress.stop());

  EXPECT_GT(progress.getRunCount(), 0);
  const auto stats = stressor->aggregateThroughputStats();
  EXPECT_EQ(config.numThreads * config.numOps, stats.ops);
  EXPECT_EQ(stats.ops, stats.set + stats.get);
  EXPECT_GT(stats.get, stats.getMiss);
  EXPECT_GT(stats.set, stats.setFailure);
}

TEST(CacheFrameworkStressorTest, PreservesPopulatedStringsThatFit) {
  CacheFrameworkStressor stressor{makeCacheConfig(),
                                  makeDeterministicStressorConfig(),
                                  std::make_unique<DeterministicGenerator>()};
  auto instance = createCacheFramework(makeCacheConfig());
  struct TestCase {
    std::string value;
    uint32_t capacity;
    std::string expected;
  };
  const std::vector<TestCase> cases = {
      {"hello", 64, "hello"}, {"h", 64, "h"},     {"hello", 6, "hello"},
      {"hello", 5, "hell"},   {"hello", 3, "he"}, {"hello", 1, ""},
  };
  for (const auto& test : cases) {
    SCOPED_TRACE(::testing::Message()
                 << "value=" << test.value << ", capacity=" << test.capacity);
    auto allocated = folly::coro::blockingWait(
        instance.cache_->allocate("payload", test.capacity, 0, 0));
    ASSERT_TRUE(allocated.hasValue());
    auto handle = std::move(allocated).value();
    ASSERT_EQ(test.capacity, handle->getMemorySize());
    std::memset(handle->getMemory(), '?', test.capacity);
    CacheFrameworkStressorTestPeer::populateItem(stressor, handle, test.value);
    ASSERT_TRUE(folly::coro::blockingWait(
                    instance.cache_->insertOrReplace(std::move(handle)))
                    .hasValue());

    auto found = folly::coro::blockingWait(instance.cache_->find("payload"));
    ASSERT_TRUE(found.hasValue());
    ASSERT_TRUE(found->has_value());
    const auto& item = found->value();
    EXPECT_EQ(test.capacity, item->getMemorySize());
    EXPECT_EQ(test.expected + '\0',
              std::string(static_cast<const char*>(item->getMemory()),
                          test.expected.size() + 1));
  }
}

} // namespace
} // namespace facebook::cachelib::cachebench
