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

#include <folly/json/dynamic.h>
#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "cachelib/cachebench/cache/CacheStats.h"
#include "cachelib/cachebench/cache/SyncKVCache.h"
#include "cachelib/cachebench/runner/SyncKVStressor.h"

namespace facebook::cachelib::cachebench {
namespace {

struct Step {
  OpType op;
  std::string key;
  size_t valueSize;
};

// Replays a fixed list of requests.
class ScriptedGenerator : public GeneratorBase {
 public:
  explicit ScriptedGenerator(const std::vector<Step>& script) {
    keys_.reserve(script.size());
    sizes_.reserve(script.size());
    requests_.reserve(script.size());
    for (const auto& step : script) {
      keys_.push_back(step.key);
      sizes_.push_back({step.valueSize});
      requests_.emplace_back(
          keys_.back(), sizes_.back().begin(), sizes_.back().end(), step.op);
    }
  }

  const Request& getReq(uint8_t,
                        std::mt19937_64&,
                        std::optional<uint64_t>) override {
    return requests_.at(nextReq_++);
  }

  const std::vector<std::string>& getAllKeys() const override { return keys_; }

 private:
  std::vector<std::string> keys_;
  std::vector<std::vector<size_t>> sizes_;
  std::vector<Request> requests_;
  size_t nextReq_{0};
};

enum class Fault {
  kNone,
  kFlipLastBit,
  kTruncateTo4Bytes,
  kThrow,
};

// Returns the last value set under any key, with a fault on every get.
class FaultyCache : public SyncKVCache {
 public:
  explicit FaultyCache(Fault fault) : fault_{fault} {}

  bool get(std::string_view,
           folly::FunctionRef<void(const folly::IOBuf&)> onHit) override {
    if (!value_) {
      return false;
    }
    std::string value = *value_;
    switch (fault_) {
    case Fault::kNone:
      break;
    case Fault::kFlipLastBit:
      value.back() ^= 1;
      break;
    case Fault::kTruncateTo4Bytes:
      value.resize(4);
      break;
    case Fault::kThrow:
      throw std::runtime_error("FaultyCache failed a get");
    }
    onHit(folly::IOBuf{folly::IOBuf::WRAP_BUFFER, value.data(), value.size()});
    return true;
  }

  bool set(std::string_view,
           folly::ByteRange value,
           uint32_t,
           PoolId) override {
    value_ =
        std::string{reinterpret_cast<const char*>(value.data()), value.size()};
    return true;
  }

  bool remove(std::string_view) override { return false; }

  std::map<std::string, double> getCounters() const override { return {}; }

 private:
  Fault fault_;
  std::optional<std::string> value_;
};

constexpr std::string_view kFaultyCache = "faulty_for_stressor_test";

CacheConfig makeCacheConfig() {
  CacheConfig config;
  // Enough for one slab per allocation class.
  config.cacheSizeMB = 128;
  return config;
}

StressorConfig makeScriptedStressorConfig(uint64_t numOps) {
  StressorConfig config;
  config.name = "sync_kv";
  config.numOps = numOps;
  config.numThreads = 1;
  config.checkValues = true;
  return config;
}

// Runs script against a FaultyCache and returns the stressor's stats.
std::unique_ptr<StatsBase> runWithFault(
    Fault fault,
    const std::vector<Step>& script,
    StressorConfig stressorConfig = makeScriptedStressorConfig(0)) {
  // Registered once, so the tests can repeat in one process.
  [[maybe_unused]] static const bool registered = [] {
    registerSyncKVCacheFactory(
        std::string{kFaultyCache}, [](const CacheConfig& config) {
          return std::make_unique<FaultyCache>(
              static_cast<Fault>(config.customConfigJson["fault"].asInt()));
        });
    return true;
  }();
  auto cacheConfig = makeCacheConfig();
  cacheConfig.allocator = kFaultyCache;
  cacheConfig.customConfigJson =
      folly::dynamic::object("fault", static_cast<int>(fault));
  stressorConfig.numOps = script.size();
  SyncKVStressor stressor{cacheConfig, stressorConfig,
                          std::make_unique<ScriptedGenerator>(script)};
  stressor.start();
  stressor.finish();
  return stressor.getCacheStats();
}

TEST(SyncKVStressorTest, RunsScriptedWorkloadAgainstInProcessCache) {
  // The last set is larger than one allocation, so it is stored chained.
  const std::vector<Step> script{
      {OpType::kSet, "alpha", 100},
      {OpType::kGet, "alpha", 100},
      {OpType::kDel, "alpha", 100},
      {OpType::kGet, "alpha", 100},
      {OpType::kSet, "alpha", 3 * 1024 * 1024},
      {OpType::kGet, "alpha", 3 * 1024 * 1024},
  };
  SyncKVStressor stressor{makeCacheConfig(),
                          makeScriptedStressorConfig(script.size()),
                          std::make_unique<ScriptedGenerator>(script)};

  stressor.start();
  stressor.finish();

  const auto throughput = stressor.aggregateThroughputStats();
  EXPECT_EQ(6, throughput.ops);
  EXPECT_EQ(2, throughput.set);
  EXPECT_EQ(0, throughput.setFailure);
  EXPECT_EQ(3, throughput.get);
  EXPECT_EQ(1, throughput.getMiss);
  EXPECT_EQ(1, throughput.del);
  EXPECT_EQ(0, throughput.delNotFound);

  const auto stats = stressor.getCacheStats();
  EXPECT_EQ(0, stats->as<SyncKVStats>().valueMismatches);
  std::ostringstream out;
  EXPECT_TRUE(stats->renderIsTestPassed(out));
}

TEST(SyncKVStressorTest, FailsSetWhenKeyDoesNotFitLargestAllocation) {
  auto cacheConfig = makeCacheConfig();
  cacheConfig.allocSizes = {64, 128};
  const std::vector<Step> script{{OpType::kSet, std::string(200, 'k'), 100}};
  SyncKVStressor stressor{cacheConfig,
                          makeScriptedStressorConfig(script.size()),
                          std::make_unique<ScriptedGenerator>(script)};

  stressor.start();
  stressor.finish();

  EXPECT_EQ(1, stressor.aggregateThroughputStats().setFailure);
}

TEST(SyncKVStressorTest, FailsTestWhenValueIsCorrupted) {
  const auto stats = runWithFault(
      Fault::kFlipLastBit,
      {{OpType::kSet, "alpha", 100}, {OpType::kGet, "alpha", 100}});

  EXPECT_EQ(1, stats->as<SyncKVStats>().valueMismatches);
  std::ostringstream out;
  EXPECT_FALSE(stats->renderIsTestPassed(out));
}

TEST(SyncKVStressorTest, FailsTestWhenValueIsCutShort) {
  const auto stats = runWithFault(
      Fault::kTruncateTo4Bytes,
      {{OpType::kSet, "alpha", 100}, {OpType::kGet, "alpha", 100}});

  EXPECT_EQ(1, stats->as<SyncKVStats>().valueMismatches);
}

TEST(SyncKVStressorTest, FailsTestWhenValueBelongsToAnotherKey) {
  const auto stats = runWithFault(Fault::kNone,
                                  {{OpType::kSet, "alpha", 100},
                                   {OpType::kSet, "beta", 100},
                                   {OpType::kGet, "alpha", 100}});

  EXPECT_EQ(1, stats->as<SyncKVStats>().valueMismatches);
}

// With onlySetIfMiss, the second set first reads the key to see whether it
// exists. That read must be checked like any other.
TEST(SyncKVStressorTest, ChecksValueReadBeforeOnlySetIfMiss) {
  auto config = makeScriptedStressorConfig(0);
  config.onlySetIfMiss = true;
  const auto stats =
      runWithFault(Fault::kFlipLastBit,
                   {{OpType::kSet, "alpha", 100}, {OpType::kSet, "alpha", 100}},
                   config);

  EXPECT_EQ(1, stats->as<SyncKVStats>().valueMismatches);
  EXPECT_EQ(0, stats->as<SyncKVStats>().gets);
}

TEST(SyncKVStressorTest, FailsTestWhenCacheThrows) {
  const auto stats = runWithFault(
      Fault::kThrow,
      {{OpType::kSet, "alpha", 100}, {OpType::kGet, "alpha", 100}});

  EXPECT_EQ(1, stats->as<SyncKVStats>().exceptions);
  std::ostringstream out;
  EXPECT_FALSE(stats->renderIsTestPassed(out));
}

TEST(SyncKVStressorTest, RejectsUpdateAndCouldExistOperations) {
  DistributionConfig updates;
  updates.updateRatio = 0.1;
  DistributionConfig couldExists;
  couldExists.couldExistRatio = 0.1;

  for (const auto& distribution : {updates, couldExists}) {
    auto config = makeScriptedStressorConfig(1);
    config.poolDistributions = {distribution};
    EXPECT_THROW((SyncKVStressor{
                     makeCacheConfig(), config,
                     std::make_unique<ScriptedGenerator>(std::vector<Step>{})}),
                 std::invalid_argument);
  }
}

TEST(SyncKVStatsTest,
     ProgressHitRatioIsZeroWhenSnapshotSeesMoreMissesThanGets) {
  SyncKVStats prev;
  prev.gets = 10;
  SyncKVStats curr;
  curr.gets = 11;
  curr.getMisses = 3;

  EXPECT_EQ(0.0, curr.getHitRatios(prev).at("overall"));
}

} // namespace
} // namespace facebook::cachelib::cachebench
