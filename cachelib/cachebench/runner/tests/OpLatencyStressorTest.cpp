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

#include <string>

#include "cachelib/cachebench/runner/Stressor.h"
#include "cachelib/cachebench/util/CacheConfig.h"
#include "cachelib/cachebench/util/Config.h"

namespace facebook::cachelib::cachebench {
namespace {

struct StressorKind {
  std::string name;
  std::string allocator;
};

CacheConfig makeCacheConfig(const StressorKind& kind) {
  return CacheConfig{folly::dynamic::object("allocator", kind.allocator)(
      "cacheSizeMB", 64)("htBucketPower", 12)("htLockPower", 8)(
      "allocSizes", folly::dynamic::array(256))};
}

StressorConfig makeStressorConfig(const StressorKind& kind,
                                  uint64_t sampleRate) {
  return StressorConfig{folly::dynamic::object("name", kind.name)(
      "numOps", 500)("numThreads", 2)("numKeys", 100)(
      "keySizeRange", folly::dynamic::array(8, 16))("keySizeRangeProbability",
                                                    folly::dynamic::array(1.0))(
      "valSizeRange", folly::dynamic::array(64, 65))(
      "valSizeRangeProbability", folly::dynamic::array(1.0))("getRatio", 0.6)(
      "setRatio", 0.3)("delRatio", 0.1)("opLatencySampleRate", sampleRate)};
}

const StressorKind kNative{"", "LRU"};
const StressorKind kComponent{"cache_component", "RAM"};
const StressorKind kFramework{"cache_framework", "RAM"};

void expectEveryOperationTimed(const StressorKind& kind) {
  auto stressor = Stressor::makeStressor(makeCacheConfig(kind),
                                         makeStressorConfig(kind, 1));

  stressor->start();
  stressor->finish();

  const auto ops = stressor->aggregateThroughputStats();
  const auto latency = stressor->getOpLatency();
  ASSERT_TRUE(latency.has_value());
  EXPECT_EQ(1, latency->sampleRate);
  EXPECT_GT(ops.get, 0);
  EXPECT_EQ(ops.get, (*latency)[LatencyOp::kGet].samples);
  EXPECT_EQ(ops.set, (*latency)[LatencyOp::kSet].samples);
  EXPECT_EQ(ops.del, (*latency)[LatencyOp::kDel].samples);
}

TEST(OpLatencyStressorTest, NativeStressorTimesEveryGetSetAndDelete) {
  expectEveryOperationTimed(kNative);
}

TEST(OpLatencyStressorTest, ComponentStressorTimesEveryGetSetAndDelete) {
  expectEveryOperationTimed(kComponent);
}

TEST(OpLatencyStressorTest, FrameworkStressorTimesEveryGetSetAndDelete) {
  expectEveryOperationTimed(kFramework);
}

TEST(OpLatencyStressorTest, ReportsNoLatencyWhenSamplingIsOff) {
  for (const auto& kind : {kNative, kComponent, kFramework}) {
    const auto stressor = Stressor::makeStressor(makeCacheConfig(kind),
                                                 makeStressorConfig(kind, 0));
    EXPECT_FALSE(stressor->getOpLatency().has_value()) << kind.name;
  }
}

} // namespace
} // namespace facebook::cachelib::cachebench
