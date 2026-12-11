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

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <sstream>
#include <string>
#include <vector>

#include "cachelib/cachebench/util/OpLatency.h"

namespace facebook::cachelib::cachebench {
namespace {

using std::chrono::nanoseconds;

TEST(LatencyHistogramTest, BucketsHoldTheirValuesWithinOneSixteenth) {
  for (const uint64_t ns :
       std::vector<uint64_t>{0, 1, 15, 16, 17, 31, 32, 33, 1000, 65535, 65536,
                             123456789, (uint64_t{1} << 40) - 1}) {
    const auto bucket = LatencyHistogram::bucketOf(ns);
    const auto low = LatencyHistogram::lowerBound(bucket);
    const auto high = LatencyHistogram::upperBound(bucket);
    EXPECT_LE(low, ns) << ns;
    EXPECT_LT(ns, high) << ns;
    EXPECT_LE(high - low, std::max<uint64_t>(1, low / 16)) << ns;
  }
}

TEST(LatencyHistogramTest, BucketsAreContiguousAndHugeValuesShareTheLast) {
  for (size_t bucket = 0; bucket + 1 < LatencyHistogram::kNumBuckets;
       ++bucket) {
    EXPECT_EQ(bucket,
              LatencyHistogram::bucketOf(LatencyHistogram::lowerBound(bucket)));
    EXPECT_LT(LatencyHistogram::lowerBound(bucket),
              LatencyHistogram::lowerBound(bucket + 1));
  }
  EXPECT_EQ(LatencyHistogram::kNumBuckets - 1,
            LatencyHistogram::bucketOf(uint64_t{1} << 50));
}

TEST(LatencyHistogramTest, PercentilesAreWithinBucketResolution) {
  LatencyHistogram histogram;
  for (uint64_t ns = 1; ns <= 100000; ++ns) {
    histogram.add(ns);
  }

  EXPECT_EQ(100000, histogram.samples);
  EXPECT_EQ(100000, histogram.maxNs);
  for (const double percentile : {50.0, 90.0, 99.0, 99.9}) {
    const double expected = percentile * 1000;
    EXPECT_NEAR(expected, histogram.percentileNs(percentile), expected / 16)
        << percentile;
  }
  EXPECT_EQ(100000, histogram.percentileNs(100));
  EXPECT_EQ(0, LatencyHistogram{}.percentileNs(99));
}

TEST(OpLatencyRecorderTest, SamplesEveryNthOperation) {
  OpLatencyRecorder everyThird{3};
  std::vector<bool> sampled;
  for (int i = 0; i < 6; ++i) {
    sampled.push_back(everyThird.shouldSample());
  }
  EXPECT_EQ((std::vector<bool>{false, false, true, false, false, true}),
            sampled);

  OpLatencyRecorder disabled{0};
  EXPECT_FALSE(disabled.shouldSample());
}

TEST(OpLatencyRecorderTest, GroupsLoneOperationsAndIgnoresOthers) {
  OpLatencyRecorder recorder{1};
  recorder.record(OpType::kLoneGet, nanoseconds{10});
  recorder.record(OpType::kLoneSet, nanoseconds{20});
  recorder.record(OpType::kUpdate, nanoseconds{30});
  recorder.record(OpType::kAddChained, nanoseconds{40});

  OpLatencySnapshot snapshot;
  recorder.addTo(snapshot);
  EXPECT_EQ(1, snapshot[LatencyOp::kGet].samples);
  EXPECT_EQ(1, snapshot[LatencyOp::kSet].samples);
  EXPECT_EQ(0, snapshot[LatencyOp::kDel].samples);
}

TEST(OpLatencyRecorderTest, SnapshotDifferenceCoversOnlyTheInterval) {
  OpLatencyRecorder recorder{1};
  recorder.record(OpType::kGet, nanoseconds{100});
  OpLatencySnapshot first{.sampleRate = 1};
  recorder.addTo(first);
  recorder.record(OpType::kGet, nanoseconds{5000});
  recorder.record(OpType::kDel, nanoseconds{700});
  OpLatencySnapshot second{.sampleRate = 1};
  recorder.addTo(second);

  second -= first;

  EXPECT_EQ(1, second[LatencyOp::kGet].samples);
  EXPECT_EQ(5000, second[LatencyOp::kGet].sumNs);
  EXPECT_NEAR(5000, second[LatencyOp::kGet].percentileNs(50), 5000 / 16);
  EXPECT_EQ(0, second[LatencyOp::kSet].samples);
  EXPECT_EQ(1, second[LatencyOp::kDel].samples);
}

TEST(OpLatencySnapshotTest, RendersPercentilesHistogramsAndCounters) {
  OpLatencyRecorder recorder{1};
  recorder.record(OpType::kGet, nanoseconds{1024});
  OpLatencySnapshot snapshot{.sampleRate = 64};
  recorder.addTo(snapshot);

  std::ostringstream out;
  snapshot.render(out, "== Latency ==");
  const auto text = out.str();
  EXPECT_NE(std::string::npos, text.find("== Latency == (1 in 64 ops, ns)\n"));
  EXPECT_NE(std::string::npos, text.find("latency_hist get 1024:1\n"));
  EXPECT_NE(std::string::npos, text.find("latency_hist set\n"));

  folly::UserCounters counters;
  snapshot.render(counters);
  EXPECT_EQ(1, counters.at("get_latency_samples"));
  EXPECT_EQ(1024, counters.at("get_latency_p99_ns"));
  EXPECT_EQ(0, counters.at("del_latency_samples"));
}

} // namespace
} // namespace facebook::cachelib::cachebench
