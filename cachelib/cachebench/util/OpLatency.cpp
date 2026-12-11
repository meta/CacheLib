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

#include "cachelib/cachebench/util/OpLatency.h"

#include <fmt/core.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

namespace facebook::cachelib::cachebench {

namespace {

constexpr std::array<double, 5> kRenderedPercentiles{50, 90, 99, 99.9, 99.99};

void bump(std::atomic<uint64_t>& counter, uint64_t delta) noexcept {
  counter.store(counter.load(std::memory_order_relaxed) + delta,
                std::memory_order_relaxed);
}

} // namespace

std::optional<LatencyOp> toLatencyOp(OpType op) noexcept {
  switch (op) {
  case OpType::kGet:
  case OpType::kLoneGet:
    return LatencyOp::kGet;
  case OpType::kSet:
  case OpType::kLoneSet:
    return LatencyOp::kSet;
  case OpType::kDel:
    return LatencyOp::kDel;
  default:
    return std::nullopt;
  }
}

std::string_view latencyOpName(LatencyOp op) noexcept {
  switch (op) {
  case LatencyOp::kGet:
    return "get";
  case LatencyOp::kSet:
    return "set";
  case LatencyOp::kDel:
    return "del";
  }
  return "unknown";
}

size_t LatencyHistogram::bucketOf(uint64_t ns) noexcept {
  if (ns < kSubBuckets) {
    return static_cast<size_t>(ns);
  }
  const size_t exponent = std::bit_width(ns) - 1;
  if (exponent >= kMaxExponent) {
    return kNumBuckets - 1;
  }
  const size_t subBucket =
      static_cast<size_t>(ns >> (exponent - kSubBucketBits)) - kSubBuckets;
  return (exponent - kSubBucketBits + 1) * kSubBuckets + subBucket;
}

uint64_t LatencyHistogram::lowerBound(size_t bucket) noexcept {
  if (bucket < kSubBuckets) {
    return bucket;
  }
  if (bucket >= kNumBuckets - 1) {
    return uint64_t{1} << kMaxExponent;
  }
  const size_t exponent = bucket / kSubBuckets + kSubBucketBits - 1;
  const uint64_t subBucket = bucket % kSubBuckets;
  return (kSubBuckets + subBucket) << (exponent - kSubBucketBits);
}

uint64_t LatencyHistogram::upperBound(size_t bucket) noexcept {
  return bucket >= kNumBuckets - 1 ? std::numeric_limits<uint64_t>::max()
                                   : lowerBound(bucket + 1);
}

void LatencyHistogram::add(uint64_t ns) noexcept {
  ++counts[bucketOf(ns)];
  ++samples;
  sumNs += ns;
  maxNs = std::max(maxNs, ns);
}

LatencyHistogram& LatencyHistogram::operator+=(
    const LatencyHistogram& other) noexcept {
  for (size_t i = 0; i < kNumBuckets; ++i) {
    counts[i] += other.counts[i];
  }
  samples += other.samples;
  sumNs += other.sumNs;
  maxNs = std::max(maxNs, other.maxNs);
  return *this;
}

LatencyHistogram& LatencyHistogram::operator-=(
    const LatencyHistogram& earlier) noexcept {
  std::optional<size_t> highest;
  for (size_t i = 0; i < kNumBuckets; ++i) {
    counts[i] -= std::min(counts[i], earlier.counts[i]);
    if (counts[i] != 0) {
      highest = i;
    }
  }
  samples -= std::min(samples, earlier.samples);
  sumNs -= std::min(sumNs, earlier.sumNs);
  maxNs = highest ? std::min(maxNs, upperBound(*highest) - 1) : 0;
  return *this;
}

uint64_t LatencyHistogram::percentileNs(double percentile) const noexcept {
  if (samples == 0) {
    return 0;
  }
  const auto rank = std::clamp<uint64_t>(
      static_cast<uint64_t>(std::ceil(percentile / 100 * samples)), 1, samples);
  uint64_t seen = 0;
  for (size_t i = 0; i < kNumBuckets; ++i) {
    seen += counts[i];
    if (seen >= rank) {
      if (i == kNumBuckets - 1) {
        return maxNs;
      }
      const uint64_t low = lowerBound(i);
      const uint64_t middle = low + (upperBound(i) - low) / 2;
      return std::min(middle, maxNs);
    }
  }
  return maxNs;
}

OpLatencySnapshot& OpLatencySnapshot::operator-=(
    const OpLatencySnapshot& earlier) noexcept {
  for (size_t i = 0; i < kNumLatencyOps; ++i) {
    ops[i] -= earlier.ops[i];
  }
  return *this;
}

void OpLatencySnapshot::render(std::ostream& out,
                               std::string_view title) const {
  out << fmt::format("{} (1 in {} ops, ns)\n", title, sampleRate);
  for (size_t i = 0; i < kNumLatencyOps; ++i) {
    const auto& histogram = ops[i];
    out << fmt::format(
        "{:<4}: samples={:>10} mean={:>9} p50={:>9} p90={:>9} p99={:>9} "
        "p999={:>9} p9999={:>9} max={:>9}\n",
        latencyOpName(static_cast<LatencyOp>(i)), histogram.samples,
        histogram.samples == 0 ? 0 : histogram.sumNs / histogram.samples,
        histogram.percentileNs(kRenderedPercentiles[0]),
        histogram.percentileNs(kRenderedPercentiles[1]),
        histogram.percentileNs(kRenderedPercentiles[2]),
        histogram.percentileNs(kRenderedPercentiles[3]),
        histogram.percentileNs(kRenderedPercentiles[4]), histogram.maxNs);
  }
  for (size_t i = 0; i < kNumLatencyOps; ++i) {
    out << "latency_hist " << latencyOpName(static_cast<LatencyOp>(i));
    for (size_t bucket = 0; bucket < LatencyHistogram::kNumBuckets; ++bucket) {
      if (const auto count = ops[i].counts[bucket]) {
        out << fmt::format(" {}:{}", LatencyHistogram::lowerBound(bucket),
                           count);
      }
    }
    out << '\n';
  }
}

void OpLatencySnapshot::render(folly::UserCounters& counters) const {
  for (size_t i = 0; i < kNumLatencyOps; ++i) {
    const auto name = latencyOpName(static_cast<LatencyOp>(i));
    const auto& histogram = ops[i];
    counters[fmt::format("{}_latency_samples", name)] =
        static_cast<int64_t>(histogram.samples);
    counters[fmt::format("{}_latency_p50_ns", name)] =
        static_cast<int64_t>(histogram.percentileNs(50));
    counters[fmt::format("{}_latency_p99_ns", name)] =
        static_cast<int64_t>(histogram.percentileNs(99));
    counters[fmt::format("{}_latency_p999_ns", name)] =
        static_cast<int64_t>(histogram.percentileNs(99.9));
  }
}

void OpLatencyRecorder::record(OpType op,
                               std::chrono::nanoseconds latency) noexcept {
  const auto latencyOp = toLatencyOp(op);
  if (!latencyOp) {
    return;
  }
  const auto ns = static_cast<uint64_t>(std::max<int64_t>(latency.count(), 0));
  auto& counts = counts_[static_cast<size_t>(*latencyOp)];
  bump(counts.buckets[LatencyHistogram::bucketOf(ns)], 1);
  bump(counts.samples, 1);
  bump(counts.sumNs, ns);
  if (ns > counts.maxNs.load(std::memory_order_relaxed)) {
    counts.maxNs.store(ns, std::memory_order_relaxed);
  }
}

void OpLatencyRecorder::addTo(OpLatencySnapshot& snapshot) const noexcept {
  for (size_t i = 0; i < kNumLatencyOps; ++i) {
    const auto& counts = counts_[i];
    auto& histogram = snapshot.ops[i];
    for (size_t bucket = 0; bucket < LatencyHistogram::kNumBuckets; ++bucket) {
      histogram.counts[bucket] +=
          counts.buckets[bucket].load(std::memory_order_relaxed);
    }
    histogram.samples += counts.samples.load(std::memory_order_relaxed);
    histogram.sumNs += counts.sumNs.load(std::memory_order_relaxed);
    histogram.maxNs =
        std::max(histogram.maxNs, counts.maxNs.load(std::memory_order_relaxed));
  }
}

} // namespace facebook::cachelib::cachebench
