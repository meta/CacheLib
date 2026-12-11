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

#include <folly/Benchmark.h>
#include <folly/lang/Align.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <string_view>

#include "cachelib/cachebench/util/Request.h"

namespace facebook::cachelib::cachebench {

// Operations whose end-to-end latency the stressors sample.
enum class LatencyOp : uint8_t { kGet = 0, kSet, kDel };
inline constexpr size_t kNumLatencyOps = 3;

// GET and lone GET count as GET, SET and lone SET as SET. Other operations are
// not sampled.
std::optional<LatencyOp> toLatencyOp(OpType op) noexcept;

std::string_view latencyOpName(LatencyOp op) noexcept;

// Log-linear histogram of latencies in nanoseconds. Values below 16 ns have
// exact buckets. Above that, each power of two is split into 16 buckets, so a
// bucket is at most 1/16 as wide as its lower bound. Values of 2^40 ns (about
// 18 minutes) and above share the last bucket.
struct LatencyHistogram {
  static constexpr size_t kSubBucketBits = 4;
  static constexpr size_t kSubBuckets = size_t{1} << kSubBucketBits;
  static constexpr size_t kMaxExponent = 40;
  static constexpr size_t kNumBuckets =
      (kMaxExponent - kSubBucketBits + 1) * kSubBuckets + 1;

  static size_t bucketOf(uint64_t ns) noexcept;
  static uint64_t lowerBound(size_t bucket) noexcept;
  // Exclusive; the last bucket has no upper bound.
  static uint64_t upperBound(size_t bucket) noexcept;

  void add(uint64_t ns) noexcept;
  LatencyHistogram& operator+=(const LatencyHistogram& other) noexcept;
  // Removes an earlier snapshot of the same samples. maxNs becomes an upper
  // bound for the remaining samples rather than their exact maximum.
  LatencyHistogram& operator-=(const LatencyHistogram& earlier) noexcept;

  // The middle of the bucket holding the sample at this percentile, capped at
  // maxNs. Zero without samples.
  uint64_t percentileNs(double percentile) const noexcept;

  std::array<uint64_t, kNumBuckets> counts{};
  uint64_t samples{0};
  uint64_t sumNs{0};
  uint64_t maxNs{0};
};

struct OpLatencySnapshot {
  OpLatencySnapshot& operator-=(const OpLatencySnapshot& earlier) noexcept;

  const LatencyHistogram& operator[](LatencyOp op) const noexcept {
    return ops[static_cast<size_t>(op)];
  }

  // Percentiles per operation, then one `latency_hist <op>` line per
  // operation listing `<bucket lower bound ns>:<count>` for non-empty buckets.
  void render(std::ostream& out, std::string_view title) const;
  void render(folly::UserCounters& counters) const;

  uint64_t sampleRate{0};
  std::array<LatencyHistogram, kNumLatencyOps> ops{};
};

// Times one in every sampleRate operations of a single worker. Only that
// worker calls shouldSample() and record(); addTo() may run concurrently from
// any thread.
class alignas(folly::hardware_destructive_interference_size) OpLatencyRecorder {
 public:
  explicit OpLatencyRecorder(uint64_t sampleRate) noexcept
      : sampleRate_{sampleRate}, untilSample_{sampleRate} {}

  bool shouldSample() noexcept {
    if (sampleRate_ == 0 || --untilSample_ != 0) {
      return false;
    }
    untilSample_ = sampleRate_;
    return true;
  }

  void record(OpType op, std::chrono::nanoseconds latency) noexcept;

  void addTo(OpLatencySnapshot& snapshot) const noexcept;

 private:
  struct Counts {
    std::array<std::atomic<uint64_t>, LatencyHistogram::kNumBuckets> buckets{};
    std::atomic<uint64_t> samples{0};
    std::atomic<uint64_t> sumNs{0};
    std::atomic<uint64_t> maxNs{0};
  };

  const uint64_t sampleRate_;
  uint64_t untilSample_;
  std::array<Counts, kNumLatencyOps> counts_;
};

} // namespace facebook::cachelib::cachebench
