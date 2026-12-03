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

#include <fmt/core.h>
#include <folly/Benchmark.h>
#include <folly/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>

#include <cstdint>
#include <cstring>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"
#include "cachelib/navy/common/Buffer.h"

namespace facebook::cachelib::interface {
namespace {

constexpr auto kKey = "clone_benchmark";

ReadHandle makeSource(CacheComponent& component, uint32_t bytes) {
  auto allocated = folly::coro::blockingWait(
      component.allocate(kKey, bytes, util::getCurrentTimeSec(), 0));
  XCHECK(allocated.hasValue());
  auto descriptor = std::move(allocated).value();
  std::memset(descriptor.mutableData(), 'v', bytes);
  XCHECK(folly::coro::blockingWait(
             component.insert(std::move(descriptor).release()))
             .hasValue());
  auto found = folly::coro::blockingWait(component.find(kKey));
  XCHECK(found.hasValue() && found.value());
  return std::move(*found.value()).release();
}

BENCHMARK(RAMClone, iters) {
  folly::BenchmarkSuspender suspender;
  test::RAMCacheFactory factory;
  auto component = factory.create();
  {
    const auto source = makeSource(*component, 256);
    XCHECK(source.clone().hasValue());
    suspender.dismissing([&] {
      for (size_t i = 0; i < iters; ++i) {
        auto clone = source.clone();
        folly::doNotOptimizeAway(clone);
      }
    });
  }
  XCHECK(component->shutdown().hasValue());
}

BENCHMARK(NativeRAMClone, iters) {
  folly::BenchmarkSuspender suspender;
  test::RAMCacheFactory factory;
  auto component = factory.create();
  {
    const auto source = makeSource(*component, 256);
    const auto native =
        static_cast<RAMCacheComponent&>(*component).get().peek(kKey);
    XCHECK(native);
    suspender.dismissing([&] {
      for (size_t i = 0; i < iters; ++i) {
        auto clone = native.clone();
        folly::doNotOptimizeAway(clone);
      }
    });
  }
  XCHECK(component->shutdown().hasValue());
}

void FlashClone(size_t iters, uint32_t bytes) {
  folly::BenchmarkSuspender suspender;
  test::FlashCacheFactory factory;
  auto component = factory.create();
  {
    const auto source = makeSource(*component, bytes);
    XCHECK(source.clone().hasValue());
    suspender.dismissing([&] {
      for (size_t i = 0; i < iters; ++i) {
        auto clone = source.clone();
        folly::doNotOptimizeAway(clone);
      }
    });
  }
  XCHECK(component->shutdown().hasValue());
}

void NativeBufferCopy(size_t iters, uint32_t bytes) {
  folly::BenchmarkSuspender suspender;
  test::FlashCacheFactory factory;
  auto component = factory.create();
  {
    const auto source = makeSource(*component, bytes);
    navy::Buffer buffer(source->getTotalSize());
    std::memset(buffer.data(), 'v', buffer.size());
    suspender.dismissing([&] {
      for (size_t i = 0; i < iters; ++i) {
        auto copy = buffer.copy();
        folly::doNotOptimizeAway(copy);
      }
    });
  }
  XCHECK(component->shutdown().hasValue());
}

void printCloneSizes() {
  test::FlashCacheFactory factory;
  auto component = factory.create();
  for (uint32_t bytes : {64u, 4096u, 8192u}) {
    {
      const auto source = makeSource(*component, bytes);
      fmt::print("Flash value_bytes={} copied_bytes={}\n", bytes,
                 source->getTotalSize());
    }
    XCHECK(folly::coro::blockingWait(component->remove(kKey)).hasValue());
  }
  XCHECK(component->shutdown().hasValue());
}

BENCHMARK_PARAM(FlashClone, 64)
BENCHMARK_PARAM(NativeBufferCopy, 64)
BENCHMARK_PARAM(FlashClone, 4096)
BENCHMARK_PARAM(NativeBufferCopy, 4096)
BENCHMARK_PARAM(FlashClone, 8192)
BENCHMARK_PARAM(NativeBufferCopy, 8192)

} // namespace
} // namespace facebook::cachelib::interface

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  facebook::cachelib::interface::printCloneSizes();
  folly::runBenchmarks();
}
