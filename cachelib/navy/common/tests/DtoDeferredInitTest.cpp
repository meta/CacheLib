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

#include <dto_deferred_init.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstring>
#include <thread>

namespace {
constinit std::atomic<unsigned> initializeCalls{0};
}

extern "C" char* __real_getenv(const char* name);

extern "C" char* __wrap_getenv(const char* name) {
  if (std::strcmp(name, "DTO_USESTDC_CALLS") == 0) {
    ++initializeCalls;
    // Keep the real initializer hardware-independent.
    static char forceCpu[] = "1";
    return forceCpu;
  }
  return __real_getenv(name);
}

TEST(DtoDeferredInitTest, SkipsLoadTimeInitializationAndDoesNotRetry) {
  ASSERT_EQ(0u, initializeCalls.load());

  std::array<std::thread, 4> threads;
  std::array<int, 4> available{};
  for (size_t i = 0; i < threads.size(); ++i) {
    threads[i] =
        std::thread([&available, i] { available[i] = dto_initialize(); });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  EXPECT_EQ((std::array<int, 4>{}), available);
  EXPECT_EQ(0, dto_initialize());
  EXPECT_EQ(1u, initializeCalls.load());
}
