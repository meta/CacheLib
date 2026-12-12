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

#include <folly/coro/Task.h>

#include <atomic>
#include <exception>
#include <memory>

#include "cachelib/cachebench/runner/CacheStressorBase.h"
#include "cachelib/cachebench/util/Config.h"
#include "cachelib/cachebench/util/Request.h"
#include "cachelib/cachebench/workload/GeneratorBase.h"
#include "cachelib/interface/Handle.h"

namespace facebook::cachelib::cachebench {

// Stressor for the user-facing composable Cache API. The stressor is
// independent of the topology assembled by createCacheFramework().
class CacheFrameworkStressor : public CacheStressorBase {
 public:
  CacheFrameworkStressor(const CacheConfig& cacheConfig,
                         StressorConfig config,
                         std::unique_ptr<GeneratorBase>&& generator);
  ~CacheFrameworkStressor() override;

  CacheFrameworkStressor(const CacheFrameworkStressor&) = delete;
  CacheFrameworkStressor& operator=(const CacheFrameworkStressor&) = delete;
  CacheFrameworkStressor(CacheFrameworkStressor&&) = delete;
  CacheFrameworkStressor& operator=(CacheFrameworkStressor&&) = delete;

  void start() override;
  void finish() override;
  std::unique_ptr<StatsBase> getCacheStats() const override;
  ThroughputStats aggregateThroughputStats() const override;

 private:
  friend struct CacheFrameworkStressorTestPeer;

  struct WorkerStats;
  using AdmissionFeatures = std::unordered_map<std::string, std::string>;

  const CacheConfig& validate(const CacheConfig& config) const;

  folly::coro::Task<void> stressCoroutine(WorkerStats& stats,
                                          OpLatencyRecorder* latency);

  folly::coro::Task<OpResultType> executeOperation(WorkerStats& stats,
                                                   const Request& req,
                                                   OpType op);

  folly::coro::Task<OpResultType> setKey(WorkerStats& stats,
                                         std::string_view key,
                                         size_t size,
                                         uint32_t ttlSecs,
                                         const AdmissionFeatures& featureMap,
                                         const std::string& itemValue);

  folly::coro::Task<OpResultType> getKey(WorkerStats& stats,
                                         std::string_view key,
                                         size_t size,
                                         uint32_t ttlSecs,
                                         const AdmissionFeatures& featureMap,
                                         const std::string& itemValue);

  folly::coro::Task<OpResultType> deleteKey(WorkerStats& stats,
                                            std::string_view key);

  void populateItem(interface::AllocatedHandle& handle,
                    const std::string& itemValue = "");

  void populateVerifiedItem(interface::AllocatedHandle& handle);
  void verifyPayload(const interface::ReadHandle& handle,
                     std::string_view key) const;

  std::atomic<uint64_t> verifiedPayloads_{0};
  std::atomic<uint64_t> workerErrors_{0};

  struct CacheFrameworkState;
  std::unique_ptr<CacheFrameworkState> state_;
  std::exception_ptr workerException_;
};

} // namespace facebook::cachelib::cachebench
