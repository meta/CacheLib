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

#include <folly/coro/GtestHelpers.h>
#include <gtest/gtest.h>

#include <array>
#include <future>
#include <memory>
#include <new>
#include <optional>
#include <thread>

#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/tests/Utils.h"

using namespace ::testing;
using namespace facebook::cachelib::interface;

class TestCacheItem : public CacheItem {
 public:
  TestCacheItem(Key key,
                uint32_t valueSize,
                uint32_t creationTime = 0,
                uint32_t ttlSecs = 0)
      : creationTime_(creationTime),
        expiryTime_(creationTime + ttlSecs),
        key_(key),
        memory_(valueSize),
        refCount_(0) {}

  uint32_t getCreationTime() const noexcept override { return creationTime_; }
  uint32_t getExpiryTime() const noexcept override { return expiryTime_; }
  UnitResult incrementRefCount(CacheComponent&) noexcept override {
    if (failIncRef_) {
      return makeError(Error::Code::INC_REF_FAILED, "test: incRef forced fail");
    }
    ++refCount_;
    return folly::unit;
  }

  void setFailIncRef(bool fail) noexcept { failIncRef_ = fail; }
  bool decrementRefCount(CacheComponent&) noexcept override {
    return --refCount_ == 0;
  }
  Key getKey() const noexcept override { return Key(key_); }
  void* getMemory() const noexcept override {
    return const_cast<uint8_t*>(memory_.data());
  }
  uint32_t getMemorySize() const noexcept override { return memory_.size(); }
  uint32_t getTotalSize() const noexcept override {
    // Note: this doesn't try to account for SSO
    return sizeof(*this) + key_.size() + memory_.size();
  }

 private:
  uint32_t creationTime_;
  uint32_t expiryTime_;
  std::string key_;
  std::vector<uint8_t> memory_;
  std::atomic_size_t refCount_;
  bool failIncRef_{false};

  Result<CacheItem*> clone(CacheComponent& cache,
                           void* /* inlineBuf */) const noexcept override {
    return cloneRefCounted(cache);
  }

  void move(void* /* dest */) noexcept override {
    XLOG(FATAL) << "Should not use TestCacheItem::move()";
  }
};

class TestCacheComponent : public CacheComponent {
 public:
  TestCacheComponent() : CacheComponent(EvictionCallback{}) {}

  const std::string& getName() const noexcept override {
    static const std::string name_{"TestCacheComponent"};
    return name_;
  }

  folly::coro::movable_task<Result<AllocatedDescriptor>> allocate(
      Key key,
      uint32_t size,
      uint32_t creationTime,
      uint32_t ttlSecs) override {
    auto& allocated = allocatedItems_.emplace_back(
        new TestCacheItem(key, size, creationTime, ttlSecs));
    co_return AllocatedDescriptor(
        ASSERT_OK(tryCreateHandle<AllocatedHandle>(*this, *allocated)));
  }

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> insert(
      AllocatedHandle&& handle) override {
    auto itemIt = findAllocatedItem(handle.get());
    if (itemIt == allocatedItems_.end()) {
      co_return makeError(Error::Code::INVALID_ARGUMENTS,
                          "item was not allocated");
    }

    auto [_, inserted] = cachedItems_.try_emplace(handle->getKey(), *itemIt);
    if (!inserted) {
      co_return makeError(Error::Code::ALREADY_INSERTED, "duplicate key");
    }

    allocatedItems_.erase(itemIt);
    releaseHandle(std::move(handle));
    co_return std::nullopt;
  }

  folly::coro::movable_task<Result<std::optional<AllocatedHandle>>>
  insertOrReplace(AllocatedHandle&& handle) override {
    auto itemIt = findAllocatedItem(handle.get());
    if (itemIt == allocatedItems_.end()) {
      co_return makeError(Error::Code::INVALID_ARGUMENTS,
                          "item was not allocated");
    }

    auto [it, inserted] = cachedItems_.try_emplace(handle->getKey(), *itemIt);
    releaseHandle(std::move(handle));
    if (!inserted) {
      // Replaced item is moved back to the allocated list
      std::swap(it->second, *itemIt);
      (*itemIt)->decrementRefCount(*this);
      co_return ASSERT_OK(tryCreateHandle<AllocatedHandle>(*this, **itemIt));
    }

    allocatedItems_.erase(itemIt);
    co_return std::nullopt;
  }

  template <typename DescriptorT, typename HandleT>
  Result<std::optional<DescriptorT>> findImpl(Key key) {
    auto it = cachedItems_.find(key);
    if (it == cachedItems_.end()) {
      return std::optional<DescriptorT>{};
    }
    auto result = tryCreateHandle<HandleT>(*this, *it->second);
    if (result.hasError()) {
      return folly::makeUnexpected(std::move(result).error());
    }
    return std::optional<DescriptorT>{std::in_place, std::move(result).value()};
  }

  folly::coro::movable_task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    co_return findImpl<ReadDescriptor, ReadHandle>(key);
  }

  folly::coro::movable_task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override {
    co_return findImpl<WriteDescriptor, WriteHandle>(key);
  }

  folly::coro::AsyncGenerator<ReadDescriptor> iterator() override { co_return; }

  folly::coro::movable_task<Result<bool>> remove(Key key) override {
    auto itemIt = cachedItems_.find(key);
    if (itemIt == cachedItems_.end()) {
      co_return false;
    }
    if (itemIt->second->decrementRefCount(*this)) {
      delete itemIt->second;
    }
    removedItems_.emplace(itemIt->first);
    cachedItems_.erase(itemIt);
    co_return true;
  }

  folly::coro::movable_task<Result<bool>> remove(ReadHandle&& handle) override {
    auto itemIt = cachedItems_.find(handle->getKey());
    if (itemIt == cachedItems_.end()) {
      co_return makeError(Error::Code::INVALID_ARGUMENTS,
                          "item not found in cache");
    }
    // We want need to make the handle unusable but we also need to remove its
    // ownership. Decrement the refcount twice - once for the handle, once for
    // the component.
    releaseHandle(std::move(handle));
    itemIt->second->decrementRefCount(*this);
    if (itemIt->second->decrementRefCount(*this)) {
      delete itemIt->second;
    }
    removedItems_.emplace(itemIt->first);
    cachedItems_.erase(itemIt);
    co_return true;
  }

  UnitResult shutdown() noexcept override { return folly::unit; }

  CacheComponentStats getStats() const noexcept override {
    return CacheComponentStats();
  }

  /**
   * Helper to find an item in the allocated list.
   * @param item the item to find
   * @return an iterator to the item if found, otherwise end()
   */
  std::vector<TestCacheItem*>::iterator findAllocatedItem(
      const CacheItem* item) {
    return std::find(allocatedItems_.begin(), allocatedItems_.end(), item);
  }

  size_t writeBacks_{0};
  std::vector<TestCacheItem*> allocatedItems_;
  folly::F14FastMap<std::string, TestCacheItem*> cachedItems_;
  folly::F14FastSet<std::string> removedItems_;

 private:
  UnitResult writeBack(CacheItem& /* item */) override {
    writeBacks_++;
    return folly::unit;
  }

  void release(CacheItem& item, bool inserted) override {
    if (inserted) {
      ASSERT_TRUE(cachedItems_.erase(item.getKey()) > 0 ||
                  removedItems_.contains(item.getKey()));
    } else {
      auto it = findAllocatedItem(&item);
      ASSERT_NE(it, allocatedItems_.end());
      allocatedItems_.erase(it);
    }
    delete &item;
  }
};

struct InlineCloneTestState {
  std::string key{"inline_key"};
  std::string value{"inline_value"};
  bool failClone{false};
  size_t destroyedItems{0};
};

class InlineCloneTestItem final : public CacheItem {
 public:
  explicit InlineCloneTestItem(std::shared_ptr<InlineCloneTestState> state)
      : state_(std::move(state)) {}
  InlineCloneTestItem(InlineCloneTestItem&&) noexcept = default;
  InlineCloneTestItem& operator=(InlineCloneTestItem&&) noexcept = delete;
  ~InlineCloneTestItem() override {
    if (state_) {
      ++state_->destroyedItems;
    }
  }

  uint32_t getCreationTime() const noexcept override { return 1000; }
  uint32_t getExpiryTime() const noexcept override { return 1010; }
  UnitResult incrementRefCount(CacheComponent&) noexcept override {
    return folly::unit;
  }
  bool decrementRefCount(CacheComponent&) noexcept override { return true; }
  Key getKey() const noexcept override { return state_->key; }
  void* getMemory() const noexcept override {
    return const_cast<char*>(state_->value.data());
  }
  uint32_t getMemorySize() const noexcept override {
    return static_cast<uint32_t>(state_->value.size());
  }
  uint32_t getTotalSize() const noexcept override {
    return static_cast<uint32_t>(sizeof(*this) + state_->key.size() +
                                 state_->value.size());
  }

 private:
  Result<CacheItem*> clone(CacheComponent&,
                           void* inlineBuf) const noexcept override {
    if (state_->failClone) {
      return makeError(Error::Code::ALLOCATE_FAILED,
                       "test: inline clone forced fail");
    }
    return new (inlineBuf) InlineCloneTestItem(state_);
  }
  void move(void* dest) noexcept override {
    new (dest) InlineCloneTestItem(std::move(*this));
    this->~InlineCloneTestItem();
  }

  std::shared_ptr<InlineCloneTestState> state_;
};

static_assert(sizeof(InlineCloneTestItem) <= Handle::kInlineBufSize);
static_assert(alignof(InlineCloneTestItem) <= Handle::kInlineBufAlignment);

class InlineCloneTestComponent : public TestCacheComponent {
 public:
  ReadHandle makeReadHandle(
      const std::shared_ptr<InlineCloneTestState>& state) {
    ReadHandle handle(*this, InlineItem);
    new (getInlineBuf(handle)) InlineCloneTestItem(state);
    return handle;
  }

  size_t releasedItems_{0};

 private:
  void release(CacheItem& item, bool) override {
    ++releasedItems_;
    item.~CacheItem();
  }
};

TEST(InlineReadHandleCloneTest,
     FailedClonePreservesSourceAndDoesNotReleaseStorage) {
  InlineCloneTestComponent component;
  auto state = std::make_shared<InlineCloneTestState>();
  std::optional<ReadHandle> retained;
  {
    const auto source = component.makeReadHandle(state);
    const auto* originalItem = source.get();
    state->failClone = true;
    auto failed = source.clone();
    ASSERT_TRUE(failed.hasError());
    EXPECT_EQ(failed.error().code_, Error::Code::ALLOCATE_FAILED);
    EXPECT_EQ(failed.error().error_, "test: inline clone forced fail");
    EXPECT_EQ(source.get(), originalItem);
    EXPECT_EQ(source->getKey().str(), state->key);
    EXPECT_EQ(std::string(static_cast<const char*>(source->getMemory()),
                          source->getMemorySize()),
              state->value);
    EXPECT_EQ(component.releasedItems_, 0);
    EXPECT_EQ(state->destroyedItems, 0);
    EXPECT_EQ(state.use_count(), 2);

    state->failClone = false;
    auto cloned = source.clone();
    ASSERT_TRUE(cloned.hasValue());
    retained.emplace(std::move(cloned).value());
    EXPECT_NE(retained->get(), source.get());
    EXPECT_EQ(state.use_count(), 3);
  }
  EXPECT_EQ(component.releasedItems_, 1);
  EXPECT_EQ(state->destroyedItems, 1);
  EXPECT_EQ(std::string(static_cast<const char*>((*retained)->getMemory()),
                        (*retained)->getMemorySize()),
            state->value);
  retained.reset();
  EXPECT_EQ(component.releasedItems_, 2);
  EXPECT_EQ(state->destroyedItems, 2);
  EXPECT_EQ(state.use_count(), 1);
}

class InterfaceTest : public ::testing::Test {
 public:
  void TearDown() override {
    EXPECT_TRUE(cache_.allocatedItems_.empty());
    EXPECT_TRUE(cache_.cachedItems_.empty());
  }

  folly::coro::movable_task<void> allocateAndInsertItem() {
    auto allocHandle = CO_ASSERT_OK(co_await cache_.allocate(
        key_, /* valueSize */ 128, /* creationTime */ 1000, /* ttl */ 10));
    memcpy(allocHandle.mutableData(), data_, sizeof(data_));
    EXPECT_OK(co_await cache_.insert(std::move(allocHandle).release()));
  }

  void checkItemFields(const WriteDescriptor& descriptor) {
    ASSERT_TRUE(descriptor);
    EXPECT_EQ(descriptor.creationTime(), 1000);
    EXPECT_EQ(descriptor.expiryTime(), 1010);
    EXPECT_EQ(descriptor.key(), key_);
    EXPECT_EQ(std::memcmp(descriptor.data(), data_, sizeof(data_)), 0);
    EXPECT_EQ(descriptor.size(), 128);
  }

  template <typename HandleT>
  void checkItemFields(const HandleT& handle) {
    ASSERT_TRUE(handle);
    EXPECT_EQ(handle->getCreationTime(), 1000);
    EXPECT_EQ(handle->getExpiryTime(), 1010);
    EXPECT_EQ(handle->getKey(), key_);
    EXPECT_EQ(handle->getKeySize(), key_.size());
    EXPECT_EQ(std::memcmp(handle->getMemory(), data_, sizeof(data_)), 0);
    EXPECT_EQ(handle->getMemorySize(), 128);
    EXPECT_EQ(handle->getTotalSize(),
              sizeof(TestCacheItem) + key_.size() + 128);
  }

  std::string keyData_{"test_key"};
  Key key_{keyData_};
  const char data_[16]{"my test data"};
  TestCacheComponent cache_;
};

template <typename HandleType>
class HandleTest : public InterfaceTest {
 public:
  template <typename HandleT>
  TestCacheItem* makeItem() {
    auto* item = new TestCacheItem(key_,
                                   /* valueSize */ 128,
                                   /* creationTime */ 1000,
                                   /* ttlSecs */ 10);
    std::memcpy(item->getMemory(), data_, sizeof(data_));
    if constexpr (std::is_same_v<HandleT, AllocatedHandle>) {
      cache_.allocatedItems_.emplace_back(item);
    } else {
      cache_.cachedItems_.try_emplace(key_, item);
    }
    return item;
  }

  template <typename HandleT>
  void checkReleased(TestCacheItem* item, bool removedFromCache = true) {
    // Note: can't deref item since it's been deleted
    if constexpr (std::is_same_v<HandleT, AllocatedHandle>) {
      EXPECT_EQ(cache_.findAllocatedItem(item), cache_.allocatedItems_.end());
    } else {
      EXPECT_FALSE(cache_.cachedItems_.contains(key_));
      if (removedFromCache) {
        EXPECT_TRUE(cache_.removedItems_.contains(key_));
      }
    }
  }
};

using HandleTypes = ::testing::Types<WriteHandle, AllocatedHandle, ReadHandle>;
TYPED_TEST_SUITE(HandleTest, HandleTypes);

TYPED_TEST(HandleTest, basic) {
  auto* item = this->template makeItem<TypeParam>();
  {
    auto handle = ASSERT_OK(tryCreateHandle<TypeParam>(this->cache_, *item));
    this->checkItemFields(handle);
  }
  this->template checkReleased<TypeParam>(item, /* removedFromCache */ false);
}

TYPED_TEST(HandleTest, move) {
  auto* item = this->template makeItem<TypeParam>();
  {
    TypeParam handle1 =
        ASSERT_OK(tryCreateHandle<TypeParam>(this->cache_, *item));
    TypeParam handle2(std::move(handle1));
    EXPECT_FALSE(handle1); // NOLINT(bugprone-use-after-move)
    this->checkItemFields(handle2);
  }
  this->template checkReleased<TypeParam>(item, /* removedFromCache */ false);
}

using ReadHandleCloneTest = HandleTest<ReadHandle>;

TEST_F(ReadHandleCloneTest, CloneOutlivesOriginal) {
  auto* item = makeItem<ReadHandle>();
  std::optional<ReadHandle> clone;
  {
    const auto original = ASSERT_OK(tryCreateHandle<ReadHandle>(cache_, *item));
    clone.emplace(ASSERT_OK(original.clone()));
    EXPECT_EQ(clone->get(), original.get());
    checkItemFields(original);
  }
  checkItemFields(*clone);
  clone.reset();
  checkReleased<ReadHandle>(item, /* removedFromCache */ false);
}

TEST_F(ReadHandleCloneTest, FailedClonePreservesOriginal) {
  auto* item = makeItem<ReadHandle>();
  {
    const auto original = ASSERT_OK(tryCreateHandle<ReadHandle>(cache_, *item));
    item->setFailIncRef(true);
    auto result = original.clone();
    ASSERT_TRUE(result.hasError());
    EXPECT_EQ(result.error().code_, Error::Code::INC_REF_FAILED);
    EXPECT_EQ(result.error().error_, "test: incRef forced fail");
    checkItemFields(original);
    item->setFailIncRef(false);
    auto clone = ASSERT_OK(original.clone());
    EXPECT_EQ(clone.get(), original.get());
  }
  checkReleased<ReadHandle>(item, /* removedFromCache */ false);
}

TEST_F(ReadHandleCloneTest, MovedFromCloneIsRejected) {
  auto* item = makeItem<ReadHandle>();
  {
    auto original = ASSERT_OK(tryCreateHandle<ReadHandle>(cache_, *item));
    auto moved = std::move(original);
    // NOLINTNEXTLINE(bugprone-use-after-move)
    EXPECT_ERROR(original.clone(), Error::Code::INVALID_ARGUMENTS);
    checkItemFields(moved);
  }
  checkReleased<ReadHandle>(item, /* removedFromCache */ false);
}

TEST_F(ReadHandleCloneTest, ConcurrentClonesReleaseTheirReferences) {
  auto* item = makeItem<ReadHandle>();
  {
    const auto original = ASSERT_OK(tryCreateHandle<ReadHandle>(cache_, *item));
    std::promise<void> start;
    auto ready = start.get_future().share();
    std::array<std::thread, 4> threads;
    for (auto& thread : threads) {
      thread = std::thread([&] {
        ready.wait();
        for (size_t iteration = 0; iteration < 64; ++iteration) {
          auto clone = original.clone();
          ASSERT_TRUE(clone.hasValue());
          EXPECT_EQ(clone->get(), original.get());
        }
      });
    }
    start.set_value();
    for (auto& thread : threads) {
      thread.join();
    }
    checkItemFields(original);
  }
  checkReleased<ReadHandle>(item, /* removedFromCache */ false);
}

CO_TEST_F(InterfaceTest, basic) {
  co_await allocateAndInsertItem();

  auto readDescriptor = CO_ASSERT_OK(co_await cache_.find(key_));
  CO_ASSERT_TRUE(readDescriptor.has_value());
  // Keep the handle alive past remove(key_) so the item is released by
  // ~ReadHandle rather than by remove() itself.
  auto readHandle = std::move(readDescriptor.value()).release();
  checkItemFields(readHandle);

  {
    auto writeDescriptor = CO_ASSERT_OK(co_await cache_.findToWrite(key_));
    CO_ASSERT_TRUE(writeDescriptor.has_value());
    checkItemFields(writeDescriptor.value());
    // Marks the handle dirty, which the writeBacks_ check below depends on.
    writeDescriptor->mutableData();
  }
  EXPECT_EQ(cache_.writeBacks_, 1);

  auto removed = CO_ASSERT_OK(co_await cache_.remove(key_));
  EXPECT_TRUE(removed);
  EXPECT_FALSE(this->cache_.cachedItems_.contains(this->key_));
}

CO_TEST_F(InterfaceTest, replace) {
  co_await allocateAndInsertItem();

  auto allocHandle = CO_ASSERT_OK(co_await cache_.allocate(
      key_, /* valueSize */ 128, /* creationTime */ 1000, /* ttl */ 10));
  const char data2[]{"my test data 2"};
  memcpy(allocHandle.mutableData(), data2, sizeof(data2));
  auto oldHandleOpt = CO_ASSERT_OK(
      co_await cache_.insertOrReplace(std::move(allocHandle).release()));

  CO_ASSERT_TRUE(oldHandleOpt.has_value());
  const auto& oldHandle = oldHandleOpt.value();
  checkItemFields(oldHandle);
  EXPECT_NE(this->cache_.cachedItems_[this->key_], oldHandle.get());

  auto readHandleOpt = CO_ASSERT_OK(co_await cache_.find(key_));
  CO_ASSERT_TRUE(readHandleOpt.has_value());
  auto readHandle = std::move(readHandleOpt.value()).release();
  EXPECT_EQ(std::memcmp(readHandle->getMemory(), data2, sizeof(data2)), 0);

  CO_ASSERT_OK(co_await cache_.remove(std::move(readHandle)));
}

CO_TEST_F(InterfaceTest, removeHandle) {
  co_await allocateAndInsertItem();
  auto readHandle = CO_ASSERT_OK(co_await cache_.find(key_));
  CO_ASSERT_OK(co_await cache_.remove(std::move(readHandle.value()).release()));
  EXPECT_FALSE(this->cache_.cachedItems_.contains(this->key_));
}

CO_TEST_F(InterfaceTest, duplicate) {
  co_await allocateAndInsertItem();
  auto allocHandle = CO_ASSERT_OK(co_await cache_.allocate(
      key_, /* valueSize */ 128, /* creationTime */ 1000, /* ttl */ 10));
  EXPECT_ERROR(co_await cache_.insert(std::move(allocHandle).release()),
               Error::Code::ALREADY_INSERTED);
  EXPECT_OK(co_await cache_.remove(key_));
}

CO_TEST_F(InterfaceTest, incRefFailed) {
  co_await allocateAndInsertItem();

  auto* item = static_cast<TestCacheItem*>(cache_.cachedItems_.at(key_));
  item->setFailIncRef(true);

  EXPECT_ERROR(co_await cache_.find(key_), Error::Code::INC_REF_FAILED);
  EXPECT_ERROR(co_await cache_.findToWrite(key_), Error::Code::INC_REF_FAILED);

  item->setFailIncRef(false);

  auto readDescriptor = CO_ASSERT_OK(co_await cache_.find(key_));
  CO_ASSERT_TRUE(readDescriptor.has_value());
  auto readHandle = std::move(readDescriptor.value()).release();
  checkItemFields(readHandle);

  EXPECT_OK(co_await cache_.remove(key_));
}
