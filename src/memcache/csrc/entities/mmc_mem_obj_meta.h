/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 * MemCache_Hybrid is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
*/
#ifndef MEM_FABRIC_MMC_MEM_OBJ_META_H
#define MEM_FABRIC_MMC_MEM_OBJ_META_H

#include <algorithm>
#include <vector>
#include <atomic>
#include <mutex>
#include <list>
#include <limits>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <new>
#include <string>
#include <algorithm>
#include <optional>

#include "mmc_logger.h"
#include "mmc_mem_blob.h"
#include "mmc_meta_lease_manager.h"
#include "mmc_montotonic.h"
#include "mmc_msg_packer.h"
#include "mmc_ref.h"
#include "mmc_spinlock.h"
#include "mmc_global_allocator.h"

namespace ock {
namespace mmc {

class MmcRankBlobIndex;

constexpr uint64_t kInfiniteSoftPin = std::numeric_limits<uint64_t>::max();

/**
 * @brief 读取单调时钟，供截止时间计算和过期比较共用。
 * @return 单调时钟的毫秒计数
 */
inline uint64_t SoftPinNowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

class MmcMemObjMeta : public MmcReferable {
    class BlobRange {
    public:
        class Iterator {
        public:
            explicit Iterator(const BlobRange &range) : range_{range}, current_{range.blobs_.begin()}
            {
                SkipUnmatched();
            }

            const MmcMemBlobPtr &operator*() const
            {
                return *current_;
            }

            Iterator &operator++()
            {
                ++current_;
                SkipUnmatched();
                return *this;
            }

            bool operator==(std::list<MmcMemBlobPtr>::const_iterator other) const
            {
                return current_ == other;
            }

            bool operator!=(std::list<MmcMemBlobPtr>::const_iterator other) const
            {
                return !(*this == other);
            }

        private:
            void SkipUnmatched()
            {
                current_ = std::find_if(current_, range_.blobs_.end(), [this](const MmcMemBlobPtr &blob) {
                    return (blob != nullptr) && (blob->MatchFilter(range_.filter_) ^ range_.revert_);
                });
            }

            const BlobRange &range_;
            std::list<MmcMemBlobPtr>::const_iterator current_;
        };

        BlobRange(const std::list<MmcMemBlobPtr> &blobs, const MmcBlobFilterPtr &filter, bool revert)
            : blobs_{blobs}, filter_{filter}, revert_{revert}
        {}

        BlobRange(const BlobRange &) = delete;

        Iterator begin() const
        {
            if (!beginCached_.has_value()) {
                beginCached_.emplace(Iterator(*this));
            }
            return beginCached_.value();
        }

        std::list<MmcMemBlobPtr>::const_iterator end() const
        {
            return blobs_.end();
        }

    private:
        const std::list<MmcMemBlobPtr> &blobs_;
        const MmcBlobFilterPtr filter_;
        bool revert_;
        mutable std::optional<Iterator> beginCached_;
    };

public:
    MmcMemObjMeta() = default;
    MmcMemObjMeta(uint8_t priority, std::vector<MmcMemBlobPtr> blobs, uint64_t size) : priority_(priority)
    {
        for (auto &blob : blobs) {
            AddBlob(blob);
        }
    }
    ~MmcMemObjMeta() override = default;

    // Set only before publication; ownership remains immutable while the object is resident.
    void SetSessionId(const std::string &sessionId)
    {
        sessionId_ = sessionId;
    }

    const std::string &SessionId() const
    {
        return sessionId_;
    }

    /**
     * @brief Add blob info into the mem object,
     * for replicated blob on different rank ids
     *
     * @param blob         [in] blob pointer to be added
     */
    /**
     * @brief 追加 blob 入 blobs_，并按参数决定是否同步挂入 (rank, media) 反向索引链。
     * 调用方须持有本对象 Mutex。
     * @param attachToIndex 发布态 meta 的常规路径保持默认 true（与 blobs_ 挂接原子完成）；
     * 容器插入前的在途创建路径（Alloc/回温/RebuildMeta）传 false，仅入 blobs_，
     * 挂链延后至发布成功的 AttachLinkedBlobs()——结构性保证"链上 blob ⇒ 其 meta 已发布"，
     * 断链清理（drain）不可能看到未发布对象，规避 GVA 提前回收与 blobs_ 并发写。
     */
    Result AddBlob(const MmcMemBlobPtr &blob, bool attachToIndex = true);

    /**
     * @brief 把本 meta 中已入 blobs_ 但未挂链的 blob 补挂入反向索引（自带对象锁，幂等）。
     * 在途创建路径必须在容器 Insert 发布成功后调用；挂链前检查 blob 所属 rank 是否已 stop，
     * 已 stop 时摘除 blobs_ 并返回 MMC_NOT_ENOUGH_MEMORY，由调用方撤回容器条目并归还空间。
     * 未注入索引时为 no-op。
     */
    Result AttachLinkedBlobs();

    /**
     * @brief Detach blobs from blobs_ list by filter (caller must hold Mutex)
     * @param filter blob filter, nullptr for all
     * @return detached blobs
     */
    std::vector<MmcMemBlobPtr> DetachBlobs(const MmcBlobFilterPtr &filter = nullptr);

    /**
     * @brief Finalize detached blobs: BackupRemove, UpdateState, Free (no lock held)
     * @param blobs blobs to finalize
     */
    void FinalizeBlobs(const std::string &key, MmcGlobalAllocatorPtr &allocator, std::vector<MmcMemBlobPtr> &blobs,
                       bool doBackupRemove = true, bool triggerSsdPreFree = false);

    /**
     * @brief Get the priority
     * @return priority
     */
    uint8_t Priority();

    /**
     * @brief Get the number of blobs
     * @return number of blobs
     */
    uint16_t NumBlobs();

    /**
     * @brief 读取已发布的保护截止时间。
     * @return 0 表示未保护，kInfiniteSoftPin 表示永久保护，其余值为单调毫秒时间
     */
    uint64_t SoftPinExpireAtMs() const
    {
        return softPinExpireAtMs_.load(std::memory_order_acquire);
    }

    /**
     * @brief 比较当前时刻和已发布的截止时间，永久引用始终有效。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @return 当前仍受保护时返回 true
     */
    bool IsSoftPinned(uint64_t nowMs = SoftPinNowMs()) const
    {
        const auto expireAt = SoftPinExpireAtMs();
        return expireAt == kInfiniteSoftPin || (expireAt != 0 && nowMs < expireAt);
    }

    /**
     * @brief 判断有限保护是否已到达截止时间。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @return 仅已到期且尚未清零的有限保护返回 true
     */
    bool IsSoftPinExpired(uint64_t nowMs = SoftPinNowMs()) const
    {
        const auto expireAt = SoftPinExpireAtMs();
        return expireAt != 0 && expireAt != kInfiniteSoftPin && nowMs >= expireAt;
    }

    /**
     * @brief 读取已登记的引用数；到期引用可留待巡检清零。
     * @return 当前记录的引用数
     */
    uint32_t SoftPinRefCount() const
    {
        return softPinRefCount_.load(std::memory_order_relaxed);
    }

    /**
     * @brief 在调用方持有 Mutex() 时增加引用；过期后重新计数，已有保护保留较长的期限和并发续期结果。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @param ttlMs [in] soft pin TTL（毫秒），0 表示永久保护
     * @return 成功返回 MMC_OK，引用数已达上限返回 MMC_ERROR
     */
    Result AddSoftPinRef(uint64_t nowMs, uint64_t ttlMs)
    {
        const auto newExpire = SoftPinDeadline(nowMs, ttlMs);
        auto current = SoftPinExpireAtMs();
        const auto count = SoftPinRefCount();
        if (count == 0 || current == 0 || (current != kInfiniteSoftPin && nowMs >= current)) {
            softPinTtlMs_.store(ttlMs, std::memory_order_relaxed);
            softPinRefCount_.store(1, std::memory_order_relaxed);
            softPinExpireAtMs_.store(newExpire, std::memory_order_release);
            return MMC_OK;
        }
        if (count == UINT32_MAX) {
            return MMC_ERROR;
        }
        const auto mergedTtl = current == kInfiniteSoftPin || newExpire == kInfiniteSoftPin
                                   ? 0
                                   : std::max(softPinTtlMs_.load(std::memory_order_relaxed), ttlMs);
        softPinTtlMs_.store(mergedTtl, std::memory_order_relaxed);
        softPinRefCount_.store(count + 1, std::memory_order_relaxed);
        // A reader may renew the live deadline while the writer holds Mutex(). Infinity sorts last.
        while (!softPinExpireAtMs_.compare_exchange_weak(current, std::max(current, newExpire),
                                                         std::memory_order_release, std::memory_order_acquire)) {}
        return MMC_OK;
    }

    /**
     * @brief 在调用方持有 Mutex() 时减少引用；最后一次释放或发现过期时清除保护。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @return 实际减少有效引用返回 true，无引用或已过期返回 false
     */
    bool DecSoftPinRef(uint64_t nowMs)
    {
        const auto count = SoftPinRefCount();
        if (count == 0 || ClearExpiredSoftPin(nowMs)) {
            return false;
        }
        if (count == 1) {
            ClearSoftPin();
        } else {
            softPinRefCount_.store(count - 1, std::memory_order_relaxed);
        }
        return true;
    }

    /**
     * @brief 在调用方持有 Mutex() 时复核截止时间，仅对过期对象清除全部引用。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @return 本次清除了过期保护时返回 true
     */
    bool ClearExpiredSoftPin(uint64_t nowMs)
    {
        if (!IsSoftPinExpired(nowMs)) {
            return false;
        }
        ClearSoftPin();
        return true;
    }

    /**
     * @brief 对剩余时间不足半个续期周期的有效引用，用 CAS 延长截止时间。
     * @param nowMs [in] 单调时钟的当前毫秒数
     */
    void TouchSoftPin(uint64_t nowMs)
    {
        auto expireAt = SoftPinExpireAtMs();
        while (expireAt != 0 && expireAt != kInfiniteSoftPin && nowMs < expireAt) {
            const auto ttl = softPinTtlMs_.load(std::memory_order_relaxed);
            if (ttl == 0 || expireAt - nowMs >= ttl / 2 + ttl % 2) {
                return;
            }
            const auto newExpire = SoftPinDeadline(nowMs, ttl);
            if (newExpire <= expireAt ||
                softPinExpireAtMs_.compare_exchange_weak(expireAt, newExpire, std::memory_order_release,
                                                         std::memory_order_acquire)) {
                return;
            }
        }
    }

    /**
     * @brief 在调用方持有对象锁期间提供副本列表的只读视图，避免筛选副本时复制列表。
     * @return 对象当前副本列表的常量引用
     */
    const std::list<MmcMemBlobPtr> &GetBlobs() const
    {
        return blobs_;
    }

    /**
     * @brief Get blobs with filter
     * @return blobs passing the filter
     */
    std::vector<MmcMemBlobPtr> GetBlobs(const MmcBlobFilterPtr &filter = nullptr, bool revert = false);

    BlobRange BlobsView(const MmcBlobFilterPtr &filter = nullptr, bool revert = false) const;

    bool HasBlob(const MmcBlobFilterPtr &filter = nullptr, bool revert = false) const;

    void GetBlobsDesc(std::vector<MmcMemBlobDesc> &blobsDesc, const MmcBlobFilterPtr &filter = nullptr,
                      bool revert = false);

    Result UpdateBlobsState(const std::string &key, const MmcBlobFilterPtr &filter, uint64_t operateId,
                            BlobActionResult actRet);

    /**
     * @brief Get the size
     * @return size
     */
    uint64_t Size();

    /**
     * @brief move to next level
     * @return size
     */
    MediaType MoveTo(bool down);

    MediaType GetBlobType();

    /**
     * @brief 注入 (rank, media) 反向索引。必须在首次 AddBlob 之前调用；
     * 未注入时 AddBlob/DetachBlobs 不维护索引，行为与旧版本一致（降级为全表扫描清理）。
     */
    void SetRankBlobIndex(MmcRankBlobIndex *rankBlobIndex)
    {
        rankBlobIndex_ = rankBlobIndex;
    }

    /**
     * @brief 记录 key（own copy）。断链 drain 清理需凭 key 收尾容器删除与 FinalizeBlobs。
     * 容器以 string_view 指向本串，故只允许在入容器前设置一次：二次赋值会释放/改写原缓冲，
     * 让容器内已存视图悬空，这里直接拒绝并告警。
     */
    void SetKey(const std::string &key)
    {
        if (!key_.empty()) {
            MMC_LOG_ERROR("SetKey rejected: key already set, existing:" << key_ << ", incoming:" << key);
            return;
        }
        key_ = key;
    }

    const std::string &Key() const
    {
        return key_;
    }

    inline std::mutex &Mutex()
    {
        return mutex_;
    }

    // 调用方持有 Mutex()。条件满足返回 true，超时或等待状态创建失败返回 false。
    template<typename Rep, typename Period, typename Predicate>
    bool WaitUntil(std::unique_lock<std::mutex> &guard, const std::chrono::duration<Rep, Period> &timeout,
                   Predicate pred)
    {
        if (!readWait_) {
            // 用 nothrow new 避免分配失败抛异常，分配失败直接返回 false
            readWait_.reset(new (std::nothrow) ReadWaitState());
            if (!readWait_) {
                MMC_LOG_ERROR_SIGNAL_SAFE("Cannot initialize read wait state: out of memory\n");
                return false;
            }
        }

        struct WaiterGuard {
            std::unique_ptr<ReadWaitState> &state;
            ~WaiterGuard()
            {
                if (--state->waiterCount == 0) {
                    state.reset();
                }
            }
        };
        ++readWait_->waiterCount;
        const WaiterGuard onExit{readWait_};
        return readWait_->cv.wait_for(guard, timeout, pred);
    }

    // 调用方持有 Mutex()，并已更新 blob 状态。
    void NotifyReadable()
    {
        if (readWait_) {
            readWait_->cv.notify_all();
        }
    }

    friend std::ostream &operator<<(std::ostream &os, const MmcMemObjMeta &obj)
    {
        os << "MmcMemObjMeta{numBlobs=" << static_cast<int>(obj.numBlobs_) << ",size=" << obj.size_
           << ",priority=" << static_cast<int>(obj.priority_) << "}";

        for (const auto &blob : obj.blobs_) {
            os << blob;
        }

        return os;
    }

    friend std::ostream &operator<<(std::ostream &os, const MmcRef<MmcMemObjMeta> &obj)
    {
        return os << *obj.Get();
    }

private:
    Result RemoveBlobs(const MmcBlobFilterPtr &filter = nullptr, bool revert = false);

    /**
     * @brief 根据当前时刻和 TTL 计算截止时间，为永久保护保留最大值。
     * @param nowMs [in] 单调时钟的当前毫秒数
     * @param ttlMs [in] soft pin TTL（毫秒），0 表示永久保护
     * @return TTL 为 0 时返回 kInfiniteSoftPin，有限期限最多为 kInfiniteSoftPin - 1
     */
    static uint64_t SoftPinDeadline(uint64_t nowMs, uint64_t ttlMs)
    {
        if (ttlMs == 0) {
            return kInfiniteSoftPin;
        }
        return ttlMs >= kInfiniteSoftPin - nowMs ? kInfiniteSoftPin - 1 : nowMs + ttlMs;
    }

    /**
     * @brief 在调用方持有 Mutex() 时清零续期时长和引用数，最后发布未保护状态。
     */
    void ClearSoftPin()
    {
        softPinTtlMs_.store(0, std::memory_order_relaxed);
        softPinRefCount_.store(0, std::memory_order_relaxed);
        softPinExpireAtMs_.store(0, std::memory_order_release);
    }

private:
    friend class TestMmcMetaManager;
    struct ReadWaitState {
        std::condition_variable cv;
        std::size_t waiterCount{0};
    };

    std::string sessionId_;
    uint8_t priority_{0}; /* priority of the memory object, used for eviction */
    uint8_t numBlobs_{0}; /* number of blob that the memory object, i.e. replica count */
    std::atomic<uint32_t> softPinRefCount_{0};
    std::atomic<uint64_t> softPinExpireAtMs_{0};
    std::atomic<uint64_t> softPinTtlMs_{0};
    std::list<MmcMemBlobPtr> blobs_;          /* 24 bytes */
    uint64_t size_{0};                        /* byteSize of each blob */
    std::mutex mutex_;                        /* must lock before read/write this meta */
    std::unique_ptr<ReadWaitState> readWait_; /* protected by mutex_ */
    /* rankBlobIndex_/key_ 为 (rank, media) 反向索引引入的附加字段：
     * key_ 为容器 key 的自有拷贝——断链 drain 清理在 blob 摘除后才收尾容器删除，
     * 且并发场景下不能依赖容器节点内 key 的生命周期 */
    MmcRankBlobIndex *rankBlobIndex_{nullptr}; /* not owned; injected by MmcMetaManager at creation */
    std::string key_;                          /* own copy of container key, for index-based cleanup */
};

using MmcMemObjMetaPtr = MmcRef<MmcMemObjMeta>;

struct BackupReadLease {
    std::string key;
    MmcMemObjMetaPtr object;
    uint32_t sequence{0};
};

inline uint8_t MmcMemObjMeta::Priority()
{
    return priority_;
}

inline uint16_t MmcMemObjMeta::NumBlobs()
{
    return numBlobs_;
}

inline uint64_t MmcMemObjMeta::Size()
{
    return size_;
}

} // namespace mmc
} // namespace ock

#endif // MEM_FABRIC_MMC_MEM_OBJ_META_H
