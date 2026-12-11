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

#include "mmc_mem_obj_meta.h"
#include <chrono>
#include "mmc_global_allocator.h"
#include "mmc_meta_metric_manager.h"
#include "mmc_ptracer.h"
#include "mmc_rank_blob_index.h"

namespace ock {
namespace mmc {

static const uint16_t MAX_NUM_BLOB_CHAINS = 5; // to make sure MmcMemObjMeta <= 64 bytes

Result MmcMemObjMeta::AddBlob(const MmcMemBlobPtr &blob, bool attachToIndex)
{
    if (blob == nullptr) {
        MMC_LOG_ERROR("add blob: blob is nullptr");
        return MMC_ERROR;
    }
    if (numBlobs_ != 0 && size_ != blob->Size()) {
        MMC_LOG_ERROR("add blob size:" << blob->Size() << " != meta size:" << size_);
        return MMC_ERROR;
    }
    for (const auto &old : blobs_) {
        if (old == nullptr) {
            MMC_LOG_ERROR("null ptr find in blobs_");
            return MMC_ERROR;
        }
        if (old->GetDesc() == blob->GetDesc()) {
            MMC_LOG_INFO("find old block: " << blob->GetDesc());
            return MMC_OK;
        }
    }
    blobs_.emplace_back(blob);
    // (rank, media) 反向索引统一出入口：默认与 blobs_ 挂接原子完成（调用方已持本对象 Mutex）；
    // 在途创建路径传 attachToIndex=false，挂链延后到发布成功的 AttachLinkedBlobs()。
    // rank 已 stop 时 Attach 拒绝挂链：必须回滚 blobs_ 并返回失败，调用方（如 CopyBlob）
    // 才能归还目标空间、保留源副本，避免迁移后 key 失去唯一有效副本。
    if (attachToIndex && rankBlobIndex_ != nullptr && !rankBlobIndex_->Attach(this, blob)) {
        MMC_LOG_ERROR("AddBlob rejected: rank " << blob->Rank() << " stopped, blob: " << blob->GetDesc());
        blobs_.pop_back();
        return MMC_NOT_ENOUGH_MEMORY;
    }
    numBlobs_++;
    size_ = blob->Size();
    return MMC_OK;
}

Result MmcMemObjMeta::AttachLinkedBlobs()
{
    if (rankBlobIndex_ == nullptr) {
        return MMC_OK;
    }
    std::unique_lock<std::mutex> guard(mutex_);
    for (const auto &blob : blobs_) {
        if (blob != nullptr && !rankBlobIndex_->Attach(this, blob)) {
            // rank 已 stop：不再挂链，摘除本对象已挂的 blob 并清除可能并发加上的 soft pin，
            // 保证调用方 EraseIfMatch 撤回容器条目不会被拒而留下 0-blob 僵尸元数据
            MMC_LOG_ERROR("AttachLinkedBlobs rejected: rank " << blob->Rank() << " stopped, rollback key=" << key_);
            RemoveBlobs();
            ClearSoftPin();
            return MMC_NOT_ENOUGH_MEMORY;
        }
    }
    return MMC_OK;
}

Result MmcMemObjMeta::RemoveBlobs(const MmcBlobFilterPtr &filter, bool revert)
{
    uint8_t oldNumBlobs = numBlobs_;

    for (auto iter = blobs_.begin(); iter != blobs_.end();) {
        auto &blob = *iter;
        if ((blob != nullptr) && (blob->MatchFilter(filter) ^ revert)) {
            // 统一出入口摘除：与从 blobs_ 移除原子完成（调用方已持本对象 Mutex）；
            // Unhook 幂等，结果与本路径无关（已被断链清理认领时即 no-op）
            if (rankBlobIndex_ != nullptr) {
                (void)rankBlobIndex_->Unhook(blob);
            }
            iter = blobs_.erase(iter);
            numBlobs_--;
        } else {
            iter++;
        }
    }

    return numBlobs_ < oldNumBlobs ? MMC_OK : MMC_ERROR;
}

std::vector<MmcMemBlobPtr> MmcMemObjMeta::DetachBlobs(const MmcBlobFilterPtr &filter)
{
    if (NumBlobs() == 0) {
        return {};
    }
    std::vector<MmcMemBlobPtr> blobs = GetBlobs(filter);
    RemoveBlobs(filter);
    return blobs;
}

void MmcMemObjMeta::FinalizeBlobs(const std::string &key, MmcGlobalAllocatorPtr &allocator,
                                  std::vector<MmcMemBlobPtr> &blobs, bool doBackupRemove, bool triggerSsdPreFree)
{
    TP_TRACE_BEGIN(TP_MMC_META_FREE_BLOB);
    Result ret = MMC_OK;
    for (size_t i = 0; i < blobs.size(); i++) {
        if (doBackupRemove) {
            ret = blobs[i]->BackupRemove(key);
            if (ret != MMC_OK) {
                // 此处失败怎么处理？？
                MMC_LOG_ERROR("remove backup failed:" << ret << " for blob:" << blobs[i]->GetDesc()
                                                      << " for key:" << key);
            }
        }
        // Wait for any outstanding leases before reclaiming the blob.
        if (blobs[i]->State() == REMOVING) {
            (void)blobs[i]->IsLeaseExpired();
        } else {
            TP_TRACE_BEGIN(TP_MMC_META_FREE_BLOB_UPDATE_STATE);
            ret = blobs[i]->UpdateState(key, 0, 0, MMC_REMOVE_START);
            TP_TRACE_END(TP_MMC_META_FREE_BLOB_UPDATE_STATE, ret);
            if (ret != MMC_OK) {
                MMC_LOG_ERROR("remove op, meta update failed:" << ret);
            }
        }
        if (triggerSsdPreFree) {
            MmcMemBlob::SsdPreFree(key, blobs[i]->GetDesc());
        }
        if (blobs[i]->IsRewarmOrigin()) {
            MmcMetaMetricManager::GetInstance().DecrementRewarmBytesCurrent(blobs[i]->Size(),
                                                                            blobs[i]->GetDesc().rank_);
        }
        ret = allocator->Free(blobs[i]);
        if (ret != MMC_OK) {
            MMC_LOG_ERROR("Error in free blobs! failed:" << ret);
        }
    }
    TP_TRACE_END(TP_MMC_META_FREE_BLOB, MMC_OK);
}

std::vector<MmcMemBlobPtr> MmcMemObjMeta::GetBlobs(const MmcBlobFilterPtr &filter, bool revert)
{
    std::vector<MmcMemBlobPtr> blobs;
    blobs.reserve(blobs_.size());
    for (auto blob : blobs_) {
        if ((blob != nullptr) && (blob->MatchFilter(filter) ^ revert)) {
            blobs.emplace_back(blob);
        }
    }
    blobs.shrink_to_fit();
    return blobs;
}

MmcMemObjMeta::BlobRange MmcMemObjMeta::BlobsView(const MmcBlobFilterPtr &filter, bool revert) const
{
    return BlobRange(blobs_, filter, revert);
}

bool MmcMemObjMeta::HasBlob(const MmcBlobFilterPtr &filter, bool revert) const
{
    if (blobs_.empty()) {
        return false;
    }

    auto blobs = BlobsView(filter, revert);
    return blobs.begin() != blobs.end();
}

void MmcMemObjMeta::GetBlobsDesc(std::vector<MmcMemBlobDesc> &blobsDesc, const MmcBlobFilterPtr &filter, bool revert)
{
    for (const auto &blob : BlobsView(filter, revert)) {
        blobsDesc.emplace_back(blob->GetDesc());
    }
}

Result MmcMemObjMeta::UpdateBlobsState(const std::string &key, const MmcBlobFilterPtr &filter, uint64_t operateId,
                                       BlobActionResult actRet)
{
    uint32_t opRankId = GetRankIdByOperateId(operateId);
    uint32_t opSeq = GetSequenceByOperateId(operateId);

    Result result = MMC_OK;
    for (auto blob : BlobsView(filter)) {
        auto ret = blob->UpdateState(key, opRankId, opSeq, actRet);
        if (ret != MMC_OK) {
            MMC_LOG_ERROR("Update rank:" << opRankId << ", seq:" << opSeq << " blob state by " << std::to_string(actRet)
                                         << " Fail!");
            result = MMC_ERROR;
        }
    }
    return result;
}

MediaType MmcMemObjMeta::MoveTo(bool down)
{
    MediaType mediaType = MediaType::MEDIA_NONE;
    for (auto blob : blobs_) {
        if (blob != nullptr) {
            mediaType = static_cast<MediaType>(blob->Type());
            break;
        }
    }

    return down ? MoveDown(mediaType) : MoveUp(mediaType);
}

MediaType MmcMemObjMeta::GetBlobType()
{
    for (auto blob : blobs_) {
        if (blob != nullptr) {
            return static_cast<MediaType>(blob->Type());
        }
    }
    return MediaType::MEDIA_NONE;
}

} // namespace mmc
} // namespace ock
