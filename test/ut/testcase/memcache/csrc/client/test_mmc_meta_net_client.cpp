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
#include <algorithm>
#include <cstdlib>

#include "gtest/gtest.h"

// Load dependencies before changing access to the client under test.
#include "mmc_common_includes.h"
#include "mmc_def.h"
#include "mmc_mem_blob.h"
#include "mmc_interval_map.h"
#include "mmc_client_local_gva_blob_tracker.h"
#include "mmc_ubs_io_proxy.h"
#include "mmc_thread_pool.h"
#include "mmc_msg_client_meta.h"
#include "mmc_bandwidth_collector.h"
#include "mmcache_store.h"

#define private public
#include "smem_bm_api.h"
#include "mmc_bm_proxy.h"
#include "mmc_meta_net_client.h"
#include "mmc_client_default.h"
#undef private

using namespace testing;
using namespace std;
using namespace ock::mmc;

/* ── Minimal fake NetEngine for testing HandleLinkBroken / Stop / Connect ─ */

class FakeNetEngine : public NetEngine {
public:
    Result Start(const NetEngineOptions &options) override
    {
        return MMC_OK;
    }

    void Stop() override
    {
        stopCalled = true;
    }

    Result ConnectToPeer(uint32_t peerId, const std::string &peerIp, uint16_t port, NetLinkPtr &newLink, bool isForce,
                         bool ignoreRankId = false) override
    {
        connectCalled = true;
        lastPeerId = peerId;
        lastPeerIp = peerIp;
        lastPort = port;
        lastForce = isForce;
        lastIgnoreRankId = ignoreRankId;
        return connectResult;
    }

    Result Call(uint32_t targetId, int16_t opCode, const char *reqData, uint32_t reqDataLen, char **respData,
                uint32_t &respDataLen, int32_t timeoutInSecond) override
    {
        if (opCode != ML_BATCH_SOFT_PIN_REQ) {
            return MMC_ERROR;
        }
        NetMsgUnpacker unpacker(std::string(reqData, reqDataLen));
        BatchSoftPinRequest request;
        EXPECT_EQ(request.Deserialize(unpacker), MMC_OK);
        softPinRequests.push_back(request);
        const size_t callIndex = softPinRequests.size() - 1U;
        const Result callResult = callIndex < softPinCallResults.size() ? softPinCallResults[callIndex] : MMC_OK;
        if (callResult != MMC_OK) {
            return callResult;
        }
        BatchSoftPinResponse response;
        response.results_ = softPinResults;
        NetMsgPacker packer;
        response.Serialize(packer);
        const auto data = packer.String();
        *respData = static_cast<char *>(std::malloc(data.size()));
        if (*respData == nullptr) {
            return MMC_MALLOC_FAILED;
        }
        std::copy(data.begin(), data.end(), *respData);
        respDataLen = static_cast<uint32_t>(data.size());
        return MMC_OK;
    }

    Result Send(uint32_t peerId, const char *reqData, uint32_t reqDataLen, int32_t timeoutInSecond) override
    {
        return MMC_ERROR;
    }

    bool stopCalled = false;
    bool connectCalled = false;
    uint32_t lastPeerId = 0;
    std::string lastPeerIp;
    uint16_t lastPort = 0;
    bool lastForce = false;
    bool lastIgnoreRankId = false;
    Result connectResult = MMC_OK;
    std::vector<BatchSoftPinRequest> softPinRequests;
    std::vector<Result> softPinCallResults;
    std::vector<Result> softPinResults{MMC_OK};
};

/* ── Existing UpdateServerUrl tests ──────────────────────────────────────── */

class TestMetaNetClient : public testing::Test {
public:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(TestMetaNetClient, UpdateServerUrl_NotStarted_ReturnsError)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto ret = client.UpdateServerUrl("tcp://10.0.0.1:6000");
    EXPECT_EQ(ret, MMC_NOT_STARTED);
}

TEST_F(TestMetaNetClient, UpdateServerUrl_SameUrl_NoChange)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    auto ret = client.UpdateServerUrl("tcp://127.0.0.1:5000");
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_EQ(client.ip_, "127.0.0.1");
    EXPECT_EQ(client.port_, 5000);
    EXPECT_EQ(client.serverUrl_, "tcp://127.0.0.1:5000");
}

TEST_F(TestMetaNetClient, UpdateServerUrl_DifferentIp_UpdatesFields)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    auto ret = client.UpdateServerUrl("tcp://10.0.0.1:6000");
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_EQ(client.ip_, "10.0.0.1");
    EXPECT_EQ(client.port_, 6000);
    EXPECT_EQ(client.serverUrl_, "tcp://10.0.0.1:6000");
}

TEST_F(TestMetaNetClient, UpdateServerUrl_DifferentPort_UpdatesFields)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    auto ret = client.UpdateServerUrl("tcp://127.0.0.1:7000");
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_EQ(client.ip_, "127.0.0.1");
    EXPECT_EQ(client.port_, 7000);
    EXPECT_EQ(client.serverUrl_, "tcp://127.0.0.1:7000");
}

/* ── Connect() ignoreRankId propagation tests ───────────────────────────── */

TEST_F(TestMetaNetClient, Connect_IgnoreRankIdTrue_StoresFlagAndPassesToEngine)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;

    auto ret = client.Connect("tcp://127.0.0.1:5000", true);
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_TRUE(client.ignoreRankId_);
    EXPECT_TRUE(rawEngine->connectCalled);
    EXPECT_TRUE(rawEngine->lastIgnoreRankId);
}

TEST_F(TestMetaNetClient, Connect_Default_IgnoreRankIdFalse)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;

    auto ret = client.Connect("tcp://127.0.0.1:5000");
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_FALSE(client.ignoreRankId_);
    EXPECT_TRUE(rawEngine->connectCalled);
    EXPECT_FALSE(rawEngine->lastIgnoreRankId);
}

/* ── Stop() tests: three-phase mutex approach, stopping_ flag ────────────── */

TEST_F(TestMetaNetClient, Stop_NotStarted_LeavesStoppingFalse)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    // started_ defaults to false; Stop() should return early without setting stopping_.
    client.Stop();
    EXPECT_FALSE(client.stopping_);
    EXPECT_FALSE(client.started_);
}

TEST_F(TestMetaNetClient, Stop_Started_SetsStoppingAndClearsStarted)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    // engine_ is nullptr; Stop() should still set flags and skip engine_->Stop().
    client.Stop();
    EXPECT_TRUE(client.stopping_);
    EXPECT_FALSE(client.started_);
    EXPECT_EQ(client.engine_.Get(), nullptr);
}

TEST_F(TestMetaNetClient, Stop_StartedWithEngine_CallsEngineStopAndClears)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine); // prevent premature deletion
    client.engine_ = rawEngine;

    client.Stop();
    // Stop() must set stopping_ and started_=false, call engine->Stop(), then null engine_.
    EXPECT_TRUE(client.stopping_);
    EXPECT_FALSE(client.started_);
    EXPECT_TRUE(rawEngine->stopCalled);
    EXPECT_EQ(client.engine_.Get(), nullptr);
}

/* ── HandleLinkBroken() tests: stopping_ early-exit ─────────────────────── */

TEST_F(TestMetaNetClient, HandleLinkBroken_StoppingTrue_AbortsBeforeConnect)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.stopping_ = true;

    NetLinkPtr nullLink;
    auto ret = client.HandleLinkBroken(nullLink);
    // Must return MMC_ERROR without calling ConnectToPeer.
    EXPECT_EQ(ret, MMC_ERROR);
    EXPECT_FALSE(rawEngine->connectCalled);
}

TEST_F(TestMetaNetClient, HandleLinkBroken_ConnectSucceeds_ReturnsOk)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    rawEngine->connectResult = MMC_OK;
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.stopping_ = false;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;

    NetLinkPtr nullLink;
    auto ret = client.HandleLinkBroken(nullLink);
    // ConnectToPeer returns OK and retryHandler_ is null → return MMC_OK.
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_TRUE(rawEngine->connectCalled);
}

TEST_F(TestMetaNetClient, HandleLinkBroken_WithRetryHandler_CallsHandler)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    rawEngine->connectResult = MMC_OK;
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.stopping_ = false;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;

    bool handlerCalled = false;
    client.retryHandler_ = [&handlerCalled]() -> int32_t {
        handlerCalled = true;
        return MMC_OK;
    };

    NetLinkPtr nullLink;
    auto ret = client.HandleLinkBroken(nullLink);
    // ConnectToPeer returns OK and retryHandler_ is set → call handler and return its result.
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_TRUE(rawEngine->connectCalled);
    EXPECT_TRUE(handlerCalled);
}

TEST_F(TestMetaNetClient, HandleLinkBroken_EngineNullptr_ReturnsNotInitialized)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    // engine_ defaults to nullptr; HandleLinkBroken must return early.
    client.stopping_ = false;

    NetLinkPtr nullLink;
    auto ret = client.HandleLinkBroken(nullLink);
    EXPECT_EQ(ret, MMC_NOT_INITIALIZED);
}

TEST_F(TestMetaNetClient, Stop_CalledTwice_SecondCallIsNoOp)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.started_ = true;
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;

    client.Stop();
    EXPECT_TRUE(rawEngine->stopCalled);
    EXPECT_FALSE(client.started_);
    EXPECT_EQ(client.engine_.Get(), nullptr);

    // Reset flag to verify second Stop() does not call engine->Stop() again.
    rawEngine->stopCalled = false;
    client.Stop();
    EXPECT_FALSE(rawEngine->stopCalled);
}

/* ── ApplyDiscoveredServerUrl() tests ───────────────────────────────────── */

TEST_F(TestMetaNetClient, ApplyDiscoveredServerUrl_EmptyUrl_ReturnsErrorAndKeepsState)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    // 新 leader 地址尚未登记（KEY_META_SERVICE_ADDR 写入间隙）
    client.discoverUrlFunc_ = []() -> std::string { return ""; };
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    bool switched = false;
    auto ret = client.ApplyDiscoveredServerUrl(switched);
    EXPECT_EQ(ret, MMC_ERROR);
    EXPECT_FALSE(switched);
    EXPECT_EQ(client.serverUrl_, "tcp://127.0.0.1:5000");
}

TEST_F(TestMetaNetClient, ApplyDiscoveredServerUrl_SameAddress_IdempotentSkip)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.discoverUrlFunc_ = []() -> std::string { return "tcp://127.0.0.1:5000"; };
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    bool switched = false;
    auto ret = client.ApplyDiscoveredServerUrl(switched);
    // 地址与当前一致：幂等命中，不切换、不改状态
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_FALSE(switched);
    EXPECT_EQ(client.serverUrl_, "tcp://127.0.0.1:5000");
}

TEST_F(TestMetaNetClient, ApplyDiscoveredServerUrl_DifferentAddress_UpdatesServerUrlOnly)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    client.discoverUrlFunc_ = []() -> std::string { return "tcp://10.0.0.1:6000"; };
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";

    bool switched = false;
    auto ret = client.ApplyDiscoveredServerUrl(switched);
    // 核心不变量：只更新 serverUrl_（期望目标），ip_/port_ 仍反映实际连接地址，
    // 仅由 ResolveAndConnect 成功后赋值（延迟赋值修复）
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_TRUE(switched);
    EXPECT_EQ(client.serverUrl_, "tcp://10.0.0.1:6000");
    EXPECT_EQ(client.ip_, "127.0.0.1");
    EXPECT_EQ(client.port_, 5000U);
}

/* ── HandleServerChangedNotify() tests ──────────────────────────────────── */

TEST_F(TestMetaNetClient, ServerChangedNotify_NoDiscoverFunc_ReturnsOkWithoutConnect)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.started_ = true;
    client.stopping_ = false;
    // discoverUrlFunc_ 保持为空：无从得知新 leader 地址，不做任何处理

    auto ret = client.HandleServerChangedNotify();
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_FALSE(rawEngine->connectCalled);
}

TEST_F(TestMetaNetClient, ServerChangedNotify_ReconnectingInFlight_SkipsEarly)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.started_ = true;
    client.stopping_ = false;
    int discoverCount = 0;
    client.discoverUrlFunc_ = [&discoverCount]() -> std::string {
        discoverCount++;
        return "tcp://10.0.0.1:6000";
    };
    // 模拟 HandleLinkBroken 正在重连：Notify 必须让位且不触发 discover/connect
    client.reconnecting_ = true;

    auto ret = client.HandleServerChangedNotify();
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_EQ(discoverCount, 0);
    EXPECT_FALSE(rawEngine->connectCalled);
}

TEST_F(TestMetaNetClient, ServerChangedNotify_IdempotentAddress_NoReconnect)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.started_ = true;
    client.stopping_ = false;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";
    // discover 返回当前地址（HandleLinkBroken 已切完或地址未变）
    client.discoverUrlFunc_ = []() -> std::string { return "tcp://127.0.0.1:5000"; };

    auto ret = client.HandleServerChangedNotify();
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_FALSE(rawEngine->connectCalled);
    EXPECT_EQ(client.ip_, "127.0.0.1");
    EXPECT_EQ(client.port_, 5000U);
}

TEST_F(TestMetaNetClient, ServerChangedNotify_NewAddress_ConnectsForceAndUpdatesState)
{
    MetaNetClient client("tcp://127.0.0.1:5000", "test");
    auto *rawEngine = new FakeNetEngine();
    NetEnginePtr guard(rawEngine);
    client.engine_ = rawEngine;
    client.started_ = true;
    client.stopping_ = false;
    client.ip_ = "127.0.0.1";
    client.port_ = 5000;
    client.serverUrl_ = "tcp://127.0.0.1:5000";
    client.discoverUrlFunc_ = []() -> std::string { return "tcp://10.0.0.1:6000"; };
    bool handlerCalled = false;
    client.retryHandler_ = [&handlerCalled]() -> int32_t {
        handlerCalled = true;
        return MMC_OK;
    };

    auto ret = client.HandleServerChangedNotify();
    EXPECT_EQ(ret, MMC_OK);
    EXPECT_TRUE(rawEngine->connectCalled);
    EXPECT_EQ(rawEngine->lastPeerIp, "10.0.0.1");
    EXPECT_EQ(rawEngine->lastPort, 6000U);
    EXPECT_TRUE(rawEngine->lastForce); // 断链/切主重连必须 isForce=true
    EXPECT_TRUE(handlerCalled);        // 切主后需重新注册 BM
    // 连接成功后 ip_/port_ 才更新为实际连接地址（延迟赋值）
    EXPECT_EQ(client.serverUrl_, "tcp://10.0.0.1:6000");
    EXPECT_EQ(client.ip_, "10.0.0.1");
    EXPECT_EQ(client.port_, 6000U);
}

namespace {
class BatchPutEngine : public FakeNetEngine {
public:
    Result failure = MMC_LINK_NOT_FOUND;

    void Reply(int16_t op, const MsgBase &response)
    {
        NetMsgPacker packer;
        ASSERT_EQ(response.Serialize(packer), MMC_OK);
        replies_.emplace_back(op, packer.String());
    }

    Result Call(uint32_t, int16_t op, const char *, uint32_t, char **data, uint32_t &size, int32_t) override
    {
        if (next_ == replies_.size()) {
            return failure;
        }
        const auto &[expected, reply] = replies_[next_++];
        EXPECT_EQ(op, expected);
        *data = static_cast<char *>(std::malloc(reply.size()));
        if (*data == nullptr) {
            return MMC_MALLOC_FAILED;
        }
        std::copy(reply.begin(), reply.end(), *data);
        size = static_cast<uint32_t>(reply.size());
        return MMC_OK;
    }

private:
    std::vector<std::pair<int16_t, std::string>> replies_;
    size_t next_ = 0;
};

class BatchPutLogTest : public TestMetaNetClient {
protected:
    void SetUp() override
    {
        client_.metaNetClient_ = MmcMakeRef<MetaNetClient>("", "test");
        client_.metaNetClient_->engine_.Set(engine_.Get());
        client_.bmProxy_ = MmcMakeRef<MmcBmProxy>("test");
        client_.bmProxy_->handle_ = this;
        client_.aggregateIO_ = true;
        client_.aggregateNum_ = keys_.size();
        MFSmemApi::gSmemBmCopyBatch = [](smem_bm_t, smem_batch_copy_params_t *, smem_bm_copy_type_t,
                                         uint32_t) -> int32_t { return MMC_OK; };
        MmcClientDefault::gClientHandler = &client_;
        MmcOutLogger::Instance().SetLogLevel(ERROR_LEVEL);
    }

    void TearDown() override
    {
        MmcOutLogger::Instance().SetLogLevel(savedLevel_);
        MmcClientDefault::gClientHandler = savedClient_;
        MFSmemApi::gSmemBmCopyBatch = savedCopy_;
    }

    void ReplyAlloc(const std::vector<Result> &results)
    {
        BatchAllocResponse response;
        response.results_ = results;
        for (auto result : results) {
            response.blobs_.emplace_back();
            if (result == MMC_OK) {
                response.blobs_.back().emplace_back(0, reinterpret_cast<uint64_t>(&data_), sizeof(data_), MEDIA_DRAM,
                                                    ALLOCATED);
            }
            response.numBlobs_.push_back(response.blobs_.back().size());
        }
        engine_->Reply(ML_BATCH_ALLOC_REQ, response);
    }

    std::vector<int> PutLayers()
    {
        return store_.BatchPutFromLayers(keys_, {{&data_}, {&data_}}, {{sizeof(data_)}, {sizeof(data_)}});
    }

    MmcClientDefault *savedClient_ = MmcClientDefault::gClientHandler;
    smemBmCopyBatchFunc savedCopy_ = MFSmemApi::gSmemBmCopyBatch;
    LogLevel savedLevel_ = MmcOutLogger::Instance().GetLogLevel();
    MmcClientDefault client_{"batch_put"};
    MmcRef<BatchPutEngine> engine_ = MmcMakeRef<BatchPutEngine>();
    MmcacheStore store_;
    const std::vector<std::string> keys_{"a", "b"};
    char data_ = 0;
};

// 分配 RPC 失败时保留批次错误及原有返回值，不将未回填的占位值逐键打印。
TEST_F(BatchPutLogTest, BatchPutSkipsUnfilledKeyLogs)
{
    const std::vector<int> expected(keys_.size(), MMC_INVALID_PARAM);
    mmc_buffer buf{.addr = reinterpret_cast<uint64_t>(&data_), .type = MEDIA_DRAM, .offset = 0, .len = sizeof(data_)};
    std::vector<mmc_buffer> buffers(keys_.size(), buf);
    testing::internal::CaptureStdout();
    const auto flat = store_.BatchPutFrom(keys_, {&data_, &data_}, {sizeof(data_), sizeof(data_)});
    const auto layers = PutLayers();
    const auto scalar = store_.PutBatch(keys_, buffers, {});
    const auto log = testing::internal::GetCapturedStdout();

    EXPECT_EQ(flat, expected);
    EXPECT_EQ(layers, expected);
    EXPECT_EQ(scalar, MMC_INVALID_PARAM);
    EXPECT_NE(log.find("batch put alloc failed"), std::string::npos);
    EXPECT_EQ(log.find("Failed to put key "), std::string::npos);
}

// 两个 key 都已拷贝但更新断链时，均返回更新错误，批次错误不再逐键打印。
TEST_F(BatchPutLogTest, UpdateRpcFailureRejectsUnconfirmedWrites)
{
    ReplyAlloc({MMC_OK, MMC_OK});
    testing::internal::CaptureStdout();
    const auto results = PutLayers();
    const auto log = testing::internal::GetCapturedStdout();
    EXPECT_EQ(results, std::vector<int>(keys_.size(), MMC_LINK_NOT_FOUND));
    EXPECT_NE(log.find("batch put update state failed"), std::string::npos);
    EXPECT_EQ(log.find("Failed to put key "), std::string::npos);
}

// a 已重复，b 重试分配时批次也返回重复码，a 仍按成功处理，b 保留原错误。
TEST_F(BatchPutLogTest, DuplicateKeyTakesPriorityOverBatchError)
{
    ReplyAlloc({MMC_DUPLICATED_OBJECT, MMC_NOT_ENOUGH_MEMORY});
    engine_->Reply(ML_BATCH_UPDATE_REQ, BatchUpdateResponse{});
    engine_->failure = MMC_DUPLICATED_OBJECT;
    EXPECT_EQ(PutLayers(), (std::vector<int>{MMC_OK, MMC_NOT_ENOUGH_MEMORY}));
}

// 更新响应缺项时，保留 a 的分配错误和底层日志，避免在外层逐键重复打印同码错误。
TEST_F(BatchPutLogTest, ShortUpdateReplySkipsMatchingKeyLogs)
{
    ReplyAlloc({MMC_ERROR, MMC_OK});
    engine_->Reply(ML_BATCH_UPDATE_REQ, BatchUpdateResponse{});
    testing::internal::CaptureStdout();
    const auto results = PutLayers();
    const auto log = testing::internal::GetCapturedStdout();
    EXPECT_EQ(results, std::vector<int>(keys_.size(), MMC_ERROR));
    EXPECT_NE(log.find("Alloc blob failed for key a,"), std::string::npos);
    EXPECT_NE(log.find("batch put update state failed"), std::string::npos);
    EXPECT_EQ(log.find("Failed to put key "), std::string::npos);
}

// a 分配失败，b 更新断链，保留与批次不同码的 a 的逐键错误和日志。
TEST_F(BatchPutLogTest, UpdateFailureKeepsDifferentKeyError)
{
    ReplyAlloc({MMC_INVALID_PARAM, MMC_OK});
    testing::internal::CaptureStdout();
    const auto results = PutLayers();
    const auto log = testing::internal::GetCapturedStdout();
    EXPECT_EQ(results, (std::vector<int>{MMC_INVALID_PARAM, MMC_LINK_NOT_FOUND}));
    EXPECT_NE(log.find("Failed to put key a,"), std::string::npos);
    EXPECT_EQ(log.find("Failed to put key b,"), std::string::npos);
}

// 只重试 b 且更新断链时，a 已提交，只有 b 返回更新错误，不重复打印 b。
TEST_F(BatchPutLogTest, RetryUpdateFailureOnlyAffectsRetriedKey)
{
    ReplyAlloc({MMC_OK, MMC_NOT_ENOUGH_MEMORY});
    engine_->Reply(ML_BATCH_UPDATE_REQ, BatchUpdateResponse({MMC_OK}));
    ReplyAlloc({MMC_OK});
    testing::internal::CaptureStdout();
    const auto results = PutLayers();
    const auto log = testing::internal::GetCapturedStdout();
    EXPECT_EQ(results, (std::vector<int>{MMC_OK, MMC_LINK_NOT_FOUND}));
    EXPECT_EQ(log.find("Failed to put key "), std::string::npos);
}

// 只重试 b 且分配断链时，保留 a 的成功以及 b 上轮的空间不足错误。
TEST_F(BatchPutLogTest, RetryAllocFailurePreservesPreviousResults)
{
    ReplyAlloc({MMC_OK, MMC_NOT_ENOUGH_MEMORY});
    engine_->Reply(ML_BATCH_UPDATE_REQ, BatchUpdateResponse({MMC_OK}));
    EXPECT_EQ(PutLayers(), (std::vector<int>{MMC_OK, MMC_NOT_ENOUGH_MEMORY}));
}
} // namespace

using TestMmcMetaNetClient = TestMetaNetClient;

// 空批次直接成功，非法批次不上网；协议拒绝截断的请求、响应及未知操作。
TEST_F(TestMmcMetaNetClient, SoftPinBatchValidation)
{
    MmcClientDefault client("soft_pin");
    std::vector<Result> results{MMC_ERROR};
    EXPECT_EQ(client.SoftPinAdd({}, results), MMC_OK);
    EXPECT_TRUE(results.empty());
    EXPECT_EQ(client.SoftPinAdd({"ok", ""}, results), MMC_INVALID_PARAM);
    EXPECT_EQ(client.SoftPinAdd(std::vector<std::string>(MAX_BATCH_OP_COUNT + 1, "k"), results), MMC_INVALID_PARAM);
    NetMsgPacker packer;
    BatchSoftPinRequest invalid({"k"}, UINT8_MAX);
    invalid.Serialize(packer);
    NetMsgUnpacker badOp(packer.String()), noKeys(""), noResults("");
    EXPECT_NE(invalid.Deserialize(badOp), MMC_OK);
    EXPECT_NE(BatchSoftPinRequest{}.Deserialize(noKeys), MMC_OK);
    EXPECT_NE(BatchSoftPinResponse{}.Deserialize(noResults), MMC_OK);
}

// Zero retry budget sends once. Both mutations reuse their wire ID after a timeout.
TEST_F(TestMmcMetaNetClient, SoftPinRetryIdentity)
{
    constexpr uint32_t retryBudgetMs = 1000;
    const std::vector<std::string> keys{"soft_pin_retry"};
    for (auto op : {SOFT_PIN_ADD, SOFT_PIN_DEC}) {
        for (auto budget : {0U, retryBudgetMs}) {
            SCOPED_TRACE(budget);
            auto engine = MmcMakeRef<FakeNetEngine>();
            auto metaClient = MmcMakeRef<MetaNetClient>("", "test_soft_pin");
            metaClient->engine_.Set(engine.Get());
            engine->softPinCallResults = {MMC_TIMEOUT, MMC_OK};
            MmcClientDefault client("test_soft_pin");
            client.metaNetClient_.Set(metaClient.Get());
            client.rpcRetryTimeOut_.store(budget);

            std::vector<Result> results;
            constexpr uint64_t ttlMs = 150;
            const Result ret = client.BatchSoftPin(op, keys, results, ttlMs);
            EXPECT_EQ(ret, budget ? MMC_OK : MMC_TIMEOUT);
            ASSERT_EQ(engine->softPinRequests.size(), budget ? 2U : 1U);
            const auto id = engine->softPinRequests.front().requestId_;
            EXPECT_EQ(id == 0, budget == 0);
            for (const auto &request : engine->softPinRequests) {
                EXPECT_EQ(request.requestId_, id);
                EXPECT_EQ(request.retryTimeoutMs_, budget);
                EXPECT_EQ(request.ttlMs_, ttlMs);
                EXPECT_EQ(request.keys_, keys);
                EXPECT_EQ(request.action_, op);
            }
            if (budget)
                EXPECT_EQ(results, std::vector<Result>{MMC_OK});
        }
    }
}
