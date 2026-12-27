#include "flat_executor_ut_common.h"

#include <ydb/core/tablet_flat/cache/cache.h>
#include <shared_cache_counters.h>
#include <shared_cache_events_lf.h>
#include <util/system/sanitizers.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/library/testlib/helpers.h>

#include <deque>

namespace NKikimr::NSharedCache {

using namespace NTabletFlatExecutor;

enum : ui32  {
    TableId = 101,
    Table2Id = 102,
    KeyColumnId = 1,
    ValueColumnId = 2,
    // Family of the value column, in its own room, when a test needs it cached separately
    ValueFamilyId = 202,
    ValueFamilyRoom = 103,
    ValueFamilyChannel = 3,
};

using TRetriedCounters = TVector<ui32>;
using namespace NSharedCache;

enum class EValueRoom {
    Default,   // the value column stays in the leader family
    Regular,   // the value column gets its own room and family, kept regular
    InMemory,  // the value column gets its own room and family, kept in memory
};

void Increment(TRetriedCounters& retried, ui32 attempts) {
    if (attempts >= retried.size()) {
        retried.resize(attempts + 1);
    }
    retried.at(attempts)++;
}

struct TTxInitSchema : public ITransaction {

    TTxInitSchema(ui32 tableId = NSharedCache::TableId, bool tryKeepInMemory = false, std::optional<ui32> channel = {},
            EValueRoom valueRoom = EValueRoom::Default)
        : TableId(tableId)
        , TryKeepInMemory(tryKeepInMemory)
        , Channel(channel)
        , ValueRoom(valueRoom)
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (txc.DB.GetScheme().GetTableInfo(TableId))
            return true;

        CompactionPolicy->MinBTreeIndexNodeSize = 128;

        txc.DB.Alter()
            .AddTable("test" + ToString(ui32(TableId)), TableId)
            .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
            .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
            .AddColumnToKey(TableId, KeyColumnId)
            .SetCompactionPolicy(TableId, *CompactionPolicy);

        if (TryKeepInMemory) {
            txc.DB.Alter()
                .SetFamilyCacheMode(TableId, NTable::TColumn::LeaderFamily, NTable::NPage::ECacheMode::TryKeepInMemory);
        }

        if (ValueRoom != EValueRoom::Default) {
            // The value column gets its own room, so its pages and the table's B-tree live in
            // different page collections.
            txc.DB.Alter()
                .SetRoom(TableId, ValueFamilyRoom, ValueFamilyChannel, {ValueFamilyChannel}, ValueFamilyChannel)
                .AddFamily(TableId, ValueFamilyId, ValueFamilyRoom)
                .AddColumnToFamily(TableId, ValueColumnId, ValueFamilyId);

            if (ValueRoom == EValueRoom::InMemory) {
                txc.DB.Alter()
                    .SetFamilyCacheMode(TableId, ValueFamilyId, NTable::NPage::ECacheMode::TryKeepInMemory);
            }
        }

        if (Channel) {
            txc.DB.Alter()
                .SetRoom(TableId, 1, *Channel, {*Channel}, *Channel)
                .AddFamily(TableId, NTable::TColumn::LeaderFamily, 1);
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

    NLocalDb::TCompactionPolicyPtr CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    ui32 TableId;
    bool TryKeepInMemory;
    std::optional<ui32> Channel;
    EValueRoom ValueRoom = EValueRoom::Default;
};

struct TTxWriteRow : public ITransaction {
    ui32 TableId;
    i64 Key;
    TString Value;

    explicit TTxWriteRow(ui32 tableId, i64 key, TString value)
        : TableId(tableId)
        , Key(key)
        , Value(std::move(value))
    { }

    explicit TTxWriteRow(i64 key, TString value)
        : TTxWriteRow(NSharedCache::TableId, key, std::move(value))
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = NScheme::TInt64::TInstance(Key);

        const auto val = NScheme::TString::TInstance(Value);
        NTable::TUpdateOp ops{ ValueColumnId, NTable::ECellOp::Set, val };

        txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops });

        return true;
    }

    void Complete(const TActorContext&ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

struct TTxReadRows : public ITransaction {
    ui32 TableId;
    TVector<i64> Keys;
    TRetriedCounters& Retried;
    ui32 Attempts = 0;
    bool& Completed;

    TTxReadRows(ui32 tableId, TVector<i64> keys, TRetriedCounters& retried, bool& completed)
        : TableId(tableId)
        , Keys(keys)
        , Retried(retried)
        , Completed(completed)
    {
        Completed = false;
    }

    TTxReadRows(ui32 tableId, i64 key, TRetriedCounters& retried)
        : TTxReadRows(tableId, TVector<i64>{key}, retried, Completed_)
    { }

    TTxReadRows(TVector<i64> keys, TRetriedCounters& retried, bool& completed)
        : TTxReadRows(NSharedCache::TableId, keys, retried, completed)
    { }

    TTxReadRows(TVector<i64> keys, TRetriedCounters& retried)
        : TTxReadRows(keys, retried, Completed_)
    { }

    TTxReadRows(i64 key, TRetriedCounters& retried)
        : TTxReadRows(TVector<i64>{key}, retried)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        Increment(Retried, Attempts);
        Attempts++;

        bool ready = true;
        for (auto key : Keys) {
            TVector<TRawTypeValue> rawKey;
            rawKey.emplace_back(&key, sizeof(key), NScheme::TInt64::TypeId);

            TVector<NTable::TTag> tags;
            tags.push_back(KeyColumnId);
            tags.push_back(ValueColumnId);

            NTable::TRowState row;
            if (txc.DB.Select(TableId, rawKey, tags, row) == NTable::EReady::Page) {
                ready = false;
            }
        }

        return ready;
    }

    void Complete(const TActorContext& ctx) override {
        Completed = true;
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    bool Completed_;
};

struct TTxTryKeepInMemory : public ITransaction {
    ui32 TableId;
    bool TryKeepInMemory;

    TTxTryKeepInMemory(ui32 tableId, bool tryKeepInMemory)
        : TableId(tableId)
        , TryKeepInMemory(tryKeepInMemory)
    { }

    TTxTryKeepInMemory(bool tryKeepInMemory)
        : TTxTryKeepInMemory(NSharedCache::TableId, tryKeepInMemory)
    { }

    bool Execute(TTransactionContext &txc, const TActorContext &) override
    {
        using namespace NTable::NPage;

        txc.DB.Alter()
            .SetFamilyCacheMode(TableId, 0, TryKeepInMemory ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);

        return true;
    }

    void Complete(const TActorContext &ctx) override
    {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

THolder<TCacheCounters> GetSharedPageCounters(TMyEnvBase& env) {
    return MakeHolder<TCacheCounters>(
        GetServiceCounters(env->GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
};

void LogCounters(THolder<TCacheCounters>& counters) {
    Cerr << "Counters: Active:" << counters->ActiveBytes->Val() << "/" << counters->ActiveLimitBytes->Val()
        << ", Passive:" << counters->PassiveBytes->Val()
        << ", Metadata:" << counters->MetadataBytes->Val()
        << ", Buffers:" << counters->BufferBytes->Val()
        << ", MemLimit:" << counters->MemLimitBytes->Val()
        << Endl;
}

void CheckCacheUsageWithMetadata(const TCacheCounters& counters) {
    const auto& cache = TCache::Get();
    UNIT_ASSERT_GT(counters.MetadataBytes->Val(), 0);
    UNIT_ASSERT_LE(cache.StorageBytes(), cache.CurrentLimit() + 1_MB);
}

void AssertBestEffortInMemory(const THolder<TCacheCounters>& counters, ui64 targetBytes) {
    UNIT_ASSERT_GT(counters->ActiveInMemoryBytes->Val(), 0);
    UNIT_ASSERT_LE(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(targetBytes));
}

void AssertInMemoryReads(const TRetriedCounters& retried) {
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{ 100 }));
}

void AssertReadRetries(const TRetriedCounters& retried, ui32 requests) {
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), requests);
    UNIT_ASSERT_LE(retried.size(), 6);
    for (size_t index = 1; index < retried.size(); ++index) {
        UNIT_ASSERT_LE(retried[index], retried[index - 1]);
    }
}

void AssertMinimalCacheResidency(const THolder<TCacheCounters>& counters) {
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(1_MB));
    UNIT_ASSERT_LE(counters->PassiveBytes->Val(), static_cast<i64>(1_MB));
    UNIT_ASSERT_LE(counters->ActivePages->Val() + counters->PassivePages->Val(), 10);
}

void WaitEvent(TMyEnvBase& env, ui32 eventType, ui32 requiredCount = 1) {
    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(eventType, requiredCount));
    env->DispatchEvents(options);
}

void WakeupSharedCache(TMyEnvBase& env);

void RestartAndClearCache(TMyEnvBase& env, ui64 memoryLimit = Max<ui64>()) {
    auto* core = &NSharedCache::TCache::Get();
    env.SendSync(new TEvents::TEvPoison, false, true);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));
    WaitEvent(env, NMemory::EvConsumerLimit);
    auto counters = GetSharedPageCounters(env);
    for (ui32 step = 0;
         step < 400 && counters->ActiveBytes->Val() + counters->PassiveBytes->Val() != 0; ++step)
    {
        WakeupSharedCache(env);
    }
    UNIT_ASSERT_VALUES_EQUAL_C(
        counters->ActiveBytes->Val() + counters->PassiveBytes->Val(), 0,
        "hot="
            << (core ? core->HotBytes() : 0)
            << " cold=" << (core ? core->ColdBytes() : 0)
            << " sticky=" << (core ? core->StickyBytes() : 0)
            << " keep=" << (core ? core->InMemoryColdBytes() : 0)
            << " in-flight=" << counters->LoadInFlyPages->Val()
            << " pending=" << counters->PendingRequests->Val());
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(memoryLimit));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
}

void SetupSharedCache(TMyEnvBase& env, ui64 limit = 8_MB, bool resetMemoryLimit = false,
    ui64 inMemoryInFlyLimit = 0,
    std::optional<ui64> softLimit = std::nullopt,
    double tryKeepInMemoryMaxRatio = 1.0)
{
    auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();

    auto config = request->Record.MutableConfig()->MutableSharedCacheConfig();
    config->SetMemoryLimit(limit);
    config->SetTryKeepInMemoryMaxRatio(tryKeepInMemoryMaxRatio);
    if (inMemoryInFlyLimit) {
        config->SetInMemoryInFlyLimit(inMemoryInFlyLimit);
    }

    env->Send(MakeSharedPageCacheId(), TActorId{}, request.Release());
    WaitEvent(env, NConsole::TEvConsole::EvConfigNotificationRequest);

    if (softLimit || resetMemoryLimit) {
        env->Send(
            MakeSharedPageCacheId(), TActorId{},
            new NMemory::TEvConsumerLimit(softLimit.value_or(limit)));
        WaitEvent(env, NMemory::EvConsumerLimit);
    }
}

// simulates other tablet shared cache usage
void WakeupSharedCache(TMyEnvBase& env) {
    env->Send(MakeSharedPageCacheId(), TActorId{}, new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCManual)));
    TWaitForFirstEvent<TKikimrEvents::TEvWakeup>(*env, [&](const auto& ev) {
        return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoGCManual)
            && env->FindActorName(ev->GetRecipientRewrite()) == "SAUSAGE_CACHE";
    }).Wait(TDuration::Seconds(5));
}

void AssertResidentWithinLimit(
    TMyEnvBase& env,
    const THolder<TCacheCounters>& counters,
    ui64 limit)
{
    auto* core = &NSharedCache::TCache::Get();
    UNIT_ASSERT(core);
    const i64 softBound = static_cast<i64>(limit + (limit ? 1_MB : 0));
    const ui64 currentBound = core->CurrentLimit() + 1_MB;
    for (ui32 step = 0; step < 400
         && (counters->ActiveBytes->Val() > softBound || core->PayloadUsage() > currentBound);
         ++step)
    {
        WakeupSharedCache(env);
    }
    // Cold is outside soft retention; physical usage also includes Cold and in-flight commitments.
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), softBound);
    UNIT_ASSERT_LE(core->PayloadUsage(), currentBound);
}

// Waits until the shared cache has nothing in flight, i.e. the in-memory preload (and the walk
// feeding it) has finished.
void WaitInFlyDrain(TMyEnvBase& env, THolder<TCacheCounters>& counters) {
    for (ui32 i = 0; i < 400 && counters->LoadInFlyPages->Val() != 0; ++i) {
        WakeupSharedCache(env);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyPages->Val(), 0);
}

void CheckNoIdlePageFetches(TMyEnvBase& env, THolder<TCacheCounters>& counters) {
    WaitInFlyDrain(env, counters);
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), counters->ActiveInMemoryBytes->Val());

    ui64 fetchedPages = 0;
    auto observer = env->AddObserver<NBlockIO::TEvFetch>([&](const auto& ev) {
        fetchedPages += ev->Get()->Pages.size();
    });
    for (ui32 i = 0; i < 10; ++i) {
        WakeupSharedCache(env);
    }
    UNIT_ASSERT_VALUES_EQUAL(fetchedPages, 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyPages->Val(), 0);
}

void DoReadRows(TMyEnvBase& env, TTxReadRows* read, bool retry = false) {
    env.SendSync(new NFake::TEvExecute{ read }, retry);

    WakeupSharedCache(env);
}

Y_UNIT_TEST_SUITE(TSharedPageCache) {

Y_UNIT_TEST(Limits) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 32_MB, true, 0, 8_MB);

    // write 300 rows, each ~100KB (~30MB)
    for (i64 key = 0; key < 300; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyBytes->Val(), 0);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_LE(counters->ActiveLimitBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 8_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(100_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 32_MB);
    UNIT_ASSERT_LE(counters->ActiveLimitBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 100_MB);

    auto* core = &NSharedCache::TCache::Get();
    const ui64 currentLimit = core->CurrentLimit();

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(6_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 6_MB);
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), currentLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), Min<ui64>(currentLimit, 6_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 6_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(3_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    AssertResidentWithinLimit(env, counters, 3_MB);
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), currentLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), Min<ui64>(currentLimit, 3_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 3_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));
    WaitEvent(env, NMemory::EvConsumerLimit);
    WakeupSharedCache(env);
    UNIT_ASSERT_LE(
        counters->ActiveBytes->Val(), static_cast<i64>(8_MB)); // Sticky pages may remain resident
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), currentLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 0);
}

Y_UNIT_TEST(Limits_Config) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 32_MB, false, 0, 8_MB);

    // write 300 rows, each ~100KB (~30MB)
    for (i64 key = 0; key < 300; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyBytes->Val(), 0);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_LE(counters->ActiveLimitBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 32_MB);

    SetupSharedCache(env, 100_MB);
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 100_MB);

    SetupSharedCache(env, 2_MB);
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 2_MB);
    UNIT_ASSERT_LE(counters->ActiveLimitBytes->Val(), static_cast<i64>(2_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 2_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(1_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    AssertResidentWithinLimit(env, counters, 1_MB);
    auto* core = &NSharedCache::TCache::Get();
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), 2_MB);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), 1_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 1_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 2_MB);

    SetupSharedCache(env, 1);
    LogCounters(counters);
    WakeupSharedCache(env);
    UNIT_ASSERT_LE(
        counters->ActiveBytes->Val(), static_cast<i64>(8_MB)); // Sticky pages may remain resident
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 1);
}

Y_UNIT_TEST(S5FIFO) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 100);

    RestartAndClearCache(env);

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 100);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 100);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 100);

    RestartAndClearCache(env);

    // read some key twice
    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    AssertReadRetries(retried, 1);

    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    AssertReadRetries(retried, 1);

    // simulate scan
    retried = {};
    for (i64 key = 1; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 99);

    // read the key again
    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    AssertReadRetries(retried, 1);

    RestartAndClearCache(env);

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 200);

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    AssertReadRetries(retried, 100);
}

Y_UNIT_TEST(BigCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 118);
}

// Section 3.5: V2 shared cache test.
// V2 parts absorb data/btree pages into EPage::Skip entries, so TMeta only
// declares structural pages. The page collection carries the real page count
// (structural + skip-absorbed) so the shared cache accounts for every page
// saved via TEvSaveCompactedPages. This test exercises the real compaction ->
// shared cache round-trip with V2 enabled.
Y_UNIT_TEST(BigCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // The compaction must not crash the shared cache. After compaction all
    // compacted pages are resident (active), nothing passive or evicted.
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);

    // Reads should be served from the resident compacted pages (cache hits).
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // After a cache restart, reads must re-fetch from blob storage and
    // repopulate the cache — the V2 page collection must still declare the
    // right page count so TEvRequest/TEvResult round-trips correctly.
    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
}

Y_UNIT_TEST(BTreeIndexV2RequiresBTreeIndex) {
    TMyEnvBase env;

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBFlatIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });
    SetupSharedCache(env, 1_MB, true);

    for (i64 key = 0; key < 10; ++key) {
        env.SendSync(new NFake::TEvExecute{
            new TTxWriteRow(key, TString(1024, char('a' + key))) });
    }

    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 10; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{10}));
}

//
// Column group integration test: V2 + column groups through compaction,
// shared cache, and reads from multiple page collections.
//
namespace {
    const ui32 GroupsValueColumn2Id = 3;

    struct TTxInitSchemaV2Groups : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            if (txc.DB.GetScheme().GetTableInfo(TableId))
                return true;

            CompactionPolicy->MinBTreeIndexNodeSize = 128;

            txc.DB.Alter()
                .AddTable("test_v2_groups", TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "val1", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "val2", GroupsValueColumn2Id, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId)
                .SetCompactionPolicy(TableId, *CompactionPolicy);

            // Room 1 for column group 1, using channel 2
            txc.DB.Alter()
                .SetRoom(TableId, 1, 2, {2}, 2)
                .AddFamily(TableId, 1, 1)
                .AddColumnToFamily(TableId, GroupsValueColumn2Id, 1);

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        NLocalDb::TCompactionPolicyPtr CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    };

    struct TTxWriteTwoValues : public ITransaction {
        i64 Key;
        TString Val1;
        TString Val2;

        TTxWriteTwoValues(i64 key, TString val1, TString val2)
            : Key(key), Val1(std::move(val1)), Val2(std::move(val2))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto key = NScheme::TInt64::TInstance(Key);
            const auto v1 = NScheme::TString::TInstance(Val1);
            const auto v2 = NScheme::TString::TInstance(Val2);
            NTable::TUpdateOp ops[] = {
                { ValueColumnId, NTable::ECellOp::Set, v1 },
                { GroupsValueColumn2Id, NTable::ECellOp::Set, v2 },
            };
            txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, ops);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxReadTwoValues : public ITransaction {
        i64 ReadKey;
        bool& Completed;

        TTxReadTwoValues(i64 key, bool& completed)
            : ReadKey(key), Completed(completed)
        {
            Completed = false;
        }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TVector<TRawTypeValue> rawKey;
            rawKey.emplace_back(&ReadKey, sizeof(ReadKey), NScheme::TInt64::TypeId);

            TVector<NTable::TTag> tags = { KeyColumnId, ValueColumnId, GroupsValueColumn2Id };
            NTable::TRowState row;
            return txc.DB.Select(TableId, rawKey, tags, row) != NTable::EReady::Page;
        }

        void Complete(const TActorContext& ctx) override {
            Completed = true;
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };
}

Y_UNIT_TEST(BigCache_BTreeIndex_V2_Groups) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchemaV2Groups() });

    SetupSharedCache(env, 20_MB, true);

    // Write 100 rows, each with 50KB in group 0 and 50KB in group 1 (~10MB total)
    for (i64 key = 0; key < 100; ++key) {
        TString val1(size_t(50 * 1024), char('a' + key % 26));
        TString val2(size_t(50 * 1024), char('A' + key % 26));
        env.SendSync(new NFake::TEvExecute{
            new TTxWriteTwoValues(key, std::move(val1), std::move(val2)) });
    }

    Cerr << "...compacting (v2 with column groups)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // Compaction must not crash and all compacted page collections must be
    // accepted by the shared cache.
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // Read back both column values — exercises both groups' data pages
    bool readOk = false;
    env.SendSync(new NFake::TEvExecute{ new TTxReadTwoValues(42, readOk) });
    UNIT_ASSERT_C(readOk, "Read of two column values failed after compaction");

    // Re-read — should be served from cache (no retries needed)
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // After a cache restart, reads must still work (page count round-trips correctly)
    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
}

Y_UNIT_TEST(BigCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 102);
}

Y_UNIT_TEST(MiddleCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertReadRetries(retried, 100);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_GT(counters->CacheMissBytes->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissBytes->Val(), static_cast<i64>(30_MB));
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissPages->Val(), 200);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertReadRetries(retried, 100);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_GT(counters->CacheMissBytes->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissBytes->Val(), static_cast<i64>(30_MB));
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissPages->Val(), 200);
}

Y_UNIT_TEST(MiddleCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertReadRetries(retried, 100);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_GT(counters->CacheMissBytes->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissBytes->Val(), static_cast<i64>(30_MB));
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissPages->Val(), 200);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertReadRetries(retried, 100);
    AssertResidentWithinLimit(env, counters, 8_MB);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_GT(counters->CacheMissBytes->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissBytes->Val(), static_cast<i64>(30_MB));
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_LE(counters->CacheMissPages->Val(), 200);
}

Y_UNIT_TEST(MinimalCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, false, 0, 0);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertMinimalCacheResidency(counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env, 0);
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
}

Y_UNIT_TEST(MinimalCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, false, 0, 0);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertMinimalCacheResidency(counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env, 0);
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Basics) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    constexpr ui64 softLimit = 30_MB;
    constexpr ui64 hardLimit = 32_MB;
    SetupSharedCache(env, hardLimit, true, 0, softLimit);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    auto* core = &NSharedCache::TCache::Get();
    UNIT_ASSERT(core);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), softLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), hardLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->HardLimit(), hardLimit);

    LogCounters(counters);
    UNIT_ASSERT_GE(
        counters->ActiveBytes->Val() + counters->PassiveBytes->Val(), static_cast<i64>(8_MB));
    UNIT_ASSERT_GE(counters->ActivePages->Val() + counters->PassivePages->Val(), 80);
    UNIT_ASSERT_LE(counters->ActivePages->Val() + counters->PassivePages->Val(), 119);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // The Regular working set exceeds CurrentLimit by itself, so reads must face eviction pressure.
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(400 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GT(retried.at(1), 0);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // The Keep reservation must retain the table while Regular reads compete for cache space.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    AssertInMemoryReads(retried);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    const i64 keepMissPagesBeforeRestart = counters->CacheMissInMemoryPages->Val();
    const i64 keepMissBytesBeforeRestart = counters->CacheMissInMemoryBytes->Val();
    RestartAndClearCache(env, softLimit);
    WaitInFlyDrain(env, counters);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GE(retried.at(1), 50);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // The Keep table must remain resident after tablet restart.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    AssertInMemoryReads(retried);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        counters->CacheMissInMemoryBytes->Val() - keepMissBytesBeforeRestart, 0);
    UNIT_ASSERT_VALUES_EQUAL(
        counters->CacheMissInMemoryPages->Val() - keepMissPagesBeforeRestart, 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // Leave room for V2 index pages as well as the 10 MiB Keep working set and ordinary rings.
    constexpr ui64 cacheLimit = 32_MB;
    SetupSharedCache(env, cacheLimit, true);

    auto writeAndCompact = [&](ui32 tableId, bool tryKeepInMemory) {
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(tableId, tryKeepInMemory) });
        const ui64 rowBytes = tryKeepInMemory ? 100_KB : 400_KB;
        for (i64 key = 0; key < 100; ++key) {
            TString value(size_t(rowBytes), char('a' + key % 26));
            env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(tableId, key, std::move(value)) });
        }
        env.SendSync(new NFake::TEvCompact(tableId));
        env.WaitFor<NFake::TEvCompacted>();
    };

    writeAndCompact(TableId, true);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // The Regular working set exceeds the current cache limit
    writeAndCompact(Table2Id, false);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }

    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(retried.size(), 1);

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    AssertInMemoryReads(retried);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, cacheLimit);
    WaitInFlyDrain(env, counters);

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }

    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(retried.size(), 1);

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    AssertInMemoryReads(retried);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_Enabling) {
    // Enabling in-memory mode after the part is loaded must load the V2 tree, not just the
    // pages enumerated in meta.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 32_MB, true, 0, 30_MB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Nothing of the part stays in the cache: the pages must be found by walking the tree.
    RestartAndClearCache(env, 30_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });

    WaitInFlyDrain(env, counters);

    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    AssertInMemoryReads(retried);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_AltRoom) {
    // The in-memory group is not the main one, so the B-tree itself belongs to the regular main
    // collection: the tree must still be walked, and its index pages fetched as ordinary pages.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 32_MB, true, 0, 30_MB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::InMemory) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Drop everything the compaction left in the cache: the tree has to be discovered again.
    RestartAndClearCache(env, 30_MB);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    // Reads also touch the key, which lives in the regular main group and is loaded on demand.
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // Making the main collection in-memory must restart the already completed alternate-room walk,
    // because its index pages now have to be reloaded into the in-memory tier.
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(30_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    const ui64 missesBeforeRead = counters->CacheMissInMemoryPages->Val();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), missesBeforeRead);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnly) {
    // The in-memory group is the main one, so the B-trees of all groups live in the in-memory
    // collection: the tree of the regular group must be preloaded as well, without its data pages.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // A proportional soft budget gives the small index working set enough tier slots
    SetupSharedCache(env, 12_MB, true, 0, 64_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true, {}, EValueRoom::Regular) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Drop everything the compaction left in the cache: the trees have to be discovered again.
    RestartAndClearCache(env, 64_KB);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    // The regular group's pages are fetched on demand, but its B-tree is not: no in-memory page
    // may be missed.
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    // ...and nothing of the regular group is pulled into the in-memory collection: only the pages of
    // the main collection (its own data and all groups' index nodes) are kept there.
    UNIT_ASSERT_LT(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(1_MB));
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnlyEnabling) {
    // Same as above, but the main collection becomes in-memory after the part is loaded: enabling it
    // must walk the trees of the other groups too, they live in that collection.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // A proportional soft budget gives the small index working set enough tier slots
    SetupSharedCache(env, 12_MB, true, 0, 64_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::Regular) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    RestartAndClearCache(env, 64_KB);

    // Keep the main family in memory; the value family stays in its own regular room.
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnlyReenabling) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // A proportional soft budget gives the small index working set enough tier slots
    SetupSharedCache(env, 12_MB, true, 0, 64_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::Regular) });
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();
    RestartAndClearCache(env, 64_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, false) });

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(64_KB));
    WaitEvent(env, NMemory::EvConsumerLimit);

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    const ui64 missesBeforeRead = counters->CacheMissInMemoryPages->Val();
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), missesBeforeRead);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_TinyInFlyLimit) {
    // A tight in-memory in-fly budget must only slow the preload down, not stall it: both the walk and
    // the loader send what fits and are re-driven as the fetches complete.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);
    bool watchFetches = false;
    bool sawSequentialIndexBatch = false;
    auto fetchObserver = env->AddObserver<NBlockIO::TEvFetch>([&](const auto& ev) {
        if (!watchFetches || ev->Get()->Priority != NBlockIO::EPriority::Bulk) {
            return;
        }

        ui64 indexBytes = 0;
        ui32 indexPages = 0;
        TPageOffset previous;
        for (const auto& pendingPage : ev->Get()->PendingPages) {
            const auto page = pendingPage.Location();
            if (page.Type != NTable::NPage::EPage::BTreeIndexV2) {
                continue;
            }
            UNIT_ASSERT(page.Offset.IsByteOffset());
            if (indexPages) {
                UNIT_ASSERT_LT(previous.AsByteOffset(), page.Offset.AsByteOffset());
            }
            previous = page.Offset;
            indexBytes += page.Size;
            ++indexPages;
        }
        if (indexPages >= 2) {
            UNIT_ASSERT_LE(indexBytes, NBlockIO::BlockSize);
            sawSequentialIndexBatch = true;
        }
    });

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 32_MB, true, /*inMemoryInFlyLimit=*/160_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    watchFetches = true;
    RestartAndClearCache(env, 32_MB);
    WaitInFlyDrain(env, counters);
    UNIT_ASSERT(sawSequentialIndexBatch);

    AssertBestEffortInMemory(counters, 10_MB);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_LE(counters->CacheMissInMemoryPages->Val(), 55);
}

void CheckTableLargerThanInMemoryTier(bool bTreeIndexV2, bool limitedRatio, bool lockFree) {
    TMyEnvBase env(8_MB, std::nullopt, lockFree);
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    if (bTreeIndexV2) {
        env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    }
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    const ui64 cacheLimit = limitedRatio ? 32_MB : 2_MB;
    if (lockFree) {
        SetupSharedCache(env, 32_MB, true, 0, cacheLimit);
    } else {
        SetupSharedCache(env, cacheLimit, true, 0, std::nullopt, limitedRatio ? 0.0625 : 1.0);
    }

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // The part is about 20 MiB, ten times larger than the in-memory tier.
    for (i64 key = 0; key < 200; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    if (bTreeIndexV2) {
        LogCounters(counters);
    }
    if (lockFree) {
        UNIT_ASSERT_LT(counters->ActiveBytes->Val(), static_cast<i64>(cacheLimit));
        // The LF gauge also includes Regular pages of collections in TryKeepInMemory mode
        auto& cache = TCache::Get();
        const ui64 keepLimit = cache.InMemoryLimit();
        UNIT_ASSERT_LE(keepLimit, cacheLimit);
        UNIT_ASSERT_LE(cache.InMemoryOwnedBytes(), keepLimit);
    } else {
        UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(cacheLimit));
        UNIT_ASSERT_LT(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
    }
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB));

    TRetriedCounters retried;
    for (i64 key = 199; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
        if (!lockFree) {
            UNIT_ASSERT_LE(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);
    UNIT_ASSERT(retried.size() <= 10);
    if (!lockFree) {
        CheckNoIdlePageFetches(env, counters);
    }
}

Y_UNIT_TEST_TWIN(TryKeepInMemoryMode_BTreeIndex_V2_TableLargerThanMemory, LimitedRatio) {
    CheckTableLargerThanInMemoryTier(true, LimitedRatio, false);
}

Y_UNIT_TEST_TWIN(TryKeepInMemoryMode_TableLargerThanMemory, LimitedRatio) {
    CheckTableLargerThanInMemoryTier(false, LimitedRatio, false);
}

Y_UNIT_TEST_TWIN(TryKeepInMemoryMode_TableLargerThanMemory_LockFree, BTreeIndexV2) {
    CheckTableLargerThanInMemoryTier(BTreeIndexV2, false, true);
}

Y_UNIT_TEST(TryKeepInMemoryMode_ReloadEvictedPage_Touched) {
    // Regression: reloading a touched page into a full in-memory tier must not keep evicting partners.
    // Precondition: the table is larger than the in-memory tier, so the tier stays full.
    // Detector: bounded scan reloads and no fetches or evictions during idle maintenance.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);
    i64 evictedPages = 0;
    i64 fetchedPages = 0;
    auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvInMemoryPageEvicted::EventType) {
            ++evictedPages;
        } else if (ev->GetTypeRewrite() == NBlockIO::TEvFetch::EventType) {
            fetchedPages += ev->Get<NBlockIO::TEvFetch>()->PageCount();
        }
    });

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 2_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 200 rows, each ~100KB (~20MB), ~10x the shared cache limit
    for (i64 key = 0; key < 200; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();
    WaitInFlyDrain(env, counters);

    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB));

    // A scan over the table: the first pass populates and exercises the in-memory tier, retries
    // are expected because a part larger than the cache cannot be fully resident.
    TRetriedCounters retried;
    for (i64 key = 199; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);

    // Repeated scans must not turn into runaway eviction churn (the table is ~10x the cache).
    WaitInFlyDrain(env, counters);
    env->SimulateSleep(TDuration::MilliSeconds(1));
    const auto& cache = TCache::Get();
    const ui64 keepLimit = cache.InMemoryLimit();
    UNIT_ASSERT_GT(keepLimit, 0);
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(keepLimit));
    UNIT_ASSERT_GE(cache.InMemoryTierReadyBytes(), keepLimit * 3 / 4);
    UNIT_ASSERT_LE(cache.InMemoryOwnedBytes(), keepLimit);
    const i64 evictionsAfterLoad = evictedPages;
    const i64 fetchesAfterLoad = fetchedPages;
    for (ui32 round = 0; round < 20; ++round) {
        retried = {};
        for (i64 key = 199; key >= 0; --key) {
            DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
        }
        UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);
        // Each WakeupSharedCache forces a cache maintenance pass
        WakeupSharedCache(env);
    }
    LogCounters(counters);

    // Allow at most three fetches or evictions per scanned row
    WaitInFlyDrain(env, counters);
    env->SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT_LE(evictedPages - evictionsAfterLoad, static_cast<i64>(20 * 200 * 3));
    UNIT_ASSERT_LE(fetchedPages - fetchesAfterLoad, static_cast<i64>(20 * 200 * 3));
    UNIT_ASSERT_LE(evictedPages, static_cast<i64>(10000));

    // Idle maintenance must not start reloads or evict partners
    const i64 evictionsBeforeIdle = evictedPages;
    const i64 fetchesBeforeIdle = fetchedPages;
    for (ui32 i = 0; i < 10; ++i) {
        WakeupSharedCache(env);
    }
    env->SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT_VALUES_EQUAL(evictedPages, evictionsBeforeIdle);
    UNIT_ASSERT_VALUES_EQUAL(fetchedPages, fetchesBeforeIdle);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Enabling) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    constexpr ui64 softLimit = 30_MB;
    constexpr ui64 hardLimit = 32_MB;
    SetupSharedCache(env, hardLimit, true, 0, softLimit);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    auto* core = &NSharedCache::TCache::Get();
    UNIT_ASSERT(core);
    UNIT_ASSERT_VALUES_EQUAL(core->SoftLimit(), softLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->CurrentLimit(), hardLimit);
    UNIT_ASSERT_VALUES_EQUAL(core->HardLimit(), hardLimit);

    LogCounters(counters);
    const i64 residentBytes = counters->ActiveBytes->Val() + counters->PassiveBytes->Val();
    UNIT_ASSERT_GT(residentBytes, static_cast<i64>(8_MB));
    UNIT_ASSERT_LE(residentBytes, static_cast<i64>(10_MB));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // Enable in-memory for first table
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // The Regular working set exceeds CurrentLimit by itself, so reads must face eviction pressure.
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(400 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GT(retried.at(1), 0);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // The Keep reservation must retain the table while Regular reads compete for cache space.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    AssertInMemoryReads(retried);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    const i64 keepMissBytesBeforeRestart = counters->CacheMissInMemoryBytes->Val();
    const i64 keepMissPagesBeforeRestart = counters->CacheMissInMemoryPages->Val();
    RestartAndClearCache(env, softLimit);
    WaitInFlyDrain(env, counters);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GE(retried.at(1), 50);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // Preload must retain the Keep table after restart.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    AssertInMemoryReads(retried);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        counters->CacheMissInMemoryBytes->Val() - keepMissBytesBeforeRestart, 0);
    UNIT_ASSERT_VALUES_EQUAL(
        counters->CacheMissInMemoryPages->Val() - keepMissPagesBeforeRestart, 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Disabling) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);

    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 32_MB, true, 0, 30_MB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_GE(
        counters->ActiveBytes->Val() + counters->PassiveBytes->Val(), static_cast<i64>(8_MB));
    UNIT_ASSERT_GE(counters->ActivePages->Val() + counters->PassivePages->Val(), 80);
    UNIT_ASSERT_LE(counters->ActivePages->Val() + counters->PassivePages->Val(), 119);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    AssertBestEffortInMemory(counters, 10_MB);

    // Disable in-memory
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, false) });

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // The Regular working set exceeds the current cache limit
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(400 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    // Regular pages may be evicted while both tables compete for the cache budget
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // read from previously-in-memory table, should be preempted
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    // N.B.: because the sizeof(TPage) increase (112→120)
    // can get one extra retry round and  shifted GC timing
    // one page can stay Evicted (Passive) at the check point, needing an extra I/O.
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GT(retried.at(1), 0);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, 30_MB);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT(retried.size() >= 2 && retried.size() <= 5);
    UNIT_ASSERT_GE(retried.at(1), 50);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // read from previously-in-memory table, should not be preloaded
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 100);
    UNIT_ASSERT_LE(retried.size(), 5);
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(32_MB));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_AfterCompaction) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // Leave cache space for the 10 MiB Keep reservation.
    SetupSharedCache(env, 64_MB, true, 0, 25_MB);

    // Count shared cache fetches for the in-memory table.
    ui64 inMemFetchesCount = 0;
    auto inMemFetchesObserver = env.Env.AddObserver<NBlockIO::TEvFetch>([&inMemFetchesCount] (const auto& ev) {
        // in-mem table will be created with channel 2
        if (ev->Get()->PageCollection->Label().Channel() == 2) {
            ++inMemFetchesCount;
        }
    });

    auto* firstSchema = new TTxInitSchema(TableId, true, 2);
    firstSchema->CompactionPolicy->InMemForceSizeToSnapshot = Max<ui64>();
    env.SendSync(new NFake::TEvExecute{ firstSchema });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 0 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 1 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
    // generations 2+ are not preserved in memory in the default user table compaction policy
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 2 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // The core's ring placement depends on page size; check the budget, not the legacy ring's exact occupancy.
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // make second table to try to preempt first table from cache
    auto* secondSchema = new TTxInitSchema(Table2Id, false, 3);
    // Preserve the first part's payload size independently of memtable arena capacity
    secondSchema->CompactionPolicy->InMemForceSizeToSnapshot = Max<ui64>();
    secondSchema->CompactionPolicy->InMemForceStepsToSnapshot = (16_MB + 200_KB - 1) / 200_KB;
    env.SendSync(new NFake::TEvExecute{ secondSchema });
    // write 100 rows, each ~200KB (~20MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(200 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    AssertBestEffortInMemory(counters, 10_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // Competing Regular reads must not displace pages within the Keep reservation.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    AssertInMemoryReads(retried);

    const ui64 fetchesBeforeRestart = inMemFetchesCount;

    RestartAndClearCache(env, 10_MB);
    env.Env.WaitFor(
        "Keep preload after restart",
        [&] {
            return inMemFetchesCount > fetchesBeforeRestart;
        },
        TDuration::Seconds(10));
    WaitInFlyDrain(env, counters);

    // there are some fetches after restart and cache cleaning (the exact number of fetch
    // batches depends on how index and data loads are split)
    UNIT_ASSERT_GT(inMemFetchesCount, fetchesBeforeRestart);

    // Read the regular table after clearing the cache.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    CheckCacheUsageWithMetadata(*counters);

    // At the lower limit Keep pages may be evicted, but every read must still complete.
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.front(), 100);
}

}

Y_UNIT_TEST_SUITE(TSharedPageCache_Transactions) {

void BasicSetup(TMyEnvBase& env) {
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 32_MB, false, 0, 0);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
}

void ManyPartsSetup(TMyEnvBase & env, bool enableBTreeIndex = false) {
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(enableBTreeIndex);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    TAutoPtr<TTxInitSchema> initSchema = new TTxInitSchema();
    initSchema->CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    initSchema->CompactionPolicy->InMemForceStepsToSnapshot = 1;
    for (auto& gen : initSchema->CompactionPolicy->Generations) {
        gen.ExtraCompactionPercent = 0;
        gen.ExtraCompactionMinSize = 100;
        gen.ExtraCompactionExpPercent = 0;
        gen.ExtraCompactionExpMaxSize = 0;
        gen.UpliftPartSize = 0;
    }
    env.SendSync(new NFake::TEvExecute{ initSchema });

    SetupSharedCache(env, 8_MB, false, 0, 0);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }
}

Y_UNIT_TEST(One_Transaction_One_Key) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows(33, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);
}

Y_UNIT_TEST(One_Transaction_Two_Keys) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows({33, 66}, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 7);
}

// Blocked requests never reach the actor to release their admissions before replay or retry
static void ReleaseBlockedAdmissions(NSharedCache::TEvRequest& request) {
    request.Pending.clear();
    request.Fetches.clear();
}

Y_UNIT_TEST(ResourcePressurePostponesTransactionAndRetriesReads) {
    TMyEnvBase env;
    BasicSetup(env);
    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);
    TRetriedCounters retried;
    bool completed = false;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({ 33, 66 }, retried, completed) });
    env.Env.WaitFor(
        "first transaction page request",
        [&] {
            return block.size() == 1;
        },
        TDuration::Seconds(10));
    block.Unblock();
    env.Env.WaitFor(
        "transaction request after pinning index pages",
        [&] {
            return block.size() == 1;
        },
        TDuration::Seconds(10));
    auto request = block.front();
    block.pop_front();
    block.Stop();
    UNIT_ASSERT(request->Get()->WaitPad);
    ReleaseBlockedAdmissions(*request->Get());
    auto* result = new NSharedCache::TEvResult(
        request->Get()->PageCollection, NKikimrProto::RACE, request->Get()->Cookie,
        NSharedCache::TEvResult::TOptions{
            .ResourcePressure = true, .WaitPad = request->Get()->WaitPad, .CoreRoute = true });
    const auto before = retried;
    env->Send(request->Sender, MakeSharedPageCacheId(), result, 0, request->Cookie);
    env.Env.SimulateSleep(TDuration::MilliSeconds(10));
    UNIT_ASSERT(!completed);
    UNIT_ASSERT_VALUES_EQUAL(retried, before);
    auto* ready = new NSharedCache::TEvResult(
        request->Get()->PageCollection, NKikimrProto::OK, request->Get()->Cookie,
        NSharedCache::TEvResult::TOptions{
            .ResourcesReady = true, .WaitPad = request->Get()->WaitPad, .CoreRoute = true });
    env->Send(request->Sender, MakeSharedPageCacheId(), ready, 0, request->Cookie);
    env.Env.WaitFor(
        "transaction retries after memory postponement",
        [&] {
            return completed;
        },
        TDuration::Seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 1);
    UNIT_ASSERT(retried.size() > 2);
}

struct TResourceTerminationState {
    ui32 Executions = 0;
    ui32 Terminations = 0;
    bool Completed = false;
    bool Destroyed = false;
};

struct TTxReadRowsWithResourceTermination : TTxReadRows {
    TTxReadRowsWithResourceTermination(
            TVector<i64> keys,
            TRetriedCounters& retried,
            TResourceTerminationState& state,
            ui32 prefixRows = 0)
        : TTxReadRows(std::move(keys), retried, state.Completed)
        , State(state)
        , PrefixRows(prefixRows)
    {}

    ~TTxReadRowsWithResourceTermination() override {
        State.Destroyed = true;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        ++State.Executions;
        if (!PrefixRows) {
            return TTxReadRows::Execute(txc, ctx);
        }
        if (!MemoryRequested) {
            MemoryRequested = true;
            txc.RequestMemory(1_MB);
            return false;
        }
        bool ready = true;
        for (ui32 index = 0; index < Keys.size(); ++index) {
            const i64 key = Keys[index];
            const TRawTypeValue rawKey[] = {
                TRawTypeValue(
                    &key, sizeof(key), NScheme::TInt64::TypeId),
            };
            const NTable::TTag tags[] = { KeyColumnId, ValueColumnId };
            NTable::TRowState row;
            const auto status = txc.DB.Select(TableId, rawKey, tags, row);
            if (status == NTable::EReady::Page) {
                if (index < PrefixRows) {
                    return false;
                }
                ready = false;
            } else {
                UNIT_ASSERT(status == NTable::EReady::Data);
                UNIT_ASSERT_VALUES_EQUAL(row.Get(0).AsValue<i64>(), key);
                UNIT_ASSERT_VALUES_EQUAL(row.Get(1).AsBuf(), TString(96, 'x'));
            }
        }
        return ready;
    }

    void Terminate(ETerminationReason reason, const TActorContext& ctx) override {
        UNIT_ASSERT(reason == ETerminationReason::MemoryLimitExceeded);
        ++State.Terminations;
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

    TResourceTerminationState& State;
    const ui32 PrefixRows;
    bool MemoryRequested = false;
};

void CheckOversizedTransactionResult(bool pressure, bool grantFirst, bool cancel = false) {
    TRetriedCounters retried;
    TResourceTerminationState state;
    ui64 transactionId = 0;
    bool cancelled = false;
    TMyEnvBase env;
    BasicSetup(env);
    TBlockEvents<NSharedCache::TEvRequest> requests(env.Env);
    env.SendAsync(
        new NFake::TEvCall([&](NFlatExecutorSetup::IExecutor* executor, const TActorContext&) {
            TAutoPtr<ITransaction> transaction(
                new TTxReadRowsWithResourceTermination({ 33, 66 }, retried, state));
            transactionId = executor->Enqueue(std::move(transaction));
        }));
    env.Env.WaitFor(
        "first transaction page request",
        [&] {
            return requests.size() == 1;
        },
        TDuration::Seconds(10));
    requests.Unblock();
    env.Env.WaitFor(
        "transaction page request with retained pins",
        [&] {
            return requests.size() == 1;
        },
        TDuration::Seconds(10));
    auto request = requests.front();
    requests.pop_front();
    requests.Stop();
    const auto pad = request->Get()->WaitPad;
    UNIT_ASSERT(pad && pad->RetainedCollections.empty());
    UNIT_ASSERT(pad->HasPinnedPages.load(std::memory_order_acquire));
    ReleaseBlockedAdmissions(*request->Get());
    const ui32 executions = state.Executions;
    const auto reply = [&](bool oversized, bool ready, bool resourcePressure) {
        auto result = MakeHolder<NSharedCache::TEvResult>(
            request->Get()->PageCollection,
            ready           ? NKikimrProto::OK
                : oversized ? NKikimrProto::ERROR
                            : NKikimrProto::RACE,
            request->Get()->Cookie,
            NSharedCache::TEvResult::TOptions{
                .ResourcePressure = resourcePressure,
                .ResourcesReady = ready,
                .WorkingSetTooLarge = oversized,
                .WaitPad = pad,
                .CoreRoute = true,
            });
        env.Env.Send(
            new IEventHandle(
                request->Sender, MakeSharedPageCacheId(), result.Release(), 0, request->Cookie),
            0, true);
    };
    using TAllocation = NResourceBroker::TEvResourceBroker::TEvResourceAllocated;
    std::deque<TAllocation::TPtr> allocations;
    bool holdAllocations = true;
    auto allocationObserver = env.Env.AddObserver<TAllocation>([&](auto& ev) {
        if (holdAllocations && ev->GetRecipientRewrite() == request->Sender && ev->Get()->Cookie) {
            allocations.push_back(std::move(ev));
        }
    });
    const auto grant = [&] {
        TWaitForFirstEvent<TAllocation> delivered(env.Env, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == request->Sender && bool(ev->Get()->Cookie);
        });
        holdAllocations = false;
        while (!allocations.empty()) {
            const ui32 nodeIndex =
                allocations.front()->GetRecipientRewrite().NodeId() - env.Env.GetFirstNodeId();
            env.Env.Send(allocations.front().Release(), nodeIndex, true);
            allocations.pop_front();
        }
        delivered.Wait(TDuration::Seconds(10));
    };
    if (pressure) {
        reply(false, false, true);
        env.Env.WaitFor(
            "transaction broker allocation is pending",
            [&] {
                return allocations.size() == 1;
            },
            TDuration::Seconds(10));
        if (grantFirst) {
            grant();
        }
    }
    if (cancel) {
        env.SendAsync(
            new NFake::TEvCall([&](NFlatExecutorSetup::IExecutor* executor, const TActorContext&) {
                cancelled = executor->CancelTransaction(transactionId);
            }));
        env.Env.WaitFor(
            "pending transaction is cancelled",
            [&] {
                return cancelled;
            },
            TDuration::Seconds(10));
    }
    TWaitForFirstEvent<NSharedCache::TEvResult> refused(env.Env, [&](const auto& ev) {
        return ev->GetRecipientRewrite() == request->Sender
            && ev->Get()->WorkingSetTooLarge
            && ev->Get()->WaitPad == pad;
    });
    reply(true, false, false);
    refused.Wait(TDuration::Seconds(10));
    if (pressure && !grantFirst) {
        UNIT_ASSERT(!state.Destroyed && !state.Completed);
        UNIT_ASSERT_VALUES_EQUAL(state.Terminations, 0);
        UNIT_ASSERT_VALUES_EQUAL(state.Executions, executions);
        grant();
    }
    env.Env.WaitFor(
        "transaction lifetime ends after resource refusal",
        [&] {
            return state.Destroyed;
        },
        TDuration::Seconds(10));
    UNIT_ASSERT(!state.Completed);
    UNIT_ASSERT_VALUES_EQUAL(state.Terminations, cancel ? 0 : 1);
    UNIT_ASSERT_VALUES_EQUAL(state.Executions, executions);
    if (!cancel) {
        env.WaitFor<TEvents::TEvWakeup>();
    }
    reply(false, true, false);
    reply(true, false, false);
    if (!pressure) {
        reply(false, false, false);
    }
    holdAllocations = false;
    env.Env.SimulateSleep(TDuration::MilliSeconds(10));
    bool healthyCompleted = false;
    TRetriedCounters healthyRetried;
    env.SendSync(new NFake::TEvExecute{
        new TTxReadRows(TVector<i64>{ 33 }, healthyRetried, healthyCompleted) });
    UNIT_ASSERT(healthyCompleted);
    UNIT_ASSERT_VALUES_EQUAL(state.Terminations, cancel ? 0 : 1);
}

Y_UNIT_TEST(ReviewR40OversizedWorkingSetTerminatesWhileWaitingForPages) {
    CheckOversizedTransactionResult(false, false);
}

Y_UNIT_TEST(ReviewR40OversizedWorkingSetWaitsForPendingMemoryAllocation) {
    CheckOversizedTransactionResult(true, false);
}

Y_UNIT_TEST(ReviewR40OversizedWorkingSetTerminatesAfterMemoryAllocation) {
    CheckOversizedTransactionResult(true, true);
}

Y_UNIT_TEST(ReviewR40CancellationWinsWhileOversizedWaitsForMemory) {
    CheckOversizedTransactionResult(true, false, true);
}

Y_UNIT_TEST(ReviewR40TransactionHandleWorkingSetIsRejectedEndToEnd) {
    TRetriedCounters retried;
    TResourceTerminationState state;
    TMyEnvBase env;
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    auto init = MakeHolder<TTxInitSchema>();
    init->CompactionPolicy->MinDataPageSize = 128;
    env.SendSync(new NFake::TEvExecute{ init.Release() });
    SetupSharedCache(env, 128_KB, true, 0, 0);
    auto& cache = TCache::Get();
    const ui64 handleLimit = cache.TargetHandleCount() - 2;
    const ui32 rows = handleLimit + 32;
    for (ui32 key = 0; key < rows; ++key) {
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, TString(96, 'x')) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();
    env.Env.WaitFor(
        "small cache capacity is stable",
        [&] {
            return !cache.NeedsCapacityMaintenance();
        },
        TDuration::Seconds(10));
    bool oversized = false;
    ui64 requiredHandles = 0;
    auto requests = env.Env.AddObserver<NSharedCache::TEvRequest>([&](auto& ev) {
        if (ev->Get()->WaitPad) {
            UNIT_ASSERT(ev->Get()->WaitPad->RetainedCollections.empty());
            UNIT_ASSERT_LE(
                ev->Get()->Locations().size(),
                cache.TargetHandleCount() - TCache::RequestHandleOverhead);
        }
    });
    auto results = env.Env.AddObserver<NSharedCache::TEvResult>([&](auto& ev) {
        if (!ev->Get()->WorkingSetTooLarge) {
            return;
        }
        oversized = true;
        const auto& pad = ev->Get()->WaitPad;
        UNIT_ASSERT(pad && pad->RetainedCollections.empty());
        UNIT_ASSERT_LT(pad->WorkingSetBytes, cache.CurrentLimit());
        requiredHandles = pad->WorkingSetPages.size();
        for (const auto& [_, pages] : pad->WorkingSetPages) {
            THashSet<ui64> offsets;
            for (const auto& page : pages) {
                offsets.insert(static_cast<ui64>(page.Offset));
            }
            requiredHandles += offsets.size();
        }
    });
    TVector<i64> keys;
    for (ui32 key = 0; key < rows; ++key) {
        keys.push_back(key);
    }
    // Each batch fits alone; retaining the prefix makes the second batch exceed handle capacity
    env.SendAsync(new NFake::TEvExecute{
        new TTxReadRowsWithResourceTermination(std::move(keys), retried, state, handleLimit / 2) });
    env.Env.WaitFor(
        "oversized transaction receives its real terminal result",
        [&] {
            return state.Terminations || state.Completed;
        },
        TDuration::Seconds(20));
    UNIT_ASSERT(oversized);
    UNIT_ASSERT_GT(requiredHandles, handleLimit);
    UNIT_ASSERT_VALUES_EQUAL(state.Terminations, 1);
    UNIT_ASSERT(state.Destroyed && !state.Completed);
    env.WaitFor<TEvents::TEvWakeup>();
}

// Replay the blocked request with Sticky admission hints before any waiter is registered
static void PrepareStickyReplay(NSharedCache::TEvRequest& request) {
    const auto locations = request.Locations();
    decltype(request.Pages) pages(locations.begin(), locations.end());
    ReleaseBlockedAdmissions(request);
    request.PreparedLocations = {};
    request.Pages = std::move(pages);
    request.Sticky.assign(request.Pages.size(), true);
}

Y_UNIT_TEST(ReviewR14ExecutorPublishesStickyPinsOnNextAttempt) {
    TMyEnvBase env;
    BasicSetup(env);
    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);
    TRetriedCounters retried;
    bool completed = false;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({ 33 }, retried, completed) });
    env.Env.WaitFor(
        "transaction's first page request",
        [&] {
            return block.size() == 1;
        },
        TDuration::Seconds(10));
    auto firstPad = block.front()->Get()->WaitPad;
    UNIT_ASSERT(firstPad);
    UNIT_ASSERT(!firstPad->HasPinnedPages.load());
    PrepareStickyReplay(*block.front()->Get());
    block.Unblock();

    env.Env.WaitFor(
        "transaction request while retaining a Sticky index page",
        [&] {
            return block.size() == 1;
        },
        TDuration::Seconds(10));
    const auto& nextPad = block.front()->Get()->WaitPad;
    UNIT_ASSERT(nextPad);
    UNIT_ASSERT(nextPad != firstPad);
    UNIT_ASSERT(nextPad->HasPinnedPages.load());
    UNIT_ASSERT(!completed);

    block.Stop().Unblock();
    env.Env.WaitFor(
        "transaction completes with Sticky pins",
        [&] {
            return completed;
        },
        TDuration::Seconds(10));
}

Y_UNIT_TEST(ReviewR14ExecutorPublishesPartialStickyResult) {
    TMyEnvBase env;
    ManyPartsSetup(env, true);
    TBlockEvents<NSharedCache::TEvRequest> block(env.Env, [](const auto& ev) {
        return bool(ev->Get()->WaitPad);
    });
    TRetriedCounters retried;
    bool completed = false;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({ 33, 66 }, retried, completed) });
    env.Env.WaitFor(
        "two collections requested by one transaction",
        [&] {
            return block.size() == 2;
        },
        TDuration::Seconds(10));
    auto request = block.front();
    block.pop_front();
    auto pad = request->Get()->WaitPad;
    UNIT_ASSERT(pad && pad == block.front()->Get()->WaitPad);
    UNIT_ASSERT_VALUES_EQUAL(pad->PendingRequests, 2);
    UNIT_ASSERT(!pad->HasPinnedPages.load());

    // Fetch real Sticky references without the transaction pad, so completion cannot publish its flag.
    const auto edge = env->AllocateEdgeActor();
    auto& original = *request->Get();
    PrepareStickyReplay(original);
    auto fetch = MakeHolder<NSharedCache::TEvRequest>(
        NBlockIO::EPriority::Fast, original.PageCollection, std::move(original.Pages),
        original.Cookie);
    fetch->Sticky = std::move(original.Sticky);
    env->Send(new IEventHandle(MakeSharedPageCacheId(), edge, fetch.Release(), 0, request->Cookie));
    auto loaded =
        env.Env.GrabEdgeEventRethrow<NSharedCache::TEvResult>(edge, TDuration::Seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(loaded->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT(!loaded->Get()->Pages.empty());
    for (const auto& page : loaded->Get()->Pages) {
        UNIT_ASSERT(page.Page.IsSticky());
    }
    UNIT_ASSERT(!pad->HasPinnedPages.load());

    auto result = MakeHolder<NSharedCache::TEvResult>(
        request->Get()->PageCollection, NKikimrProto::OK, request->Get()->Cookie,
        NSharedCache::TEvResult::TOptions{
            .Pages = std::move(loaded->Get()->Pages),
            .WaitPad = pad,
            .CoreRoute = true,
        });
    env->Send(new IEventHandle(
        request->Sender, MakeSharedPageCacheId(), result.Release(), 0, request->Cookie));
    env.Env.WaitFor(
        "executor retains the first collection's Sticky pages",
        [&] {
            return pad->PendingRequests == 1;
        },
        TDuration::Seconds(10));
    UNIT_ASSERT(pad->HasPinnedPages.load());
    UNIT_ASSERT(!completed);

    block.Stop().Unblock();
    env.Env.WaitFor(
        "transaction completes after the other collection arrives",
        [&] {
            return completed;
        },
        TDuration::Seconds(10));
    env->Send(MakeSharedPageCacheId(), edge, new NSharedCache::TEvUnregister);
}

Y_UNIT_TEST(One_Transaction_Two_Keys_Many_Parts) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    ManyPartsSetup(env);

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 96);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows({33, 66}, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 98);
}

Y_UNIT_TEST(Two_Transactions_One_Key) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried1, retried2;
    bool completed1, completed2;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried1, completed1) });
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried2, completed2) });

    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 2);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 6);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 4", [&]{ return completed1 && completed2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT(block.empty());
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 8);
}

Y_UNIT_TEST(Two_Transactions_Two_Keys) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried1, retried2;
    bool completed1, completed2;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried1, completed1) });
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({66}, retried2, completed2) });

    // b-tree index root is common page:
    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 2);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 6);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 4", [&]{ return completed1 && completed2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT(block.empty());
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 8);
}

Y_UNIT_TEST(Compaction) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried;
    bool completed;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried, completed) });

    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 1; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    const auto& request = block.front();
    const auto pad = request->Get()->WaitPad;
    const auto sender = request->Sender;
    const auto label = request->Get()->PageCollection->Label();
    UNIT_ASSERT(pad && !request->Get()->Locations().empty());
    const auto root = request->Get()->Locations().front().Offset;
    block.Stop();

    TWaitForFirstEvent<NSharedCache::TEvRequest> joined(env.Env, [&](const auto& ev) {
        const auto* msg = ev->Get();
        if (msg->ReadAhead && msg->PageCollection->Label() == label) {
            for (const auto& page : msg->Locations()) {
                if (page.Offset == root) {
                    return true;
                }
            }
        }
        return false;
    });
    TWaitForFirstEvent<NSharedCache::TEvDetach> detached(env.Env, [&](const auto& ev) {
        return ev->Sender == sender && ev->Get()->PageCollectionId == label;
    });
    TBlockEvents<NSharedCache::TEvResult> replies(env.Env, [&](const auto& ev) {
        return ev->Get()->WaitPad == pad;
    });

    env.SendSync(new NFake::TEvCompact(TableId));
    joined.Wait(TDuration::Seconds(10));
    // The compactor needs the original producer. Delay only the transaction's reply
    block.Unblock();
    detached.Wait(TDuration::Seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
    UNIT_ASSERT(!completed);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{ 1 }));
    replies.Stop().Unblock();

    // page collection invalidation activates waiting transactions:
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return completed; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 122);

    env->SimulateSleep(TDuration::Seconds(3));
    // nothing should crash
}

Y_UNIT_TEST(MiddleCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // After compaction some pages must be in the active set (fit within 8MB cache).
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    // With a middling cache (8MB for ~10MB of data), reads cause eviction
    // and retries. The first retry count must be 100 (every read needed a page fetch).
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_GE(counters->CacheMissPages->Val(), static_cast<i64>(retried[1] + retried[2]));
    UNIT_ASSERT_LE(counters->CacheMissPages->Val(), static_cast<i64>(retried[1] + retried[2] + 2));

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    // After restart, all pages must be re-fetched from blob storage
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
}

Y_UNIT_TEST(MinimalCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, false, 0, 0);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    // A minimal positive budget retains selected Sticky index pages.

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    // Ordinary pages may need to be fetched again under the minimal budget.
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env, 0);
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    AssertMinimalCacheResidency(counters);
    AssertReadRetries(retried, 100);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
}

}

}
