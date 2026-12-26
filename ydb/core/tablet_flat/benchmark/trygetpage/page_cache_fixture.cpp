#include "page_cache_fixture.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/memory_controller_config.pb.h>
#include <ydb/core/tablet_flat/cache/cache.h>
#include <ydb/core/tablet_flat/cache/ut/cache_thread_test.h>
#include <ydb/core/tablet_flat/flat_bio_events.h>
#include <ydb/core/tablet_flat/flat_database.h>
#include <ydb/core/tablet_flat/flat_exec_seat.h>
#include <ydb/core/tablet_flat/flat_executor_tx_env.h>
#include <ydb/core/tablet_flat/flat_page_conf.h>
#include <ydb/core/tablet_flat/flat_part_store_cache.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet_flat/shared_sausagecache_state.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <thread>

namespace NKikimr::NTabletFlatExecutor::NPageCacheBench {
namespace {

using namespace NActors;
using namespace NTable;
using namespace NSharedCache;

constexpr ui32 HotPages = 64;
constexpr ui32 ExpectedPageBytes = PageBytes / 4;

class TBenchmarkCollection final : public NPageCollection::IPageCollection {
public:
    TBenchmarkCollection(ui32 id, ui32 count)
        : Id(1, 1, id, 1, 0, 0)
        , Count(count) {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    ui32 Total() const noexcept override {
        return Count;
    }

    NPageCollection::TInfo Page(ui32) const override {
        return { PageBytes, ui32(NPage::EPage::DataPage) };
    }

    size_t BackingSize() const noexcept override {
        return ui64(Count) * PageBytes;
    }

    ui64 GetMetadataMemoryUsage() const noexcept override {
        return sizeof(*this);
    }

    NPage::TPageLocation GetLocation(ui32 id) const override {
        return NPage::TPageLocation::FromPageIndex(id, PageBytes, NPage::EPage::DataPage, id + 1);
    }

    NPageCollection::TBorder Bounds(ui32 page) const override {
        return { PageBytes, { page, 0 }, { page, PageBytes } };
    }

    NPageCollection::TBorder Bounds(const NPage::TPageLocation& location) const override {
        return Bounds(location.Offset.AsPageIndex());
    }

    NPageCollection::TGlobId Glob(ui32) const override {
        Y_ABORT("Unexpected storage access");
    }

    bool Verify(ui32, TArrayRef<const char> bytes) const override {
        return bytes.size() == PageBytes;
    }

    bool Verify(const NPage::TPageLocation&, TArrayRef<const char> bytes) const override {
        return bytes.size() == PageBytes;
    }

private:
    const TLogoBlobID Id;
    const ui32 Count;
};

ui64 MemoryLimit(bool lf, ui64 resident, ui32 descriptors) {
    if (!lf) {
        return resident * (PageBytes + sizeof(NSharedCache::NLegacy::TPage))
            + descriptors * sizeof(TBenchmarkCollection);
    }

    // Allow room for collection handles and pages in flight during replacement
    const ui64 payload = resident * (PageBytes + TSharedData::OverheadSize);
    TCacheCapacityConfig capacity;
    Y_ENSURE(
        TryCalculateCacheCapacity(payload, ExpectedPageBytes, 0, NActors::MaxWorkers, capacity));
    Y_ENSURE(capacity.HandleCount() > resident + descriptors + 2);
    return payload;
}

class TRuntime final : public TTestActorRuntimeBase {
public:
    TRuntime(bool lf, ui64 limit)
        : LockFree(lf)
        , Limit(limit) {
        if (lf) {
            TCacheThreadTestAccess::Setup(*this);
        }
        Initialize();
        DisableBreakOnStopCondition();
        SetDispatchedEventsLimit(Max<ui64>());
    }

private:
    void InitNodeImpl(TNodeDataBase* node, size_t index) override {
        auto app = std::make_shared<TAppData>(
            0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableLockFreePageCache(LockFree);
        app->InitFeatureFlags(flags);
        app->MemoryControllerConfig.SetHardLimitBytes(Limit);
        app->Counters = node->DynamicCounters;
        node->AppData0 = std::move(app);
        node->LogSettings->Append(
            NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name);
        TTestActorRuntimeBase::InitNodeImpl(node, index);
    }

    const bool LockFree;
    const ui64 Limit;
};

class TTransaction final : public ITransaction {
    bool Execute(TTransactionContext&, const TActorContext&) override {
        return true;
    }

    void Complete(const TActorContext&) override {}
};

struct TClient {
    THolder<IExecutorPageCache> Backend;
    std::unique_ptr<TSeat> Seat;
    TActorId Sender;
    TAutoPtr<IEventHandle> Result;
    TVector<TIntrusivePtr<TPartStore>> Parts;
    std::unique_ptr<TSeat> Pins;
    TVector<ui64> Buckets;
};

class TReceiver final : public TActor<TReceiver> {
public:
    explicit TReceiver(TClient& client)
        : TActor(&TReceiver::Receive)
        , Client(client) {}

    void Receive(TAutoPtr<IEventHandle>& event) {
        switch (Client.Backend->Protocol().EventKind(event->GetTypeRewrite())) {
            case EPageCacheEvent::Updated:
                Client.Backend->ProcessCacheUpdate(*event->GetBase());
                break;
            case EPageCacheEvent::Result:
                Client.Result = event;
                break;
            default:
                break;
        }
    }

private:
    TClient& Client;
};

TPart::TParams PartParams(const NTest::TPartStore& source) {
    return {
        .Epoch = source.Epoch,
        .Scheme = source.Scheme,
        .IndexPages = source.IndexPages,
        .Blobs = source.Blobs,
        .ByKeyPrefixes = source.ByKeyPrefixes,
        .Large = source.Large,
        .Small = source.Small,
        .IndexesRawSize = source.IndexesRawSize,
        .MinRowVersion = source.MinRowVersion,
        .MaxRowVersion = source.MaxRowVersion,
        .GarbageStats = source.GarbageStats,
        .TxIdStats = source.TxIdStats,
        .Layout = source.Slots.GetLayout(),
    };
}

class TFixture final : public IFixture {
public:
    TFixture(bool lf, ui32 collections, ui32 pages, ui32 readers)
        : LockFree(lf)
        , Limit(MemoryLimit(
              lf,
              ui64(collections) * pages + readers * HotPages,
              collections + readers))
        , Runtime(lf, Limit)
        , Readers(readers) {
        // Reuse a ring of prepared backing buffers across successive sweeps
        const TString bytes(PageBytes, 'x');
        Buffers.reserve(ui64(collections) * pages * 2 + readers * HotPages);
        for (ui64 i = 0; i < ui64(collections) * pages * 2 + readers * HotPages; ++i) {
            Buffers.push_back(TSharedData::Copy(bytes));
        }
        TSharedCacheConfig config;
        config.SetMemoryLimit(Limit);
        auto counters = Runtime.GetDynamicCounters();
        CacheActor = Runtime.Register(
            lf ? CreateSharedPageCache(config, counters, ExpectedPageBytes)
               : NSharedCache::NLegacy::CreateSharedPageCache(config, counters));
        TDispatchOptions bootstrap;
        bootstrap.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        Runtime.DispatchEvents(bootstrap);
        auto group = GetServiceCounters(counters, "tablets")->GetSubgroup("type", "S_CACHE");
        RequestedPages = group->GetCounter("RequestedPages", true);
        CacheMissPages = group->GetCounter("CacheMissPages", true);
        Active = group->GetCounter("ActivePages");
        Passive = group->GetCounter("PassivePages");
        System = Runtime.GetActorSystem(0);
        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NBlockIO::TEvFetch::EventType) {
                Respond(*event);
                return TRuntime::EEventAction::DROP;
            }
            return TRuntime::EEventAction::PROCESS;
        });

        NTest::TLayoutCook layout;
        layout.Col(0, 0, NScheme::NTypeIds::Uint32).Key({ 0 });
        NTest::TPartCook cook(layout, NPage::TConf{});
        cook.AddN(0u);
        auto source = cook.Finish().Lone();
        InitClient(Loader);
        for (ui32 i = 0; i < collections; ++i) {
            AddPart(Loader, *source, i + 1, 4 * pages);
        }
        Send(Loader, new NMemory::TEvConsumerLimit(Limit));
        TDispatchOptions limit;
        limit.FinalEvents.emplace_back(NMemory::TEvConsumerLimit::EventType, 1);
        Runtime.DispatchEvents(limit);
        for (ui32 i = 0; i < readers; ++i) {
            auto& client = Readers[i];
            InitClient(client);
            AddPart(client, *source, collections + i + 1, HotPages);
            Request(client, 0, 0, HotPages);
            client.Pins = std::move(client.Seat);
            client.Seat = client.Backend->MakeSeat(2, TAutoPtr<ITransaction>(new TTransaction));
            client.Result.Reset();
        }
        Loaded = 0;
        FirstLoadBuffer = BufferIndex;
    }

    void Load(ui32 collection, ui32 first, ui32 count) override {
        Request(Loader, collection, first, count);
        Loader.Result.Reset();
        if (!LockFree) {
            auto& previous = Loader.Buckets[collection];
            const auto buckets = BucketCount(*Loader.Parts[collection]);
            if (previous != buckets) {
                ++GrowingRequests;
                previous = buckets;
            }
        }
    }

    TStats Stats() const override {
        TStats stats;
        stats.Loaded = Loaded;
        stats.Requested = RequestedPages->Val();
        stats.Misses = CacheMissPages->Val();
        stats.Resident = Active->Val() + Passive->Val();
        if (LockFree) {
            auto& cache = TCache::Get();
            stats.Resident = cache.HotPages() + cache.ColdPages() + cache.StickyPages();
            stats.StaticBytes = cache.StaticBytes();
        }
        const ui64 admitted = Loaded + Readers.size() * HotPages;
        Y_ENSURE(admitted >= stats.Resident);
        stats.Evicted = admitted - stats.Resident;
        stats.GrowingRequests = GrowingRequests;
        for (auto count : Loader.Buckets) {
            stats.Buckets += count;
        }
        return stats;
    }

    void Read(ui32 worker, const std::atomic<bool>& stop, std::atomic<ui32>& ready, ui64& reads)
        override
    {
        std::optional<TCacheTestThreadContext> context;
        if (LockFree) {
            context.emplace(*System, worker + 1);
        }
        auto& client = Readers.at(worker);
        TDatabase database;
        auto& part = client.Parts.front();
        ui64 hits = 0;
        client.Backend->WithTransactionPages(
            database, *client.Seat, [&](ITransactionPages& env, TTransactionEnv&) {
                ready.fetch_add(1);
                while (ready.load() < Readers.size() + 1 && !stop.load()) {
                    std::this_thread::yield();
                }
                while (!stop.load(std::memory_order_relaxed)) {
                    const auto location =
                        part->GetPageCollectionRef(0)->GetLocation(hits % HotPages);
                    Y_ENSURE(env.TryGetPage(part.Get(), location, {}));
                    client.Backend->ReleasePins(*client.Seat);
                    ++hits;
                }
            });
        reads = hits;
    }

private:
    static ui64 BucketCount(const TPartStore& part) {
        return static_cast<const TPrivatePartStore&>(part)
            .PageCollections[0]
            ->GetPageMap()
            .bucket_count();
    }

    void InitClient(TClient& client) {
        client.Backend = LockFree ? MakeLFExecutorPageCache() : MakePrivateExecutorPageCache();
        client.Seat = client.Backend->MakeSeat(1, TAutoPtr<ITransaction>(new TTransaction));
        client.Sender = Runtime.Register(new TReceiver(client));
        client.Backend->PrepareRegistration();
    }

    void AddPart(TClient& client, const NTest::TPartStore& source, ui32 id, ui32 pages) {
        auto descriptor = MakeIntrusive<TBenchmarkCollection>(id, pages);
        if (LockFree) {
            auto part = MakeIntrusive<TCachePartStore>(
                descriptor->Label(), PartParams(source), source.Stat);
            auto op = TCache::Get().BeginOperation();
            TCacheCollectionRef collection;
            const auto status = op.AdmitCollection(descriptor, collection);
            Y_ENSURE(status != ECacheResultStatus::NoResource && collection);
            part->PageCollections.push_back(std::move(collection));
            client.Parts.push_back(std::move(part));
        } else {
            auto part = MakeIntrusive<TPrivatePartStore>(
                descriptor->Label(), PartParams(source), source.Stat);
            part->PageCollections.push_back(
                MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor));
            client.Buckets.push_back(BucketCount(*part));
            client.Parts.push_back(std::move(part));
        }
        client.Backend->RegisterCollection(
            *client.Parts.back(), 0, NPage::ECacheMode::Regular, {}, false,
            [&](THolder<IEventBase> event) {
                Send(client, event.Release());
            });
    }

    void Send(TClient& client, IEventBase* event) {
        Runtime.Send(new IEventHandle(CacheActor, client.Sender, event), 0, true);
    }

    const TSharedData& NextBuffer() {
        if (BufferIndex == Buffers.size()) {
            BufferIndex = FirstLoadBuffer;
        }
        return Buffers[BufferIndex++];
    }

    void Respond(IEventHandle& event) {
        auto& fetch = *event.Get<NBlockIO::TEvFetch>();
        auto reply =
            MakeHolder<NBlockIO::TEvData>(NKikimrProto::OK, fetch.PageCollection, fetch.Cookie);
        reply->Pages.reserve(fetch.PageCount());
        if (fetch.PendingPages) {
            auto& cache = TCache::Get();
            reply->PendingBuffers = cache.TrackPendingBuffers();
            reply->PendingPages = std::move(fetch.PendingPages);
            for (const auto& page : reply->PendingPages) {
                const auto& buffer = NextBuffer();
                reply->Pages.emplace_back(page.Location().Offset, buffer);
                reply->PendingBuffers.AccountBuffer(cache.Accounting(), buffer);
            }
        } else {
            for (const auto& page : fetch.Pages) {
                reply->Pages.emplace_back(page.Offset, NextBuffer());
            }
        }
        Loaded += reply->Pages.size();
        // Fast requests use Fetch in the LF actor and NoQueue in the legacy actor
        const ui64 cookie = LockFree ? 5 : 1;
        const auto io = event.GetRecipientRewrite();
        Runtime.Send(new IEventHandle(CacheActor, io, reply.Release(), 0, cookie), 0, true);
        Runtime.Send(new IEventHandle(io, CacheActor, new TEvents::TEvPoison()), 0, true);
    }

    void Request(TClient& client, ui32 collection, ui32 first, ui32 count) {
        const auto& descriptor = client.Parts.at(collection)->GetPageCollectionRef(0);
        TVector<NPage::TPageLocation> locations;
        locations.reserve(count);
        for (ui32 i = 0; i < count; ++i) {
            locations.push_back(descriptor->GetLocation(first + i));
        }
        auto& backend = *client.Backend;
        Send(
            client,
            backend.Protocol()
                .MakePageRequest(
                    NBlockIO::EPriority::Fast, descriptor, std::move(locations), ++Cookie)
                .Release());
        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return bool(client.Result);
        };
        Runtime.DispatchEvents(options);
        Y_ENSURE(client.Result);
        auto* result = client.Result->GetBase();
        const auto response = backend.Protocol().ReadResult(*result);
        Y_ENSURE(response.Cookie == Cookie && response.PageCount == count);
        backend.ProcessLoadedPages(*result, {}, [&](EPageResultStatus status) {
            Y_ENSURE(status == EPageResultStatus::Ready);
            Y_ENSURE(backend.AdoptLoadedPages(*client.Seat, result));
        });
        if (&client == &Loader) {
            backend.WithTransactionPages(
                LoaderDatabase, *client.Seat, [&](ITransactionPages& env, TTransactionEnv&) {
                    const auto& part = client.Parts[collection];
                    for (ui32 i = 0; i < count; ++i) {
                        const auto* page =
                            env.TryGetPage(part.Get(), descriptor->GetLocation(first + i), {});
                        Y_ENSURE(page && page->size() == PageBytes);
                    }
                });
            backend.ReleasePins(*client.Seat);
        }
    }

    const bool LockFree;
    const ui64 Limit;
    TRuntime Runtime;
    TActorSystem* System;
    TActorId CacheActor;
    TDatabase LoaderDatabase;
    TClient Loader;
    TVector<TClient> Readers;
    TVector<TSharedData> Buffers;
    ui64 BufferIndex = 0;
    ui64 FirstLoadBuffer = 0;
    NMonitoring::TDynamicCounters::TCounterPtr RequestedPages;
    NMonitoring::TDynamicCounters::TCounterPtr CacheMissPages;
    NMonitoring::TDynamicCounters::TCounterPtr Active;
    NMonitoring::TDynamicCounters::TCounterPtr Passive;
    ui64 Cookie = 0;
    ui64 Loaded = 0;
    ui64 GrowingRequests = 0;
};

} // namespace

std::unique_ptr<IFixture>
MakeFixture(bool lf, ui32 collections, ui32 pagesPerCollection, ui32 readers) {
    return std::make_unique<TFixture>(lf, collections, pagesPerCollection, readers);
}

} // namespace NKikimr::NTabletFlatExecutor::NPageCacheBench
