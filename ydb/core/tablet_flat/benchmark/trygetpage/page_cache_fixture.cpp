#include "page_cache_fixture.h"
#include <benchmark/benchmark.h>

#include <ydb/core/tablet_flat/flat_part_iter.h>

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

#include <ydb/core/tablet_flat/flat_part_loader.h>
#include <ydb/core/tablet_flat/flat_part_charge_create.h>
#include <ydb/core/tablet_flat/flat_part_writer.h>
#include <ydb/core/tablet_flat/flat_writer_bundle.h>

#include <chrono>
#include <array>
#include <thread>

namespace NKikimr::NTabletFlatExecutor::NPageCacheBench {
namespace {

using namespace NActors;
using namespace NTable;
using namespace NSharedCache;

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

TString UserKey(ui32 id) {
    const auto digits = ToString(id);
    return TString("user") + TString(19 - digits.size(), '0') + digits;
}

TString FieldValue(ui32 id, ui32 tag) {
    return TString(FieldBytes, 'a' + (id + tag) % 26);
}

// Keep one LF operation per scan but hide its batch from the iterator.
// This disables both handle/bucket lookahead and reuse of the prefetched hash
struct TNoPrefetchReadEnv : TPageCollectionReadEnv {
    using TPageCollectionReadEnv::TPageCollectionReadEnv;

protected:
    bool DoBeginOpBatch() noexcept override {
        return Cache.BeginOpBatch();
    }
};

struct TReaderParts {
    static NTest::TLayoutCook MakeLayout() {
        NTest::TLayoutCook layout;
        layout.Col(0, 0, NScheme::NTypeIds::Utf8);
        for (ui32 tag = 1; tag <= FieldsPerRow; ++tag) {
            layout.Col(0, tag, NScheme::NTypeIds::String);
        }
        layout.Key({ 0 });
        return layout;
    }

    explicit TReaderParts(ui32 readers) {
        auto layout = MakeLayout();
        Keys = layout.RowScheme()->Keys;
        NPage::TConf conf;
        conf.Group(0).PageRows = RowsPerPage;
        conf.Group(0).PageSize = 16 * 1024;
        conf.WriteBTreeIndexV1 = false;
        conf.WriteBTreeIndexV2 = true;
        conf.WriteFlatIndex = false;
        for (ui32 i = 0; i < readers; ++i) {
            NTest::TPartCook cook(layout, conf);
            for (ui32 id = 0; id < RowsPerScan; ++id) {
                NTest::TRow row;
                row.Do(0, UserKey(id), NScheme::NTypeIds::Utf8);
                for (ui32 tag = 1; tag <= FieldsPerRow; ++tag) {
                    row.Do(tag, FieldValue(id, tag));
                }
                cook.Add(row);
            }
            auto source = cook.Finish().Lone();
            Y_ENSURE(source->DataSlot({}) == 0 && source->IndexSlot({}) == 0);
            auto& locations = Locations.emplace_back();
            ui32 data = 0;
            const auto& descriptor = source->PageColls.front();
            Metadata += descriptor->GetMetadataMemoryUsage();
            for (ui32 id = 0; id < descriptor->Total(); ++id) {
                const auto type = source->Store->GetPageType(0, id);
                if (type == NPage::EPage::DataPage) {
                    ++data;
                } else if (type != NPage::EPage::BTreeIndexV2) {
                    continue;
                }
                const auto location = descriptor->GetLocation(id);
                locations.push_back(location);
                Bytes += location.Size;
            }
            Y_ENSURE(data == HotPages && locations.size() > data);
            Pages += locations.size();
            Parts.push_back(std::move(source));
        }
    }

    bool TryScan(const TPart& part, IPages& env, TOwnedCellVecBatch& result) const {
        TPartIter iter(&part, Tags, Keys, &env);
        const TCell lower("user", 4);
        TRowState row(FieldsPerRow + 1);
        auto ready = iter.Seek({ &lower, 1 }, ESeek::Lower);
        while (ready == EReady::Data) {
            row.Init(FieldsPerRow + 1);
            row.Set(0, ECellOp::Set, iter.GetKey().Columns[0]);
            iter.Apply(row, nullptr, nullptr);
            result.Append(*row);
            ready = iter.Next();
        }
        if (ready == EReady::Page) {
            return false;
        }
        Y_ENSURE(ready == EReady::Gone && result.Size() == RowsPerScan);
        benchmark::DoNotOptimize(&result);
        benchmark::ClobberMemory();
        return true;
    }

    static void CheckScan(const TOwnedCellVecBatch& result) {
        Y_ENSURE(result.Size() == RowsPerScan);
        for (ui32 id = 0; id < RowsPerScan; ++id) {
            const auto cells = result[id];
            Y_ENSURE(cells.size() == FieldsPerRow + 1);
            Y_ENSURE(TStringBuf(cells[0].Data(), cells[0].Size()) == UserKey(id));
            for (ui32 tag = 1; tag <= FieldsPerRow; ++tag) {
                Y_ENSURE(TStringBuf(cells[tag].Data(), cells[tag].Size()) == FieldValue(id, tag));
            }
        }
    }

    TIntrusiveConstPtr<TKeyCellDefaults> Keys;
    const std::array<ui32, FieldsPerRow + 1> Tags{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    TVector<TIntrusiveConstPtr<NTest::TPartStore>> Parts;
    TVector<TVector<NPage::TPageLocation>> Locations;
    ui64 Pages = 0;
    ui64 Bytes = 0;
    ui64 Metadata = 0;
};

ui64 MemoryLimit(bool lf, ui64 resident, ui32 descriptors, const TReaderParts& hot) {
    const ui64 bytes = resident * PageBytes + hot.Bytes;
    resident += hot.Pages;

    if (!lf) {
        return bytes
            + resident * sizeof(NSharedCache::NLegacy::TPage)
            + descriptors * sizeof(TBenchmarkCollection)
            + hot.Metadata;
    }

    // Allow room for collection handles and pages in flight during replacement
    const ui64 payload = bytes + resident * TSharedData::OverheadSize;
    TCacheCapacityConfig capacity;
    Y_ENSURE(
        TryCalculateCacheCapacity(payload, ExpectedPageBytes, 0, NActors::MaxWorkers, capacity));
    Y_ENSURE(capacity.HandleCount() > resident + descriptors + hot.Parts.size() + 2);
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
        flags.SetEnableLocalDBBtreeIndexV2(true);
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
public:
    const TPartStore* Part = nullptr;
    TConstArrayRef<NPage::TPageLocation> WarmPages;
    ui32 First = 0;
    ui32 Count = 0;
    ui32 Misses = 0;
    const TReaderParts* Scan = nullptr;
    TOwnedCellVecBatch Result;

    bool Execute(TTransactionContext& tx, const TActorContext&) override {
        const auto& descriptor = Part->GetPageCollectionRef(0);
        auto& env = *tx.DB.GetPagesEnv();
        Misses = 0;
        if (Scan) {
            Result = TOwnedCellVecBatch();
            if (Scan->TryScan(*Part, env, Result)) {
                return true;
            }
            CreateCharge(&env, *Part, Scan->Tags, false)->Do(0, RowsPerScan - 1, *Scan->Keys, 0, 0);
            return false;
        }
        if (!WarmPages.empty()) {
            for (const auto& location : WarmPages) {
                const auto* page = NPage::IsIndexPage(location.Type)
                    ? env.TryGetIndexPage(Part, location, {})
                    : env.TryGetPage(Part, location, {});
                if (page) {
                    Y_ENSURE(page->size() == location.Size);
                } else {
                    ++Misses;
                }
            }
            return !Misses;
        }
        for (ui32 i = 0; i < Count; ++i) {
            const auto* page = env.TryGetPage(Part, descriptor->GetLocation(First + i), {});
            if (page) {
                Y_ENSURE(page->size() == PageBytes);
            } else {
                ++Misses;
            }
        }
        return !Misses;
    }

    void Complete(const TActorContext&) override {}
};

struct TClient {
    THolder<IExecutorPageCache> Backend;
    std::unique_ptr<TSeat> Seat;
    TActorId Sender;
    TIntrusivePtr<NPageCollection::TPagesWaitPad> WaitPad;
    ui32 MissingPages = 0;
    ui64 FirstPassMisses = 0;
    ui64 TxRetries = 0;
    bool Done = false;
    TScanStats Stats;
    std::function<void()> Setup;
    bool RetainPins = false;
    bool CheckNoPending = false;
    TVector<TIntrusivePtr<TPartStore>> Parts;
    std::unique_ptr<TSeat> Pins;
    TVector<ui64> Buckets;

    TTransaction& Transaction() {
        return static_cast<TTransaction&>(*Seat->Self);
    }
};

class TReceiver final : public TActor<TReceiver> {
public:
    TReceiver(TClient& client, TActorId cacheActor, TDatabase& database)
        : TActor(&TReceiver::Receive)
        , Client(client)
        , CacheActor(cacheActor)
        , Database(database) {}

    void Receive(TAutoPtr<IEventHandle>& event) {
        if (event->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
            if (Client.Setup) {
                Client.Setup();
                Client.Done = true;
            } else {
                Execute();
            }
            return;
        }
        if (!Client.Backend) {
            return;
        }
        switch (Client.Backend->Protocol().EventKind(event->GetTypeRewrite())) {
            case EPageCacheEvent::Updated:
                Client.Backend->ProcessCacheUpdate(*event->GetBase());
                break;
            case EPageCacheEvent::Result:
                HandleResult(*event);
                break;
            default:
                break;
        }
    }

private:
    void Execute() {
        auto& backend = *Client.Backend;
        auto& seat = *Client.Seat;
        auto& tx = Client.Transaction();
        const auto& ctx = TActivationContext::AsActorContext();
        backend.WithTransactionPages(
            Database, seat, [&](ITransactionPages& pages, TTransactionEnv& env) {
                TTransactionContext txc(
                    1, 1, 1, Database, env, seat.CurrentTxDataLimit, seat.TaskId,
                    seat.Self->TxSpan);
                Database.Begin(1, pages);
                bool done;
                {
                    auto scope = pages.BeginOpBatch();
                    done = seat.Self->Execute(txc, ctx);
                }
                Database.Commit(1, done);
                if (done) {
                    if (!Client.RetainPins) {
                        backend.ReleasePins(seat);
                    }
                    seat.Self->Complete(ctx);
                    Client.Done = true;
                    return;
                }

                // All locations in a benchmark subrequest belong to one collection
                if (tx.Scan) {
                    tx.Misses = pages.GetStats().ToLoadPages;
                }
                Y_ENSURE(!Client.WaitPad && tx.Misses);
                Y_ENSURE(tx.Misses == pages.GetStats().ToLoadPages);
                Client.MissingPages = tx.Misses;
                Client.FirstPassMisses += tx.Misses;
                auto& pad = Client.WaitPad;
                pad = MakeIntrusive<NPageCollection::TPagesWaitPad>();
                auto requests = backend.PreparePageRequests(seat, pages, *pad);
                Y_ENSURE(requests.size() == 1);
                auto& [id, request] = *requests.begin();
                Y_ENSURE(request.PageCount() == tx.Misses);
                if (tx.Scan) {
                    for (const auto& location : request.Locations) {
                        Client.Stats.DataPages += location.Type == NPage::EPage::DataPage;
                    }
                    for (const auto& fetch : request.Fetches) {
                        Client.Stats.DataPages += fetch.Location().Type == NPage::EPage::DataPage;
                    }
                    Y_ENSURE(request.Pending.empty());
                }
                Client.Stats.Pages += request.PageCount();
                Client.Stats.MaxBatch = Max<ui64>(Client.Stats.MaxBatch, request.PageCount());
                if (backend.Backend() == EPageCacheBackend::LF) {
                    Y_ENSURE(
                        request.Locations.empty(),
                        "LF fallback locations: " << request.Locations.size());
                    if (Client.CheckNoPending) {
                        Y_ENSURE(
                            request.Pending.empty(),
                            "LF pending pages: " << request.Pending.size());
                    }
                }
                backend.SendTransactionRequest(
                    id, std::move(request), pad, {}, [&](THolder<IEventBase> event) {
                        ++Client.Stats.Requests;
                        ++pad->PendingRequests;
                        Send(CacheActor, event.Release(), 0, ui64(ERequestTypeCookie::Transaction));
                    });
                Y_ENSURE(pad->PendingRequests);
            });
    }

    void HandleResult(IEventHandle& event) {
        auto& backend = *Client.Backend;
        auto& pad = Client.WaitPad;
        auto& result = *event.GetBase();
        const auto response = backend.Protocol().ReadResult(result);
        Y_ENSURE(event.Cookie == ui64(ERequestTypeCookie::Transaction) && response.Cookie == 0);
        Y_ENSURE(pad && response.WaitPad.Get() == pad.Get() && pad->PendingRequests);
        Y_ENSURE(response.Kind == EPageCacheResultKind::Pages);
        Y_ENSURE(
            response.PageCollection->Label()
            == Client.Transaction().Part->GetPageCollectionRef(0)->Label());
        Y_ENSURE(response.PageCount <= Client.MissingPages);
        Client.MissingPages -= response.PageCount;
        backend.ProcessLoadedPages(result, {}, [&](EPageResultStatus status) {
            Y_ENSURE(status == EPageResultStatus::Ready);
            --pad->PendingRequests;
            if (backend.AdoptLoadedPages(*Client.Seat, &result)) {
                pad->HasPinnedPages.store(true, std::memory_order_release);
            }
        });
        if (!pad->PendingRequests) {
            Y_ENSURE(!Client.MissingPages);
            ++Client.TxRetries;
            pad.Reset();
            Execute();
        }
    }

    TClient& Client;
    const TActorId CacheActor;
    TDatabase& Database;
};

TPart::TParams PartParams(const TPart& source) {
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
        , Hot(readers)
        , Limit(
              collections ? MemoryLimit(lf, ui64(collections) * pages, collections, Hot)
                          : 16 * 1024 * 1024)
        , Runtime(lf, Limit)
        , Readers(readers) {
        // Reuse a ring of prepared backing buffers across successive sweeps
        const TString bytes(PageBytes, 'x');
        Buffers.reserve(ui64(collections) * pages * 2);
        for (ui64 i = 0; i < ui64(collections) * pages * 2; ++i) {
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
        Owners = group->GetCounter("PageCollectionOwners");
        RequestedPages = group->GetCounter("RequestedPages", true);
        CacheMissPages = group->GetCounter("CacheMissPages", true);
        Active = group->GetCounter("ActivePages");
        Passive = group->GetCounter("PassivePages");
        System = Runtime.GetActorSystem(0);
        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& event) {
            if (PendingSetup
                && event->GetRecipientRewrite() == CacheActor
                && (event->Sender == Loader.Sender
                    || (!Readers.empty() && event->Sender == Readers.front().Sender))) {
                --PendingSetup;
            }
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
        Loader.CheckNoPending = Readers.empty();
        for (ui32 i = 0; i < collections; ++i) {
            AddPart(Loader, *source, MakeIntrusive<TBenchmarkCollection>(i + 1, 4 * pages));
        }
        Send(Loader, new NMemory::TEvConsumerLimit(Limit));
        TDispatchOptions limit;
        limit.FinalEvents.emplace_back(NMemory::TEvConsumerLimit::EventType, 1);
        Runtime.DispatchEvents(limit);
        for (ui32 i = 0; i < readers; ++i) {
            auto& client = Readers[i];
            InitClient(client);
            const auto& part = *Hot.Parts[i];
            AddPart(client, part, part.PageColls.front());
            WarmStore = part.Store.Get();
            client.Transaction().WarmPages = Hot.Locations[i];
            client.RetainPins = true;
            Request(client, 0, 0, Hot.Locations[i].size());
            Y_ENSURE(client.FirstPassMisses == Hot.Locations[i].size());
            WarmStore = nullptr;
            client.Pins = std::move(client.Seat);
            client.Seat = client.Backend->MakeSeat(2, TAutoPtr<ITransaction>(new TTransaction));
        }
        Y_ENSURE(Loaded == Hot.Pages);
        Loaded = 0;
        FirstLoadBuffer = BufferIndex;
    }

    void PrepareCompaction(ui32 reader) override {
        auto layout = TReaderParts::MakeLayout();
        auto scheme = layout.RowScheme();
        const auto tags = scheme->Tags();
        NWriter::TConf conf;
        conf.Groups[0].Channel = 1;
        conf.Groups[0].Cache = NPage::ECache::Once;
        conf.BlobsChannels = { 1 };
        conf.OuterChannel = 1;
        conf.ExtraChannel = 1;
        conf.ChannelsShares = NUtil::TChannelsShares({ { 1, 1.0f } });
        conf.Slots = { { 1, 0 } };
        conf.WriteBTreeIndexV1 = false;
        conf.WriteBTreeIndexV2 = true;
        NWriter::TBundle bundle(TLogoBlobID(77, 1, 1, 0, 0, 0), conf);
        NPage::TConf pages(true, 16 * 1024);
        pages.Group(0).PageRows = RowsPerPage;
        pages.WriteBTreeIndexV1 = false;
        pages.WriteBTreeIndexV2 = true;
        pages.WriteFlatIndex = false;
        TPartWriter writer(new TPartScheme(scheme->Cols), tags, bundle, pages, TEpoch::Zero());
        for (ui32 id = 0; id < RowsPerScan; ++id) {
            const auto key = UserKey(id);
            const TCell cell(key.data(), key.size());
            writer.BeginKey({ &cell, 1 });
            TRowState row(tags.size());
            row.Touch(ERowOp::Upsert);
            std::array<TString, FieldsPerRow> values;
            for (ui32 tag = 1; tag <= FieldsPerRow; ++tag) {
                auto& value = values[tag - 1];
                value = FieldValue(id, tag);
                row.Set(tag, ECellOp::Set, TCell(value.data(), value.size()));
            }
            writer.AddKeyVersion(row, TRowVersion::Min());
            writer.EndKey();
        }
        Y_ENSURE(writer.Finish().Parts == 1);
        auto results = bundle.Results();
        auto& written = results.at(0);
        Y_ENSURE(written.PageCollections.size() == 1);
        Compaction = true;
        auto& pending = PendingSetup;
        Loader.Setup = [&] {
            auto environment = GetWrittenPageCache().AddWrittenPages(
                written.PageCollections, [&](THolder<IEventBase> event) {
                    ++pending;
                    Send(Loader, event.Release());
                });
            TPartComponents components{
                .PageCollectionComponents = TVector<TPageCollectionComponents>(1),
                .Opaque = std::move(written.Overlay),
                .Epoch = TEpoch::Max(),
            };
            TLoader loader(std::move(environment), std::move(components));
            Y_ENSURE(!loader.Run(
                { .PreloadIndex = false, .PreloadData = false, .PreferBTreeIndex = true }));
            Producer = loader.Result().Ref<TPartStore>();
            Y_ENSURE(Producer);
            const auto& part = *Producer;
            Loader.Backend->RegisterCollection(
                part, 0, NPage::ECacheMode::Regular, {}, false, [&](THolder<IEventBase> event) {
                    ++pending;
                    Send(Loader, event.Release());
                });
        };
        Dispatch(Loader);
        Loader.Setup = {};
        Y_ENSURE(Owners->Val() == 1);
        // Reader 0 scans the producer, 1 attaches concurrently, 2 attaches after shutdown
        if (reader) {
            auto descriptor = Producer->GetPageCollectionRef(0);
            auto params = PartParams(*Producer);
            const auto stat = Producer->Stat;
            if (reader == 2) {
                Loader.Setup = [&] {
                    ++pending;
                    Send(Loader, Loader.Backend->MakeUnregisterRequest().Release());
                };
                Dispatch(Loader);
                Loader.Setup = {};
                Y_ENSURE(Owners->Val() == 0);
                Producer.Reset();
                Loader.Seat.reset();
                Loader.Backend.Reset();
            }
            Readers.resize(1);
            auto& client = Readers.front();
            InitClient(client);
            client.Setup = [&] {
                AddPart(client, std::move(params), stat, descriptor, &pending);
            };
            Dispatch(client);
            client.Setup = {};
            Y_ENSURE(Owners->Val() == (reader == 2 ? 1 : 2));
        }
        Y_ENSURE(!pending && !Loaded);
    }

    TScanStats Scan() override {
        auto& client = Readers.empty() ? Loader : Readers.front();
        client.Seat = client.Backend->MakeSeat(++ScanId, TAutoPtr<ITransaction>(new TTransaction));
        auto& tx = client.Transaction();
        tx.Scan = &Hot;
        tx.Part = Readers.empty() ? Producer.Get() : client.Parts.front().Get();
        client.Stats = {};
        client.TxRetries = 0;
        const auto requested = RequestedPages->Val();
        const auto start = std::chrono::steady_clock::now();
        Dispatch(client);
        client.Stats.Seconds =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        Hot.CheckScan(tx.Result);
        client.Stats.Retries = client.TxRetries;
        client.Stats.StorageReads = Loaded;
        Y_ENSURE(!Loaded && RequestedPages->Val() - requested == i64(client.Stats.Pages));
        return client.Stats;
    }

    void Load(ui32 collection, ui32 first, ui32 count) override {
        Request(Loader, collection, first, count);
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
        stats.FirstPassMisses = Loader.FirstPassMisses;
        stats.TxRetries = Loader.TxRetries;
        stats.Loaded = Loaded;
        stats.Requested = RequestedPages->Val();
        stats.Misses = CacheMissPages->Val();
        stats.Resident = Active->Val() + Passive->Val();
        if (LockFree) {
            auto& cache = TCache::Get();
            stats.Resident = cache.HotPages() + cache.ColdPages() + cache.StickyPages();
            stats.StaticBytes = cache.StaticBytes();
        }
        const ui64 admitted = Loaded + Hot.Pages;
        Y_ENSURE(admitted >= stats.Resident);
        stats.Evicted = admitted - stats.Resident;
        stats.GrowingRequests = GrowingRequests;
        for (auto count : Loader.Buckets) {
            stats.Buckets += count;
        }
        return stats;
    }

    void Read(
        ui32 worker,
        const std::atomic<bool>& stop,
        std::atomic<ui32>& ready,
        ui64& reads,
        bool noPrefetch) override
    {
        std::optional<TCacheTestThreadContext> context;
        if (LockFree) {
            context.emplace(*System, worker + 1);
        }
        auto& client = Readers.at(worker);
        TDatabase database;
        auto& part = client.Parts.front();
        TOwnedCellVecBatch result;
        ui64 hits = 0;
        auto run = [&](ITransactionPages& env, TTransactionEnv&) {
            if (LockFree) {
                auto scope = env.BeginOpBatch();
                Y_ENSURE(bool(env.GetOpBatch()) == !noPrefetch);
            }
            ready.fetch_add(1);
            while (ready.load() < Readers.size() + 1 && !stop.load()) {
                std::this_thread::yield();
            }
            while (!stop.load(std::memory_order_relaxed)) {
                result = TOwnedCellVecBatch();
                {
                    auto scope = env.BeginOpBatch();
                    Y_ENSURE(Hot.TryScan(*part, env, result));
                }
                Y_ENSURE(env.GetStats().ToLoadPages == 0);
                client.Backend->ReleasePins(*client.Seat);
                hits += HotPages;
            }
        };
        if (noPrefetch) {
            Y_ENSURE(LockFree);
            TPageCollectionTxEnvImpl<TNoPrefetchReadEnv> frame(
                database, *CheckedCast<TCacheSeat*>(client.Seat.get()));
            run(frame, frame);
        } else {
            client.Backend->WithTransactionPages(database, *client.Seat, run);
        }
        if (hits) {
            Hot.CheckScan(result);
        }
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
        client.Sender = Runtime.Register(new TReceiver(client, CacheActor, LoaderDatabase));
        client.Backend->PrepareRegistration();
    }

    void AddPart(
        TClient& client,
        const TPart& source,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor,
        ui32* pending = nullptr) {
        AddPart(client, PartParams(source), source.Stat, std::move(descriptor), pending);
    }

    void AddPart(
        TClient& client,
        TPart::TParams params,
        TPart::TStat stat,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor,
        ui32* pending) {
        if (LockFree) {
            auto part =
                MakeIntrusive<TCachePartStore>(descriptor->Label(), std::move(params), stat);
            auto op = TCache::Get().BeginOperation();
            TCacheCollectionRef collection;
            const auto status = op.AdmitCollection(descriptor, collection);
            Y_ENSURE(status != ECacheResultStatus::NoResource && collection);
            part->PageCollections.push_back(std::move(collection));
            client.Parts.push_back(std::move(part));
        } else {
            auto part =
                MakeIntrusive<TPrivatePartStore>(descriptor->Label(), std::move(params), stat);
            part->PageCollections.push_back(
                MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor));
            client.Buckets.push_back(BucketCount(*part));
            client.Parts.push_back(std::move(part));
        }
        client.Backend->RegisterCollection(
            *client.Parts.back(), 0, NPage::ECacheMode::Regular, {}, false,
            [&](THolder<IEventBase> event) {
                if (pending) {
                    ++*pending;
                }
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

    const TSharedData& FetchBody(NPage::TPageOffset offset) {
        Y_ENSURE(!Compaction, "Unexpected storage read after compaction");
        if (WarmStore) {
            return *WarmStore->GetPage(0, offset);
        }
        return NextBuffer();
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
            ui64 allocated = 0;
            for (const auto& page : reply->PendingPages) {
                const auto offset = page.Offset();
                const auto& buffer = FetchBody(offset);
                reply->Pages.emplace_back(offset, buffer);
                allocated += buffer.GetAllocationSize();
            }
            reply->PendingBuffers.AccountBytes(cache.Accounting(), allocated);
        } else {
            for (const auto& page : fetch.Pages) {
                reply->Pages.emplace_back(page.Offset, FetchBody(page.Offset));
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
        auto& tx = client.Transaction();
        tx.Part = client.Parts.at(collection).Get();
        tx.First = first;
        tx.Count = count;
        Dispatch(client);
    }

    void Dispatch(TClient& client) {
        client.Done = false;
        Runtime.Send(
            new IEventHandle(client.Sender, CacheActor, new TEvents::TEvWakeup()), 0, true);
        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return client.Done && !PendingSetup;
        };
        Runtime.DispatchEvents(options);
        Y_ENSURE(client.Done && !client.WaitPad);
    }

    const bool LockFree;
    const TReaderParts Hot;
    bool Compaction = false;
    ui64 ScanId = 1;
    ui32 PendingSetup = 0;
    const NTest::TStore* WarmStore = nullptr;
    const ui64 Limit;
    TRuntime Runtime;
    TActorSystem* System;
    TActorId CacheActor;
    TDatabase LoaderDatabase;
    TIntrusiveConstPtr<TPartStore> Producer;
    TClient Loader;
    TVector<TClient> Readers;
    TVector<TSharedData> Buffers;
    ui64 BufferIndex = 0;
    ui64 FirstLoadBuffer = 0;
    NMonitoring::TDynamicCounters::TCounterPtr Owners;
    NMonitoring::TDynamicCounters::TCounterPtr RequestedPages;
    NMonitoring::TDynamicCounters::TCounterPtr CacheMissPages;
    NMonitoring::TDynamicCounters::TCounterPtr Active;
    NMonitoring::TDynamicCounters::TCounterPtr Passive;
    ui64 Loaded = 0;
    ui64 GrowingRequests = 0;
};

} // namespace

std::unique_ptr<IFixture>
MakeFixture(bool lf, ui32 collections, ui32 pagesPerCollection, ui32 readers) {
    return std::make_unique<TFixture>(lf, collections, pagesPerCollection, readers);
}

} // namespace NKikimr::NTabletFlatExecutor::NPageCacheBench
