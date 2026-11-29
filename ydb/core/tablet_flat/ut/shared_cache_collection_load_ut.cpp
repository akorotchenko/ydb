#include <ydb/core/tablet_flat/shared_cache_collection_load.h>
#include <ydb/core/tablet_flat/cache_thread_test.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <array>

namespace NKikimr::NSharedCache {
namespace {

    using namespace NActors;

    struct TCollectionLoadFixture {
        static constexpr ui32 Group = 77;
        static constexpr ui64 LoadId = 42;

        explicit TCollectionLoadFixture(ui32 chunkSize = Max<ui32>())
            : Runtime(1)
        {
            TCacheThreadTestAccess::Setup(Runtime);
            TAutoPtr<TAppPrepare> app = new TAppPrepare;
            app->SetEnableLockFreePageCache(true);
            Runtime.Initialize(app->Unwrap());
            Owner = Runtime.AllocateEdgeActor();
            TSharedCacheConfig config;
            config.SetMemoryLimit(8_MB);
            const auto cache =
                Runtime.Register(CreateSharedPageCache(config, Runtime.GetDynamicCounters()));
            Runtime.Send(new IEventHandle(cache, Owner, new TEvCacheReadyRequest), 0, true);
            Runtime.GrabEdgeEvent<TEvCacheReady>(Owner, TDuration::Seconds(5));
            Proxy = Runtime.AllocateEdgeActor();
            Runtime.RegisterService(MakeBlobStorageProxyID(Group), Proxy);
            NPageCollection::TRecord record(Group);
            const TString body(64, 'x');
            record.Push(TLogoBlobID(50, 1, 1, 0, body.size(), 1));
            record.Push(ui32(NTable::NPage::EPage::DataPage), body);
            Meta = record.Finish();
            Descriptor = { Group, TLogoBlobID(50, 1, 1, 0, Min<ui32>(chunkSize, Meta.size()), 100),
                Meta.size() };
            PreviousFilter = Runtime.SetEventFilter(
                [this](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
                    if (event->GetRecipientRewrite() == Owner) {
                        switch (event->GetTypeRewrite()) {
                            case TEvCollectionRawReady::EventType:
                                ++RawEvents;
                                break;
                            case TEvCollectionData::EventType:
                                if (event->Get<TEvCollectionData>()->Status == NKikimrProto::OK) {
                                    ++DataEvents;
                                } else if (event->Get<TEvCollectionData>()->Status
                                    == NKikimrProto::RACE) {
                                    ++StoppedEvents;
                                } else {
                                    ++FailedEvents;
                                }
                                break;
                        }
                    }
                    return PreviousFilter(runtime, event);
                });
        }

        ~TCollectionLoadFixture() {
            Runtime.SetEventFilter(std::move(PreviousFilter));
        }

        void Start() {
            if (!Worker) {
                Worker = Runtime.Register(CreateCacheMetadataLoadActor(Owner));
            }
            Runtime.Send(new IEventHandle(Worker, Owner, new TEvCollectionLoad(LoadId, Descriptor)),
                0, true);
        }

        TEvBlobStorage::TEvGet::TPtr ReadRequest() {
            return Runtime.GrabEdgeEvent<TEvBlobStorage::TEvGet>(Proxy, TDuration::Seconds(5));
        }

        void Reply(const TEvBlobStorage::TEvGet::TPtr& request,
            NKikimrProto::EReplyStatus status = NKikimrProto::OK)
        {
            auto response = MakeHolder<TEvBlobStorage::TEvGetResult>(
                NKikimrProto::OK, request->Get()->QuerySize, Group);
            for (ui32 index = 0; index < request->Get()->QuerySize; ++index) {
                auto& item = response->Responses[index];
                item.Id = request->Get()->Queries[index].Id;
                item.Status = index == 0 ? status : NKikimrProto::OK;
                if (item.Status == NKikimrProto::OK) {
                    const ui64 offset =
                        (item.Id.Cookie() - Descriptor.Lead.Cookie()) * Descriptor.Lead.BlobSize();
                    item.Buffer = TRope(TString(Meta.data() + offset, item.Id.BlobSize()));
                }
            }
            Runtime.Send(
                new IEventHandle(Worker, Proxy, response.Release(), 0, request->Cookie), 0, true);
        }

        void Read() {
            auto request = ReadRequest();
            UNIT_ASSERT(request->Sender == Worker);
            Reply(request);
            auto ready = Runtime.GrabEdgeEvent<TEvCollectionRawReady>(Owner, TDuration::Seconds(5));
            UNIT_ASSERT(ready->Sender == Worker);
            UNIT_ASSERT_VALUES_EQUAL(ready->Get()->LoadId, LoadId);
            UNIT_ASSERT_VALUES_EQUAL(ready->Get()->Bytes, Meta.size());
        }

        void Grant(ECollectionLoadKind kind, TActorId sender = {}) {
            Runtime.Send(new IEventHandle(
                             Worker, sender ? sender : Owner, new TEvCollectionParse(LoadId, kind)),
                0, true);
        }

        TEvCollectionData::TPtr Data() {
            auto event = Runtime.GrabEdgeEvent<TEvCollectionData>(Owner, TDuration::Seconds(5));
            UNIT_ASSERT(event->Sender == Worker);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->LoadId, LoadId);
            UNIT_ASSERT(event->Get()->Status == NKikimrProto::OK);
            UNIT_ASSERT(event->Get()->PageCollection);
            UNIT_ASSERT(event->Get()->PageCollection->Label() == Descriptor.Lead);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->PageCollection->Total(), 1);
            UNIT_ASSERT_VALUES_EQUAL(DataEvents, 1);
            UNIT_ASSERT_VALUES_EQUAL(FailedEvents, 0);
            return event;
        }

        void Stop() {
            Runtime.Send(new IEventHandle(Worker, Owner, new TEvCollectionCancel(LoadId)), 0, true);
            auto stopped = Runtime.GrabEdgeEvent<TEvCollectionData>(Owner, TDuration::Seconds(5));
            UNIT_ASSERT(stopped->Sender == Worker);
            UNIT_ASSERT_VALUES_EQUAL(stopped->Get()->LoadId, LoadId);
            UNIT_ASSERT(stopped->Get()->Status == NKikimrProto::RACE);
            UNIT_ASSERT(!stopped->Get()->PageCollection);
            UNIT_ASSERT_VALUES_EQUAL(StoppedEvents, 1);
            UNIT_ASSERT_VALUES_EQUAL(DataEvents, 0);
            UNIT_ASSERT_VALUES_EQUAL(FailedEvents, 0);
        }

        TTestBasicRuntime Runtime;
        TActorId Owner;
        TActorId Proxy;
        TActorId Worker;
        NActors::TSharedData Meta;
        NPageCollection::TLargeGlobId Descriptor;
        TTestActorRuntimeBase::TEventFilter PreviousFilter;
        ui32 RawEvents = 0;
        ui32 DataEvents = 0;
        ui32 FailedEvents = 0;
        ui32 StoppedEvents = 0;
    };

} // anonymous namespace

Y_UNIT_TEST_SUITE(TSharedCacheCollectionLoad) {
    Y_UNIT_TEST(DiscardedRepliesRefundTheirOwnNode) {
        std::array<TIntrusivePtr<TCache>, 2> caches;
        const auto raw = TSharedData::Uninitialized(64);
        const ui64 bytes = raw.GetAllocationSize();
        {
            TTestBasicRuntime runtime(2);
            TCacheThreadTestAccess::Setup(runtime);
            TAutoPtr<TAppPrepare> app = new TAppPrepare;
            app->SetEnableLockFreePageCache(true);
            runtime.Initialize(app->Unwrap());
            std::array<TActorId, 2> edges;
            std::array<TActorId, 2> actors;
            TSharedCacheConfig config;
            config.SetMemoryLimit(8_MB);
            for (ui32 node = 0; node < caches.size(); ++node) {
                edges[node] = runtime.AllocateEdgeActor(node);
                actors[node] = runtime.Register(
                    CreateSharedPageCache(config, runtime.GetDynamicCounters(node)), node);
                runtime.Send(new IEventHandle(actors[node], edges[node], new TEvCacheReadyRequest),
                    node, true);
                runtime.GrabEdgeEvent<TEvCacheReady>(edges[node], TDuration::Seconds(5));
                caches[node] = AppData(runtime.GetActorSystem(node))->SharedCache;
            }
            const auto firstNode = runtime.GetNodeId(0);
            bool observerDropped = false;
            auto observer = runtime.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvCollectionData::EventType
                    && ev->GetRecipientRewrite().NodeId() == firstNode) {
                    ev.Reset();
                    observerDropped = true;
                }
            });
            const auto queueReply = [&](ui32 node, bool scheduled = false) {
                auto pending = caches[node]->TrackMetadataBuffers();
                pending.AccountBuffer(caches[node]->Accounting(), raw);
                const auto recipient = node == 0 || scheduled ? actors[node] : edges[node];
                TAutoPtr<IEventHandle> reply = new IEventHandle(recipient, actors[node],
                    new TEvCollectionData(NKikimrProto::OK, {}, 1, {}, std::move(pending)));
                if (scheduled) {
                    runtime.Schedule(reply, TDuration::MilliSeconds(1), node);
                } else {
                    runtime.Send(reply, node, true);
                }
            };
            queueReply(0);
            queueReply(1);
            {
                TAppDataCleanupScope otherNode(AppData(runtime.GetActorSystem(1)));
                runtime.WaitFor(
                    "first node's discarded metadata reply",
                    [&] {
                        return observerDropped;
                    },
                    TDuration::Seconds(5));
            }
            UNIT_ASSERT_VALUES_EQUAL(caches[0]->StorageBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(caches[1]->StorageBytes(), bytes);
            auto extracted = runtime.GrabEdgeEvent<TEvCollectionData>(
                edges[1], TDuration::Seconds(5));
            {
                TAppDataCleanupScope otherNode(AppData(runtime.GetActorSystem(0)));
                runtime.DiscardEvent(extracted.Release());
            }
            UNIT_ASSERT_VALUES_EQUAL(caches[0]->StorageBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(caches[1]->StorageBytes(), 0);
            bool scheduledDropped = false;
            TTestActorRuntimeBase::TScheduledEventsSelector select;
            select = runtime.SetScheduledEventsSelectorFunc(
                [&](TTestActorRuntimeBase& runtime, TScheduledEventsList& events, TEventsList& queue) {
                    for (auto it = events.begin(); it != events.end();) {
                        if (it->Event->GetTypeRewrite() == TEvCollectionData::EventType) {
                            events.erase(it++);
                            scheduledDropped = true;
                        } else {
                            ++it;
                        }
                    }
                    select(runtime, events, queue);
                });
            queueReply(1, true);
            {
                TAppDataCleanupScope otherNode(AppData(runtime.GetActorSystem(0)));
                runtime.WaitFor(
                    "scheduled metadata reply discarded",
                    [&] {
                        return scheduledDropped;
                    },
                    TDuration::Seconds(5));
            }
            runtime.SetScheduledEventsSelectorFunc(std::move(select));
            UNIT_ASSERT_VALUES_EQUAL(caches[0]->StorageBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(caches[1]->StorageBytes(), 0);
            queueReply(1);
        }
        UNIT_ASSERT_VALUES_EQUAL(caches[0]->StorageBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(caches[1]->StorageBytes(), 0);
    }

    Y_UNIT_TEST(AccountsRawWaitAndQueuedParsedOutcomeUntilRelease) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        fixture.Read();
        const ui64 rawBytes = fixture.Meta.size() + TSharedData::OverheadSize;
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), rawBytes);
        fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), rawBytes);
        fixture.Grant(ECollectionLoadKind::Regular);
        TIntrusiveConstPtr<NPageCollection::IPageCollection> external;
        {
            auto event = fixture.Data();
            external = event->Get()->PageCollection;
            UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), rawBytes);
        }
        UNIT_ASSERT(external);
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), 0);
        external.Reset();
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), 0);
    }

    Y_UNIT_TEST(WorkerDestructionRefundsRawWithoutAStopMessage) {
        TIntrusivePtr<TCache> cache;
        {
            TCollectionLoadFixture fixture;
            cache = &TCache::Get();
            fixture.Start();
            fixture.Read();
            UNIT_ASSERT(cache->StorageBytes() > 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(cache->StorageBytes(), 0);
    }

    Y_UNIT_TEST(ReadsChunkedMetadataBeforeRegularConstruction) {
        TCollectionLoadFixture fixture(16);
        fixture.Start();
        fixture.Read();
        UNIT_ASSERT_VALUES_EQUAL(fixture.RawEvents, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.DataEvents, 0);
        fixture.Grant(ECollectionLoadKind::Regular);
        auto event = fixture.Data();
        const auto* packet = dynamic_cast<const NPageCollection::TPageCollection*>(
            event->Get()->PageCollection.Get());
        UNIT_ASSERT(packet && !dynamic_cast<const NPageCollection::TOuterPageCollection*>(packet));
        UNIT_ASSERT(packet->LargeGlobId == fixture.Descriptor);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(packet->Meta.Raw.data(), packet->Meta.Raw.size()),
            TStringBuf(fixture.Meta.data(), fixture.Meta.size()));
    }

    Y_UNIT_TEST(DefersOuterRepresentationUntilParseGrant) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        fixture.Read();
        UNIT_ASSERT_VALUES_EQUAL(fixture.DataEvents, 0);
        fixture.Grant(ECollectionLoadKind::Outer);
        auto event = fixture.Data();
        const auto* packet = dynamic_cast<const NPageCollection::TOuterPageCollection*>(
            event->Get()->PageCollection.Get());
        UNIT_ASSERT(packet && packet->LargeGlobId == fixture.Descriptor);
        UNIT_ASSERT(packet->GetLocation(0).Offset.IsPageIndex());
    }

    Y_UNIT_TEST(DefersEarlyGrantUntilRawDataArrives) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        fixture.Grant(ECollectionLoadKind::Regular);
        fixture.Read();
        auto event = fixture.Data();
        UNIT_ASSERT(dynamic_cast<const NPageCollection::TOuterPageCollection*>(
                        event->Get()->PageCollection.Get())
            == nullptr);
    }

    Y_UNIT_TEST(StopsAnOutstandingReadWithoutParsing) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        auto request = fixture.ReadRequest();
        fixture.Stop();
        fixture.Reply(request);
        fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.RawEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.DataEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.FailedEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.StoppedEvents, 1);
    }

    Y_UNIT_TEST(StopsWhileRawDataAwaitsRole) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        fixture.Read();
        UNIT_ASSERT(TCache::Get().StorageBytes() > 0);
        fixture.Stop();
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), 0);
    }

    Y_UNIT_TEST(PropagatesBlobFailureBeforeRawCompletion) {
        TCollectionLoadFixture fixture(16);
        fixture.Start();
        fixture.Reply(fixture.ReadRequest(), NKikimrProto::NODATA);
        auto event =
            fixture.Runtime.GrabEdgeEvent<TEvCollectionData>(fixture.Owner, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->LoadId, fixture.LoadId);
        UNIT_ASSERT(event->Get()->Status == NKikimrProto::NODATA);
        UNIT_ASSERT(!event->Get()->PageCollection);
        UNIT_ASSERT_VALUES_EQUAL(fixture.RawEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.DataEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.FailedEvents, 1);
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), 0);
    }

    Y_UNIT_TEST(ReportsCorruptMetadataAfterGrant) {
        TCollectionLoadFixture fixture;
        fixture.Meta.mutable_data()[0] ^= 1;
        fixture.Start();
        fixture.Read();
        fixture.Grant(ECollectionLoadKind::Regular);
        auto event =
            fixture.Runtime.GrabEdgeEvent<TEvCollectionData>(fixture.Owner, TDuration::Seconds(5));
        UNIT_ASSERT(event->Get()->Status == NKikimrProto::CORRUPTED);
        UNIT_ASSERT(!event->Get()->PageCollection);
        UNIT_ASSERT_VALUES_EQUAL(fixture.FailedEvents, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.DataEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(TCache::Get().StorageBytes(), 0);
    }

    Y_UNIT_TEST(IgnoresParseGrantFromAnotherActor) {
        TCollectionLoadFixture fixture;
        fixture.Start();
        fixture.Read();
        fixture.Grant(ECollectionLoadKind::Outer, fixture.Proxy);
        fixture.Grant(ECollectionLoadKind::Regular);
        auto event = fixture.Data();
        UNIT_ASSERT(dynamic_cast<const NPageCollection::TOuterPageCollection*>(
                        event->Get()->PageCollection.Get())
            == nullptr);
    }
}

} // namespace NKikimr::NSharedCache
