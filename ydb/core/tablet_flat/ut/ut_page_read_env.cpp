#include <ydb/core/tablet_flat/flat_exec_seat.h>
#include <ydb/core/tablet_flat/flat_sausagecache.h>
#include <ydb/core/tablet_flat/flat_part_iter.h>
#include <ydb/core/tablet_flat/flat_part_loader.h>
#include <ydb/core/tablet_flat/flat_part_store_cache.h>
#include <ydb/core/tablet_flat/flat_part_store.h>
#include <ydb/core/tablet_flat/flat_executor_tx_env.h>
#include <ydb/core/tablet_flat/flat_writer_blocks.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tablet_flat/shared_cache_pages.h>
#include <ydb/core/tablet_flat/flat_database.h>
#include <ydb/core/tablet_flat/flat_dbase_sz_env.h>
#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/tablet_flat/test/libs/table/cache_fixture.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <library/cpp/testing/unittest/registar.h>

#include <ydb/library/actors/wilson/wilson_trace.h>
#include <ydb/library/testlib/helpers.h>

#include <type_traits>

namespace NKikimr::NTabletFlatExecutor {
namespace {

    class TReadTransaction final : public ITransaction {
        bool Execute(TTransactionContext&, const NActors::TActorContext&) override {
            return true;
        }

        void Complete(const NActors::TActorContext&) override {}
    };

    class TReadPageCollection final : public NTable::NTest::TStorePageCollection {
    public:
        TReadPageCollection(TIntrusiveConstPtr<NTable::NTest::TStore> store, ui32 room, TLogoBlobID label)
            : TStorePageCollection(std::move(store), room)
            , Label_(label)
        {}

        const TLogoBlobID& Label() const noexcept override {
            return Label_;
        }

        NTable::TPageLocation GetLocation(ui32 pageId) const override {
            ++LocationReads;
            return TStorePageCollection::GetLocation(pageId);
        }

        std::pair<NTable::TPageOffset, NTable::EPage> GetPageOffsetAndType(
            ui32 pageId) const override
        {
            ++OffsetReads;
            return TStorePageCollection::GetPageOffsetAndType(pageId);
        }

        NTable::TPageLocation CompleteLocation(
            ui32 pageId,
            NTable::TPageOffset offset,
            NTable::EPage type) const override
        {
            ++LocationCompletions;
            return TStorePageCollection::CompleteLocation(pageId, offset, type);
        }

        mutable size_t LocationReads = 0;
        mutable size_t OffsetReads = 0;
        mutable size_t LocationCompletions = 0;

    private:
        const TLogoBlobID Label_;
    };

    template <bool LockFree = false>
    struct TReadFixture {
        using TStore =
            std::conditional_t<LockFree, NTable::TCachePartStore, NTable::TPrivatePartStore>;

        explicit TReadFixture(
            bool registerCollections = true,
            bool v1 = false,
            bool separateIndex = false)
        {
            NTable::NTest::TLayoutCook layout;
            layout.Col(0, 0, NScheme::NTypeIds::Uint32).Col(0, 1, NScheme::NTypeIds::String).Key({ 0 });
            NTable::NPage::TConf conf;
            conf.Group(0).PageSize = 128;
            conf.SmallEdge = 8;
            conf.LargeEdge = 128;
            if (v1) {
                conf.WriteBTreeIndexV1 = true;
                conf.WriteBTreeIndexV2 = false;
                conf.WriteFlatIndex = false;
            }
            if (separateIndex) {
                conf.Layout.SeparateDescriptorCollection = true;
                conf.Layout.KeyIndexInDescriptor = true;
                conf.Group(0).PageRows = 1;
            }
            NTable::NTest::TPartCook cook(layout, conf);
            for (ui32 key : xrange(32)) {
                cook.AddN(key, TString(32, 'x'));
            }
            Source = cook.Finish().Lone();
            NTable::TPart::TParams params{
                .Epoch = Source->Epoch,
                .Scheme = Source->Scheme,
                .IndexPages = Source->IndexPages,
                .Blobs = Source->Blobs,
                .ByKeyPrefixes = Source->ByKeyPrefixes,
                .Large = Source->Large,
                .Small = Source->Small,
                .IndexesRawSize = Source->IndexesRawSize,
                .MinRowVersion = Source->MinRowVersion,
                .MaxRowVersion = Source->MaxRowVersion,
                .GarbageStats = Source->GarbageStats,
                .TxIdStats = Source->TxIdStats,
                .Layout = Source->Slots.GetLayout(),
            };
            Part = MakeHolder<TStore>(Source->Label, std::move(params), Source->Stat);
            for (ui32 room : xrange(Source->PageColls.size())) {
                const auto& label = Source->Label;
                auto descriptor = MakeIntrusive<TReadPageCollection>(
                    Source->Store, room, TLogoBlobID(label.TabletID(), label.Generation(), label.Step(),
                                             label.Channel(), label.BlobSize(), label.Cookie() + room));
                if constexpr (LockFree) {
                    Part->PageCollections.push_back(
                        NTable::NTest::AdmitCollection(TCache::Get(), std::move(descriptor)));
                } else {
                    Part->PageCollections.push_back(
                        MakeIntrusive<TPrivatePageCache::TPageCollection>(std::move(descriptor)));
                }
            }
            const ui32 slot = Part->DataSlot({});
            for (ui32 id : xrange(Source->Store->PageCollectionPagesCount(slot))) {
                if (Source->Store->GetPageType(slot, id) == NTable::NPage::EPage::DataPage) {
                    Locations.push_back(Source->Store->GetPageLocation(slot, id));
                }
            }
            UNIT_ASSERT(Locations.size() >= 3);
            UNIT_ASSERT(Part->Small && Part->OuterSlot() < Part->PageCollections.size());
            if (registerCollections) {
                UNIT_ASSERT(!Backend->PrepareRegistration());
                Register();
            }
        }

        void Register() {
            for (ui32 slot : xrange(Part->GetPageCollectionCount())) {
                auto mode = ECacheMode::Regular;
                if constexpr (!LockFree) {
                    mode = Part->PageCollections[slot]->GetCacheMode();
                }
                Backend->RegisterCollection(
                    *Part, slot, mode, {}, false, [](THolder<NActors::IEventBase>) {
                    });
            }
        }

        auto Load(const NTable::TPageLocation& location, ui32 slot) {
            const auto& bytes = *Source->Store->GetPage(slot, location.Offset);
            if constexpr (LockFree) {
                auto page = NTable::NTest::AdmitPage(
                    TCache::Get(), Part->GetPageCollectionRef(slot), location, TSharedData(bytes));
                UNIT_ASSERT(page);
                return page;
            } else {
                auto page = NSharedCache::TSharedPageRef::MakePrivate(bytes);
                NSharedCache::NLegacy::TEvResult result(
                    Part->GetPageCollectionRef(slot), NKikimrProto::OK, 0);
                result.Pages.emplace_back(location.Offset, location.Size, page);
                Backend->ProcessLoadedPages(result, {}, [](EPageResultStatus status) {
                    UNIT_ASSERT(status == EPageResultStatus::Ready);
                });
                return page;
            }
        }

        auto Load(const NTable::TPageLocation& location) {
            return Load(location, Part->DataSlot({}));
        }

        THolder<IExecutorPageCache> Backend =
            LockFree ? MakeLFExecutorPageCache() : MakePrivateExecutorPageCache();
        std::unique_ptr<TSeat> Seat =
            Backend->MakeSeat(1, TAutoPtr<ITransaction>(new TReadTransaction));
        NTable::TDatabase Database;
        TIntrusiveConstPtr<NTable::NTest::TPartStore> Source;
        THolder<TStore> Part;
        TVector<NTable::TPageLocation> Locations;
    };

    TIntrusiveConstPtr<NPageCollection::TPageCollection> MakeRestartDescriptor(
        const TSharedData& body) {
        NPageCollection::TRecord record(3);
        record.Push(TLogoBlobID(1, 1, 1, 1, body.size(), 0));
        record.Push(ui32(NTable::NPage::EPage::DataPage), body.Slice());
        auto raw = record.Finish();
        const NPageCollection::TPageCollectionId id{
            { 1, TLogoBlobID(1, 1, 2, 1, raw.size(), 0), raw.size() },
            3,
        };
        return MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(raw));
    }

    } // namespace

Y_UNIT_TEST_SUITE_F(TPageReadEnv, NTable::NTest::TTableCacheTest) {
    Y_UNIT_TEST_TWIN(BackendSupportsPrebootSeatsAndSynchronousFrames, LockFree) {
        auto backend = LockFree ? MakeLFExecutorPageCache() : MakePrivateExecutorPageCache();
        auto& pageCache = *backend;
        auto seat = pageCache.MakeSeat(1, TAutoPtr<ITransaction>(new TReadTransaction));
        UNIT_ASSERT(seat);
        pageCache.ReleasePins(*seat);
        TPageCacheStats stats;
        UNIT_ASSERT(!pageCache.ReadStats(stats));
        UNIT_ASSERT_VALUES_EQUAL(bool(pageCache.Protocol().MakeReadyRequest()), LockFree);
        UNIT_ASSERT_VALUES_EQUAL(bool(pageCache.MakeMetadataWorkingSet()), LockFree);

        NTable::TDatabase database;
        ui32 calls = 0;
        for (ui32 attempt : xrange(2)) {
            UNIT_ASSERT_VALUES_EQUAL(pageCache.PrepareRegistration(), attempt != 0);
            UNIT_ASSERT(pageCache.ReadStats(stats));
            UNIT_ASSERT_VALUES_EQUAL(stats.PageCollections, 0);
            pageCache.WithTransactionPages(database, *seat, [&](ITransactionPages& pages, TTransactionEnv& txEnv) {
                ++calls;
                database.Begin(1, pages);
                IExecuting& executing = txEnv;
                executing.CleanupLoan(TLogoBlobID(1, 2, 3), 7);
                UNIT_ASSERT(txEnv.HasChanges());
                database.RollbackChanges();
                UNIT_ASSERT(!txEnv.HasChanges());
                database.Commit(1, false);
                if (attempt == 1) {
                    seat.reset();
                }
            });
        }
        UNIT_ASSERT_VALUES_EQUAL(calls, 2);
        UNIT_ASSERT(!seat);
    }

    Y_UNIT_TEST_TWIN(SizeCountingDeduplicatesSharedDescriptors, LockFree) {
        TReadFixture<LockFree> f;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                const ui32 slot = f.Part->DataSlot({});
                const auto& location = f.Locations.front();
                const NTable::TPartStore& common = *f.Part;
                const auto* descriptor = common.GetPageCollection(slot);
                UNIT_ASSERT(descriptor == common.GetPageCollectionRef(slot).Get());
                NTable::TSizeEnv env(&pages);
                UNIT_ASSERT(!env.TryGetPage(f.Part.Get(), location, {}));
                UNIT_ASSERT(!env.TryGetPage(f.Part.Get(), location, {}));
                UNIT_ASSERT_VALUES_EQUAL(env.GetSize(), location.Size);

                auto clone = common.CloneWithEpoch(common.Epoch);
                UNIT_ASSERT(!env.TryGetPage(clone.Get(), location, {}));
                UNIT_ASSERT_VALUES_EQUAL(env.GetSize(), location.Size);
                if constexpr (!LockFree) {
                    TReadFixture<> separatePart;
                    auto separate = MakeIntrusive<TPrivatePageCache::TPageCollection>(
                        common.GetPageCollectionRef(slot));
                    separatePart.Part->PageCollections[slot] = separate;
                    UNIT_ASSERT(separate->PageCollection.Get() == descriptor);
                    UNIT_ASSERT(!env.TryGetPage(separatePart.Part.Get(), location, {}));
                    UNIT_ASSERT_VALUES_EQUAL(env.GetSize(), location.Size);
                }
            });
    }

    Y_UNIT_TEST_TWIN(MissingPagesAreDeduplicatedAndSorted, LockFree) {
        TReadFixture<LockFree> f;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                for (ui32 index : { 2, 0, 1, 2, 0 }) {
                    UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[index], {}));
                }
                UNIT_ASSERT(!f.Backend->AdoptLoadedPages(*f.Seat, nullptr));
                const ui64 bytes = f.Locations[0].Size + f.Locations[1].Size + f.Locations[2].Size;
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 3);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadBytes, bytes);
                const auto requests = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                const auto& request =
                    requests.at(f.Part->GetPageCollection(f.Part->DataSlot({}))->Label());
                UNIT_ASSERT_VALUES_EQUAL(request.PageCount(), 3);
                if constexpr (LockFree) {
                    UNIT_ASSERT(request.Locations.empty());
                    UNIT_ASSERT_VALUES_EQUAL(request.Fetches.size(), 3);
                }
                for (ui32 index : xrange(3)) {
                    const auto location =
                        LockFree ? request.Fetches[index].Location() : request.Locations[index];
                    UNIT_ASSERT(location.Offset == f.Locations[index].Offset);
                }
                UNIT_ASSERT(pages.ObtainToLoad().empty());
                UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[0], {}));
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 4);
            });
    }

    Y_UNIT_TEST(BackwardMissDeduplicatesPendingAndFetchedPages) {
        TReadFixture<true> f;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[1], {}));
                auto held = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(held.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(held.begin()->second.Fetches.size(), 1);

                for (ui32 index : { 1, 2, 1, 0, 2, 0 }) {
                    UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[index], {}));
                }
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 4);
                auto requests = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                const auto& request = requests.begin()->second;
                UNIT_ASSERT_VALUES_EQUAL(request.PageCount(), 3);
                UNIT_ASSERT(request.Locations.empty());
                UNIT_ASSERT_VALUES_EQUAL(request.Pending.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(request.Fetches.size(), 2);
                UNIT_ASSERT(TCache::Get().PendingLocation(request.Pending.front()).Offset == f.Locations[1].Offset);
                UNIT_ASSERT(request.Fetches[0].Location().Offset == f.Locations[0].Offset);
                UNIT_ASSERT(request.Fetches[1].Location().Offset == f.Locations[2].Offset);
            });
    }

    Y_UNIT_TEST_TWIN(DescendingMissesReturnAscendingFetches, ChangeDirection) {
        TReadFixture<true> f;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                for (ui32 index : { 2, 1, ChangeDirection ? 2 : 1, 0 }) {
                    UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[index], {}));
                }
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 3);
                auto requests = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                const auto& request = requests.begin()->second;
                UNIT_ASSERT_VALUES_EQUAL(request.Fetches.size(), 3);
                for (ui32 index : xrange(3)) {
                    UNIT_ASSERT(request.Fetches[index].Location() == f.Locations[index]);
                }
            });
    }

    Y_UNIT_TEST(DescendingMissesReturnAscendingLocationsForDetachedCollection) {
        TReadFixture<true> f;
        const auto item = f.Part->PageCollections.at(f.Part->DataSlot({})).CacheItem();
        UNIT_ASSERT(TCache::Get().DetachCollection(item));
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                for (ui32 index : { 2, 1, 1, 0 }) {
                    UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), f.Locations[index], {}));
                }
                auto requests = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                const auto& request = requests.begin()->second;
                UNIT_ASSERT_VALUES_EQUAL(request.Locations.size(), 3);
                for (ui32 index : xrange(3)) {
                    UNIT_ASSERT(request.Locations[index] == f.Locations[index]);
                }
            });
    }

    Y_UNIT_TEST(TransactionMissIsRememberedUntilRequestsAreTaken) {
        TReadFixture<true> f;
        const auto& location = f.Locations.front();
        const auto slot = f.Part->DataSlot({});
        const auto item = f.Part->PageCollections.at(slot).CacheItem();
        auto& cache = TCache::Get();
        UNIT_ASSERT(cache.DetachCollection(item));
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), location, {}));
                const auto owner =
                    NTable::NTest::AdmitCollection(cache, f.Part->GetPageCollectionRef(slot));
                UNIT_ASSERT(owner.CacheItem() == item);
                auto loaded = f.Load(location);
                UNIT_ASSERT(loaded);

                // A second probe would hit the now ready page
                UNIT_ASSERT(!pages.TryGetPage(f.Part.Get(), location, {}));
                auto requests = pages.ObtainToLoad();
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(requests.begin()->second.Locations.size(), 1);
                UNIT_ASSERT(requests.begin()->second.Locations.front() == location);
                UNIT_ASSERT(pages.TryGetPage(f.Part.Get(), location, {}));
            });
    }

    Y_UNIT_TEST_TWIN(V1ReadsCompleteLocationsOnlyOnMiss, LockFree) {
        TReadFixture<LockFree> f(true, true, true);
        const auto& meta = f.Part->IndexPages.GetBTree({});
        UNIT_ASSERT(meta.HasRootV1() && !meta.HasRootV2() && meta.LevelCount() > 0);
        const ui32 indexSlot = f.Part->IndexSlot({});
        const ui32 dataSlot = f.Part->DataSlot({});
        UNIT_ASSERT(indexSlot != dataSlot);
        const auto& store = *f.Source->Store;
        const auto rootLocation = store.GetPageLocation(indexSlot, meta.RootV1PageId());
        const auto& first = f.Locations.front();
        const auto* index =
            CheckedCast<const TReadPageCollection*>(f.Part->GetPageCollection(indexSlot));
        const auto* data =
            CheckedCast<const TReadPageCollection*>(f.Part->GetPageCollection(dataSlot));

        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                const auto checkRequest = [&](const TReadPageCollection& descriptor,
                                              const NTable::TPageLocation& expected) {
                    const auto requests = pages.ObtainToLoad();
                    UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                    const auto& request = requests.at(descriptor.Label());
                    UNIT_ASSERT_VALUES_EQUAL(request.PageCount(), 1);
                    const auto location =
                        LockFree ? request.Fetches.front().Location() : request.Locations.front();
                    UNIT_ASSERT(location.Offset == expected.Offset);
                    UNIT_ASSERT(location.Type == expected.Type);
                    UNIT_ASSERT_VALUES_EQUAL(location.Size, expected.Size);
                    UNIT_ASSERT_VALUES_EQUAL(location.Crc32, expected.Crc32);
                };

                NTable::TPartGroupRowIter coldIndex(f.Part.Get(), &pages, {});
                UNIT_ASSERT(coldIndex.Seek(0) == NTable::EReady::Page);
                if constexpr (LockFree) {
                    UNIT_ASSERT(!pages.TryGetIndexPageById(f.Part.Get(), meta.RootV1PageId(), {}));
                }
                checkRequest(*index, rootLocation);
                UNIT_ASSERT_VALUES_EQUAL(index->LocationCompletions, 1);
                UNIT_ASSERT_VALUES_EQUAL(index->LocationReads, 0);

                const auto schemeId = index->MetaPages() - 1;
                UNIT_ASSERT(store.GetPageType(indexSlot, schemeId) == NTable::EPage::Schem2);
                UNIT_ASSERT_EXCEPTION_CONTAINS(
                    pages.TryGetIndexPageById(f.Part.Get(), schemeId, {}), yexception,
                    "is requested as an index page");
                UNIT_ASSERT(pages.ObtainToLoad().empty());

                for (ui32 id : xrange(store.PageCollectionPagesCount(indexSlot))) {
                    if (NTable::NPage::IsIndexPage(store.GetPageType(indexSlot, id))) {
                        f.Load(store.GetPageLocation(indexSlot, id), indexSlot);
                    }
                }
                {
                    NTable::TPartGroupRowIter coldData(f.Part.Get(), &pages, {});
                    UNIT_ASSERT(coldData.Seek(0) == NTable::EReady::Page);
                }
                checkRequest(*data, first);
                UNIT_ASSERT_VALUES_EQUAL(data->LocationCompletions, 1);
                UNIT_ASSERT_VALUES_EQUAL(data->LocationReads, 0);

                auto owner = f.Load(first);
                UNIT_ASSERT(owner);
                f.Backend->ReleasePins(*f.Seat);
                NTable::TPartGroupRowIter warm(f.Part.Get(), &pages, {});
                UNIT_ASSERT(warm.Seek(0) == NTable::EReady::Data);
                UNIT_ASSERT_VALUES_EQUAL(warm.GetRowId(), 0);
                UNIT_ASSERT(pages.ObtainToLoad().empty());
                UNIT_ASSERT_VALUES_EQUAL(index->LocationCompletions, 2);
                UNIT_ASSERT_VALUES_EQUAL(data->LocationCompletions, 1);
                UNIT_ASSERT_VALUES_EQUAL(index->LocationReads, 0);
                UNIT_ASSERT_VALUES_EQUAL(data->LocationReads, 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    index->OffsetReads, 2 + 2 * meta.LevelCount() + (LockFree ? 1 : 0));
                UNIT_ASSERT_VALUES_EQUAL(data->OffsetReads, 2);
            });
    }

    Y_UNIT_TEST_TWIN(MissingReferenceControlsPreserveNeedAndResetBytes, LockFree) {
        TReadFixture<LockFree> f;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                pages.EnableReadMissingReferences();
                const ui64 bytes = Max<ui64>(1, f.Part->GetPageSize(NTable::ELargeObj::Outer, 0));
                for (ui32 call = 1; call <= 2; ++call) {
                    const auto result = pages.Locate(f.Part.Get(), 0, NTable::ELargeObj::Outer);
                    UNIT_ASSERT(!result.Need && !result.Page);
                    UNIT_ASSERT_VALUES_EQUAL(pages.MissingReferencesSize(), call * bytes);
                }
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 1);
                pages.DisableReadMissingReferences();
                UNIT_ASSERT_VALUES_EQUAL(pages.MissingReferencesSize(), 0);
                const auto result = pages.Locate(f.Part.Get(), 0, NTable::ELargeObj::Outer);
                UNIT_ASSERT(result.Need && !result.Page);
                UNIT_ASSERT_VALUES_EQUAL(pages.MissingReferencesSize(), 0);
            });
    }

    Y_UNIT_TEST_TWIN(TransactionRollbackClearsEffectsAndPreservesReadState, LockFree) {
        TReadFixture<LockFree> f;
        const auto& location = f.Locations.front();
        auto owner = f.Load(location);
        auto& database = f.Database;
        f.Backend->WithTransactionPages(
            database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv& env) {
                IExecuting& executing = env;
                database.Begin(1, pages);
                const auto* data = pages.TryGetPage(f.Part.Get(), location, {});
                UNIT_ASSERT(data);
                executing.CleanupLoan(f.Part->Label, 7);
                UNIT_ASSERT(env.HasChanges());
                executing.EnableReadMissingReferences();
                const auto missing = pages.Locate(f.Part.Get(), 0, NTable::ELargeObj::Outer);
                UNIT_ASSERT(!missing.Need && !missing.Page);
                const auto missingBytes = executing.MissingReferencesSize();
                UNIT_ASSERT(missingBytes > 0);

                database.RollbackChanges();
                UNIT_ASSERT(!env.HasChanges());
                UNIT_ASSERT(pages.TryGetPage(f.Part.Get(), location, {}) == data);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedPages, 1);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedBytes, location.Size);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().ToLoadPages, 1);
                UNIT_ASSERT_VALUES_EQUAL(executing.MissingReferencesSize(), missingBytes);
                executing.DisableReadMissingReferences();
                UNIT_ASSERT_VALUES_EQUAL(pages.MissingReferencesSize(), 0);
                database.Commit(1, false);
            });
    }

    Y_UNIT_TEST(BackendModesPreserveLegacyAccountingAndOuterMode) {
        TReadFixture<> f(false);
        auto& pageCache = *f.Backend;
        UNIT_ASSERT(!pageCache.PrepareRegistration());
        const ui32 dataSlot = f.Part->DataSlot({});
        const ui32 outerSlot = f.Part->OuterSlot();
        const ui32 count = f.Part->GetPageCollectionCount();
        f.Part->PageCollections[outerSlot]->SetCacheMode(ECacheMode::TryKeepInMemory);
        TVector<bool> stickyGroups(f.Part->GroupsCount, true);
        TVector<ECacheMode> modes(count, ECacheMode::Regular);
        modes[dataSlot] = ECacheMode::TryKeepInMemory;
        pageCache.ReadCollectionModes(*f.Part, modes, stickyGroups);
        UNIT_ASSERT(modes[dataSlot] == ECacheMode::Regular);
        UNIT_ASSERT(modes[outerSlot] == ECacheMode::TryKeepInMemory);
        modes[dataSlot] = ECacheMode::TryKeepInMemory;
        modes[outerSlot] = ECacheMode::Regular;
        pageCache.PrepareCollectionModes(*f.Part, modes, stickyGroups);
        UNIT_ASSERT(modes[dataSlot] == ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(modes[outerSlot] == ECacheMode::TryKeepInMemory);
        TPageCacheStats stats;
        UNIT_ASSERT(pageCache.ReadStats(stats));
        UNIT_ASSERT_VALUES_EQUAL(stats.TryKeepInMemoryBytes, 0);
        const auto send = [](THolder<IEventBase>) {
        };
        for (ui32 slot : xrange(count)) {
            pageCache.RegisterCollection(*f.Part, slot, modes[slot], {}, false, send);
        }
        const ui64 dataBytes = f.Part->GetPageCollection(dataSlot)->BackingSize();
        const ui64 outerBytes = f.Part->GetPageCollection(outerSlot)->BackingSize();
        UNIT_ASSERT(dataBytes > 0 && outerBytes > 0);
        UNIT_ASSERT(pageCache.ReadStats(stats));
        UNIT_ASSERT_VALUES_EQUAL(stats.TryKeepInMemoryBytes, dataBytes + outerBytes);

        modes.assign(count, ECacheMode::Regular);
        auto changed = pageCache.UpdateCollectionModes(*f.Part, modes, stickyGroups);
        UNIT_ASSERT_VALUES_EQUAL(changed.size(), count);
        for (ui32 slot : xrange(count)) {
            UNIT_ASSERT_VALUES_EQUAL(changed[slot], slot == dataSlot);
        }
        UNIT_ASSERT(modes[dataSlot] == ECacheMode::Regular);
        UNIT_ASSERT(modes[outerSlot] == ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(pageCache.ReadStats(stats));
        UNIT_ASSERT_VALUES_EQUAL(stats.TryKeepInMemoryBytes, outerBytes);
        modes.assign(count, ECacheMode::Regular);
        changed = pageCache.UpdateCollectionModes(*f.Part, modes, stickyGroups);
        for (bool value : changed) {
            UNIT_ASSERT(!value);
        }
        UNIT_ASSERT(pageCache.ReadStats(stats));
        UNIT_ASSERT_VALUES_EQUAL(stats.TryKeepInMemoryBytes, outerBytes);
    }

    Y_UNIT_TEST(PinsAreReusedAcrossTransactionsWithoutExtraHeat) {
        TReadFixture<> f;
        const auto& location = f.Locations.front();
        const auto owner = f.Load(location);
        const auto startFrequency = owner.GetHandle()->GetFrequency();
        const TSharedData* first = nullptr;
        ui32 pinnedFrequency = 0;
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                first = pages.TryGetPage(f.Part.Get(), location, {});
                UNIT_ASSERT(first);
                UNIT_ASSERT_VALUES_EQUAL(first->size(), location.Size);
                pinnedFrequency = owner.GetHandle()->GetFrequency();
                UNIT_ASSERT(
                    pinnedFrequency == startFrequency || pinnedFrequency == startFrequency + 1);
                UNIT_ASSERT(pages.TryGetPage(f.Part.Get(), location, {}) == first);
                UNIT_ASSERT_VALUES_EQUAL(owner.GetHandle()->GetFrequency(), pinnedFrequency);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedPages, 1);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedBytes, location.Size);
            });

        const auto& collection = f.Part->PageCollections[f.Part->DataSlot({})];
        NSharedCache::NLegacy::TEvUpdated update;
        update.DroppedPages[collection->Id].insert(location.Offset);
        f.Backend->ProcessCacheUpdate(update);
        UNIT_ASSERT(!collection->FindPage(location.Offset));
        f.Backend->WithTransactionPages(
            f.Database, *f.Seat, [&](ITransactionPages& pages, TTransactionEnv&) {
                UNIT_ASSERT(pages.TryGetPage(f.Part.Get(), location, {}) == first);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedPages, 0);
                UNIT_ASSERT_VALUES_EQUAL(pages.GetStats().NewlyPinnedBytes, 0);
                UNIT_ASSERT_VALUES_EQUAL(owner.GetHandle()->GetFrequency(), pinnedFrequency);
        });
    }

    Y_UNIT_TEST(LoaderEnvironmentKeepsRestartOwnersAcrossMetadataIO) {
        TReadFixture<> f(false);
        auto& pageCache = *f.Backend;
        TExecutorCaches captured;
        auto empty = pageCache.MakeLoaderEnvironment();
        UNIT_ASSERT_VALUES_EQUAL(empty->GetCollectionCount(), 0);
        UNIT_ASSERT(!pageCache.PrepareRegistration());

        const TStringBuf bytes = "0123456789";
        auto body = TSharedData::Copy(bytes.data(), bytes.size());
        auto descriptor = MakeRestartDescriptor(body);
        const auto id = descriptor->GetId();
        auto collection = MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor);
        const auto location = descriptor->GetLocation(0);
        UNIT_ASSERT(collection->AddPage(
            location.Offset, location.Size,
            NSharedCache::TSharedPageRef::MakePrivate(std::move(body))));
        const auto slot = f.Part->DataSlot({});
        f.Part->PageCollections[slot] = collection;
        pageCache.RegisterCollection(
            *f.Part, slot, ECacheMode::Regular, {}, false, [](THolder<NActors::IEventBase>) {
            });
        pageCache.CaptureForRestart(captured.PageCollections);
        const auto& metaId = id.LargeGlobId;
        const TLogoBlobID otherLabel(2, 1, 2, 1, metaId.Bytes, 0);
        const TVector<NPageCollection::TPageCollectionId> ids{
            id,
            { { metaId.Group + 1, metaId.Lead, metaId.Bytes }, id.DataGroup },
            { { metaId.Group, metaId.Lead, metaId.Bytes + 1 }, id.DataGroup },
            { { metaId.Group, otherLabel, metaId.Bytes }, id.DataGroup },
            { metaId, id.DataGroup + 1 },
        };
        auto environment = pageCache.MakeLoaderEnvironment(ids, captured.PageCollections.Get());
        UNIT_ASSERT_VALUES_EQUAL(environment->GetCollectionCount(), ids.size());
        UNIT_ASSERT(environment->HasCollection(0));
        UNIT_ASSERT(!environment->HasCollection(1));
        UNIT_ASSERT(!environment->HasCollection(2));
        UNIT_ASSERT(!environment->HasCollection(3));
        UNIT_ASSERT(!environment->HasCollection(4));
        UNIT_ASSERT(environment->GetCollection(0).Get() == descriptor.Get());

        captured.PageCollections.Reset();
        pageCache.DetachCollection(id.Label());
        f.Part.Reset();
        collection.Reset();
        descriptor.Reset();
        environment->Initialize(NTable::TPartSlots(1));
        const auto* page = environment->TryGetSlotPage(0, location);
        UNIT_ASSERT(page);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(page->data(), page->size()), bytes);
    }

    Y_UNIT_TEST(RestartMergeReusesLoadedOwnersAndKeepsNewestDescriptor) {
        TReadFixture<> prior(false);
        TReadFixture<> newer(false);
        const auto slot = prior.Part->DataSlot({});
        const auto body = TSharedData::Copy("0123456789", 10);
        auto firstDescriptor = MakeRestartDescriptor(body);
        auto lastDescriptor = MakeRestartDescriptor(body);
        prior.Part->PageCollections[slot] =
            MakeIntrusive<TPrivatePageCache::TPageCollection>(firstDescriptor);
        newer.Part->PageCollections[slot] =
            MakeIntrusive<TPrivatePageCache::TPageCollection>(lastDescriptor);
        UNIT_ASSERT(!prior.Backend->PrepareRegistration());
        prior.Register();

        const auto& earlier = prior.Part->PageCollections[slot];
        const auto& latest = newer.Part->PageCollections[slot];
        UNIT_ASSERT(earlier->Id == latest->Id && earlier->PageCollection != latest->PageCollection);
        const TVector<NPageCollection::TPageCollectionId> ids{firstDescriptor->GetId()};

        TExecutorCaches saved;
        auto txStatus = TSharedData::Copy("tx", 2);
        saved.TxStatusCaches[earlier->Id] = txStatus;
        prior.Backend->CaptureForRestart(saved.PageCollections);
        const auto* restart = saved.PageCollections.Get();
        UNIT_ASSERT(restart);
        auto initial = prior.Backend->MakeLoaderEnvironment(ids, restart);
        UNIT_ASSERT(initial->GetCollection(0) == earlier->PageCollection);

        THolder<IPageCacheLoadedCollections> loaded;
        newer.Backend->CaptureForRestart(*newer.Part, loaded);
        prior.Backend->MergeForRestart(saved.PageCollections, loaded.Get());
        THolder<IPageCacheRestartState> duplicate;
        prior.Backend->MergeForRestart(duplicate, loaded.Get());
        auto latestEnv = prior.Backend->MakeLoaderEnvironment(ids, saved.PageCollections.Get());
        auto duplicateEnv = prior.Backend->MakeLoaderEnvironment(ids, duplicate.Get());
        UNIT_ASSERT(latestEnv->GetCollection(0) == latest->PageCollection);
        UNIT_ASSERT(duplicateEnv->GetCollection(0) == latest->PageCollection);

        prior.Backend->MergeForRestart(saved.PageCollections, nullptr);
        newer.Backend->CaptureForRestart(saved.PageCollections);
        UNIT_ASSERT(saved.PageCollections.Get() == restart);
        UNIT_ASSERT(saved.TxStatusCaches.at(earlier->Id).data() == txStatus.data());
    }

    Y_UNIT_TEST(WrittenOuterPageTransfersItsBuffer) {
        TReadFixture<> f(false);
        const auto outerSlot = f.Part->OuterSlot();
        const auto location = f.Source->Store->GetPageLocation(outerSlot, 0);
        TVector<NWriter::TWrittenPageCollection> written(2);
        written[0].PageCollection = f.Part->GetPageCollectionRef(f.Part->DataSlot({}));
        written[1].PageCollection = f.Part->GetPageCollectionRef(outerSlot);
        written[1].RegularPages.emplace_back(
            location, *f.Source->Store->GetPage(outerSlot, location.Offset));

        auto pages = MakeIntrusive<NSharedCache::TSharedCachePages>();
        TVector<THolder<NActors::IEventBase>> events;
        auto env = MakePrivateWrittenPageCache(*pages).AddWrittenPages(
            written, [&](THolder<NActors::IEventBase> event) {
                events.push_back(std::move(event));
            });
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env->GetCollectionCount(), 2);
        UNIT_ASSERT(env->GetCollection(1) == written[1].PageCollection);
        const auto* outer =
            CheckedCast<NSharedCache::NLegacy::TEvSaveCompactedPages*>(events[1].Get());
        UNIT_ASSERT(outer->PageCollection == written[1].PageCollection);
        UNIT_ASSERT_VALUES_EQUAL(outer->Pages.size(), 1);
        UNIT_ASSERT(outer->Pages.front()->Offset == location.Offset);
        UNIT_ASSERT_VALUES_EQUAL(outer->Pages.front()->Size, location.Size);
        UNIT_ASSERT(!written[1].RegularPages.front().Data);
    }

    Y_UNIT_TEST(TransactionRequestsUseTheCurrentRegisteredDescriptor) {
        TReadFixture<> prior;
        TReadFixture<> newer(false);
        auto& backend = *prior.Backend;
        const auto slot = prior.Part->DataSlot({});
        const auto& first = prior.Part->PageCollections[slot];
        const auto& latest = newer.Part->PageCollections[slot];
        UNIT_ASSERT(first->Id == latest->Id);
        auto pad = MakeIntrusive<NPageCollection::TPagesWaitPad>();
        pad->PendingRequests = 7;
        const auto traceId = NWilson::TTraceId::NewTraceId(3, 100);
        auto request = [&](const auto& expected) {
            auto locations = prior.Locations;
            const auto* storage = locations.data();
            THolder<NActors::IEventBase> event;
            backend.SendTransactionRequest(
                first->Id, TTransactionPageRequest{ .Locations = std::move(locations) }, pad,
                traceId.Clone(), [&](THolder<NActors::IEventBase> sent) {
                    const auto* typed = CheckedCast<NSharedCache::NLegacy::TEvRequest*>(sent.Get());
                    UNIT_ASSERT(typed->PageCollection == expected);
                    UNIT_ASSERT(typed->Pages.data() == storage);
                    UNIT_ASSERT(typed->Pages == prior.Locations);
                    UNIT_ASSERT(typed->Priority == NBlockIO::EPriority::Fast);
                    UNIT_ASSERT_VALUES_EQUAL(typed->Cookie, 0);
                    UNIT_ASSERT(typed->WaitPad == pad);
                    UNIT_ASSERT(typed->TraceId == traceId);
                    UNIT_ASSERT_VALUES_EQUAL(pad->PendingRequests, 7);
                    event = std::move(sent);
                });
            UNIT_ASSERT(event);
            return event;
        };

        auto before = request(first->PageCollection);
        UNIT_ASSERT(backend.PrepareRegistration());
        backend.RegisterCollection(
            *newer.Part, slot, ECacheMode::Regular, {}, false, [](THolder<NActors::IEventBase>) {
            });
        request(latest->PageCollection);
        auto* old = CheckedCast<NSharedCache::NLegacy::TEvRequest*>(before.Get());
        UNIT_ASSERT(old->PageCollection == first->PageCollection);
        UNIT_ASSERT(old->PageCollection != latest->PageCollection);
    }
}

} // namespace NKikimr::NTabletFlatExecutor
