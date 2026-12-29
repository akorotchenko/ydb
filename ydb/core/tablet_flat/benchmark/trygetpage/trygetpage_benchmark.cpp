#include <benchmark/benchmark.h>

#include <ydb/core/tablet_flat/cache/cache.h>
#include <ydb/core/tablet_flat/flat_database.h>
#include <ydb/core/tablet_flat/flat_executor_tx_env.h>
#include <ydb/core/tablet_flat/flat_page_conf.h>
#include <ydb/core/tablet_flat/flat_part_iter.h>
#include <ydb/core/tablet_flat/flat_part_store.h>
#include <ydb/core/tablet_flat/flat_part_store_cache.h>
#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/tablet_flat/flat_sausagecache.h>
#include <ydb/core/tablet_flat/shared_handle.h>
#include <ydb/core/tablet_flat/test/libs/table/cache_context.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <algorithm>
#include <bit>
#include <numeric>
#include <random>
#include <vector>

namespace NKikimr::NTabletFlatExecutor {
namespace {

using namespace NTable;
using NSharedCache::TSharedPageHandle;
using NSharedCache::TSharedPageGCList;

constexpr ui32 DataPages = 65'536;
constexpr ui32 SparseDataPages = 4'096;
constexpr ui32 RangePages = 4;
constexpr ui32 ScanPages = 512;
constexpr ui32 SparseStride = DataPages / (SparseDataPages / ScanPages);

class TBenchmarkTransaction final : public ITransaction {
    bool Execute(TTransactionContext&, const NActors::TActorContext&) override {
        return true;
    }

    void Complete(const NActors::TActorContext&) override {}
};

class TBenchmarkPageCollection final : public NPageCollection::IPageCollection {
public:
    TBenchmarkPageCollection(const NTest::TStore& store, ui32 slot, TLogoBlobID label)
        : Store(store)
        , Slot(slot)
        , Id(label)
    {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    ui32 Total() const noexcept override {
        return Store.PageCollectionPagesCount(Slot);
    }

    NPageCollection::TInfo Page(ui32 pageId) const override {
        return { Store.GetPageSize(Slot, pageId), ui32(Store.GetPageType(Slot, pageId)) };
    }

    size_t BackingSize() const noexcept override {
        return Store.PageCollectionBytes(Slot);
    }

    NPageCollection::TBorder Bounds(ui32) const override {
        Y_ABORT("Unexpected Bounds call");
    }

    NPageCollection::TGlobId Glob(ui32) const override {
        Y_ABORT("Unexpected Glob call");
    }

    bool Verify(ui32, TArrayRef<const char>) const override {
        Y_ABORT("Unexpected Verify call");
    }

    NPageCollection::TBorder Bounds(const NPage::TPageLocation&) const override {
        Y_ABORT("Unexpected Bounds call");
    }

    bool Verify(const NPage::TPageLocation&, TArrayRef<const char>) const override {
        Y_ABORT("Unexpected Verify call");
    }

    ui64 GetMetadataMemoryUsage() const noexcept override {
        return sizeof(*this);
    }

    NPage::TPageLocation GetLocation(ui32 pageId) const override {
        return Store.GetPageLocation(Slot, pageId);
    }

private:
    const NTest::TStore& Store;
    const ui32 Slot;
    const TLogoBlobID Id;
};

class TBenchmarkPage final : public TSharedPageHandle {
public:
    explicit TBenchmarkPage(TSharedData data) {
        Initialize(std::move(data));
    }
};

struct TSourcePage {
    ui32 Id;
    NPage::EPage Type;
    const TSharedData* Body;
};

bool IsCachedDataRow(ui32 row, bool sparse) {
    return !sparse || row % SparseStride < ScanPages;
}

TVector<TVector<TSourcePage>> CollectPages(const NTest::TPartStore& source, bool v2, bool sparse) {
    TVector<TVector<TSourcePage>> slots(source.PageColls.size());
    const auto indexType = v2 ? NPage::EPage::BTreeIndexV2 : NPage::EPage::BTreeIndex;
    ui32 dataPages = 0;
    ui32 indexPages = 0;
    for (ui32 slot = 0; slot < slots.size(); ++slot) {
        const ui32 count = source.Store->PageCollectionPagesCount(slot);
        for (ui32 id = 0; id < count; ++id) {
            const auto type = source.Store->GetPageType(slot, id);
            if (type == NPage::EPage::DataPage) {
                if (!IsCachedDataRow(dataPages++, sparse)) {
                    continue;
                }
            } else if (type == indexType) {
                ++indexPages;
            } else {
                continue;
            }
            const auto* body = source.Store->GetPage(slot, id);
            Y_ENSURE(body && body->size() == source.Store->GetPageSize(slot, id));
            slots[slot].push_back({ id, type, body });
        }
    }
    Y_ENSURE(dataPages == DataPages && indexPages > 0);
    return slots;
}

TVector<TSharedData> BuildCollectionMetadata(const NTest::TPartStore& source, ui32 slotCount) {
    TVector<TSharedData> result(slotCount);
    for (ui32 slot = 0; slot < slotCount; ++slot) {
        NPageCollection::TRecord record(0);
        ui64 totalBytes = 0;
        const auto count = source.Store->PageCollectionPagesCount(slot);
        for (ui32 pageId = 0; pageId < count; ++pageId) {
            const auto* body = source.Store->GetPage(slot, pageId);
            Y_ENSURE(body);
            const auto type = source.Store->GetPageType(slot, pageId);
            Y_ENSURE(record.Push(ui32(type), *body) == pageId);
            totalBytes += body->size();
        }
        Y_ENSURE(totalBytes <= TLogoBlobID::MaxBlobSize);
        if (totalBytes) {
            record.Push(TLogoBlobID(1, 1, 1, 1, totalBytes, slot));
        }
        result[slot] = record.Finish();
    }
    return result;
}

TIntrusiveConstPtr<NPageCollection::IPageCollection> MakePageCollection(
    const NTest::TStore& store,
    TConstArrayRef<TSharedData> metadata,
    ui32 partId,
    ui32 slot)
{
    if (metadata) {
        auto raw = TSharedData::Copy(metadata[slot].data(), metadata[slot].size());
        const TLogoBlobID label(1, 1, partId, 1, raw.size(), slot);
        return MakeIntrusiveConst<NPageCollection::TPageCollection>(
            NPageCollection::TLargeGlobId(0, label), std::move(raw));
    }
    return MakeIntrusiveConst<TBenchmarkPageCollection>(
        store, slot, TLogoBlobID(1, 1, partId, 1, 0, slot));
}

TPart::TParams CopyPartParams(const NTest::TPartStore& source) {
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

TIntrusiveConstPtr<TPart> MakePrivatePart(
    const NTest::TPartStore& source,
    const TVector<TVector<TSourcePage>>& slots,
    TConstArrayRef<TSharedData> metadata,
    IExecutorPageCache& backend,
    const TIntrusivePtr<TSharedPageGCList>& gcList,
    ui32 partId)
{
    auto part = MakeIntrusive<TPrivatePartStore>(
        TLogoBlobID(1, 1, partId, 1, 0, 0), CopyPartParams(source), source.Stat);
    auto ignore = [](THolder<NActors::IEventBase>) {
    };
    for (ui32 slot = 0; slot < slots.size(); ++slot) {
        auto descriptor = MakePageCollection(*source.Store, metadata, partId, slot);
        auto collection = MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor);
        for (const auto& page : slots[slot]) {
            auto handle = MakeIntrusive<TBenchmarkPage>(
                TSharedData::Copy(page.Body->data(), page.Body->size()));
            const auto location = descriptor->GetLocation(page.Id);
            Y_ENSURE(collection->AddPage(
                location.Offset, location.Size,
                TSharedPageRef::MakeUsed(std::move(handle), gcList, page.Type)));
        }
        part->PageCollections.push_back(std::move(collection));
        backend.RegisterCollection(*part, slot, NPage::ECacheMode::Regular, {}, false, ignore);
    }
    return part;
}

NSharedCache::TCacheCapacityConfig MakeLockFreeCapacity(
    const TVector<TVector<TSourcePage>>& slots,
    TConstArrayRef<TSharedData> metadata,
    ui32 partCount)
{
    ui64 pages = 0;
    ui64 bytes = 0;
    for (const auto& pagesInSlot : slots) {
        pages += pagesInSlot.size();
        for (const auto& page : pagesInSlot) {
            bytes += page.Body->size();
        }
    }
    for (const auto& raw : metadata) {
        bytes += raw.size();
    }
    Y_ENSURE(pages > 0);

    // Include all copied pages and collection owners. Fresh pages occupy L1 and L0,
    // which together have room for about three fifths of the handles.
    const ui64 entries = (pages + slots.size()) * partCount;
    const ui64 maxHandles = ui64{ 1 } << NSharedCache::MaxCacheAddressBits;
    Y_ENSURE(entries > 0 && entries <= maxHandles * 3 / 5);
    const ui64 minHandles = (5 * entries + 2) / 3;
    const auto addressBits = std::bit_width(minHandles - 1);
    const ui64 expectedPageSize = Max<ui64>(128, (bytes + pages - 1) / pages);
    NSharedCache::TCacheCapacityConfig capacity;
    Y_ENSURE(
        NSharedCache::TryCalculateCacheFootprint(
            addressBits, expectedPageSize, 0, NActors::MaxWorkers, capacity));
    return capacity;
}

TIntrusiveConstPtr<TPart> MakeLockFreePart(
    const NTest::TPartStore& source,
    const TVector<TVector<TSourcePage>>& slots,
    TConstArrayRef<TSharedData> metadata,
    ui32 partId)
{
    auto part = MakeIntrusive<TCachePartStore>(
        TLogoBlobID(1, 1, partId, 1, 0, 0), CopyPartParams(source), source.Stat);
    auto cacheOp = NSharedCache::TCache::Get().BeginOperation();
    for (ui32 slot = 0; slot < slots.size(); ++slot) {
        auto descriptor = MakePageCollection(*source.Store, metadata, partId, slot);
        NSharedCache::TCacheCollectionRef collection;
        const auto status = cacheOp.AdmitCollection(descriptor, collection);
        Y_ENSURE(status != NSharedCache::ECacheResultStatus::NoResource && collection);
        for (const auto& page : slots[slot]) {
            const auto location = descriptor->GetLocation(page.Id);
            auto cached = cacheOp.AdmitPage(
                collection.CacheItem(), location,
                TSharedData::Copy(page.Body->data(), page.Body->size()), false);
            Y_ENSURE(cached);
        }
        part->PageCollections.push_back(std::move(collection));
    }
    return part;
}

template <ui32 PageCount>
TRowId ReadRange(
    const TPart& part,
    IPages& env,
    const TKeyCellDefaults* keyDefaults,
    ui32 firstRow)
{
    auto readScope = env.BeginOpBatch();
    TPartGroupKeyIter iter(&part, &env, {});
    const auto key = TCell::Make(firstRow);
    if (iter.Seek({ &key, 1 }, ESeek::Lower, part.Scheme->Groups[0], keyDefaults) != EReady::Data) {
        return Max<TRowId>();
    }
    for (ui32 row = 1; row < PageCount; ++row) {
        if (iter.Next() != EReady::Data) {
            return Max<TRowId>();
        }
    }
    return iter.GetRowId();
}

bool ReadInterleavedScan(
        const TPart& first,
        const TPart& second,
        IPages& env,
        const TKeyCellDefaults* keyDefaults,
        ui32 firstRow)
{
    auto readScope = env.BeginOpBatch();
    TPartGroupKeyIter left(&first, &env, {});
    TPartGroupKeyIter right(&second, &env, {});
    const auto key = TCell::Make(firstRow);
    if (left.Seek({ &key, 1 }, ESeek::Lower, first.Scheme->Groups[0], keyDefaults) != EReady::Data
        || right.Seek({ &key, 1 }, ESeek::Lower, second.Scheme->Groups[0], keyDefaults)
            != EReady::Data) {
        return false;
    }
    for (ui32 row = 1; row < ScanPages; ++row) {
        if (left.Next() != EReady::Data || right.Next() != EReady::Data) {
            return false;
        }
    }
    const auto lastRow = firstRow + ScanPages - 1;
    return left.GetRowId() == lastRow && right.GetRowId() == lastRow;
}

template <ui32 PageCount, bool LockFree = false, bool Interleaved = false>
void MeasureBTreeReads(benchmark::State& state, bool v2) {
    const ui32 partCount = state.range(0);
    const ui32 cachedData = state.range(1);
    const bool sparse = cachedData == SparseDataPages;
    Y_ENSURE(sparse || cachedData == DataPages);
    NTest::TLayoutCook layout;
    layout.Col(0, 0, NScheme::NTypeIds::Uint32).Key({ 0 });
    const auto scheme = layout.RowScheme();
    NPage::TConf conf;
    conf.Group(0).PageRows = 1;
    conf.WriteBTreeIndexV1 = !v2;
    conf.WriteBTreeIndexV2 = v2;
    conf.WriteFlatIndex = false;
    NTest::TPartCook cook(layout, conf);
    for (ui32 key = 0; key < DataPages; ++key) {
        cook.AddN(key);
    }
    const auto source = cook.Finish().Lone();
    const auto slots = CollectPages(*source, v2, sparse);
    // V1 resolves page IDs through production metadata. The V2 tree carries locations inline.
    const auto metadata =
        v2 ? TVector<TSharedData>() : BuildCollectionMetadata(*source, slots.size());

    THolder<NTest::TTableCacheContext> cacheContext;
    THolder<IExecutorPageCache> pageCache;
    TIntrusivePtr<TSharedPageGCList> gcList;
    if constexpr (LockFree) {
        cacheContext =
            MakeHolder<NTest::TTableCacheContext>(MakeLockFreeCapacity(slots, metadata, partCount));
        pageCache = MakeLFExecutorPageCache();
    } else {
        pageCache = MakePrivateExecutorPageCache();
        gcList = MakeIntrusive<TSharedPageGCList>();
    }
    IExecutorPageCache& backend = *pageCache;
    backend.PrepareRegistration();
    std::vector<TIntrusiveConstPtr<TPart>> parts;
    parts.reserve(partCount);
    for (ui32 part = 0; part < partCount; ++part) {
        if constexpr (LockFree) {
            parts.push_back(MakeLockFreePart(*source, slots, metadata, part + 1));
        } else {
            parts.push_back(MakePrivatePart(*source, slots, metadata, backend, gcList, part + 1));
        }
    }

    const auto* keyDefaults = scheme->Keys.Get();
    std::vector<ui32> rows;
    rows.reserve(cachedData / PageCount);
    for (ui32 row = 0; row < DataPages; row += PageCount) {
        if (IsCachedDataRow(row, sparse)) {
            rows.push_back(row);
        }
    }
    Y_ENSURE(rows.size() == cachedData / PageCount);
    constexpr ui32 PartsPerRange = Interleaved ? 2 : 1;
    if constexpr (Interleaved) {
        static_assert(LockFree && PageCount == ScanPages);
        Y_ENSURE(partCount == 2 && cachedData == DataPages);
    }
    std::vector<ui32> trace(partCount / PartsPerRange * rows.size());
    std::iota(trace.begin(), trace.end(), 0);
    std::mt19937 random(42);
    std::shuffle(trace.begin(), trace.end(), random);
    constexpr ui32 IterationsPerRange = PageCount == ScanPages ? ScanPages : 1;
    TDatabase database;
    auto seat = backend.MakeSeat(1, TAutoPtr<ITransaction>(new TBenchmarkTransaction));
    backend.WithTransactionPages(database, *seat, [&](ITransactionPages& env, TTransactionEnv&) {
        for (const auto& part : parts) {
            for (ui32 row : { rows.front(), rows.back() }) {
                Y_ENSURE(ReadRange<PageCount>(*part, env, keyDefaults, row) == row + PageCount - 1);
                backend.ReleasePins(*seat);
            }
        }
        Y_ENSURE(env.GetStats().ToLoadPages == 0);
        bool invalidRange = false;
        while (state.KeepRunningBatch(trace.size() * IterationsPerRange * PartsPerRange)) {
            for (ui32 ordinal : trace) {
                const auto row = rows[ordinal % rows.size()];
                if constexpr (Interleaved) {
                    invalidRange |=
                        !ReadInterleavedScan(*parts[0], *parts[1], env, keyDefaults, row);
                } else {
                    const auto& part = *parts[ordinal / rows.size()];
                    invalidRange |=
                        ReadRange<PageCount>(part, env, keyDefaults, row) != row + PageCount - 1;
                }
                backend.ReleasePins(*seat);
            }
        }
        Y_ENSURE(!invalidRange && env.GetStats().ToLoadPages == 0);
    });
    state.counters["live_data_pages"] = ui64(partCount) * cachedData;
    state.counters["btree_levels"] = source->IndexPages.GetBTree({}).LevelCount();
}

void CacheBTreeV1RangeStart(benchmark::State& state) {
    MeasureBTreeReads<RangePages>(state, false);
}

void CacheBTreeV1Scan(benchmark::State& state) {
    MeasureBTreeReads<ScanPages>(state, false);
}

const auto Cases = [](auto* registration) {
    registration->ArgsProduct({ { 1, 16, 256 }, { SparseDataPages, DataPages } })
        ->ArgNames({ "collections", "cached_data_pages" });
};

BENCHMARK(CacheBTreeV1RangeStart)->Apply(Cases);
BENCHMARK(CacheBTreeV1Scan)->Apply(Cases);

void CacheBTreeV2RangeStart(benchmark::State& state) {
    MeasureBTreeReads<RangePages>(state, true);
}

void CacheBTreeV2Scan(benchmark::State& state) {
    MeasureBTreeReads<ScanPages>(state, true);
}

BENCHMARK(CacheBTreeV2RangeStart)->Apply(Cases);
BENCHMARK(CacheBTreeV2Scan)->Apply(Cases);

void CacheBTreeV1RangeStartLF(benchmark::State& state) {
    MeasureBTreeReads<RangePages, true>(state, false);
}

void CacheBTreeV1ScanLF(benchmark::State& state) {
    MeasureBTreeReads<ScanPages, true>(state, false);
}

void CacheBTreeV2RangeStartLF(benchmark::State& state) {
    MeasureBTreeReads<RangePages, true>(state, true);
}

void CacheBTreeV2ScanLF(benchmark::State& state) {
    MeasureBTreeReads<ScanPages, true>(state, true);
}

BENCHMARK(CacheBTreeV1RangeStartLF)->Apply(Cases);
BENCHMARK(CacheBTreeV1ScanLF)->Apply(Cases);
BENCHMARK(CacheBTreeV2RangeStartLF)->Apply(Cases);
BENCHMARK(CacheBTreeV2ScanLF)->Apply(Cases);

void CacheBTreeV1InterleavedScanLF(benchmark::State& state) {
    MeasureBTreeReads<ScanPages, true, true>(state, false);
}

void CacheBTreeV2InterleavedScanLF(benchmark::State& state) {
    MeasureBTreeReads<ScanPages, true, true>(state, true);
}

BENCHMARK(CacheBTreeV1InterleavedScanLF)
    ->Args({ 2, DataPages })
    ->ArgNames({ "collections", "cached_data_pages" });
BENCHMARK(CacheBTreeV2InterleavedScanLF)
    ->Args({ 2, DataPages })
    ->ArgNames({ "collections", "cached_data_pages" });

} // namespace
} // namespace NKikimr::NTabletFlatExecutor
