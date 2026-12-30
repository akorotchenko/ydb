#include <ydb/core/tablet_flat/cache/ut/cache_thread_test.h>
#include <ydb/core/tablet_flat/cache/cache.h>
#include "cache_mapping_test.h"
#include <ydb/core/tablet_flat/cache/cache_traits.h>

#include <ydb/core/testlib/actor_helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/vector.h>

#include <array>
#include <atomic>
#include <optional>
#include <thread>
#include <type_traits>
#include <utility>

namespace NKikimr::NSharedCache {

using TTestCache = TCacheImpl<TTestTraits>;
using EResizeStep = TCacheTableImpl<TTestTraits>::EResizeStep;
using TTestCacheItemRef = TCacheItemRefImpl<TTestTraits>;
using TTestCachePageRef = TCachePageRefImpl<TTestTraits>;
using TTestCachePageConstRef = TCachePageConstRefImpl<TTestTraits>;
using TTestCacheCollectionRef = TCacheCollectionRefImpl<TTestTraits>;
using TTestPageFetch = TPageFetchImpl<TTestTraits>;
using TTestCachePageRequest = TCachePageRequestImpl<TTestTraits>;

static TSpaceHazard& CurrentThreadHazard() {
    return TCacheThreadTestAccess::CurrentHazard(TTestCache::Get());
}

static_assert(sizeof(TTestCacheItemRef) == sizeof(TCacheItem));
static_assert(sizeof(TTestCachePageRef) == 8);
static_assert(sizeof(TTestCachePageConstRef) == 8);
static_assert(sizeof(TCachePageConstRef) == 8);
static_assert(std::is_trivially_copyable_v<TTestCachePageConstRef>);
static_assert(std::is_trivially_destructible_v<TTestCachePageConstRef>);
static_assert(!std::is_copy_constructible_v<TTestCachePageRef>);
static_assert(!std::is_constructible_v<TTestCachePageConstRef, TCacheItem>);
static_assert(!std::is_convertible_v<TTestCachePageRef&, TTestCachePageConstRef>);

template <class T>
concept CCanBorrowPage = requires(T&& page) { std::forward<T>(page).Borrow(); };

static_assert(CCanBorrowPage<TTestCachePageRef&>);
static_assert(CCanBorrowPage<const TTestCachePageRef&>);
static_assert(!CCanBorrowPage<TTestCachePageRef>);
static_assert(!CCanBorrowPage<const TTestCachePageRef>);

static_assert(sizeof(TTestCacheCollectionRef) == sizeof(TCacheItem));
static_assert(!std::is_move_constructible_v<TTransition>);
static_assert(!std::is_move_assignable_v<TTransition>);

struct TSeparatePageRequest {
    NTable::NPage::TPageLocation Location;
    TIntrusivePtr<TPageFetchWaiter> Waiter;
    ECacheResultStatus Status;
    TTestCachePageRef Page;
    TTestPageFetch Fetch;
};

static_assert(sizeof(TTestCachePageRequest) < sizeof(TSeparatePageRequest));

template <class TRef>
struct TTestResult {
    ECacheResultStatus Status = ECacheResultStatus::Miss;
    TRef Ref;
};

using TPageResult = TTestResult<TTestCachePageRef>;
using TCollectionResult = TTestResult<TTestCacheCollectionRef>;
using TItemResult = TTestResult<TTestCacheItemRef>;

class TCacheTestAccess {
public:
    static auto& HotPolicy(TTestCache& cache) {
        return cache.HotPolicy();
    }

    static auto& ColdPolicy(TTestCache& cache) {
        return cache.ColdPolicy();
    }

    static std::atomic<ui64>* SelectPopSlot(const TRingState::TRing& ring) noexcept {
        return ring.Backing_.Cursors.SelectPopSlot(ring.Slots_);
    }

    static std::atomic<ui64>* RingSlots(const TRingState::TRing& ring) noexcept {
        return ring.Slots_.data();
    }

    template <class TTraits>
    static typename TCacheItems<TTraits>::EAcquireStatus TryAcquire(
        TCacheOperationView<TTraits>& operation,
        TCacheItem item,
        bool allowPending,
        TCacheItemRefImpl<TTraits>& ref,
        bool preload = false) noexcept
    {
        using EAcquireStatus = typename TCacheItems<TTraits>::EAcquireStatus;
        auto& spaceOp = operation.SpaceOperation();
        if (!spaceOp.Contains(item)) {
            return EAcquireStatus::Stale;
        }
        NDetail::TFoundItem found;
        found.Item = item;
        found.State = THandleState::FromRaw(
            spaceOp.Handles()[item.Index()].State.load(std::memory_order_relaxed));
        return found.IsValid() ? operation.TryAcquire(found, allowPending, ref, preload)
                               : EAcquireStatus::Stale;
    }

    static bool RegisterShrinkWait(TTestCache& cache, TCacheItem item) noexcept {
        auto cacheOp = cache.BeginOperation();
        const auto expected = THandleState::FromRaw(
            cacheOp.SpaceOperation().Handles()[item.Index()].State.load(std::memory_order_acquire));
        return cacheOp.Items().TryRegisterShrinkWait(item, expected);
    }

    static bool FindOrInsertWrittenBatch(
        TTestCache& cache,
        TCollectionCacheItem collection,
        TArrayRef<TTestCachePageRequest> requests) noexcept
    {
        auto cacheOp = cache.BeginOperation();
        return cacheOp.FindOrInsertWrittenBatch(collection, requests);
    }

    static bool MakeReady(
        TTestCache& cache,
        TCollectionRegistry& registry,
        TCollectionCacheItem collection,
        THolder<TCollection>&& value) noexcept
    {
        return cache.MakeReady(registry, collection, std::move(value));
    }

    static bool DetachCollection(
        TTestCache& cache,
        TCollectionRegistry& registry,
        TCollectionCacheItem collection) noexcept
    {
        return cache.DetachCollection(registry, collection);
    }

    static bool UnlinkCollectionRegistry(
        TTestCache& cache,
        TCollectionRegistry& registry,
        TCollectionCacheItem collection) noexcept
    {
        auto cacheOp = cache.BeginOperation();
        return cacheOp.Collections().Unlink(registry, collection.CacheItem());
    }

    static bool EraseCollection(
        TTestCache& cache,
        TCollectionRegistry& registry,
        TCollectionCacheItem collection) noexcept
    {
        return cache.EraseCollection(&registry, collection);
    }

    static ECacheResultStatus FindOrInsert(
        TTestCache& cache,
        TCollectionRegistry& registry,
        const TCollectionLocation& collection,
        TCollectionCacheItem& inserted,
        TTestCacheCollectionRef& hit) noexcept
    {
        return cache.FindOrInsert(registry, collection, inserted, hit);
    }

    static ECacheCollectionLookupStatus FindCollection(
        TTestCache& cache,
        TCollectionRegistry& registry,
        const TLogoBlobID& id,
        TTestCacheCollectionRef& collection) noexcept
    {
        return cache.FindCollection(registry, id, collection);
    }

    static bool MakeReadyUnregistered(
        TTestCache& cache,
        TCollectionCacheItem collection,
        THolder<TCollection>&& value) noexcept
    {
        return cache.MakeReady(nullptr, collection, std::move(value));
    }

    static TTestCacheItemRef AcquireStructural(TTestCache& cache, TCacheItem item) noexcept {
        auto operation = cache.BeginOperation();
        return operation.TryAcquireStructural(item);
    }

    static bool MakePendingPageSticky(TTestCache& cache, TPageCacheItem page) noexcept {
        auto spaceOp = cache.BeginOperation();
        TOperationItemRef<TTestTraits> ref(spaceOp, spaceOp.TryAcquireStructural(page.CacheItem()));
        return ref && spaceOp.Collections().MakePageSticky(page.CacheItem());
    }

    static bool MakePageSticky(TTestCache& cache, TPageCacheItem page) noexcept {
        TTestCachePageRef held;
        if (!AcquirePage(cache, page, held)) {
            return false;
        }
        auto spaceOp = cache.BeginOperation();
        return spaceOp.Collections().MakePageSticky(page.CacheItem());
    }

    static TPageCacheItem AllocatePage(
        TTestCache& cache,
        TCollectionCacheItem collection,
        ui64 offset,
        ui64 size,
        NTable::NPage::EPage type,
        ui32 crc32,
        EStickyState sticky) noexcept
    {
        return cache.AllocatePage(collection, offset, size, type, crc32, sticky);
    }

    static TCollectionCacheItem AllocateCollection(
        TTestCache& cache,
        const TLogoBlobID& id) noexcept
    {
        return cache.AllocateCollection(id);
    }

    template <class TTraits>
    static ECacheResultStatus FindOrInsert(
        TCacheImpl<TTraits>& cache,
        TCollectionCacheItem collection,
        const NTable::NPage::TPageLocation& page,
        EStickyState sticky,
        TPageCacheItem& inserted,
        TCachePageRefImpl<TTraits>& hit) noexcept
    {
        return cache.FindOrInsert(collection, page, sticky, inserted, hit);
    }

    template <class TTraits>
    static ECacheResultStatus FindOrInsert(
        TCacheImpl<TTraits>& cache,
        TCollectionCacheItem collection,
        const NTable::NPage::TPageLocation& page,
        EStickyState sticky,
        TIntrusivePtr<TPageFetchWaiter> waiter,
        TCachePageRefImpl<TTraits>& hit,
        TPageFetchImpl<TTraits>& fetch) noexcept
    {
        return cache.FindOrInsert(collection, page, sticky, std::move(waiter), hit, fetch);
    }

    static ECacheResultStatus FindOrInsertUnregistered(
        TTestCache& cache,
        const TCollectionLocation& collection,
        TCollectionCacheItem& inserted,
        TTestCacheCollectionRef& hit) noexcept
    {
        return cache.FindOrInsertUnregistered(collection, inserted, hit);
    }

    static bool
    AcquirePage(TTestCache& cache, TPageCacheItem page, TTestCachePageRef& result) noexcept
    {
        result.Drop();
        auto cacheOp = cache.BeginOperation();
        return cacheOp.AcquirePage(page, result);
    }

    static ECacheResultStatus FindForPreload(
        TTestCache& cache,
        TCollectionCacheItem collection,
        ui64 offset,
        TTestCachePageRef& page) noexcept
    {
        page.Drop();
        auto cacheOp = cache.BeginOperation();
        TOperationItemRef<TTestTraits> ref(cacheOp);
        const auto status = cacheOp.FindForPreload(collection, offset, ref.Get());
        if (status == ECacheResultStatus::Hit) {
            page = cacheOp.BuildPageRef(ref.Take());
        }
        return status;
    }

    template <class TTraits>
    static TIntrusivePtr<TPageFetchState> AcquireFetch(
        TCacheOperation<TTraits>& cacheOp,
        TPageCacheItem page,
        TOperationItemRef<TTraits>& owner) noexcept
    {
        if (TryAcquire(cacheOp, page.CacheItem(), true, owner.Get(), true)
            != TCacheImpl<TTraits>::EAcquireStatus::Pending)
        {
            return {};
        }
        TIntrusivePtr<TPageFetchState> fetch =
            cacheOp.Handles()[page.Index()].Payload.PendingPage.Fetch.load();
        Y_DEBUG_ABORT_UNLESS(fetch);
        return fetch;
    }

    template <class TTraits>
    static bool MakeReadyPage(
        TCacheImpl<TTraits>& cache,
        TPageCacheItem page,
        NActors::TSharedData&& data) noexcept
    {
        auto cacheOp = cache.BeginOperation();
        TOperationItemRef<TTraits> owner(cacheOp);
        auto fetch = AcquireFetch(cacheOp, page, owner);
        return fetch && cacheOp.Fetches().Complete(owner, *fetch, std::move(data), {});
    }

    static bool FailReadyPage(TTestCache& cache, TPageCacheItem page) noexcept {
        auto cacheOp = cache.BeginOperation();
        TOperationItemRef<TTestTraits> owner(cacheOp);
        auto fetch = AcquireFetch(cacheOp, page, owner);
        return fetch && cacheOp.Fetches().Fail(owner, *fetch);
    }

    static void DiscardCandidate(TTestCache& cache, TPageCacheItem page) noexcept {
        cache.DiscardCandidate(page);
    }

    static void DiscardCandidate(TTestCache& cache, TCollectionCacheItem collection) noexcept {
        cache.DiscardCandidate(collection);
    }

    static bool AdvanceBucketResize(TTestCache& cache) noexcept {
        return cache.Capacity().AdvanceBucketResize();
    }

    static bool TryReserve(TTestCache& cache, ui64 bytes, ui64 pages = 0) noexcept {
        auto spaceOp = cache.BeginOperation();
        return cache.TryReserve(spaceOp, bytes, pages);
    }

    static TInMemoryReservation ReserveInMemoryCandidate(TTestCache& cache, ui64 bytes) noexcept {
        return cache.Memory_.TryReserveInMemory(bytes, cache.InMemoryLimit());
    }

    static void ReleaseReservation(TTestCache& cache, ui64 bytes, ui64 pages = 0) noexcept {
        cache.ReleaseReservation(bytes, pages);
    }

    static TSpaceMapping& BucketsMapping(TTestCache& cache) noexcept {
        return cache.Space().BucketsMapping_;
    }

    static void SetCapacityTarget(TTestCache& cache, const TCacheCapacityConfig& target) noexcept {
        cache.Capacity().SetTarget(target);
    }

    static TTransition& CapacityTransition(TTestCache& cache) noexcept {
        return cache.Capacity().Transition_;
    }

    static EPrepareResult PrepareTransition(
        TTestCache& cache,
        const TCacheCapacityConfig& target,
        TTransition& transition) noexcept
    {
        return cache.Capacity().PrepareTransition(target, transition);
    }

    static bool PrepareReceiver(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().PrepareReceiver(transition);
    }

    template <class TCallback>
    static bool
    PrepareReceiver(TTestCache& cache, TTransition& transition, TCallback& callback) noexcept
    {
        auto guard = cache.HotResize_.TryLock();
        if (!guard || !cache.HotResize_.OwnsCapacityTransition(transition)) {
            return false;
        }
        return cache.Space().PrepareReceiverWithHook(
            transition,
            {
                .Context = &callback,
                .Function =
                    [](void* context, ESpaceMap mapping) noexcept {
                        return (*static_cast<TCallback*>(context))(mapping);
                    },
            });
    }

    static TSpaceMapping& RingMapping(TTestCache& cache, ESpaceMap mapping) noexcept {
        return cache.Space().RingMapping(mapping);
    }

    static bool PublishMigrationView(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().PublishMigrationView(transition);
    }

    static bool TryDrainTransition(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().TryDrainTransition(transition);
    }

    static bool PublishFinalView(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().PublishFinalView(transition);
    }

    static bool AppendFreeHandles(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().AppendFreeHandles(transition);
    }

    static bool FinalDrain(TTestCache& cache, TTransition& transition) noexcept {
        do {
            if (!cache.Capacity().FinalDrain(transition)) {
                return false;
            }
        } while (transition.Phase() == ETransitionPhase::FinalDrain);
        return true;
    }

    static bool TryReleaseTransition(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().TryReleaseTransition(transition);
    }

    static bool CommitTransition(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().CommitTransition(transition);
    }

    static bool AbandonTransition(TTestCache& cache, TTransition& transition) noexcept {
        return cache.Capacity().AbandonTransition(transition);
    }

    template <class TCallback>
    static decltype(auto) WithSpace(TTestCache& cache, TCallback&& callback) {
        auto spaceOp = cache.BeginOperation();
        return std::forward<TCallback>(callback)(spaceOp);
    }

    static auto BindOperation(TTestCache& cache, TSpaceOperation& spaceOp) noexcept {
        return cache.BindOperation(spaceOp);
    }

    template <class TCallback>
    static decltype(auto) WithHandle(TTestCache& cache, ui32 index, TCallback&& callback) {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) -> decltype(auto) {
            return std::forward<TCallback>(callback)(spaceOp.Handles()[index]);
        });
    }

    static THandleState HandleState(
        TTestCache& cache,
        ui32 index,
        std::memory_order order = std::memory_order_acquire) noexcept
    {
        return WithHandle(cache, index, [&](THandle& handle) {
            return THandleState::FromRaw(handle.State.load(order));
        });
    }

    static ui32 ColdVersion(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion;
        });
    }

    static ui64 HandleNext(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.Next.load(std::memory_order_acquire);
        });
    }

    static ui32 NextInOwner(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.NextInOwner.load(std::memory_order_acquire);
        });
    }

    static NTable::NPage::EPage PageType(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.Metadata.Type;
        });
    }

    static ui32 PageCrc32(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.Metadata.Crc32;
        });
    }

    static void HoldPageInInMemoryColdForTest(
        TTestCache& cache,
        TPageCacheItem page,
        ui32 coldVersion) noexcept
    {
        WithHandle(cache, page.Index(), [&](THandle& handle) {
            const auto before = THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
            Y_ABORT_UNLESS(before.IsHot() && before.Refs() == 1);
            const ui64 bytes = TCacheItems<TTestTraits>::PageBytes(handle);
            TInMemoryReservation incoming;
            if (before.Tier() != ECacheTier::InMemory) {
                incoming = cache.Memory_.TryReserveInMemory(bytes, cache.InMemoryLimit());
                Y_ABORT_UNLESS(incoming);
            }
            handle.State.store(
                before.WithState(EHandleState::InMemoryCold).Raw(), std::memory_order_relaxed);
            handle.ColdVersion.store(coldVersion, std::memory_order_relaxed);
            cache.Memory_.Residency.Hot(before.Tier())
                .TransferBytesTo(cache.Memory_.Residency.Cold(ECacheTier::InMemory), bytes);
            cache.Memory_.Residency.Hot(before.Tier())
                .TransferPageTo(
                    cache.Memory_.Residency.Cold(ECacheTier::InMemory), EItemKind::Page);
            cache.Memory_.ReleaseRetainedBytes(bytes);
            incoming.Commit();
        });
    }

    static ui32 QueueInMemoryColdPageForTest(TTestCache& cache, TPageCacheItem page) noexcept {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            THandle& handle = spaceOp.Handles()[page.Index()];
            const ui32 version = cache.AdvanceColdMembership(handle);
            handle.ColdVersion.fetch_or(ColdTicketOwnedMask, std::memory_order_release);
            auto& tier = spaceOp.View().Tiers[ECacheTier::InMemory];
            tier.Rings->AddColdEntry();
            const auto displaced = TColdCacheItem::FromRaw(
                tier.MakeColdRing().PutCold(TColdCacheItem::Make(version, page.Index()).Raw()));
            if (!displaced.IsNull()) {
                tier.Rings->RemoveColdEntry();
            }
            return version;
        });
    }

    static TCollection* CollectionValue(TTestCache& cache, ui32 index) noexcept {
        return WithHandle(cache, index, [](THandle& handle) {
            return handle.Payload.Collection.Value.load();
        });
    }

    static ui32 StickyPageListHead(TTestCache& cache, TCollectionCacheItem collection) noexcept {
        TCollection* value = CollectionValue(cache, collection.Index());
        Y_ABORT_UNLESS(value);
        return value->StickyPageListHead.load(std::memory_order_acquire);
    }

    static ui32 CollectionListHead(const TCollectionRegistry& registry) noexcept {
        return registry.CollectionListHead.load(std::memory_order_acquire);
    }

    static TCacheItem BucketHead(TTestCache& cache, ui32 bucket) noexcept {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            return TCacheItem::FromRaw(spaceOp.Buckets()[bucket].load(std::memory_order_acquire));
        });
    }

    static ui64 HandleCount(TTestCache& cache) noexcept {
        return WithSpace(cache, [](TSpaceOperation& spaceOp) {
            return spaceOp.HandleCount();
        });
    }

    static ui32 MinimumHotSlots(TTestCache& cache) noexcept {
        return static_cast<ui32>(Min<ui64>(
            cache.Eviction().MinimumHotSlots(ECacheTier::Regular),
            cache.Space().CurrentConfiguration().Tiers[ECacheTier::Regular].HotSlots));
    }

    static ui64 ColdEntries(TTestCache& cache, ECacheTier tier) noexcept {
        return cache.Space().ColdRingEntries(tier);
    }

    static std::array<ui64, 4> HotPolicy(TTestCache& cache, const TSpaceOperation& op) noexcept {
        const ui32 effective = static_cast<ui32>(op.EffectiveHotSlots());
        const ui32 minimum = MinimumHotSlots(cache);
        return {
            effective,
            minimum,
            cache.Eviction().ShrinkHotTarget(effective, 1, minimum),
            cache.Eviction().GrowHotTarget(op, ECacheTier::Regular, effective, 2),
        };
    }

    static bool EnforceWithOperation(
        TTestCache& cache,
        TSpaceOperation& spaceOp,
        ui64 bytes = 0,
        bool forceShrinkHot = true) noexcept
    {
        return cache.BindOperation(spaceOp).Eviction().EnforceCurrentLimit(bytes, forceShrinkHot);
    }

    static THotResize::TGuard LockHotResize(TTestCache& cache) noexcept {
        return cache.HotResize_.TryLock();
    }

    static bool CanChangeTiers(TTestCache& cache) noexcept {
        auto guard = cache.HotResize_.TryLock();
        return guard && cache.HotResize_.CanChangeTiers();
    }

    static bool OwnsCapacityTransition(TTestCache& cache, const TTransition& transition) noexcept {
        auto guard = cache.HotResize_.TryLock();
        return guard && cache.HotResize_.OwnsCapacityTransition(transition);
    }

    template <class TCallback>
    static bool TryReleaseTransitionWithHook(
        TTestCache& cache,
        TTransition& transition,
        TCallback& callback) noexcept
    {
        return cache.Space().TryReleaseTransitionWithHook(
            transition,
            {
                .Context = &callback,
                .Function =
                    [](void* context, ESpaceMap mapping, const void* begin, size_t size) noexcept {
                        return (*static_cast<TCallback*>(context))(mapping, begin, size);
                    },
            });
    }

    static std::pair<ui64, ui64> ColdByteWatermarks(const TTestCache& cache) noexcept {
        const ui64 budget = cache.EvictableByteBudget();
        return {
            cache.Eviction().FractionCeil(budget, cache.Policy_.ColdMin),
            cache.Eviction().FractionCeil(budget, cache.Policy_.Grow),
        };
    }

    static void ShrinkHotToMinimum(TTestCache& cache) noexcept {
        for (;;) {
            const ui64 before = EffectiveHotSlots(cache);
            WithSpace(cache, [&](TSpaceOperation& spaceOp) {
                cache.BindOperation(spaceOp).Eviction().EnforceCurrentLimit(0, true);
            });
            if (EffectiveHotSlots(cache) == before) {
                return;
            }
        }
    }

    static bool ShrinkInMemoryCold(TTestCache& cache) noexcept {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            return cache.BindOperation(spaceOp).Eviction().TrimInMemory();
        });
    }

    static bool ProcessHotAtMinimum(TTestCache& cache) noexcept {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            return cache.BindOperation(spaceOp).Eviction().ProcessHotAtMinimum();
        });
    }

    static void ProcessHotToken(TTestCache& cache, TPageCacheItem page) noexcept {
        WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            cache.BindOperation(spaceOp).Eviction().ProcessHot(EHotLevel::L0, page.CacheItem());
        });
    }

    static ui64 EffectiveHotSlots(TTestCache& cache) noexcept {
        return WithSpace(cache, [](TSpaceOperation& spaceOp) {
            return spaceOp.EffectiveHotSlots();
        });
    }

    static ui64 FreeCount(const TTestCache& cache) noexcept {
        return cache.Space().FreeRingState_->Count();
    }

    static TCacheSpace& MutableSpace(TTestCache& cache) noexcept {
        return cache.Space();
    }

    static const TCacheSpace& Space(const TTestCache& cache) noexcept {
        return cache.Space();
    }

    static ui32 HazardCount(const TTestCache& cache) noexcept {
        return cache.Space().HazardCount_;
    }

    static ui64 SpareItem(const TTestCache& cache, ui32 index) noexcept {
        return cache.Space().Hazards_[index].SpareItem.load(std::memory_order_relaxed);
    }

    static TSpaceState CurrentSpaceState(const TCacheSpace& space) noexcept {
        return space.CurrentSpaceState();
    }

    static bool AdvanceSpaceGeneration(TTestCache& cache) noexcept {
        return cache.Space().AdvanceSpaceGeneration();
    }

    static bool TryDrainBefore(TTestCache& cache, ui32 generation) noexcept {
        ui32 cursor = 0;
        return cache.Space().TryDrainBefore(generation, cursor);
    }

    static TBucketResizeState BucketResizeState(const TCacheSpace& space) noexcept {
        return space.BucketResizeState();
    }

    static void CheckHitAfterHotAging(
            TTestCache& cache,
            TCollectionCacheItem collection,
            TPageCacheItem page)
    {
        TTestCachePageRef hit;
        UNIT_ASSERT(cache.Find(collection, 0, hit) == ECacheResultStatus::Hit);
        hit.Drop();
        auto op = cache.BeginOperation();
        auto& spaceOp = op.SpaceOperation();
        UNIT_ASSERT_VALUES_EQUAL(HandleState(cache, page.Index()).Frequency(), 1);
        op.Eviction().ProcessHot(EHotLevel::L1, page.CacheItem());
        TOperationItemRef<TTestTraits> owner(
            spaceOp, op.Items().TryAcquireHotItemRef(page.CacheItem(), ECacheTier::Regular));
        UNIT_ASSERT(owner);
        const auto taken = HandleState(cache, page.Index());
        UNIT_ASSERT_VALUES_EQUAL(HandleState(cache, page.Index()).Frequency(), 0);
        UNIT_ASSERT(cache.Find(collection, 0, hit) == ECacheResultStatus::Hit);
        hit.Drop();
        auto& handle = spaceOp.Handles()[page.Index()];
        UNIT_ASSERT(
            !cache.Eviction().TryEvictHot(handle, taken, owner));
        UNIT_ASSERT_VALUES_EQUAL(HandleState(cache, page.Index()).Frequency(), 1);
    }

    static bool EvictFromHot(TTestCache& cache, TPageCacheItem page) {
        auto operation = cache.BeginOperation();
        return operation.Eviction().EvictFromHot(page.Index());
    }

    static bool EvictFromHot(TTestCache& cache, TCollectionCacheItem collection) {
        auto operation = cache.BeginOperation();
        return operation.Eviction().EvictFromHot(collection.Index());
    }

    static void TransferColdToHot(TTestCache& cache, ui64 bytes) {
        cache.Memory_.Residency.Cold().TransferBytesTo(cache.Memory_.Residency.Hot(), bytes);
    }

    static void TransferHotToCold(TTestCache& cache, ui64 bytes) {
        cache.Memory_.Residency.Hot().TransferBytesTo(cache.Memory_.Residency.Cold(), bytes);
    }

    static i64 ColdBytesEstimate(const TTestCache& cache) {
        return cache.Memory_.Residency.Cold().BytesEstimate();
    }

    static i64 ColdPagesEstimate(const TTestCache& cache) {
        return cache.Memory_.Residency.Cold().PagesEstimate();
    }

    static i64 InMemoryColdPagesEstimate(const TTestCache& cache) {
        return cache.Memory_.Residency.Cold(ECacheTier::InMemory).PagesEstimate();
    }

    static ETransitionPhase HardTransitionPhase(const TTestCache& cache) noexcept {
        return cache.Capacity().Transition_.Phase();
    }

    static ui64 HardTransitionWorkIndex(const TTestCache& cache) noexcept {
        return cache.Capacity().Transition_.NextWorkIndex_;
    }

    static EHotResizePhase HotResizePhase(const TTestCache& cache) noexcept {
        return cache.HotResize_.Phase();
    }

    static bool BeginHotResize(TTestCache& cache, ui32 target) noexcept {
        return cache.Space().BeginHotResize(ECacheTier::Regular, target, cache.HotResize_);
    }

    static bool DrainHotResize(TTestCache& cache) noexcept {
        return cache.DrainHotResize();
    }

    static ui64 HotSlot(TTestCache& cache, ui64 slot) noexcept {
        return WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            Y_ABORT_UNLESS(slot < spaceOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount);
            return spaceOp.View().Tiers[ECacheTier::Regular].HotStorage.Slots[slot].load(
                std::memory_order_acquire);
        });
    }

    static const TCacheTierUsage& TierUsage(const TTestCache& cache, ECacheTier tier) noexcept {
        return cache.Memory_.Residency.Tier(tier);
    }

    static ui64 CollectionReferences(TTestCache& cache, TCollectionCacheItem collection) {
        auto operation = cache.BeginOperation();
        const auto& handle = operation.Handles()[collection.Index()];
        const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        // Count page owners plus the implicit registry/foundation owner
        return handle.Payload.Collection.Value->PageReferences.load(std::memory_order_relaxed)
            + (state.IsStickyField() || state.IsTransitionField());
    }

    static ui64 PageReferences(TTestCache& cache, TCollectionCacheItem collection) {
        auto operation = cache.BeginOperation();
        return operation.Handles()[collection.Index()]
            .Payload.Collection.Value->PageReferences.load(std::memory_order_acquire);
    }

    static void AddPageReference(TTestCache& cache, TCollection& collection) {
        auto operation = cache.BeginOperation();
        operation.Collections().AddPageReference(collection);
    }

    static void DropPageReference(TTestCache& cache, TCollection& collection) {
        auto operation = cache.BeginOperation();
        operation.Collections().DropPageReference(collection);
    }

    static bool EraseCold(TTestCache& cache, TColdCacheItem cacheItem) {
        auto operation = cache.BeginOperation();
        const bool keep = operation.SpaceOperation().Contains(cacheItem)
            && THandleState::FromRaw(
                   operation.Handles()[cacheItem.Index()].State.load(std::memory_order_acquire))
                   .IsInMemoryCold();
        return operation.Eviction().EraseCold(
            cacheItem, keep ? ECacheTier::InMemory : ECacheTier::Regular);
    }

    static bool ReclaimCold(TTestCache& cache, TSpaceOperation& operation) noexcept {
        return cache.BindOperation(operation).Eviction().ReclaimCold();
    }

    static bool ReclaimInMemoryCold(TTestCache& cache, TSpaceOperation& operation) noexcept {
        return cache.BindOperation(operation).Eviction().ReclaimCold(ECacheTier::InMemory);
    }

    static bool RetierColdToRegular(TTestCache& cache, TColdCacheItem hint) noexcept {
        auto op = cache.BeginOperation();
        THandle& handle = op.Handles()[hint.Index()];
        const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        TOperationItemRef<TTestTraits> ref(
            op.SpaceOperation(),
            op.TryAcquireStructural(TCacheItem::Make(state.Version(), hint.Index())));
        if (!ref) {
            return false;
        }
        if (TCollection* owner = op.Collections().PageCollection(handle)) {
            if (!cache.SetCollectionPagesCacheMode(owner->CacheItem, ECacheMode::Regular)) {
                return false;
            }
        }
        return op.Eviction().ReconcilePage(ref.Get());
    }

    static bool TrimInMemory(TTestCache& cache, TSpaceOperation& operation) noexcept {
        return cache.BindOperation(operation).Eviction().TrimInMemory();
    }

    static bool RetirePageResult(TTestCache& cache, TPageCacheItem page) noexcept {
        auto op = cache.BeginOperation();
        TOperationItemRef<TTestTraits> ref(
            op.SpaceOperation(), op.TryAcquireStructural(page.CacheItem()));
        if (!ref) {
            return false;
        }
        auto state =
            THandleState::FromRaw(op.Handles()[page.Index()].State.load(std::memory_order_acquire));
        if (!op.TryBeginErase(ref.Get(), state)) {
            return false;
        }
        op.Eviction().FinishPageErase(page.CacheItem());
        return true;
    }

    static void RouteOwnedPage(TTestCache& cache, TPageCacheItem page) noexcept {
        auto op = cache.BeginOperation();
        TOperationItemRef<TTestTraits> ref(
            op.SpaceOperation(), op.TryAcquireStructural(page.CacheItem()));
        if (ref) {
            op.Eviction().RouteOwnedHot(ref.Get(), EHotLevel::L1);
        }
    }

    static bool UnstickyCutPages(TTestCache& cache, TPageCacheItem page, ui64 allocationLimit) {
        auto operation = cache.BeginOperation();
        return operation.Collections().UnstickyCutPages(page.CacheItem(), allocationLimit);
    }

    static bool RelocatePage(TTestCache& cache, TPageCacheItem page) {
        auto operation = cache.BeginOperation();
        return cache.RelocatePage(operation, page.Index());
    }

    static bool BeginBucketResize(TTestCache& cache, ui8 newAddressBits) {
        return cache.Space().BeginBucketResize(newAddressBits);
    }

    static EResizeStep PrepareBucketSplitStep(TTestCache& cache) {
        auto spaceOp = cache.BeginOperation();
        return cache.Table().PrepareBucketSplit(spaceOp);
    }

    static bool PrepareBucketSplit(TTestCache& cache) {
        return PrepareBucketSplitStep(cache) == EResizeStep::Complete;
    }

    static EResizeStep ActivateBucketSplitStep(TTestCache& cache) {
        auto spaceOp = cache.BeginOperation();
        return cache.Table().ActivateBucketSplitOrMerge(spaceOp);
    }

    static bool ActivateBucketSplitOrMerge(TTestCache& cache) {
        return ActivateBucketSplitStep(cache) == EResizeStep::Complete;
    }

    static bool PublishBucketSplit(TTestCache& cache) {
        auto spaceOp = cache.BeginOperation();
        return cache.Table().PublishBucketSplit(spaceOp) == EResizeStep::Complete;
    }

    static bool CloseBucketSplit(TTestCache& cache) {
        auto spaceOp = cache.BeginOperation();
        return cache.Table().CloseBucketSplit(spaceOp) == EResizeStep::Complete;
    }

    static EResizeStep RemoveBucketSplitStep(TTestCache& cache) {
        auto operation = cache.BeginOperation();
        return cache.Table().RemoveBucketSplit(operation);
    }

    static bool RemoveBucketSplit(TTestCache& cache) {
        return RemoveBucketSplitStep(cache) == EResizeStep::Complete;
    }

    static bool FinishBucketResize(TTestCache& cache) {
        return cache.Space().FinishBucketResize();
    }

    static EResizeStep
    FindSplitBoundary(TTestCache& cache, ui32 bucket, ui32 splitBit, TCacheItem& firstSuffix)
    {
        auto operation = cache.BeginOperation();
        TCacheTableImpl<TTestTraits>::TFoundItem result;
        const auto step = cache.Table().FindSplitBoundary(
            operation.SpaceOperation(), bucket, splitBit, true, result);
        firstSuffix = result.Item;
        return step;
    }

    static void FinishErase(TTestCache& cache, TCacheItem cacheItem, const TCacheKey& key) {
        auto operation = cache.BeginOperation();
        TOperationItemRef<TTestTraits> ownerRef(operation, cacheItem);
        cache.Table().FinishErase(operation, ownerRef.CacheItem(), key);
    }

    static void InstallHooks(TTestCache& cache, TTestTraits* hooks) noexcept {
        cache.SetHooks(hooks ? *hooks : TTestTraits{});
    }

    static bool
    ValidateTerminalOwner(TTestCache& cache, TCacheItem owner, TCacheItem terminal) noexcept
    {
        auto spaceOp = cache.BeginOperation();
        TCacheTableImpl<TTestTraits>::TFoundItem orderedLink{
            .Item = terminal,
            .Owner = owner,
        };
        return cache.Table().ValidateTerminalOwner(spaceOp, orderedLink);
    }

    static bool AcquireAfterGenerationChange(
        TTestCache& cache,
        const TCacheKey& key,
        bool expectPending) noexcept
    {
        TTestCacheItemRef ref;
        {
            auto operation = cache.BeginOperation();
            NDetail::TFoundItem found;
            const auto collection =
                TCollectionCacheItem::FromValidated(TCacheItem::FromRaw(key.Word(0)));
            Y_ABORT_UNLESS(
                cache.Table().FindPage(operation, collection, key.Word(1), found)
                == ECacheResultStatus::Hit);
            UNIT_ASSERT(cache.Space().AdvanceSpaceGeneration());
            const auto status = operation.TryAcquire(found, false, ref);
            Y_ABORT_UNLESS(
                status
                == (expectPending ? TTestCache::EAcquireStatus::Pending
                                  : TTestCache::EAcquireStatus::Ready));
        }
        ref.Drop();
        return true;
    }

    static TTestCacheItemRef AcquirePending(TTestCache& cache, const TCacheKey& key) noexcept {
        auto operation = cache.BeginOperation();
        NDetail::TFoundItem found;
        const auto collection =
            TCollectionCacheItem::FromValidated(TCacheItem::FromRaw(key.Word(0)));
        Y_ABORT_UNLESS(
            cache.Table().FindPage(operation, collection, key.Word(1), found)
            == ECacheResultStatus::Hit);
        TTestCacheItemRef ref;
        Y_ABORT_UNLESS(
            operation.TryAcquire(found, true, ref) == TTestCache::EAcquireStatus::Pending);
        return ref;
    }

    static TTestCacheItemRef AcquireTombstoneHelper(
        TTestCache& cache,
        TCacheItem cacheItem) noexcept
    {
        auto operation = cache.BeginOperation();
        return cache.Table().TryAcquireTombstone(operation, cacheItem);
    }

    static TItemResult
    FindOrInsert(TTestCache& cache, const TCacheKey& key, TPageCacheItem candidate) noexcept
    {
        auto spaceOp = cache.BeginOperation();
        Y_ABORT_UNLESS(LoadCacheKey(spaceOp.Handles()[candidate.Index()], EItemKind::Page) == key);
        TTestCacheItemRef ref;
        const ECacheResultStatus status = cache.FindOrInsert(spaceOp, candidate, ref);
        if (status == ECacheResultStatus::Pending) {
            ref.Drop();
        }
        return { .Status = status, .Ref = std::move(ref) };
    }

    static TItemResult
    FindOrInsert(TTestCache& cache, const TCacheKey& key, TCollectionCacheItem candidate) noexcept
    {
        auto spaceOp = cache.BeginOperation();
        Y_ABORT_UNLESS(
            LoadCacheKey(spaceOp.Handles()[candidate.Index()], EItemKind::Collection) == key);
        TTestCacheItemRef ref;
        const ECacheResultStatus status = cache.FindOrInsert(spaceOp, candidate, ref);
        if (status == ECacheResultStatus::Pending) {
            ref.Drop();
        }
        return { .Status = status, .Ref = std::move(ref) };
    }
};

ui64 CurrentBucketCount(const TCacheSpace& space) noexcept {
    const TSpaceState state = TCacheTestAccess::CurrentSpaceState(space);
    return state.Resizing()
        ? CacheBucketCount(TCacheTestAccess::BucketResizeState(space).OldAddressBits())
        : state.BucketCount();
}

ui64 ExpectedOverallUsage(
    const TTestCache& cache,
    ui64 bufferBytes,
    ui64 descriptorBytes = 0) noexcept
{
    return cache.StaticBytes() + cache.StaticDeltaBytes() + bufferBytes + descriptorBytes;
}

namespace {

static_assert(!std::is_copy_constructible_v<TTestCachePageRef>);
static_assert(!std::is_copy_assignable_v<TTestCachePageRef>);
static_assert(std::is_move_constructible_v<TTestCachePageRef>);
static_assert(std::is_move_assignable_v<TTestCachePageRef>);
static_assert(!std::is_copy_constructible_v<TTestCacheCollectionRef>);
static_assert(std::is_move_constructible_v<TTestCacheCollectionRef>);
static_assert(std::is_move_assignable_v<TTestCacheCollectionRef>);
static_assert(!std::is_copy_constructible_v<TTestCacheItemRef>);
static_assert(!std::is_convertible_v<TTestCachePageRef, TTestCacheCollectionRef>);
static_assert(!std::is_convertible_v<TTestCacheCollectionRef, TTestCachePageRef>);

class TTestPageFetchWaiter final : public TPageFetchWaiter {
public:
    TTestPageFetchWaiter(
            std::atomic<ui32>& completed,
            std::atomic<ui32>& ready,
            std::atomic<ui64>& completedItem) noexcept
        : Completed_(completed)
        , Ready_(ready)
        , CompletedItem_(completedItem)
    {}

    void Complete(TSpaceOperation*, TPageCacheItem page, EPageFetchCompletion completion) noexcept
        override
    {
        CompletedItem_.store(page.CacheItem().Raw(), std::memory_order_relaxed);
        Ready_.fetch_add(completion == EPageFetchCompletion::Ready, std::memory_order_relaxed);
        Completed_.fetch_add(1, std::memory_order_release);
    }

private:
    std::atomic<ui32>& Completed_;
    std::atomic<ui32>& Ready_;
    std::atomic<ui64>& CompletedItem_;
};

class TAcquiringPageFetchWaiter final : public TPageFetchWaiter {
public:
    TAcquiringPageFetchWaiter(TTestCache& cache, TTestCachePageRef& page) noexcept
        : Cache_(cache)
        , Page_(page)
    {}

    void Complete(
        TSpaceOperation* spaceOp,
        TPageCacheItem page,
        EPageFetchCompletion completion) noexcept override
    {
        OperationDepth_ = spaceOp && HasCacheThreadIndex()
            ? SpaceHazardActiveCount(CurrentThreadHazard().State.load(std::memory_order_relaxed))
            : 0;
        Ready_ = completion == EPageFetchCompletion::Ready
            && spaceOp
            && TCacheTestAccess::BindOperation(Cache_, *spaceOp).AcquirePage(page, Page_);
    }

    bool Ready() const noexcept {
        return Ready_;
    }

    ui32 OperationDepth() const noexcept {
        return OperationDepth_;
    }

private:
    TTestCache& Cache_;
    TTestCachePageRef& Page_;
    bool Ready_ = false;
    ui32 OperationDepth_ = 0;
};

class TTestPageCollection final : public NPageCollection::IPageCollection {
public:
    TTestPageCollection(TLogoBlobID id, size_t backingSize) noexcept
        : Id_(id)
        , BackingSize_(backingSize)
    {}

    TTestPageCollection(
            TLogoBlobID id,
            NActors::TSharedData page,
            bool& pagesReleasedBeforeCollection) noexcept
        : TTestPageCollection(id, 0)
    {
        DestructionProbe_ = std::move(page);
        PagesReleasedBeforeCollection_ = &pagesReleasedBeforeCollection;
    }

    ~TTestPageCollection() override {
        if (PagesReleasedBeforeCollection_) {
            *PagesReleasedBeforeCollection_ = DestructionProbe_.IsPrivate();
        }
    }

    const TLogoBlobID& Label() const noexcept override {
        return Id_;
    }

    ui32 Total() const noexcept override {
        return 0;
    }

    NPageCollection::TInfo Page(ui32) const override {
        return {};
    }

    NPageCollection::TBorder Bounds(ui32) const override {
        return {};
    }

    NPageCollection::TBorder Bounds(const NTable::NPage::TPageLocation&) const override {
        return {};
    }

    NPageCollection::TGlobId Glob(ui32) const override {
        return {};
    }

    bool Verify(ui32, TArrayRef<const char>) const override {
        return false;
    }

    bool Verify(const NTable::NPage::TPageLocation&, TArrayRef<const char>) const override {
        return false;
    }

    size_t BackingSize() const noexcept override {
        return BackingSize_;
    }

    ui64 GetMetadataMemoryUsage() const noexcept override {
        return sizeof(TTestPageCollection);
    }

    NTable::NPage::TPageLocation GetLocation(ui32) const override {
        return {};
    }

private:
    const TLogoBlobID Id_;
    const size_t BackingSize_;
    NActors::TSharedData DestructionProbe_;
    bool* PagesReleasedBeforeCollection_ = nullptr;
};

TCollectionCacheItem MakeCollectionCacheItem(ui32 version, ui32 index) {
    return TCollectionCacheItem::FromValidated(TCacheItem::Make(version, index));
}

NActors::TSharedData MakePageData(ui32 index, size_t size = 4096) {
    auto data = NActors::TSharedData::Uninitialized(size);
    data.mutable_data()[0] = static_cast<char>(index);
    return data;
}

NTable::NPage::TPageLocation MakePageLocation(
    ui64 offset,
    ui64 size = 4096,
    NTable::NPage::EPage type = NTable::NPage::EPage::DataPage,
    ui32 crc32 = 0)
{
    return NTable::NPage::TPageLocation::FromByteOffset(offset, size, type, crc32);
}

bool MakeFetchReady(
    TTestPageFetch& fetch,
    NActors::TSharedData&& data,
    TCachePendingBuffers* pendingBuffers = nullptr)
{
    if (!fetch) {
        return false;
    }
    auto cacheOp = TTestCache::Get().BeginOperation();
    return fetch.MakeReady(cacheOp, std::move(data), pendingBuffers);
}

bool FailFetch(TTestPageFetch& fetch) {
    if (!fetch) {
        return false;
    }
    auto cacheOp = TTestCache::Get().BeginOperation();
    return fetch.FailReady(cacheOp);
}

THolder<TCollection> MakeCollection(const TLogoBlobID& id, size_t backingSize = 0) {
    return TTestCache::Get().PrepareCollection(
        TIntrusiveConstPtr<NPageCollection::IPageCollection>(
            new TTestPageCollection(id, backingSize)));
}

TColdCacheItem MakeColdItem(TTestCache& cache, ui32 index) {
    return TColdCacheItem::Make(
        TCacheTestAccess::ColdVersion(cache, index) & MaxItemVersion, index);
}

ui64 AvailableFreeHandles(const TTestCache& cache) {
    ui64 result = TCacheTestAccess::FreeCount(cache);
    for (ui32 index = 0; index < TCacheTestAccess::HazardCount(cache); ++index) {
        result += TCacheTestAccess::SpareItem(cache, index) != 0;
    }
    return result;
}

TCollectionCacheItem PageCollection(const TCacheKey& key) {
    Y_ABORT_UNLESS(key.IsPageKind());
    return TCollectionCacheItem::FromValidated(TCacheItem::FromRaw(key.Word(0)));
}

struct TCacheGate {
    struct TSlot {
        std::atomic<ECacheHookPoint> Wanted{ ECacheHookPoint::BeforeTableLinkCas };
        std::atomic<ui64> Target{ 0 };
        std::atomic<bool> Arrived = false;
        std::atomic<bool> Continue = true;
        std::atomic<bool> Triggered = false;

        void Arm(ECacheHookPoint point, TCacheItem target = {}) noexcept {
            Target.store(target.Raw(), std::memory_order_relaxed);
            Wanted.store(point, std::memory_order_release);
            Arrived.store(false, std::memory_order_relaxed);
            Continue.store(false, std::memory_order_relaxed);
            Triggered.store(false, std::memory_order_relaxed);
        }

        void Arm(ECacheHookPoint point, TColdCacheItem target) noexcept {
            Arm(point, TCacheItem::FromRaw(target.Raw()));
        }

        void Wait() noexcept {
            const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
            while (!Arrived.load(std::memory_order_acquire)) {
                if (TInstant::Now() >= deadline) {
                    Y_ABORT("Shared-cache test hook was not reached");
                }
                std::this_thread::yield();
            }
        }

        void Release() noexcept {
            Continue.store(true, std::memory_order_release);
        }

        void TryInvoke(ECacheHookPoint point, TCacheItem cacheItem) noexcept {
            if (point != Wanted.load(std::memory_order_acquire)) {
                return;
            }
            // Wanted is read first so its acquire publishes Arm's relaxed Target store.
            const TCacheItem target = TCacheItem::FromRaw(Target.load(std::memory_order_acquire));
            if (!target.IsNull() && target != cacheItem) {
                return;
            }
            Block();
        }

        void Block() noexcept {
            if (Triggered.exchange(true, std::memory_order_acq_rel)) {
                return;
            }
            Arrived.store(true, std::memory_order_release);
            const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
            while (!Continue.load(std::memory_order_acquire)) {
                if (TInstant::Now() >= deadline) {
                    Y_ABORT("Shared-cache test hook was not released");
                }
                std::this_thread::yield();
            }
        }
    } Slots[2];

    TTestTraits Hooks;

    TCacheGate()
        : Hooks{ this, &Invoke }
    {}

    static void Invoke(void* context, ECacheHookPoint point, TCacheItem cacheItem) noexcept {
        auto& gate = *static_cast<TCacheGate*>(context);
        for (auto& slot : gate.Slots) {
            slot.TryInvoke(point, cacheItem);
        }
    }
};

struct TCacheHookGuard {
    TTestCache& Cache;

    TCacheHookGuard(TTestCache& cache, TTestTraits& hooks) noexcept
        : Cache(cache)
    {
        TCacheTestAccess::InstallHooks(Cache, &hooks);
    }

    ~TCacheHookGuard() {
        TCacheTestAccess::InstallHooks(Cache, nullptr);
    }

    TCacheHookGuard(const TCacheHookGuard&) = delete;
    TCacheHookGuard& operator=(const TCacheHookGuard&) = delete;
};

struct TGateThread {
    TCacheGate& Gate;
    std::thread Thread;

    template <class TFunc>
    TGateThread(TCacheGate& gate, TFunc&& func)
        : Gate(gate)
        , Thread(std::forward<TFunc>(func))
    {}

    ~TGateThread() {
        if (Thread.joinable()) {
            for (auto& slot : Gate.Slots) {
                slot.Release();
            }
            Thread.join();
        }
    }

    void Join() {
        if (Thread.joinable()) {
            Thread.join();
        }
    }

    TGateThread(const TGateThread&) = delete;
    TGateThread& operator=(const TGateThread&) = delete;
};

TLogoBlobID CollectionId(const TCacheKey& key) {
    Y_ABORT_UNLESS(key.IsCollectionKind());
    return TLogoBlobID(key.Word(0), key.Word(1), key.Word(2));
}

// The fixture inserts Target first and no other key in this bucket before Successor.
std::array<TCacheKey, 2>
MakeAdjacentKeys(const TCacheSpace& space, TCollectionCacheItem token, ui64 startOffset)
{
    TVector<TCacheKey> keys;
    const ui32 bucket = TCacheKey::Page(token, startOffset).Hash()
        & TCacheTestAccess::CurrentSpaceState(space).BucketMask();
    for (ui64 offset = startOffset; keys.size() < 2; ++offset) {
        Y_ABORT_UNLESS(offset - startOffset < (1u << 20));
        const auto key = TCacheKey::Page(token, offset);
        if ((key.Hash() & TCacheTestAccess::CurrentSpaceState(space).BucketMask()) == bucket) {
            keys.push_back(key);
        }
    }
    Sort(keys.begin(), keys.end(), [](const auto& left, const auto& right) {
        return CompareCacheKeys(left, right) < 0;
    });
    Y_ABORT_UNLESS(CompareCacheKeys(keys[0], keys[1]) < 0);
    return { keys[0], keys[1] };
}

std::array<TCacheKey, 3>
MakeResizeKeys(const TCacheSpace& space, TCollectionCacheItem token, ui64 startOffset)
{
    const ui64 oldBucketCount = CurrentBucketCount(space);
    Y_ABORT_UNLESS(oldBucketCount <= (ui64{ 1 } << 31));
    TMaybe<TCacheKey> low;
    TVector<TCacheKey> high;
    for (ui64 offset = startOffset; !low || high.size() < 2; ++offset) {
        Y_ABORT_UNLESS(offset - startOffset < (1u << 20));
        const auto key = TCacheKey::Page(token, offset);
        const ui32 hash = key.Hash();
        if ((hash & (oldBucketCount - 1)) != 0) {
            continue;
        }
        if (hash & oldBucketCount) {
            high.push_back(key);
        } else {
            low = key;
        }
    }
    Sort(high.begin(), high.end(), [](const auto& left, const auto& right) {
        return CompareCacheKeys(left, right) < 0;
    });
    return { *low, high[0], high[1] };
}

TPageCacheItem AllocatePage(
    TTestCache& cache,
    const TCacheKey& key,
    ui64 size,
    NTable::NPage::EPage type = NTable::NPage::EPage::DataPage,
    ui32 crc32 = 0,
    EStickyState sticky = EStickyState::None)
{
    return TCacheTestAccess::AllocatePage(
        cache, PageCollection(key), key.Word(1), size, type, crc32, sticky);
}

TPageResult FindPage(TTestCache& cache, const TCacheKey& key) {
    TPageResult result;
    result.Status = cache.Find(PageCollection(key), key.Word(1), result.Ref);
    return result;
}

TItemResult FindOrInsertPage(TTestCache& cache, const TCacheKey& key, TPageCacheItem candidate) {
    return TCacheTestAccess::FindOrInsert(cache, key, candidate);
}

template <class TTraits>
ECacheResultStatus FindOrInsertPage(
    TCacheImpl<TTraits>& cache,
    TCollectionCacheItem collection,
    const NTable::NPage::TPageLocation& page,
    EStickyState sticky,
    TPageCacheItem& inserted,
    TCachePageRefImpl<TTraits>& hit)
{
    return TCacheTestAccess::FindOrInsert(cache, collection, page, sticky, inserted, hit);
}

TCollectionCacheItem AllocateCollection(TTestCache& cache, const TCacheKey& key) {
    return TCacheTestAccess::AllocateCollection(cache, CollectionId(key));
}

TCollectionResult FindCollection(TTestCache& cache, const TCacheKey& key) {
    TCollectionResult result;
    result.Status = cache.Find(CollectionId(key), result.Ref);
    return result;
}

TItemResult
FindOrInsertCollection(TTestCache& cache, const TCacheKey& key, TCollectionCacheItem candidate)
{
    return TCacheTestAccess::FindOrInsert(cache, key, candidate);
}

TPageCacheItem InsertReadyPage(TTestCache& cache, const TCacheKey& key) {
    TPageCacheItem page;
    TTestCachePageRef hit;
    UNIT_ASSERT(
        FindOrInsertPage(
            cache, PageCollection(key), MakePageLocation(key.Word(1)), EStickyState::None, page,
            hit)
        == ECacheResultStatus::Inserted);
    UNIT_ASSERT(TCacheTestAccess::MakeReadyPage(cache, page, MakePageData(page.Index())));
    return page;
}

bool ConfigureInMemory(TTestCache& cache, ui64 bytes) {
    if (!cache.UpdateInMemoryLimit(bytes)) {
        return false;
    }
    for (ui64 step = 0; step < cache.TargetHandleCount() * 4 + 4096; ++step) {
        const bool work = cache.RunMaintenance();
        if (!work && !cache.NeedsCapacityMaintenance()) {
            return true;
        }
    }
    return false;
}

TPageCacheItem InsertOwnedPage(
    TTestCache& cache,
    TCollectionCacheItem collection,
    ui64 offset,
    TTestCachePageRef& result)
{
    auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, result);
    TTestCachePageRequest request(MakePageLocation(offset), waiter);
    UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &request, 1 }));
    if (request.Status() == ECacheResultStatus::Hit) {
        result = std::move(request.Page());
        return result.CacheItem();
    }
    UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
    const auto item = request.Fetch().CacheItem();
    UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(item.Index())));
    UNIT_ASSERT(waiter->Ready());
    return result.CacheItem();
}

TCollectionCacheItem CreateModeCollection(
    TTestCache& cache,
    TCollectionRegistry& registry,
    const TLogoBlobID& id,
    ECacheMode mode)
{
    const auto item = AllocateCollection(cache, TCacheKey::Collection(id));
    UNIT_ASSERT(TCacheTestAccess::MakeReady(cache, registry, item, MakeCollection(id)));
    UNIT_ASSERT(cache.SetCollectionPagesCacheMode(item, mode));
    return item;
}

TPageCacheItem InsertOwnedSizedPage(
    TTestCache& cache,
    TCollectionCacheItem collection,
    ui64 offset,
    ui32 size,
    char value,
    TTestCachePageRef& result)
{
    auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, result);
    TTestCachePageRequest request(MakePageLocation(offset, size), waiter);
    UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &request, 1 }));
    UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
    UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(static_cast<ui32>(value), size)));
    UNIT_ASSERT(waiter->Ready());
    return result.CacheItem();
}

void AssertPageHit(TTestCache& cache, const TCacheKey& key, TPageCacheItem expected) {
    auto found = FindPage(cache, key);
    UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
    UNIT_ASSERT(found.Ref.CacheItem() == expected);
    found.Ref.Drop();
}

void AssertPageUnreferenced(TTestCache& cache, TPageCacheItem page) {
    const THandleState state = TCacheTestAccess::HandleState(cache, page.Index());
    UNIT_ASSERT_VALUES_EQUAL(state.Version(), page.Version());
    UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
}

void AssertResizeMarker(TTestCache& cache, EHandleState expectedState) {
    const THandleState state = TCacheTestAccess::HandleState(cache, ResizeMarkerIndex);
    UNIT_ASSERT(state.State() == expectedState);
    UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
}

void CompleteBucketResize(TTestCache& cache, TCacheSpace& space) {
    const ui64 maxSteps = ui64(TCacheTestAccess::BucketResizeState(space).PairCount()) * 5 + 1;
    for (ui64 step = 0; step < maxSteps; ++step) {
        if (!TCacheTestAccess::CurrentSpaceState(space).Resizing()) {
            return;
        }
        UNIT_ASSERT(TCacheTestAccess::AdvanceBucketResize(cache));
    }
    UNIT_ASSERT_C(
        !TCacheTestAccess::CurrentSpaceState(space).Resizing(),
        "Bucket resize did not finish within its step bound");
}

void CommitTransition(TTestCache& cache, TTransition& transition) {
    UNIT_ASSERT(TCacheTestAccess::PublishFinalView(cache, transition));
    while (transition.Phase() == ETransitionPhase::AppendGrowth) {
        UNIT_ASSERT(TCacheTestAccess::AppendFreeHandles(cache, transition));
    }
    UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(cache, transition));
    while (transition.Phase() == ETransitionPhase::FinalDrain) {
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(cache, transition));
    }
    UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(cache, transition));
    UNIT_ASSERT(TCacheTestAccess::CommitTransition(cache, transition));
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TCacheTableKeyTest) {
    Y_UNIT_TEST(PageKeyRoundTripIgnoresSizeWord) {
        THandle handle;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(5, 17), 1234);
        const auto hashHigh16 = static_cast<ui16>(key.Hash() >> 16);
        StoreCacheKey(handle, key, hashHigh16);
        handle.Payload.InitializeCollection(98765);

        UNIT_ASSERT(LoadCacheKey(handle, EItemKind::Page) == key);
        UNIT_ASSERT_VALUES_EQUAL(handle.Metadata.HashHigh16.load(), hashHigh16);
    }
    Y_UNIT_TEST(CollectionKeyRoundTripUsesAllWords) {
        THandle handle;
        const auto key = TCacheKey::Collection(TLogoBlobID(11, 22, 33));
        const auto hashHigh16 = static_cast<ui16>(key.Hash() >> 16);
        StoreCacheKey(handle, key, hashHigh16);

        UNIT_ASSERT(LoadCacheKey(handle, EItemKind::Collection) == key);
        UNIT_ASSERT_VALUES_EQUAL(handle.Payload.LoadWord(0), 33);
        UNIT_ASSERT_VALUES_EQUAL(handle.Metadata.HashHigh16.load(), hashHigh16);
    }
    Y_UNIT_TEST(HashUsesEveryTypedKeyWord) {
        const auto token = MakeCollectionCacheItem(1, 2);
        UNIT_ASSERT_VALUES_UNEQUAL(HashPageKey(token, 10), HashPageKey(token, 11));
        UNIT_ASSERT_VALUES_UNEQUAL(
            HashPageKey(token, 10), HashPageKey(MakeCollectionCacheItem(2, 2), 10));

        const auto base = HashCollectionKey(TLogoBlobID(1, 2, 3));
        UNIT_ASSERT_VALUES_UNEQUAL(base, HashCollectionKey(TLogoBlobID(2, 2, 3)));
        UNIT_ASSERT_VALUES_UNEQUAL(base, HashCollectionKey(TLogoBlobID(1, 3, 3)));
        UNIT_ASSERT_VALUES_UNEQUAL(base, HashCollectionKey(TLogoBlobID(1, 2, 4)));

        const auto label = HashCollectionKey(TLogoBlobID(1, 2, 3, 0, 4096, 1));
        UNIT_ASSERT_VALUES_UNEQUAL(label, HashCollectionKey(TLogoBlobID(1, 3, 3, 0, 4096, 1)));
        UNIT_ASSERT_VALUES_UNEQUAL(label, HashCollectionKey(TLogoBlobID(1, 2, 4, 0, 4096, 1)));
        UNIT_ASSERT_VALUES_UNEQUAL(label, HashCollectionKey(TLogoBlobID(1, 2, 3, 0, 4096, 2)));
    }
    Y_UNIT_TEST(CrossKindHashTieUsesKind) {
        const auto page = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 3);
        const auto collection = TCacheKey::Collection(TLogoBlobID(1, 2, 3));

        UNIT_ASSERT(CompareCacheKeys(page, 42, collection, 42) < 0);
        UNIT_ASSERT(CompareCacheKeys(collection, 42, page, 42) > 0);
    }
    Y_UNIT_TEST(TypedWordOrderBreaksHashTie) {
        const auto first = TCacheKey::Collection(TLogoBlobID(1, 2, 3));
        const auto second = TCacheKey::Collection(TLogoBlobID(1, 2, 4));

        UNIT_ASSERT(CompareCacheKeys(first, 42, second, 42) < 0);
        UNIT_ASSERT(CompareCacheKeys(second, 42, first, 42) > 0);
        UNIT_ASSERT_VALUES_EQUAL(CompareCacheKeys(first, 42, first, 42), 0);
    }
    Y_UNIT_TEST(ComparatorDefinesTotalOrder) {
        TVector<TCacheKey> keys = {
            TCacheKey::Page(MakeCollectionCacheItem(1, 7), 11),
            TCacheKey::Collection(TLogoBlobID(3, 2, 1)),
            TCacheKey::Page(MakeCollectionCacheItem(1, 7), 10),
            TCacheKey::Collection(TLogoBlobID(1, 2, 3)),
            TCacheKey::Page(MakeCollectionCacheItem(2, 7), 10),
        };

        Sort(keys.begin(), keys.end(), [](const auto& left, const auto& right) {
            return CompareCacheKeys(left, right) < 0;
        });

        for (size_t index = 1; index < keys.size(); ++index) {
            UNIT_ASSERT(CompareCacheKeys(keys[index - 1], keys[index]) < 0);
        }
    }
}

Y_UNIT_TEST_SUITE(TCacheTableTest) {
    Y_UNIT_TEST(PageFetchWaitersCloseExactlyOnce) {
        TIntrusivePtr<TPageFetchState> fetch = new TPageFetchState;
        for (ui32 index = 0; index < 8; ++index) {
            UNIT_ASSERT(fetch->Subscribe(new TPageFetchWaiter));
        }

        ui32 drained = 0;
        UNIT_ASSERT(fetch->CloseWaiters([&](TIntrusivePtr<TPageFetchWaiter> waiter) {
            UNIT_ASSERT(waiter);
            ++drained;
        }));
        UNIT_ASSERT_VALUES_EQUAL(drained, 8);
        UNIT_ASSERT(fetch->Closed());
        UNIT_ASSERT(!fetch->Subscribe(new TPageFetchWaiter));
        UNIT_ASSERT(!fetch->CloseWaiters([](TIntrusivePtr<TPageFetchWaiter>) {
        }));
    }
    Y_UNIT_TEST(PageFetchSubscribeRacesClose) {
        TIntrusivePtr<TPageFetchState> fetch = new TPageFetchState;
        std::atomic<bool> start = false;
        std::atomic<ui32> subscribed = 0;
        std::array<std::thread, 8> threads;
        for (std::thread& thread : threads) {
            thread = std::thread([&] {
                while (!start.load(std::memory_order_acquire)) {
                }
                if (fetch->Subscribe(new TPageFetchWaiter)) {
                    subscribed.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        start.store(true, std::memory_order_release);
        ui32 drained = 0;
        fetch->CloseWaiters([&](TIntrusivePtr<TPageFetchWaiter>) {
            ++drained;
        });
        for (std::thread& thread : threads) {
            thread.join();
        }
        UNIT_ASSERT_VALUES_EQUAL(drained, subscribed.load(std::memory_order_relaxed));
    }

    struct TFixture {
        TFixture(
                ui8 addressBits = 6,
                ui32 hazards = 8,
                ui8 reservedAddressBits = 0,
                ui64 hardLimit = 0)
        {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            UNIT_ASSERT(TryCalculateCacheFootprint(addressBits, 4096, 0, hazards, Capacity));
            if (reservedAddressBits == 0) {
                reservedAddressBits = addressBits;
            }
            UNIT_ASSERT(TryCalculateCacheFootprint(
                reservedAddressBits, 4096, 0, hazards, ReservedCapacity));
            Threads = MakeHolder<TCacheThreadSubSystem>(hazards);
            Cache = TTestCache::Create(
                Capacity, ReservedCapacity, *Threads, hardLimit ? hardLimit : Capacity.Limit);
            UNIT_ASSERT(Cache);
            Space = &TCacheTestAccess::MutableSpace(*Cache);
            TCacheThreadTestAccess::SetTestCache(*Cache, hazards - 1);
        }

        ~TFixture() {
            Y_DEBUG_ABORT_UNLESS(
                !HasCacheThreadIndex()
                || !SpaceHazardIsActive(
                    CurrentThreadHazard().State.load(std::memory_order_relaxed)));
            TCacheThreadTestAccess::ClearTestCache();
        }

        THolder<TCacheThreadSubSystem> Threads;
        TCacheCapacityConfig Capacity;
        TCacheCapacityConfig ReservedCapacity;
        TCacheSpace* Space = nullptr;
        TCollectionRegistry Registry;
        TIntrusivePtr<TTestCache> Cache;
    };

    Y_UNIT_TEST(OpBatchKeepsMappingViewUntilExplicitRestart) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const ui32 firstGeneration =
            TCacheTestAccess::CurrentSpaceState(*fixture.Space).Generation();
        std::optional<TTestCache::TOpBatch> batch;
        batch.emplace(cache.BeginOpBatch());
        UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
        for (ui32 step = 1; step <= 2; ++step) {
            const ui32 nextGeneration = firstGeneration + step;
            UNIT_ASSERT(TCacheTestAccess::AdvanceSpaceGeneration(cache));
            UNIT_ASSERT(!TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
            for (ui32 visit = 0; visit < CacheOperationBatchSize; ++visit) {
                batch->ProcessPage([&](auto& cacheOp) {
                    UNIT_ASSERT_VALUES_EQUAL(cacheOp.EntryGeneration(), nextGeneration - 1);
                    UNIT_ASSERT_VALUES_EQUAL(
                        SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
                });
            }
            UNIT_ASSERT(!TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
            batch->Restart();
            UNIT_ASSERT(TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
        }
        const auto generation = batch->ProcessPage([](auto& cacheOp) {
            return cacheOp.EntryGeneration();
        });
        UNIT_ASSERT_VALUES_EQUAL(generation, firstGeneration + 2);
        batch.reset();
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
    }

    Y_UNIT_TEST(OpBatchReturnsOwnedPagesAndReleasesOnExceptions) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(295, 297, 6), ECacheMode::Regular);
        const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, 1));
        TTestCachePageRef held;
        {
            auto batch = cache.BeginOpBatch();
            for (ui32 visit = 0; visit < CacheOperationBatchSize - 1; ++visit) {
                batch.ProcessPage([](auto&) {
                });
            }
            held = batch.ProcessPage([&](auto& cacheOp) {
                TOperationItemRef<TTestTraits> ref(cacheOp.SpaceOperation());
                UNIT_ASSERT(cacheOp.FindPage(collection, 1, ref.Get()) == ECacheResultStatus::Hit);
                return cacheOp.BuildPageRef(ref.Take());
            });
            batch.Restart();
            UNIT_ASSERT(held && held.CacheItem() == page);
            UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
        UNIT_ASSERT(held.data() && held.size());
        UNIT_ASSERT_EXCEPTION(
            [&] {
                auto batch = cache.BeginOpBatch();
                batch.ProcessPage([](auto&) {
                    ythrow yexception() << "page action failure";
                });
            }(),
            yexception);
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
    }

    Y_UNIT_TEST(OperationCollectionAdmissionReturnsCanonicalReadyOwner) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(295, 297, 4);
        auto source = MakeIntrusiveConst<TTestPageCollection>(id, size_t{ 0 });
        TTestCacheCollectionRef ready;
        {
            auto cacheOp = cache.BeginOperation();
            UNIT_ASSERT(cacheOp.AdmitCollection(source, ready) == ECacheResultStatus::Inserted);
            UNIT_ASSERT(ready && ready->Id() == id);
            const auto* canonical = ready.Get();
            UNIT_ASSERT(
                cacheOp.AdmitCollection(ready->PageCollection(), ready) == ECacheResultStatus::Hit);
            UNIT_ASSERT(ready.Get() == canonical);
            UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
        UNIT_ASSERT(ready->Id() == id);
        UNIT_ASSERT(cache.DetachCollection(ready.CacheItem()));
        {
            auto cacheOp = cache.BeginOperation();
            TTestCacheCollectionRef attached;
            UNIT_ASSERT(cacheOp.AdmitCollection(source, attached) == ECacheResultStatus::Hit);
            UNIT_ASSERT(attached.Get() == ready.Get());
            UNIT_ASSERT(attached.CacheItem() == ready.CacheItem());
        }
    }

    Y_UNIT_TEST(ActorCollectionAdmissionBorrowsAttachedCollection) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto source =
            MakeIntrusiveConst<TTestPageCollection>(TLogoBlobID(295, 297, 7), size_t{ 0 });
        TTestCacheCollectionRef owner;
        auto* collection = cache.TryAdmitCollectionForActor(source, owner);
        UNIT_ASSERT(owner && collection == owner.Get());
        const auto item = owner.CacheItem();
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 0);

        struct TObservation {
            TCollectionCacheItem Item;
            ui32 Probes = 0;
            ui32 LastReleases = 0;
        } observation{ item };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& state = *static_cast<TObservation*>(context);
                if (item != state.Item.CacheItem()) {
                    return;
                }
                if (point == ECacheHookPoint::BeforeTableItemValidation) {
                    ++state.Probes;
                } else if (point == ECacheHookPoint::BeforeLastCollectionRefRelease) {
                    ++state.LastReleases;
                }
            },
        };
        {
            TCacheHookGuard guard(cache, hooks);
            UNIT_ASSERT(cache.TryAdmitCollectionForActor(source, owner) == collection);
            UNIT_ASSERT(!owner);
            UNIT_ASSERT_VALUES_EQUAL(observation.Probes, 1);
            UNIT_ASSERT_VALUES_EQUAL(observation.LastReleases, 0);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 0);
        }

        UNIT_ASSERT(cache.DetachCollection(item));
        UNIT_ASSERT(cache.TryAdmitCollectionForActor(source, owner) == collection);
        UNIT_ASSERT(owner && owner.CacheItem() == item);
    }

    Y_UNIT_TEST(OperationCollectionAdmissionRetriesConcurrentPublication) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(295, 297, 5);
        TCollectionCacheItem inserted;
        TTestCacheCollectionRef pending;
        UNIT_ASSERT(
            cache.FindOrInsert({ .Id = id }, inserted, pending) == ECacheResultStatus::Inserted);
        auto source = MakeIntrusiveConst<TTestPageCollection>(id, size_t{ 0 });
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeCollectionAdmissionRetry);
        TCacheHookGuard guard(cache, gate.Hooks);
        TTestCacheCollectionRef ready;
        bool oneOperation = false;
        TGateThread worker(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            auto cacheOp = cache.BeginOperation();
            UNIT_ASSERT(cacheOp.AdmitCollection(source, ready) == ECacheResultStatus::Hit);
            oneOperation = SpaceHazardActiveCount(CurrentThreadHazard().State.load()) == 1;
        });
        gate.Slots[0].Wait();
        TTestCacheCollectionRef published;
        UNIT_ASSERT(cache.MakeReady(inserted, cache.PrepareCollection(source), published));
        gate.Slots[0].Release();
        worker.Join();
        UNIT_ASSERT(ready && ready.Get() == published.Get());
        UNIT_ASSERT(ready.CacheItem() == inserted);
        UNIT_ASSERT(oneOperation);
    }

    Y_UNIT_TEST(CollectionAdmissionReportsNoResourceAndPreservesOutput) {
        TFixture fixture(5);
        auto& cache = *fixture.Cache;
        TVector<TTestCacheCollectionRef> held;
        bool exhausted = false;
        for (ui32 index = 0; index < cache.TargetHandleCount(); ++index) {
            auto source = MakeIntrusiveConst<TTestPageCollection>(
                TLogoBlobID(295, 298, index + 1), size_t{ 0 });
            TTestCacheCollectionRef ready;
            const auto status = cache.BeginOperation().AdmitCollection(source, ready);
            if (status == ECacheResultStatus::NoResource) {
                UNIT_ASSERT(!ready);
                exhausted = true;
                break;
            }
            UNIT_ASSERT(status == ECacheResultStatus::Inserted);
            held.push_back(std::move(ready));
        }
        UNIT_ASSERT(exhausted && held.size() > 1);

        auto source =
            MakeIntrusiveConst<TTestPageCollection>(TLogoBlobID(295, 298, 1000), size_t{ 0 });
        const auto* descriptor = source.Get();
        auto ready = held.front().Acquire();
        const auto* previous = ready.Get();
        const auto previousItem = ready.CacheItem();
        UNIT_ASSERT(
            cache.BeginOperation().AdmitCollection(source, ready)
            == ECacheResultStatus::NoResource);
        UNIT_ASSERT(ready.Get() == previous && ready.CacheItem() == previousItem);
        UNIT_ASSERT(source.Get() == descriptor);
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));

        TTestCacheCollectionRef missing;
        UNIT_ASSERT(cache.Find(source->Label(), missing) == ECacheResultStatus::Miss);
        TCollectionCacheItem inserted;
        UNIT_ASSERT(
            cache.FindOrInsert({ .Id = source->Label() }, inserted, missing)
            == ECacheResultStatus::NoResource);
        UNIT_ASSERT(!inserted && !missing);

        const auto released = held.back().CacheItem();
        UNIT_ASSERT(cache.DetachCollection(released));
        UNIT_ASSERT(cache.EraseCollection(released));
        held.pop_back();
        UNIT_ASSERT(
            cache.BeginOperation().AdmitCollection(source, ready) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(ready->PageCollection().Get() == descriptor);
    }

    Y_UNIT_TEST(PageAdmissionReportsNoResourceInsteadOfLookupMiss) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        auto source =
            MakeIntrusiveConst<TTestPageCollection>(TLogoBlobID(295, 299, 1), size_t{ 0 });
        TTestCacheCollectionRef collection;
        UNIT_ASSERT(
            cache.BeginOperation().AdmitCollection(source, collection)
            == ECacheResultStatus::Inserted);
        const auto location = MakePageLocation(1, cache.CurrentLimit() + 1);
        TPageCacheItem inserted;
        TTestCachePageRef page;
        UNIT_ASSERT(
            FindOrInsertPage(
                cache, collection.CacheItem(), location, EStickyState::None, inserted, page)
            == ECacheResultStatus::NoResource);
        UNIT_ASSERT(!inserted && !page);
        UNIT_ASSERT(
            cache.Find(collection.CacheItem(), static_cast<ui64>(location.Offset), page)
            == ECacheResultStatus::Miss);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
    }

    Y_UNIT_TEST(EmptyAdmissionBatchesDoNotRequireAThreadOperation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        {
            const ui32 index = std::exchange(TlsCacheThreadIndex, InvalidCacheThreadIndex);
            Y_DEFER {
                TlsCacheThreadIndex = index;
            };
            UNIT_ASSERT(cache.FindOrInsertBatch({}, {}));
            UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch({}, {}));
            UNIT_ASSERT(cache.FindOrInsertReadAheadBatch({}, {}));
        }
        auto cacheOp = cache.BeginOperation();
        UNIT_ASSERT(cacheOp.FindOrInsertBatch({}, {}));
        UNIT_ASSERT(cacheOp.FindOrInsertWrittenBatch({}, {}));
        UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
    }

    Y_UNIT_TEST(AdmissionAndCompletionShareTheCallerOperation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(295, 297, 3), ECacheMode::Regular);
        TTestCachePageRef page;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, page);
        TTestCachePageRequest request(MakePageLocation(0), waiter);
        {
            auto cacheOp = cache.BeginOperation();
            UNIT_ASSERT(cacheOp.FindOrInsertBatch(collection, { &request, 1 }, false));
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
            UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
            const auto item = request.Fetch().CacheItem();
            UNIT_ASSERT(request.Fetch().MakeReady(cacheOp, MakePageData(item.Index())));
            UNIT_ASSERT_VALUES_EQUAL(waiter->OperationDepth(), 1);
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
        UNIT_ASSERT(waiter->Ready() && page);
        UNIT_ASSERT_VALUES_EQUAL(page.size(), 4096);
    }

    Y_UNIT_TEST(FetchBatchSharesCompletionOperation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(295, 297, 1), ECacheMode::Regular);
        std::array<TTestCachePageRef, 3> pages;
        std::array<TIntrusivePtr<TAcquiringPageFetchWaiter>, 3> waiters;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < pages.size(); ++index) {
            waiters[index] = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, pages[index]);
            requests.emplace_back(MakePageLocation(index / 2), waiters[index]);
        }
        UNIT_ASSERT(cache.FindOrInsertBatch(collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT(requests[2].Status() == ECacheResultStatus::Inserted);

        for (ui32 index : { 0u, 2u }) {
            UNIT_ASSERT_VALUES_EQUAL(requests[index].Fetch().ReservedSize().value(), 4096);
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));

        {
            auto cacheOp = cache.BeginOperation();
            for (ui32 index : { 0u, 2u }) {
                auto& fetch = requests[index].Fetch();
                const auto page = fetch.CacheItem();
                UNIT_ASSERT(fetch.MakeReady(cacheOp, MakePageData(page.Index())));
                UNIT_ASSERT(!fetch);
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(CurrentThreadHazard().State.load()), 1);
            }
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
        for (ui32 index = 0; index < pages.size(); ++index) {
            UNIT_ASSERT(waiters[index]->Ready());
            UNIT_ASSERT_VALUES_EQUAL(waiters[index]->OperationDepth(), 1);
            UNIT_ASSERT(pages[index]);
            UNIT_ASSERT_VALUES_EQUAL(pages[index].size(), 4096);
        }
        UNIT_ASSERT(pages[0].CacheItem() == pages[1].CacheItem());
        UNIT_ASSERT(pages[0].CacheItem() != pages[2].CacheItem());
    }

    Y_UNIT_TEST(FetchBatchFailureConsumesEachOwnerOnce) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(295, 297, 2), ECacheMode::Regular);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 3; ++index) {
            requests.emplace_back(
                MakePageLocation(index),
                MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem));
        }
        UNIT_ASSERT(cache.FindOrInsertBatch(collection, requests));
        {
            auto cacheOp = cache.BeginOperation();
            for (auto& request : requests) {
                auto& fetch = request.Fetch();
                UNIT_ASSERT(fetch.FailReady(cacheOp));
                UNIT_ASSERT(!fetch);
                UNIT_ASSERT(!fetch.FailReady(cacheOp));
            }
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 3);
            UNIT_ASSERT_VALUES_EQUAL(ready.load(), 0);
        }
        requests.clear();
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 3);
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
    }

    Y_UNIT_TEST(HotPageRefReleaseSkipsHazardAndPreservesNotifications) {
        for (bool keep : { false, true }) {
            for (bool armed : { false, true }) {
                for (bool registered : { false, true }) {
                    TFixture fixture;
                    auto& cache = *fixture.Cache;
                    UNIT_ASSERT(cache.UpdateInMemoryLimit(64_KB));
                    const auto collection = CreateModeCollection(
                        cache, fixture.Registry, TLogoBlobID(111, 112, 160),
                        keep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
                    TTestCachePageRef held;
                    const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
                    auto other = held.Acquire();
                    if (registered) {
                        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
                    }
                    const auto before = TCacheTestAccess::HandleState(cache, page.Index());
                    UNIT_ASSERT(before.IsHot() && before.IsStickyNoneField());
                    UNIT_ASSERT(
                        before.Tier() == (keep ? ECacheTier::InMemory : ECacheTier::Regular));
                    const ui64 payload = cache.PayloadUsage();
                    const ui64 keepBytes = cache.InMemoryEligibleResidentBytes();
                    const ui64 keepOwnedBytes = cache.InMemoryOwnedBytes();
                    const ui64 keepOwnedPages = cache.InMemoryOwnedPages();
                    UNIT_ASSERT_VALUES_EQUAL(keepOwnedPages, keep ? 1 : 0);
                    const ui64 generation = cache.AdmissionGeneration();

                    struct TContext {
                        TCacheItem Item;
                        ui32 Attempts = 0;
                        ui32 Notifications = 0;
                    } context{ page.CacheItem() };

                    TTestTraits hooks{
                        &context,
                        [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                            auto& ctx = *static_cast<TContext*>(ptr);
                            if (point == ECacheHookPoint::BeforeHotPageRefRelease
                                && item == ctx.Item)
                            {
                                Y_ABORT_UNLESS(!SpaceHazardIsActive(
                                    CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                                ++ctx.Attempts;
                            } else if (point == ECacheHookPoint::ResourcesAvailable) {
                                ++ctx.Notifications;
                            }
                        },
                    };
                    TCacheHookGuard guard(cache, hooks);
                    if (armed) {
                        cache.ArmResourceWait();
                    }
                    other.Drop();
                    UNIT_ASSERT_VALUES_EQUAL(cache.AdmissionGeneration(), generation);
                    UNIT_ASSERT_VALUES_EQUAL(context.Notifications, 0);
                    UNIT_ASSERT(
                        TCacheTestAccess::HandleState(cache, page.Index())
                        == before.DecrementRefs());
                    held.Drop();
                    UNIT_ASSERT(
                        TCacheTestAccess::HandleState(cache, page.Index())
                        == before.WithRefs(0).WithShrinkWaiter(false));
                    UNIT_ASSERT_VALUES_EQUAL(context.Attempts, 2);
                    UNIT_ASSERT_VALUES_EQUAL(
                        cache.AdmissionGeneration(), generation + (armed && registered));
                    UNIT_ASSERT_VALUES_EQUAL(context.Notifications, armed && registered ? 1 : 0);
                    if (!armed) {
                        cache.ArmResourceWait();
                        // A release before arming is observed by the following probe
                        UNIT_ASSERT_VALUES_EQUAL(
                            TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 0);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(context.Notifications, armed && registered ? 1 : 0);
                    cache.DisarmResourceWait();
                    UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), payload);
                    UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryEligibleResidentBytes(), keepBytes);
                    UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), keepOwnedBytes);
                    UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedPages(), keepOwnedPages);
                }
            }
        }
    }

    Y_UNIT_TEST(HotPageRefReleaseRetriesWithoutHazard) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 163), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
        const ui64 generation = cache.AdmissionGeneration();

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Page;
            TTestCachePageRef Other;
            ui32 Attempts = 0;
        } context{ cache, page, {} };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::BeforeHotPageRefRelease
                    || item != ctx.Page.CacheItem())
                {
                    return;
                }
                Y_ABORT_UNLESS(!SpaceHazardIsActive(
                    CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                if (++ctx.Attempts == 1) {
                    Y_ABORT_UNLESS(TCacheTestAccess::AcquirePage(ctx.Cache, ctx.Page, ctx.Other));
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        cache.ArmResourceWait();
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Attempts, 2);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 1);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
        UNIT_ASSERT_VALUES_EQUAL(cache.AdmissionGeneration(), generation);
        context.Other.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Attempts, 3);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 0);
        UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
        UNIT_ASSERT_VALUES_EQUAL(cache.AdmissionGeneration(), generation + 1);
    }

    Y_UNIT_TEST(ShrinkWaitRegistrationDoesNotOwnAReferenceAndIsOneShot) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 164), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
        ui32 notifications = 0;
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        cache.ArmResourceWait();
        const auto before = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
        const auto registered = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(registered == before.WithShrinkWaiter(true));
        UNIT_ASSERT_VALUES_EQUAL(registered.Refs(), 1);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
        UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());

        cache.ArmResourceWait();
        UNIT_ASSERT(cache.Find(collection, 1, held) == ECacheResultStatus::Hit);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
        cache.DisarmResourceWait();
    }

    Y_UNIT_TEST(ShrinkWaitRegistrationRetriesIfTheLastReferenceWasReleased) {
        for (bool alreadyRegistered : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(111, 112, 165), ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
            cache.ArmResourceWait();
            if (alreadyRegistered) {
                UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
            }

            struct TContext {
                TTestCachePageRef& Held;
                TCacheItem Item;
                ui32 Notifications = 0;
            } context{ held, page.CacheItem() };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                    auto& context = *static_cast<TContext*>(ptr);
                    if (point == ECacheHookPoint::BeforeShrinkWaitRegistration
                        && item == context.Item)
                    {
                        context.Held.Drop();
                    } else if (point == ECacheHookPoint::ResourcesAvailable) {
                        ++context.Notifications;
                    }
                },
            };
            TCacheHookGuard guard(cache, hooks);
            UNIT_ASSERT(!TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
            const auto after = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT_VALUES_EQUAL(after.Refs(), 0);
            UNIT_ASSERT(!after.HasShrinkWaiter());
            UNIT_ASSERT_VALUES_EQUAL(context.Notifications, alreadyRegistered ? 1 : 0);
            cache.DisarmResourceWait();
        }
    }

    Y_UNIT_TEST(PinnedDataTracksStickyModeAfterRelocation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 165), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
        bool sticky = true;
        const auto& data = cache.GetData(held, sticky);
        UNIT_ASSERT(!sticky && data.size() == 64);
        UNIT_ASSERT(TCacheTestAccess::RelocatePage(cache, page));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));
        TTestCachePageRef replacement;
        UNIT_ASSERT(cache.Find(collection, 1, replacement) == ECacheResultStatus::Hit);
        UNIT_ASSERT(replacement.CacheItem() != page);
        UNIT_ASSERT(TCacheTestAccess::MakePageSticky(cache, replacement.CacheItem()));
        UNIT_ASSERT(&cache.GetData(held, sticky) == &data);
        UNIT_ASSERT(sticky && held.IsSticky(cache));
    }

    Y_UNIT_TEST(ShrinkWaiterSurvivesDemotionAndRelocation) {
        for (bool relocate : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(111, 112, 166), ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
            UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
            if (relocate) {
                UNIT_ASSERT(TCacheTestAccess::RelocatePage(cache, page));
                TTestCachePageRef replacement;
                UNIT_ASSERT(cache.Find(collection, 1, replacement) == ECacheResultStatus::Hit);
                UNIT_ASSERT(replacement.CacheItem() != page);
                UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, replacement.CacheItem().Index())
                                 .HasShrinkWaiter());
            } else {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            }
            UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
            ui32 notifications = 0;
            TTestTraits hooks{
                &notifications,
                [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                    if (point == ECacheHookPoint::ResourcesAvailable) {
                        ++*static_cast<ui32*>(context);
                    }
                },
            };
            TCacheHookGuard guard(cache, hooks);
            cache.ArmResourceWait();
            held.Drop();
            UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
            UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
            cache.DisarmResourceWait();
        }
    }

    enum class EHotReleaseRace {
        Demote,
        Erase,
        Relocate,
    };

    void CheckHotPageRefReleaseFallback(EHotReleaseRace race) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 161), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);

        struct TContext {
            TTestCache& Cache;
            TCacheItem Item;
            TCacheKey Key;
            EHotReleaseRace Race;
            bool Entered = false;
        } context{ cache, page.CacheItem(), TCacheKey::Page(collection, 1), race };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::BeforeHotPageRefRelease
                    || item != ctx.Item
                    || std::exchange(ctx.Entered, true))
                {
                    return;
                }
                Y_ABORT_UNLESS(!SpaceHazardIsActive(
                    CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                switch (ctx.Race) {
                    case EHotReleaseRace::Demote:
                        Y_ABORT_UNLESS(
                            TCacheTestAccess::EvictFromHot(
                                ctx.Cache, TPageCacheItem::FromValidated(ctx.Item)));
                        break;
                    case EHotReleaseRace::Erase: {
                        auto op = ctx.Cache.BeginOperation();
                        auto expected = THandleState::FromRaw(
                            op.SpaceOperation().Handles()[item.Index()].State.load());
                        TOperationItemRef<TTestTraits> owner(op);
                        Y_ABORT_UNLESS(op.TryBeginErase(item, expected, owner.Get()));
                        op.FinishErase(item, ctx.Key);
                        break;
                    }
                    case EHotReleaseRace::Relocate:
                        Y_ABORT_UNLESS(
                            TCacheTestAccess::RelocatePage(
                                ctx.Cache, TPageCacheItem::FromValidated(ctx.Item)));
                        break;
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        held.Drop();
        UNIT_ASSERT(context.Entered);
        const auto after = TCacheTestAccess::HandleState(cache, page.Index());
        if (race == EHotReleaseRace::Demote) {
            UNIT_ASSERT(after.IsCold() && after.Refs() == 0);
            UNIT_ASSERT(TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, page.Index())));
        } else {
            UNIT_ASSERT(after.IsFree());
            if (race == EHotReleaseRace::Relocate) {
                auto found = FindPage(cache, context.Key);
                UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
                UNIT_ASSERT(found.Ref.CacheItem().Index() != page.Index());
                UNIT_ASSERT_VALUES_EQUAL(found.Ref.data()[0], 'p');
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(cache.RetiredBytes(), 0);
        UNIT_ASSERT(
            !SpaceHazardIsActive(CurrentThreadHazard().State.load(std::memory_order_relaxed)));
    }

    Y_UNIT_TEST(HotPageRefReleaseFallsBackAfterDemotion) {
        CheckHotPageRefReleaseFallback(EHotReleaseRace::Demote);
    }

    Y_UNIT_TEST(HotPageRefReleaseFallsBackAfterErase) {
        CheckHotPageRefReleaseFallback(EHotReleaseRace::Erase);
    }

    Y_UNIT_TEST(HotPageRefReleaseFallsBackAfterRelocation) {
        CheckHotPageRefReleaseFallback(EHotReleaseRace::Relocate);
    }

    Y_UNIT_TEST(OwnedPageRefCloneSkipsHazardAcrossLifetimeTransitions) {
        enum class EState {
            Hot,
            Cold,
            Tombstone,
            Replaced,
        };
        for (const auto state :
             { EState::Hot, EState::Cold, EState::Tombstone, EState::Replaced })
        {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(111, 112, 167), ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
            switch (state) {
                case EState::Hot:
                    break;
                case EState::Cold:
                    UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
                    break;
                case EState::Tombstone: {
                    auto cacheOp = cache.BeginOperation();
                    auto expected = TCacheTestAccess::HandleState(cache, page.Index());
                    TOperationItemRef<TTestTraits> owner(cacheOp);
                    UNIT_ASSERT(cacheOp.TryBeginErase(page.CacheItem(), expected, owner.Get()));
                    cacheOp.FinishErase(page.CacheItem(), TCacheKey::Page(collection, 1));
                    break;
                }
                case EState::Replaced:
                    UNIT_ASSERT(TCacheTestAccess::RelocatePage(cache, page));
                    break;
            }
            ui32 clones = 0;
            TTestTraits hooks{
                &clones,
                [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                    if (point == ECacheHookPoint::BeforePageRefClone) {
                        Y_ABORT_UNLESS(!SpaceHazardIsActive(
                            CurrentThreadHazard().State.load(
                                std::memory_order_relaxed)));
                        ++*static_cast<ui32*>(context);
                    }
                },
            };
            TCacheHookGuard guard(cache, hooks);
            const auto before = TCacheTestAccess::HandleState(cache, page.Index());
            auto clone = held.Acquire();
            UNIT_ASSERT(clones >= 1);
            UNIT_ASSERT(clone.CacheItem() == page);
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(cache, page.Index()) == before.IncrementRefs());
            UNIT_ASSERT_VALUES_EQUAL(clone.size(), held.size());
            UNIT_ASSERT(clone.data() == held.data());
            held.Drop();
            UNIT_ASSERT_VALUES_EQUAL(clone.data()[0], 'p');
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 1);
        }
    }

    Y_UNIT_TEST(OwnedPageRefCloneRetriesWithoutHazardAndPreservesShrinkWaiter) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 168), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
        cache.ArmResourceWait();

        struct TContext {
            TTestCachePageRef& Held;
            TTestCachePageRef Other;
            ui32 Attempts = 0;
            ui32 Notifications = 0;
        } context{ held, {} };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem) noexcept {
                auto& context = *static_cast<TContext*>(ptr);
                if (point == ECacheHookPoint::BeforePageRefClone) {
                    Y_ABORT_UNLESS(!SpaceHazardIsActive(
                        CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                    if (++context.Attempts == 1) {
                        context.Other = context.Held.Acquire();
                    }
                } else if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++context.Notifications;
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        auto clone = held.Acquire();
        UNIT_ASSERT(context.Attempts >= 3);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 3);
        held.Drop();
        context.Other.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Notifications, 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
        clone.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Notifications, 1);
        UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, page.Index()).HasShrinkWaiter());
        cache.DisarmResourceWait();
    }

    Y_UNIT_TEST(OwnedCollectionRefCloneSkipsHazardAcrossLifetimeTransitions) {
        enum class EState {
            Sticky,
            Detached,
            Hot,
            Cold,
            Tombstone,
        };
        for (const auto state :
             { EState::Sticky, EState::Detached, EState::Hot, EState::Cold, EState::Tombstone })
        {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            const TLogoBlobID id(111, 112, 169);
            TCollectionCacheItem item;
            TTestCacheCollectionRef held;
            UNIT_ASSERT(
                cache.FindOrInsert({ .Id = id }, item, held) == ECacheResultStatus::Inserted);
            UNIT_ASSERT(cache.MakeReady(item, MakeCollection(id)));
            UNIT_ASSERT(cache.Find(id, held) == ECacheResultStatus::Hit);
            if (state != EState::Sticky) {
                UNIT_ASSERT(cache.DetachCollection(item));
            }
            if (state == EState::Hot || state == EState::Cold) {
                held.Drop();
                UNIT_ASSERT(cache.Find(id, held) == ECacheResultStatus::Hit);
            }
            if (state == EState::Cold) {
                auto cacheOp = cache.BeginOperation();
                UNIT_ASSERT(cacheOp.Eviction().EvictFromHot(item.Index()));
            } else if (state == EState::Tombstone) {
                auto cacheOp = cache.BeginOperation();
                auto expected = TCacheTestAccess::HandleState(cache, item.Index());
                TOperationItemRef<TTestTraits> owner(cacheOp);
                UNIT_ASSERT(cacheOp.TryBeginErase(item.CacheItem(), expected, owner.Get()));
                cacheOp.FinishErase(item.CacheItem(), TCacheKey::Collection(id));
            }

            struct TContext {
                bool Cloning = false;
                ui32 Attempts = 0;
            } context;

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint point, TCacheItem) noexcept {
                    auto& context = *static_cast<TContext*>(ptr);
                    if (point == ECacheHookPoint::BeforeCollectionRefClone && context.Cloning) {
                        Y_ABORT_UNLESS(!SpaceHazardIsActive(
                            CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                        ++context.Attempts;
                    }
                },
            };
            TCacheHookGuard guard(cache, hooks);
            const auto before = TCacheTestAccess::HandleState(cache, item.Index());
            const TCollection* identity = held.Get();
            context.Cloning = true;
            auto clone = held.Acquire();
            context.Cloning = false;
            UNIT_ASSERT(context.Attempts >= 1);
            UNIT_ASSERT(clone.CacheItem() == item && clone.Get() == identity);
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(cache, item.Index()) == before.IncrementRefs());
            held.Drop();
            UNIT_ASSERT(clone->Id() == id);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 1);
        }
    }

    Y_UNIT_TEST(OwnedCollectionRefCloneRetriesWithoutHazardAndPreservesShrinkWaiter) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(111, 112, 170);
        TCollectionCacheItem item;
        TTestCacheCollectionRef held;
        UNIT_ASSERT(cache.FindOrInsert({ .Id = id }, item, held) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(cache.MakeReady(item, MakeCollection(id)));
        UNIT_ASSERT(cache.Find(id, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, item.CacheItem()));
        cache.ArmResourceWait();

        struct TContext {
            TTestCacheCollectionRef& Held;
            TTestCacheCollectionRef Other;
            bool Cloning = false;
            ui32 Attempts = 0;
            ui32 Notifications = 0;
        } context{ held, {} };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem) noexcept {
                auto& context = *static_cast<TContext*>(ptr);
                if (point == ECacheHookPoint::BeforeCollectionRefClone
                    && context.Cloning)
                {
                    Y_ABORT_UNLESS(!SpaceHazardIsActive(
                        CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                    if (++context.Attempts == 1) {
                        context.Other = context.Held.Acquire();
                    }
                } else if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++context.Notifications;
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        context.Cloning = true;
        auto clone = held.Acquire();
        context.Cloning = false;
        UNIT_ASSERT(context.Attempts >= 3);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 3);
        held.Drop();
        context.Other.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Notifications, 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, item.Index()).HasShrinkWaiter());
        clone.Drop();
        UNIT_ASSERT_VALUES_EQUAL(context.Notifications, 1);
        UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, item.Index()).HasShrinkWaiter());
        cache.DisarmResourceWait();
    }

    Y_UNIT_TEST(HotPageRefReleaseAllowsPhysicalShrinkInsideNotification) {
        TFixture fixture(11, 2);
        auto& cache = *fixture.Cache;
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(10, 4096, 0, 2, target));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 162), ECacheMode::Regular);
        TVector<TCollectionCacheItem> candidates;
        Y_DEFER {
            for (auto item : candidates) {
                TCacheTestAccess::DiscardCandidate(cache, item);
            }
        };
        for (ui64 index = 3; index < target.HandleCount(); ++index) {
            const auto item =
                AllocateCollection(cache, TCacheKey::Collection(TLogoBlobID(111, 113, index)));
            UNIT_ASSERT_VALUES_EQUAL(item.Index(), index);
            candidates.push_back(item);
        }
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
        UNIT_ASSERT_VALUES_EQUAL(page.Index(), target.HandleCount());
        UNIT_ASSERT(ui64(page.Index()) * sizeof(THandle) >= 64_KB);
        for (auto item : candidates) {
            TCacheTestAccess::DiscardCandidate(cache, item);
        }
        candidates.clear();

        struct TContext {
            TTestCache& Cache;
            const TCacheCapacityConfig& Target;
            bool Entered = false;
            bool Shrunk = false;
        } context{ cache, target };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::ResourcesAvailable
                    || std::exchange(ctx.Entered, true))
                {
                    return;
                }
                Y_ABORT_UNLESS(!SpaceHazardIsActive(
                    CurrentThreadHazard().State.load(std::memory_order_relaxed)));
                Y_ABORT_UNLESS(ctx.Cache.UpdateCurrentLimit(ctx.Target.Limit));
                Y_ABORT_UNLESS(ctx.Cache.UpdateHardLimit(ctx.Target.Limit));
                for (ui32 step = 0;
                     step < 50000 && ctx.Cache.NeedsCapacityMaintenance(); ++step)
                {
                    ctx.Cache.RunMaintenance();
                }
                Y_ABORT_UNLESS(!ctx.Cache.NeedsCapacityMaintenance());
                auto op = ctx.Cache.BeginOperation();
                ctx.Shrunk = op.SpaceOperation().View().HandlesBytes == 64_KB;
            },
        };
        TCacheHookGuard guard(cache, hooks);
        cache.ArmResourceWait();
        UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(cache, page.CacheItem()));
        held.Drop();
        UNIT_ASSERT(context.Entered && context.Shrunk);
        cache.DisarmResourceWait();
        UNIT_ASSERT_VALUES_EQUAL(cache.StaticBytes(), target.StaticBytes);
        UNIT_ASSERT(
            FindPage(cache, TCacheKey::Page(collection, 1)).Status == ECacheResultStatus::Miss);
    }

    Y_UNIT_TEST(CollectionPublicationKeepsFoundationStickyDefault) {
        TFixture fixture;
        const TLogoBlobID id(111, 112, 150);
        TCollectionCacheItem collection;
        TTestCacheCollectionRef published;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert(TCollectionLocation{ .Id = id }, collection, published)
            == ECacheResultStatus::Inserted);
        auto value = MakeCollection(id);
        UNIT_ASSERT(value->GetCacheMode() == ECacheMode::Sticky);
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, std::move(value)));
        UNIT_ASSERT(fixture.Cache->Find(id, published) == ECacheResultStatus::Hit);
        UNIT_ASSERT(published->GetCacheMode() == ECacheMode::Sticky);
    }

    Y_UNIT_TEST(ColdTicketCannotReviveAfterPhysicalShrinkAndRegrowth) {
        TFixture fixture(10, 2);
        auto& cache = *fixture.Cache;
        TCacheCapacityConfig small;
        UNIT_ASSERT(TryCalculateCacheFootprint(9, 4096, 0, 2, small));
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(4 * (64 + TSharedData::OverheadSize)));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(111, 112, 152), ECacheMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(collection.Index(), 2);
        TVector<TCollectionCacheItem> candidates;
        Y_DEFER {
            for (auto item : candidates) {
                TCacheTestAccess::DiscardCandidate(cache, item);
            }
        };
        for (ui64 index = 3; index < small.HandleCount(); ++index) {
            const auto item =
                AllocateCollection(cache, TCacheKey::Collection(TLogoBlobID(111, 113, index)));
            UNIT_ASSERT_VALUES_EQUAL(item.Index(), index);
            candidates.push_back(item);
        }
        TTestCachePageRef oldOwner;
        const auto old = InsertOwnedSizedPage(cache, collection, 1, 64, 'a', oldOwner);
        UNIT_ASSERT_VALUES_EQUAL(old.Index(), small.HandleCount());
        oldOwner.Drop();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, old));
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, old.Index()).IsCold());
        const auto oldTicket = MakeColdItem(cache, old.Index());
        const auto firstColdWord = [&] {
            auto operation = cache.BeginOperation();
            return operation.SpaceOperation()
                .View()
                .Tiers[ECacheTier::Regular]
                .ColdStorage.Slots[0]
                .load();
        };
        UNIT_ASSERT_VALUES_EQUAL(firstColdWord(), oldTicket.Raw());
        const auto resize = [&](const TCacheCapacityConfig& target) {
            if (cache.CurrentLimit() > target.Limit) {
                UNIT_ASSERT(cache.UpdateCurrentLimit(target.Limit));
            }
            UNIT_ASSERT(cache.UpdateHardLimit(target.Limit));
            for (ui32 step = 0; step < 10000 && cache.NeedsCapacityMaintenance(); ++step) {
                cache.RunMaintenance();
            }
            UNIT_ASSERT(!cache.NeedsCapacityMaintenance());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleCount(cache), target.HandleCount());
        };
        resize(small);
        UNIT_ASSERT_VALUES_EQUAL(cache.StaticBytes(), small.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(firstColdWord(), 0);
        TCacheTestAccess::DiscardCandidate(cache, candidates.front());
        candidates.erase(candidates.begin());
        TTestCachePageRef olderOwner;
        const auto older = InsertOwnedSizedPage(cache, collection, 2, 64, 'b', olderOwner);
        UNIT_ASSERT(older.Index() < small.HandleCount());
        olderOwner.Drop();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, older));
        resize(fixture.Capacity);
        UNIT_ASSERT_VALUES_EQUAL(cache.StaticBytes(), fixture.Capacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(firstColdWord(), 0);
        TTestCachePageRef newOwner;
        const auto newer = InsertOwnedSizedPage(cache, collection, 3, 64, 'c', newOwner);
        UNIT_ASSERT_VALUES_EQUAL(newer.Index(), old.Index());
        newOwner.Drop();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, newer));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeColdItem(cache, newer.Index()).ColdVersion(), oldTicket.ColdVersion());
        UNIT_ASSERT(cache.ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, older.Index()).IsFree());
        auto found = FindPage(cache, TCacheKey::Page(collection, 3));
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(found.Ref.data()[0], 'c');
        UNIT_ASSERT_VALUES_EQUAL(newer.Version(), old.Version());
    }

    struct TPageAttachmentFixture : TFixture {
        TPageAttachmentFixture()
            : TFixture(6, 3)
        {
            const TLogoBlobID id(111, 112, 153);
            UNIT_ASSERT(
                Cache->FindOrInsert({ .Id = id }, Item, Owner) == ECacheResultStatus::Inserted);
            UNIT_ASSERT(Cache->MakeReady(Item, MakeCollection(id), Owner));
            UNIT_ASSERT(Cache->SetCollectionPagesCacheMode(Item, ECacheMode::Regular));
        }

        TCollectionCacheItem Item;
        TTestCacheCollectionRef Owner;
    };

    Y_UNIT_TEST(PageCompletionPublishesCollectionBytesOnce) {
        for (auto mode : { ECacheMode::Regular, ECacheMode::Sticky, ECacheMode::TryKeepInMemory }) {
            TPageAttachmentFixture fixture;
            auto& cache = *fixture.Cache;
            UNIT_ASSERT(cache.SetCollectionPagesCacheMode(fixture.Item, mode));
            ui32 publications = 0;
            TTestTraits hooks{
                &publications,
                [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                    if (point == ECacheHookPoint::BeforeInMemoryEligibleBytesPublished) {
                        ++*static_cast<ui32*>(context);
                    }
                },
            };
            TTestCachePageRef held;
            TCacheHookGuard guard(cache, hooks);
            const auto page = InsertOwnedSizedPage(cache, fixture.Item, 0, 64, 'p', held);
            UNIT_ASSERT_VALUES_EQUAL(publications, mode == ECacheMode::TryKeepInMemory ? 1 : 0);
            const auto* owner = TCacheTestAccess::CollectionValue(cache, fixture.Item.Index());
            const ui64 bytes = held.size() + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), bytes);
            if (mode == ECacheMode::Sticky) {
                UNIT_ASSERT(cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::Regular));
            }
            publications = 0;
            // Keep admission without an in-memory budget already leaves the page cold.
            if (mode != ECacheMode::TryKeepInMemory) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            }
            UNIT_ASSERT(TCacheTestAccess::RetirePageResult(cache, page));
            UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(publications, mode == ECacheMode::TryKeepInMemory ? 1 : 0);
            if (mode == ECacheMode::Sticky) {
                UNIT_ASSERT(
                    cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::TryKeepInMemory));
            }
            UNIT_ASSERT_VALUES_EQUAL(
                cache.InMemoryEligibleResidentBytes(), mode == ECacheMode::Regular ? 0 : bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryEligibleReadyBytes(), 0);
            publications = 0;
            held.Drop();
            UNIT_ASSERT_VALUES_EQUAL(publications, mode == ECacheMode::Regular ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryEligibleResidentBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), 0);
        }
    }

    Y_UNIT_TEST(PageSetOwnsOneCollectionAttachment) {
        for (bool keepOwner : { false, true }) {
            TPageAttachmentFixture fixture;
            auto& cache = *fixture.Cache;
            const auto check = [&](ui64 pages, bool attachment, ui32 refs) {
                const auto state = TCacheTestAccess::HandleState(cache, fixture.Item.Index());
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::PageReferences(cache, fixture.Item), pages);
                UNIT_ASSERT_VALUES_EQUAL(state.HasPageAttachment(), attachment);
                UNIT_ASSERT_VALUES_EQUAL(state.Refs(), refs);
            };
            check(0, false, 1);
            std::array<TPageCacheItem, 2> items;
            for (ui32 index = 0; index < items.size(); ++index) {
                TTestCachePageRef page;
                items[index] = InsertOwnedSizedPage(cache, fixture.Item, index, 64, 'p', page);
                page.Drop();
                check(index + 1, true, 1);
            }
            UNIT_ASSERT(cache.DetachCollection(fixture.Item));
            UNIT_ASSERT(!cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::Sticky));
            UNIT_ASSERT(
                !cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::TryKeepInMemory));
            if (!keepOwner) {
                fixture.Owner.Drop();
            }
            for (ui32 index = 0; index < items.size(); ++index) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, items[index]));
                UNIT_ASSERT(
                    TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, items[index].Index())));
                const ui64 remaining = items.size() - index - 1;
                check(remaining, remaining != 0, keepOwner);
            }
            if (keepOwner) {
                UNIT_ASSERT(TCacheTestAccess::HandleState(cache, fixture.Item.Index()).IsSticky());
            }
            fixture.Owner.Drop();
            check(0, false, 0);
            UNIT_ASSERT(TCacheTestAccess::HandleState(cache, fixture.Item.Index()).IsHot());
        }
    }

    Y_UNIT_TEST(RetiredPageRetainsItsVirtualCollectionAttachment) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        TTestCachePageRef owner;
        const auto page = InsertOwnedSizedPage(cache, fixture.Item, 0, 64, 'p', owner);
        UNIT_ASSERT(cache.DetachCollection(fixture.Item));
        fixture.Owner.Drop();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsTombstone());
        const auto state = TCacheTestAccess::HandleState(cache, fixture.Item.Index());
        UNIT_ASSERT(state.IsSticky() && state.HasPageAttachment());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 1);
        UNIT_ASSERT_VALUES_EQUAL(owner.data()[0], 'p');
        UNIT_ASSERT_VALUES_EQUAL(owner.size(), 64);
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, fixture.Item.Index()).IsHot());
    }

    Y_UNIT_TEST(NewPageRestoresAttachmentDuringLastPageDestruction) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        TTestCachePageRef oldOwner;
        const auto oldPage = InsertOwnedSizedPage(cache, fixture.Item, 0, 64, 'o', oldOwner);
        oldOwner.Drop();

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Item;
            TTestCachePageRef NewOwner{};
            bool Inserted = false;
        } context{ cache, fixture.Item };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point == ECacheHookPoint::AfterPageAttachmentWithdrawn
                    && item == ctx.Item.CacheItem()
                    && !ctx.Inserted)
                {
                    ctx.Inserted = true;
                    InsertOwnedSizedPage(
                        ctx.Cache, ctx.Item, 1, 64, 'n', ctx.NewOwner);
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, oldPage));
        UNIT_ASSERT(TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, oldPage.Index())));
        UNIT_ASSERT(context.Inserted);
        const auto state = TCacheTestAccess::HandleState(cache, fixture.Item.Index());
        UNIT_ASSERT(state.HasPageAttachment());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 1);
        UNIT_ASSERT_VALUES_EQUAL(context.NewOwner.data()[0], 'n');
    }

    Y_UNIT_TEST(PageOnlyCollectionShrinkWakeIsOneShot) {
        for (bool releaseBeforeArm : { false, true }) {
            TPageAttachmentFixture fixture;
            auto& cache = *fixture.Cache;
            TTestCachePageRef page;
            InsertOwnedSizedPage(cache, fixture.Item, 0, 64, 'p', page);

            struct TContext {
                TTestCacheCollectionRef& Owner;
                bool ReleaseBeforeArm;
                ui32 Notifications = 0;
            } context{ fixture.Owner, releaseBeforeArm };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint point, TCacheItem) noexcept {
                    auto& ctx = *static_cast<TContext*>(ptr);
                    if (point == ECacheHookPoint::BeforeCollectionShrinkWait
                        && ctx.ReleaseBeforeArm)
                    {
                        ctx.Owner.Drop();
                    } else if (point == ECacheHookPoint::ResourcesAvailable) {
                        ++ctx.Notifications;
                    }
                },
            };
            TCacheHookGuard guard(cache, hooks);
            cache.ArmResourceWait();
            Y_DEFER {
                cache.DisarmResourceWait();
            };
            {
                auto op = cache.BeginOperation();
                UNIT_ASSERT(
                    op.ReclaimShrinkHandle(fixture.Item.Index())
                    == (releaseBeforeArm ? EShrinkCutStatus::Progress : EShrinkCutStatus::Blocked));
            }
            if (!releaseBeforeArm) {
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(cache, fixture.Item.Index()).HasShrinkWaiter());
                fixture.Owner.Drop();
            }
            UNIT_ASSERT_VALUES_EQUAL(context.Notifications, releaseBeforeArm ? 0 : 1);
            UNIT_ASSERT(
                !TCacheTestAccess::HandleState(cache, fixture.Item.Index()).HasShrinkWaiter());
            const auto generation = cache.AdmissionGeneration();
            cache.ArmResourceWait();
            for (ui32 probe = 0; probe < 3; ++probe) {
                auto op = cache.BeginOperation();
                TOperationItemRef<TTestTraits> ref(
                    op, op.TryAcquireStructural(fixture.Item.CacheItem()));
                UNIT_ASSERT(ref);
            }
            UNIT_ASSERT_VALUES_EQUAL(cache.AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(context.Notifications, releaseBeforeArm ? 0 : 1);
        }
    }

    Y_UNIT_TEST(InFlightPagesRetainMetadataAfterCollectionErase) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        UNIT_ASSERT(cache.DetachCollection(fixture.Item));
        auto* collection = fixture.Owner.Get();
        const auto id = collection->Id();
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeCollectionEraseClaim, fixture.Item.CacheItem());
        gate.Slots[1].Arm(ECacheHookPoint::BeforePageAttachmentPublished, fixture.Item.CacheItem());
        TCacheHookGuard guard(cache, gate.Hooks);
        bool erased = false;
        TGateThread eraser(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            erased = cache.EraseCollection(fixture.Item);
        });
        gate.Slots[0].Wait();
        TGateThread adder(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, 1);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            // The existing owner was acquired before erasure; this is an in-flight admission
            TCacheTestAccess::AddPageReference(cache, *collection);
        });
        gate.Slots[1].Wait();
        // A nonfirst admission can finish while the first is paused before installing the hold
        TCacheTestAccess::AddPageReference(cache, *collection);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 2);
        gate.Slots[0].Release();
        eraser.Join();
        UNIT_ASSERT(erased);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, fixture.Item.Index()).IsTombstone());
        TTestCacheCollectionRef fresh;
        UNIT_ASSERT(cache.Find(id, fresh) == ECacheResultStatus::Miss);
        gate.Slots[1].Release();
        adder.Join();
        fixture.Owner.Drop();
        const auto state = TCacheTestAccess::HandleState(cache, fixture.Item.Index());
        UNIT_ASSERT(state.IsTombstone() && state.HasPageAttachment());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(collection->Id(), id);
        TCacheTestAccess::DropPageReference(cache, *collection);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 1);
        TCacheTestAccess::DropPageReference(cache, *collection);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, fixture.Item.Index()).IsFree());
    }

    Y_UNIT_TEST(CollectionLastReleaseTracksDetachEpoch) {
        for (bool detachAndReattach : { false, true }) {
            TFixture fixture;
            const TLogoBlobID id(111, 112, 151);
            TCollectionCacheItem item;
            TTestCacheCollectionRef owner;
            UNIT_ASSERT(
                fixture.Cache->FindOrInsert({ .Id = id }, item, owner)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id), owner));
            owner->EnsureActorState();

            struct TObservation {
                TTestCache* Cache;
                TCollection* Collection;
                TLogoBlobID Id;
                TCollectionCacheItem Item;
                bool DetachAndReattach;
                bool Changed = false;
                bool RestoredState = false;
                ui32 Notifications = 0;
            } observation{ fixture.Cache.Get(), owner.Get(), id, item, detachAndReattach };

            TTestTraits hooks{
                &observation,
                [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                    auto& state = *static_cast<TObservation*>(context);
                    if (item != state.Item.CacheItem()) {
                        return;
                    }
                    if (point == ECacheHookPoint::CollectionReleased) {
                        ++state.Notifications;
                    } else if (
                        point == ECacheHookPoint::BeforeLastCollectionRefRelease
                        && state.DetachAndReattach
                        && !state.Changed)
                    {
                        state.Changed = true;
                        const auto before =
                            TCacheTestAccess::HandleState(*state.Cache, item.Index());
                        state.Collection->ResetActorState();
                        Y_ABORT_UNLESS(state.Cache->DetachCollection(state.Item));
                        TTestCacheCollectionRef joined;
                        Y_ABORT_UNLESS(
                            state.Cache->FindCollection(state.Id, joined)
                            == ECacheCollectionLookupStatus::Hit);
                        joined.Drop();
                        state.RestoredState =
                            TCacheTestAccess::HandleState(*state.Cache, item.Index()).Raw()
                            == before.Raw();
                    }
                },
            };
            TCacheHookGuard guard(*fixture.Cache, hooks);
            owner.Drop();
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, detachAndReattach ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(observation.Changed, detachAndReattach);
            UNIT_ASSERT_VALUES_EQUAL(observation.RestoredState, detachAndReattach);

            TTestCacheCollectionRef cleanup;
            UNIT_ASSERT(fixture.Cache->Find(id, cleanup) == ECacheResultStatus::Hit);
            cleanup->ResetActorState();
            UNIT_ASSERT(fixture.Cache->TryDetachReleasedCollection(cleanup));
            cleanup.Drop();
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, detachAndReattach ? 1 : 0);
        }
    }

    TCacheKey ReviewKeyForBucket(
        TCollectionCacheItem collection, ui32 mask, ui32 bucket, ui64 startOffset,
        const TCacheKey* after = nullptr)
    {
        for (ui64 offset = startOffset; offset - startOffset < (1u << 20); ++offset) {
            const auto key = TCacheKey::Page(collection, offset);
            if ((key.Hash() & mask) == bucket && (!after || CompareCacheKeys(*after, key) < 0)) {
                return key;
            }
        }
        UNIT_FAIL("Could not construct the review test's bucket key");
        Y_UNREACHABLE();
    }

    enum class EReusedPredecessorReader {
        Lookup,
        Erase,
        SplitBoundary,
    };

    void CheckReusedPredecessorSnapshot(EReusedPredecessorReader reader) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID sourceId(142, 1, 1);
        const TLogoBlobID targetId(142, 2, 1);
        const auto sourceCollection =
            CreateModeCollection(cache, fixture.Registry, sourceId, ECacheMode::Regular);
        const auto targetCollection =
            CreateModeCollection(cache, fixture.Registry, targetId, ECacheMode::Regular);
        auto sourceMetadata =
            TCacheTestAccess::AcquireStructural(cache, sourceCollection.CacheItem());
        auto targetMetadata =
            TCacheTestAccess::AcquireStructural(cache, targetCollection.CacheItem());
        UNIT_ASSERT(sourceMetadata && targetMetadata);

        const ui32 bucketCount = static_cast<ui32>(CurrentBucketCount(*fixture.Space));
        const ui32 mask = bucketCount - 1;
        ui32 bucket = 0;
        while (bucket == (HashCollectionKey(sourceId) & mask)
               || bucket == (HashCollectionKey(targetId) & mask))
        {
            ++bucket;
        }
        // A is a prefix and B a suffix, so the same pair exercises ordered lookup and split discovery
        const auto sourceKey =
            ReviewKeyForBucket(sourceCollection, (bucketCount << 1) - 1, bucket, 1000);
        const auto targetKey = ReviewKeyForBucket(
            targetCollection, (bucketCount << 1) - 1, bucket | bucketCount, 2000, &sourceKey);
        const auto replacementKey =
            ReviewKeyForBucket(sourceCollection, mask, bucket ^ 1, 3000, &targetKey);
        const auto source = InsertReadyPage(cache, sourceKey);
        const auto target = InsertReadyPage(cache, targetKey);
        auto sourceOwner = TCacheTestAccess::AcquireStructural(cache, source.CacheItem());
        auto targetOwner = TCacheTestAccess::AcquireStructural(cache, target.CacheItem());
        UNIT_ASSERT(sourceOwner && targetOwner);
        UNIT_ASSERT(TCacheTestAccess::BucketHead(cache, bucket) == source.CacheItem());

        TVector<TPageCacheItem> candidates;
        TPageCacheItem replacement;
        Y_DEFER {
            if (replacement) {
                TCacheTestAccess::DiscardCandidate(cache, replacement);
            }
            for (const auto candidate : candidates) {
                TCacheTestAccess::DiscardCandidate(cache, candidate);
            }
        };
        for (ui64 offset = 10000; candidates.size() < fixture.Capacity.HandleCount(); ++offset) {
            const auto candidate =
                AllocatePage(cache, TCacheKey::Page(sourceCollection, offset), 16);
            if (!candidate) {
                break;
            }
            candidates.push_back(candidate);
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), 0);

        TCacheGate gate;
        TCacheHookGuard hookGuard(cache, gate.Hooks);
        gate.Slots[0].Arm(ECacheHookPoint::BeforeTableItemValidation, source.CacheItem());
        TPageResult lookup;
        EResizeStep boundary = EResizeStep::Complete;
        TCacheItem firstSuffix;
        TGateThread pausedReader(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            if (reader == EReusedPredecessorReader::Lookup) {
                lookup = FindPage(cache, targetKey);
            } else if (reader == EReusedPredecessorReader::SplitBoundary) {
                boundary =
                    TCacheTestAccess::FindSplitBoundary(cache, bucket, bucketCount, firstSuffix);
            } else {
                auto operation = cache.BeginOperation();
                TOperationItemRef<TTestTraits> owner(
                    operation.SpaceOperation(), std::move(targetOwner));
                auto state = THandleState::FromRaw(
                    operation.Handles()[target.Index()].State.load(std::memory_order_acquire));
                Y_ABORT_UNLESS(operation.TryBeginErase(owner.Get(), state));
                operation.FinishErase(owner.CacheItem(), targetKey);
                owner.Drop();
            }
        });
        gate.Slots[0].Wait();

        auto checkReleased = [&](TPageCacheItem page, ui32 worker) {
            const auto state = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT_VALUES_EQUAL(state.Version(), AdvanceItemVersion(page.Version()));
            UNIT_ASSERT(!state.Refs() && !state.HasPageAttachment());
            if (state.IsBegin()) {
                const auto spare = TCacheItem::FromRaw(TCacheTestAccess::SpareItem(cache, worker));
                UNIT_ASSERT_VALUES_EQUAL(spare.Index(), page.Index());
                UNIT_ASSERT(spare.Matches(state));
            } else {
                UNIT_ASSERT(state.IsFree());
            }
        };
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(cache, source));
        sourceOwner.Drop();
        checkReleased(source, TCacheTestAccess::HazardCount(cache) - 1);
        UNIT_ASSERT(TCacheTestAccess::BucketHead(cache, bucket) == target.CacheItem());
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), 1);
        replacement = AllocatePage(cache, replacementKey, 16);
        UNIT_ASSERT(replacement);
        UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), source.Index());
        UNIT_ASSERT_VALUES_UNEQUAL(replacement.Version(), source.Version());
        // The replacement stays unpublished while the reader validates its old predecessor snapshot
        gate.Slots[0].Release();
        pausedReader.Join();

        if (reader == EReusedPredecessorReader::Erase) {
            checkReleased(target, 0);
            UNIT_ASSERT(TCacheTestAccess::BucketHead(cache, bucket).IsNull());
            UNIT_ASSERT(FindPage(cache, targetKey).Status == ECacheResultStatus::Miss);
        } else {
            if (reader == EReusedPredecessorReader::Lookup) {
                UNIT_ASSERT(lookup.Status == ECacheResultStatus::Hit);
                UNIT_ASSERT(lookup.Ref.CacheItem() == target);
            } else {
                UNIT_ASSERT(boundary == EResizeStep::Retry);
                UNIT_ASSERT(
                    TCacheTestAccess::FindSplitBoundary(cache, bucket, bucketCount, firstSuffix)
                    == EResizeStep::Complete);
                UNIT_ASSERT(firstSuffix == target.CacheItem());
            }
            AssertPageHit(cache, targetKey, target);
        }
    }

    Y_UNIT_TEST(ReviewR42LookupRetriesReusedPredecessorSnapshot) {
        CheckReusedPredecessorSnapshot(EReusedPredecessorReader::Lookup);
    }

    Y_UNIT_TEST(ReviewR42EraseUnlinksTargetAfterPredecessorReuse) {
        CheckReusedPredecessorSnapshot(EReusedPredecessorReader::Erase);
    }

    Y_UNIT_TEST(ReviewR42SplitBoundaryRejectsReusedPredecessorSnapshot) {
        CheckReusedPredecessorSnapshot(EReusedPredecessorReader::SplitBoundary);
    }

    void InsertRetriesCompletingFetch(bool ready) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(83, 84);
        const ui32 bucketMask = static_cast<ui32>(CurrentBucketCount(*fixture.Space) - 1);
        const auto sourceKey = ReviewKeyForBucket(collection, bucketMask, 0, 1000);
        const auto successorKey =
            ReviewKeyForBucket(collection, bucketMask, 0, sourceKey.Word(1) + 1, &sourceKey);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> readyCount = 0;
        std::atomic<ui64> completedItem = 0;
        TIntrusivePtr<TPageFetchWaiter> waiter =
            new TTestPageFetchWaiter(completed, readyCount, completedItem);
        TTestCachePageRef sourceHit;
        TTestPageFetch fetch;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(sourceKey.Word(1)), EStickyState::None,
                waiter, sourceHit, fetch)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem source = fetch.CacheItem();

        struct TCompletionGate {
            TCacheGate Gate;
            TCacheItem Source;
            std::atomic<ui32> Attempts = 0;
            std::atomic<bool> Retried = false;

            static void Invoke(void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& self = *static_cast<TCompletionGate*>(context);
                if (item != self.Source) {
                    return;
                }
                if (point == ECacheHookPoint::AfterFetchCompletingClaim) {
                    self.Gate.Slots[0].TryInvoke(point, item);
                } else if (point == ECacheHookPoint::BeforeInsertOwnerAcquire) {
                    if (self.Attempts.fetch_add(1, std::memory_order_relaxed) == 1) {
                        self.Retried.store(true, std::memory_order_relaxed);
                        self.Gate.Slots[1].Block();
                    }
                } else if (point == ECacheHookPoint::AfterInsertPositionFound) {
                    self.Gate.Slots[1].Block();
                }
            }
        } completionGate;

        completionGate.Source = source.CacheItem();
        auto& gate = completionGate.Gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterFetchCompletingClaim, source.CacheItem());
        gate.Slots[1].Arm(ECacheHookPoint::AfterInsertPositionFound, source.CacheItem());
        TTestTraits hooks{ &completionGate, &TCompletionGate::Invoke };
        TCacheHookGuard hookGuard(*fixture.Cache, hooks);
        auto cache = fixture.Cache;
        bool finished = false;
        TGateThread finisher(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            finished =
                ready ? MakeFetchReady(fetch, MakePageData(source.Index())) : FailFetch(fetch);
        });
        gate.Slots[0].Wait();

        ECacheResultStatus insertStatus = ECacheResultStatus::Miss;
        TPageCacheItem successor;
        TTestCachePageRef successorHit;
        TGateThread inserter(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*cache, 1);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            insertStatus = FindOrInsertPage(
                *cache, collection, MakePageLocation(successorKey.Word(1)), EStickyState::None,
                successor, successorHit);
        });
        gate.Slots[1].Wait();

        // A completing predecessor must be retried without taking another structural reference
        UNIT_ASSERT(completionGate.Retried.load(std::memory_order_relaxed));
        const THandleState completing = TCacheTestAccess::HandleState(*cache, source.Index());
        UNIT_ASSERT(completing.IsCompleting());
        UNIT_ASSERT_VALUES_EQUAL(completing.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 0);

        gate.Slots[0].Release();
        finisher.Join();
        UNIT_ASSERT(finished);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 1);
        UNIT_ASSERT_VALUES_EQUAL(readyCount.load(std::memory_order_relaxed), ready ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(
            completedItem.load(std::memory_order_relaxed), source.CacheItem().Raw());

        gate.Slots[1].Release();
        inserter.Join();
        UNIT_ASSERT(insertStatus == ECacheResultStatus::Inserted);
        UNIT_ASSERT(successor);
        UNIT_ASSERT(!successorHit);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*cache, successor, MakePageData(successor.Index())));
        AssertPageHit(*cache, successorKey, successor);
        if (ready) {
            AssertPageHit(*cache, sourceKey, source);
        } else {
            UNIT_ASSERT(FindPage(*cache, sourceKey).Status == ECacheResultStatus::Miss);
        }
        UNIT_ASSERT_VALUES_EQUAL(cache->ReservedBytes(), 0);
    }

    TVector<TTestCachePageRef> HoldReviewFillers(
        TFixture & fixture, ui32 excludedMask, ui32 excludedBucket)
    {
        TVector<TTestCachePageRef> held;
        const auto collection = MakeCollectionCacheItem(100, 50000);
        for (ui64 offset = 0; AvailableFreeHandles(*fixture.Cache) != 0; ++offset) {
            UNIT_ASSERT(offset < (1u << 20));
            const auto key = TCacheKey::Page(collection, offset);
            if ((key.Hash() & excludedMask) == excludedBucket) {
                continue;
            }
            InsertReadyPage(*fixture.Cache, key);
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            held.push_back(std::move(found.Ref));
        }
        return held;
    }

    void AssertReviewTerminal(TTestCache & cache, TCacheItem owner, const char* finding) {
        const auto terminal =
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(cache, owner.Index()));
        UNIT_ASSERT(terminal.IsNull());
        // Check before Find: the broken terminal would make a miss lookup retry forever.
        UNIT_ASSERT_C(
            TCacheTestAccess::ValidateTerminalOwner(cache, owner, terminal),
            TStringBuilder()
                << finding
                << ": terminal version " << terminal.Version()
                << " differs from owner version " << owner.Version());
    }

    void ReviewEmptyMarkerAfterReuse(bool grow) {
        TFixture fixture(6, 8, grow ? 7 : 6);
        TTransition growth;
        if (grow) {
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(
                    *fixture.Cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, grow ? 7 : 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        if (!grow) {
            UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
        }
        UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
        const auto reused = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        UNIT_ASSERT(reused.IsFree());
        UNIT_ASSERT(reused.Version() != 0);
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        const auto markerState = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        const auto marker = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);
        AssertReviewTerminal(*fixture.Cache, marker, "R1");
        const auto resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        const auto missing = ReviewKeyForBucket(
            MakeCollectionCacheItem(101, 50001), (resize.SplitBit() << 1) - 1,
            resize.Cursor() | resize.SplitBit(), 10000);
        UNIT_ASSERT(FindPage(*fixture.Cache, missing).Status == ECacheResultStatus::Miss);
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        if (grow) {
            CommitTransition(*fixture.Cache, growth);
        }
    }

    Y_UNIT_TEST(ReviewR1GrowthEmptyMarkerTerminal) {
        ReviewEmptyMarkerAfterReuse(true);
    }

    Y_UNIT_TEST(ReviewR1ShrinkEmptyMarkerTerminal) {
        ReviewEmptyMarkerAfterReuse(false);
    }

    Y_UNIT_TEST(ReviewR2MergePreservesRecycledTailTerminal) {
        TFixture fixture;
        const auto token = MakeCollectionCacheItem(102, 50002);
        const auto key = ReviewKeyForBucket(token, 63, 0, 20000);
        const auto original = InsertReadyPage(*fixture.Cache, key);
        auto originalHold = FindPage(*fixture.Cache, key);
        auto fillers = HoldReviewFillers(fixture, 31, 0);
        originalHold.Ref.Drop();
        if (TCacheTestAccess::HandleState(*fixture.Cache, original.Index()).IsHot()) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, original));
        }
        UNIT_ASSERT(
            TCacheTestAccess::EraseCold(
                *fixture.Cache, MakeColdItem(*fixture.Cache, original.Index())));
        const auto tail = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT_VALUES_EQUAL(tail.Index(), original.Index());
        UNIT_ASSERT(tail.Version() != original.Version());
        UNIT_ASSERT(tail.Version() != 0);
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
        AssertReviewTerminal(*fixture.Cache, tail.CacheItem(), "R2");
        const auto missing = ReviewKeyForBucket(token, 31, 0, 30000, &key);
        UNIT_ASSERT(FindPage(*fixture.Cache, missing).Status == ECacheResultStatus::Miss);
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
    }

    Y_UNIT_TEST(ReviewR3RelocatedTailUsesReplacementVersion) {
        TFixture fixture;
        const auto token = MakeCollectionCacheItem(103, 50003);
        const auto sourceKey = ReviewKeyForBucket(token, 63, 0, 40000);
        const auto spareKey = ReviewKeyForBucket(token, 63, 1, 50000);
        const auto spare = InsertReadyPage(*fixture.Cache, spareKey);
        auto spareHold = FindPage(*fixture.Cache, spareKey);
        const auto source = InsertReadyPage(*fixture.Cache, sourceKey);
        auto sourceHold = FindPage(*fixture.Cache, sourceKey);
        auto fillers = HoldReviewFillers(fixture, 63, 0);
        spareHold.Ref.Drop();
        if (TCacheTestAccess::HandleState(*fixture.Cache, spare.Index()).IsHot()) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, spare));
        }
        UNIT_ASSERT(
            TCacheTestAccess::EraseCold(
                *fixture.Cache, MakeColdItem(*fixture.Cache, spare.Index())));
        UNIT_ASSERT(TCacheTestAccess::RelocatePage(*fixture.Cache, source));
        const auto replacement =
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, source.Index()))
                .WithoutFrozen();
        UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), spare.Index());
        UNIT_ASSERT(replacement.Version() != source.Version());
        AssertReviewTerminal(*fixture.Cache, replacement, "R3");
        const auto missing = ReviewKeyForBucket(token, 63, 0, 60000, &sourceKey);
        UNIT_ASSERT(FindPage(*fixture.Cache, missing).Status == ECacheResultStatus::Miss);
    }

    void ReviewRelocationLosesToDeletion(bool reclaimDuringAllocation) {
        TFixture fixture;
        const TLogoBlobID id(151, 152, 153);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto sourceKey = TCacheKey::Page(collection, 1);
        const auto source = InsertReadyPage(*fixture.Cache, sourceKey);
        auto sourceHold = FindPage(*fixture.Cache, sourceKey);
        TPageCacheItem spare;
        TPageResult spareHold;
        TVector<TTestCachePageRef> fillers;
        if (reclaimDuringAllocation) {
            const auto spareKey = TCacheKey::Page(collection, 2);
            spare = InsertReadyPage(*fixture.Cache, spareKey);
            spareHold = FindPage(*fixture.Cache, spareKey);
            fillers = HoldReviewFillers(fixture, 63, sourceKey.Hash() & 63);
        }
        sourceHold.Ref.Drop();
        if (TCacheTestAccess::HandleState(*fixture.Cache, source.Index()).IsHot()) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, source));
        }
        auto structural = TCacheTestAccess::AcquireStructural(*fixture.Cache, source.CacheItem());
        UNIT_ASSERT(structural);
        if (reclaimDuringAllocation) {
            spareHold.Ref.Drop();
            if (TCacheTestAccess::HandleState(*fixture.Cache, spare.Index()).IsHot()) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, spare));
            }
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        }
        const ui64 freeBefore = AvailableFreeHandles(*fixture.Cache);
        const ui64 residentBefore = fixture.Cache->ResidentBytes();
        const ui32 ownersBefore =
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection);

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Source;
            bool ReclaimDuringAllocation;
            bool Visited = false;
            bool Deleted = false;
        } context{ *fixture.Cache, collection, source, reclaimDuringAllocation };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (ctx.ReclaimDuringAllocation) {
                    if (at == ECacheHookPoint::BeforeReferencedColdTicketReset
                        && item == ctx.Source.CacheItem()
                        && !ctx.Visited)
                    {
                        ctx.Visited = true;
                        ctx.Deleted =
                            TCacheTestAccess::RetirePageResult(ctx.Cache, ctx.Source);
                    }
                } else if (
                    at == ECacheHookPoint::AfterPageCollectionStateChecked
                    && item == ctx.Collection.CacheItem()
                    && !ctx.Visited)
                {
                    ctx.Visited = true;
                    ctx.Deleted =
                        TCacheTestAccess::RetirePageResult(ctx.Cache, ctx.Source);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(!TCacheTestAccess::RelocatePage(*fixture.Cache, source));
        UNIT_ASSERT(context.Deleted);
        const auto state = TCacheTestAccess::HandleState(*fixture.Cache, source.Index());
        UNIT_ASSERT(state.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
        UNIT_ASSERT(FindPage(*fixture.Cache, sourceKey).Status == ECacheResultStatus::Miss);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->ResidentBytes(), residentBefore - (reclaimDuringAllocation ? bytes : 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection),
            ownersBefore - (reclaimDuringAllocation ? 1 : 0));
        UNIT_ASSERT_VALUES_EQUAL(
            AvailableFreeHandles(*fixture.Cache), freeBefore + (reclaimDuringAllocation ? 1 : 0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        structural.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, source.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->ResidentBytes(),
            residentBefore - (reclaimDuringAllocation ? 2 * bytes : bytes));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection),
            ownersBefore - (reclaimDuringAllocation ? 2 : 1));
    }

    Y_UNIT_TEST(ReviewR10DeletionDuringReplacementPreparation) {
        ReviewRelocationLosesToDeletion(false);
    }

    Y_UNIT_TEST(ReviewR10ExplicitDeletionDuringReplacementAllocation) {
        ReviewRelocationLosesToDeletion(true);
    }

    Y_UNIT_TEST(ReviewR10RelocationPreservesConcurrentSuccessorInsertion) {
        TFixture fixture;
        const auto collection = MakeCollectionCacheItem(151, 50051);
        const auto keys = MakeAdjacentKeys(*fixture.Space, collection, 100000);
        const auto source = InsertReadyPage(*fixture.Cache, keys[0]);
        auto sourceHold = FindPage(*fixture.Cache, keys[0]);
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeTableLinkCas, source.CacheItem());
        gate.Slots[1].Arm(ECacheHookPoint::BeforePageReplacementLinkCas, source.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        TPageCacheItem inserted;
        TGateThread insertion(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            inserted = InsertReadyPage(*fixture.Cache, keys[1]);
        });
        gate.Slots[0].Wait();
        bool relocated = false;
        TGateThread relocation(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            relocated = TCacheTestAccess::RelocatePage(*fixture.Cache, source);
        });
        gate.Slots[1].Wait();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, source.Index()).IsReplacing());
        UNIT_ASSERT(
            !TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, source.Index()))
                 .IsFrozen());
        gate.Slots[0].Release();
        insertion.Join();
        UNIT_ASSERT(
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, source.Index()))
            == inserted.CacheItem());
        gate.Slots[1].Release();
        relocation.Join();
        UNIT_ASSERT(relocated);
        auto replacement = FindPage(*fixture.Cache, keys[0]);
        UNIT_ASSERT(replacement.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(replacement.Ref.CacheItem() != source);
        UNIT_ASSERT_VALUES_EQUAL(replacement.Ref.data(), sourceHold.Ref.data());
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertReviewTerminal(*fixture.Cache, inserted.CacheItem(), "R10");
    }

    void ReviewHeldPageWaitsForForwarder(bool querySticky) {
        TFixture fixture;
        const TLogoBlobID id(151, 152, 154);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto key = TCacheKey::Page(collection, 1);
        const auto source = InsertReadyPage(*fixture.Cache, key);
        auto sourceHold = FindPage(*fixture.Cache, key);
        if (querySticky) {
            UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, source));
            UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*fixture.Cache, source, source.Index()));
        }
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforePageReplacementLinkCas, source.CacheItem());
        gate.Slots[1].Arm(ECacheHookPoint::BeforePageReplacementRetry, source.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        bool relocated = false;
        TGateThread relocation(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            relocated = TCacheTestAccess::RelocatePage(*fixture.Cache, source);
        });
        gate.Slots[0].Wait();
        bool acquired = false;
        TTestCachePageRef page;
        TGateThread reader(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            acquired = querySticky ? sourceHold.Ref.IsSticky()
                                   : TCacheTestAccess::AcquirePage(*fixture.Cache, source, page);
        });
        gate.Slots[1].Wait();
        gate.Slots[0].Release();
        relocation.Join();
        gate.Slots[1].Release();
        reader.Join();
        UNIT_ASSERT(relocated);
        UNIT_ASSERT(acquired);
        if (!querySticky) {
            UNIT_ASSERT(page.CacheItem() != source);
            UNIT_ASSERT_VALUES_EQUAL(page.data(), sourceHold.Ref.data());
        }
    }

    Y_UNIT_TEST(ReviewR10AcquirePageWaitsForForwarder) {
        ReviewHeldPageWaitsForForwarder(false);
    }

    Y_UNIT_TEST(ReviewR10StickyQueryWaitsForForwarder) {
        ReviewHeldPageWaitsForForwarder(true);
    }

    void ReviewBatchDetach(ECacheHookPoint point) {
        TFixture fixture;
        const TLogoBlobID id(111, 112, 113);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        struct TContext {
            TFixture& Fixture;
            TCollectionCacheItem Collection;
            ECacheHookPoint Point;
            bool Detached = false;
        } context{ fixture, collection, point };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ctx.Point && item == ctx.Collection.CacheItem() && !ctx.Detached) {
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::CollectionReferences(*ctx.Fixture.Cache, ctx.Collection)
                        == 2);
                    ctx.Detached = true;
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::DetachCollection(
                            *ctx.Fixture.Cache, ctx.Fixture.Registry, ctx.Collection));
                }
            },
        };
        TCacheHookGuard hookGuard(*fixture.Cache, hooks);
        TTestCachePageRequest request(MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>());
        const bool admitted = fixture.Cache->FindOrInsertBatch(collection, { &request, 1 });
        UNIT_ASSERT(context.Detached);
        UNIT_ASSERT(admitted);
        UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            MakeFetchReady(request.Fetch(), MakePageData(request.Fetch().CacheItem().Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(ReviewR4BatchSurvivesDetachAfterPreparation) {
        ReviewBatchDetach(ECacheHookPoint::AfterPageBatchPrepared);
    }

    Y_UNIT_TEST(ReviewR4BatchSurvivesDetachBeforeOwnerIncrement) {
        ReviewBatchDetach(ECacheHookPoint::AfterPageCollectionStateChecked);
    }

    Y_UNIT_TEST(ReviewR4BatchRejectsDetachedCollection) {
        TFixture fixture;
        const TLogoBlobID id(111, 112, 114);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        TTestCachePageRequest request(MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(ReviewR4RejectedBatchReleasesCollectionOwner) {
        TFixture fixture;
        const TLogoBlobID id(111, 112, 115);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        TTestCachePageRequest request(
            MakePageLocation(1, fixture.Cache->HardLimit()), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(ReviewR5CapTrimErasesOrdinaryInMemoryCold) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        ConfigureInMemory(*fixture.Cache, 2 * bytes);
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(121, 122, 125),
            ECacheMode::TryKeepInMemory);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(0));
        for (ui32 step = 0; step < 512 && fixture.Cache->InMemoryOwnedBytes(); ++step) {
            fixture.Cache->RunMaintenance();
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index())
                ->InMemoryEligibleReadyBytes(),
            0);
    }

    Y_UNIT_TEST(ReviewR5DemotionKeepsOriginalPageUntilAccounting) {
        TFixture fixture;
        const TLogoBlobID aId(121, 122, 123);
        const TLogoBlobID bId(124, 125, 126);
        const auto a = AllocateCollection(*fixture.Cache, TCacheKey::Collection(aId));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(*fixture.Cache, fixture.Registry, a, MakeCollection(aId)));
        const auto b = AllocateCollection(*fixture.Cache, TCacheKey::Collection(bId));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(*fixture.Cache, fixture.Registry, b, MakeCollection(bId)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(a, ECacheMode::TryKeepInMemory));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * bytes));
        const auto sourceKey = TCacheKey::Page(a, 1);
        const auto source = InsertReadyPage(*fixture.Cache, sourceKey);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, source));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, source.Index()).IsInMemoryCold());
        auto fillers = HoldReviewFillers(fixture, 63, sourceKey.Hash() & 63);
        const auto token = MakeColdItem(*fixture.Cache, source.Index());
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeColdEraseClaim, token);
        gate.Slots[1].Arm(ECacheHookPoint::AfterPageRetierClaim, source.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool reclaimed = false;
        TGateThread consumer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            reclaimed = TCacheTestAccess::WithSpace(*cache, [&](TSpaceOperation& op) {
                return TCacheTestAccess::ReclaimInMemoryCold(*cache, op);
            });
        });
        gate.Slots[0].Wait();
        bool demoted = false;
        TGateThread demoter(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            demoted = TCacheTestAccess::RetierColdToRegular(*cache, token);
        });
        gate.Slots[1].Wait();
        gate.Slots[0].Release();
        consumer.Join();
        UNIT_ASSERT(!reclaimed);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, source.Index()).IsCold());
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*cache, source));
        const auto state = TCacheTestAccess::HandleState(*cache, source.Index());
        const bool reusedEarly = state.IsFree();
        TPageCacheItem replacement;
        TTestCachePageRef replacementHold;
        ui32 replacementMembership = 0;
        const auto replacementKey = TCacheKey::Page(b, 1);
        if (reusedEarly) {
            replacement = InsertReadyPage(*cache, replacementKey);
            UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), source.Index());
            UNIT_ASSERT(replacement.Version() != source.Version());
            auto found = FindPage(*cache, replacementKey);
            replacementHold = std::move(found.Ref);
            replacementMembership = TCacheTestAccess::ColdVersion(*cache, replacement.Index());
        } else {
            UNIT_ASSERT(state.IsTombstone() && state.Refs() != 0);
        }
        gate.Slots[1].Release();
        demoter.Join();
        UNIT_ASSERT(demoted);
        if (!reusedEarly) {
            replacement = InsertReadyPage(*cache, replacementKey);
            UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), source.Index());
            auto found = FindPage(*cache, replacementKey);
            replacementHold = std::move(found.Ref);
            replacementMembership = TCacheTestAccess::ColdVersion(*cache, replacement.Index());
        }
        UNIT_ASSERT_C(
            TCacheTestAccess::ColdVersion(*cache, replacement.Index()) == replacementMembership,
            "R5: demotion changed the replacement page's membership generation");
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*cache, a.Index())->InMemoryEligibleReadyBytes(), 0);
    }

    Y_UNIT_TEST(ReviewR7LastColdPublicationDoesNotTouchReusedHandle) {
        for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
            TFixture fixture;
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            ConfigureInMemory(*fixture.Cache, 4 * bytes);
            const auto a = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(121, 122, 134),
                tier == ECacheTier::InMemory ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
            const auto b = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(121, 122, 135),
                tier == ECacheTier::InMemory ? ECacheMode::Regular : ECacheMode::TryKeepInMemory);
            const auto sourceKey = TCacheKey::Page(a, 1);
            const auto source = InsertReadyPage(*fixture.Cache, sourceKey);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, source));
            auto held = TCacheTestAccess::AcquireStructural(*fixture.Cache, source.CacheItem());
            UNIT_ASSERT(held);
            auto fillers = HoldReviewFillers(fixture, 63, sourceKey.Hash() & 63);

            struct TContext {
                TTestCache& Cache;
                TPageCacheItem Source;
                TCollectionCacheItem ReplacementCollection;
                ECacheTier Tier;
                bool Visited = false;
                TPageCacheItem Replacement = {};
                ui32 ReplacementMembership = 0;
            } context{ *fixture.Cache, source, b, tier };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                    auto& ctx = *static_cast<TContext*>(ptr);
                    if (at == ECacheHookPoint::AfterLastColdRefReleased
                        && item == ctx.Source.CacheItem()
                        && !ctx.Visited)
                    {
                        ctx.Visited = true;
                        Y_ABORT_UNLESS(
                            TCacheTestAccess::WithSpace(ctx.Cache, [&](TSpaceOperation& op) {
                                return TCacheTestAccess::BindOperation(ctx.Cache, op)
                                    .Eviction()
                                    .EraseCold(
                                        MakeColdItem(ctx.Cache, ctx.Source.Index()), ctx.Tier);
                            }));
                        ctx.Replacement = InsertReadyPage(
                            ctx.Cache, TCacheKey::Page(ctx.ReplacementCollection, 1));
                        Y_ABORT_UNLESS(ctx.Replacement.Index() == ctx.Source.Index());
                        Y_ABORT_UNLESS(TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Replacement));
                        ctx.ReplacementMembership =
                            TCacheTestAccess::ColdVersion(ctx.Cache, ctx.Replacement.Index());
                    }
                },
            };
            TCacheHookGuard guard(*fixture.Cache, hooks);
            held.Drop();
            UNIT_ASSERT(context.Visited);
            UNIT_ASSERT(context.Replacement.Version() != source.Version());
            const auto state =
                TCacheTestAccess::HandleState(*fixture.Cache, context.Replacement.Index());
            UNIT_ASSERT(state.IsColdInTier(
                tier == ECacheTier::InMemory ? ECacheTier::Regular : ECacheTier::InMemory));
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::ColdVersion(*fixture.Cache, context.Replacement.Index()),
                context.ReplacementMembership);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionValue(*fixture.Cache, b.Index())
                    ->InMemoryEligibleReadyBytes(),
                bytes);
        }
    }

    void ReviewColdPromotion(bool reheat) {
        TFixture fixture;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(fixture.Cache->HardLimit()));
        const TLogoBlobID id(141, 142, 143);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * bytes));
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 1);
        const auto coldItem = MakeColdItem(*fixture.Cache, page.Index());
        auto held = TCacheTestAccess::AcquireStructural(*fixture.Cache, page.CacheItem());
        UNIT_ASSERT(held);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), coldItem.ColdVersion());
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Page;
            bool Reheat;
            bool Visited = false;
            bool Reclaimed = false;
            ui32 RefsDuringPromotion = 0;
            TTestCachePageRef Reader = {};
        } context{ *fixture.Cache, collection, page, reheat };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::AfterPageRetierClaim
                    && item == ctx.Page.CacheItem()
                    && !ctx.Visited)
                {
                    ctx.Visited = true;
                    ctx.RefsDuringPromotion =
                        TCacheTestAccess::HandleState(ctx.Cache, item.Index()).Refs();
                    if (ctx.Reheat) {
                        Y_ABORT_UNLESS(
                            ctx.Cache.Find(ctx.Collection, 1, ctx.Reader)
                            == ECacheResultStatus::Hit);
                    }
                    ctx.Reclaimed = TCacheTestAccess::WithSpace(
                        ctx.Cache, [&](TSpaceOperation& op) {
                            return TCacheTestAccess::ReclaimCold(ctx.Cache, op);
                        });
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        held.Drop();
        UNIT_ASSERT(context.Visited);
        UNIT_ASSERT_VALUES_EQUAL(context.RefsDuringPromotion, 1);
        UNIT_ASSERT(!context.Reclaimed);
        const auto state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT_VALUES_EQUAL(state.Version(), page.Version());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), reheat ? 1 : 0);
        UNIT_ASSERT(reheat ? state.IsHot() : state.IsInMemoryCold());
        const ui64 keepBytes = reheat ? 0 : bytes;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryColdBytes(), keepBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryColdPages(), reheat ? 0 : 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), reheat ? bytes : 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), reheat ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), reheat ? bytes : 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), keepBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), reheat ? 0 : 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index())
                ->InMemoryEligibleReadyBytes(),
            bytes);
        if (!reheat) {
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 1);
        }
    }

    Y_UNIT_TEST(ReviewR8PromotionPinsPageAgainstOldColdToken) {
        ReviewColdPromotion(false);
    }

    Y_UNIT_TEST(ReviewR8ReheatOvertakesPromotionAccounting) {
        ReviewColdPromotion(true);
    }

    Y_UNIT_TEST(ShutdownReleasesPageBuffersBeforeCollectionMetadata) {
        bool pagesReleasedBeforeCollection = false;
        {
            TFixture fixture;
            const TLogoBlobID id(37, 38, 39);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(collection);
            auto data = MakePageData(1);
            auto metadata = TIntrusiveConstPtr<NPageCollection::IPageCollection>(
                new TTestPageCollection(id, data, pagesReleasedBeforeCollection));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection,
                    fixture.Cache->PrepareCollection(std::move(metadata))));
            const auto page =
                AllocatePage(*fixture.Cache, TCacheKey::Page(collection, 1), data.size());
            UNIT_ASSERT(page);
            // Handle-order teardown would destroy this metadata before releasing its page buffer.
            UNIT_ASSERT(collection.Index() < page.Index());
            UNIT_ASSERT(TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, std::move(data)));
        }
        UNIT_ASSERT(pagesReleasedBeforeCollection);
    }

    Y_UNIT_TEST(ResourceWaitArmBeforeProbeObservesEarlierRelease) {
        TCacheBudget memory(0, 64, 64);
        ui64 usage = 0;
        UNIT_ASSERT(memory.TryReserve(usage, 64, 1));
        memory.ReleaseReservation(64, 1);
        UNIT_ASSERT(!memory.NotifyResourcesAvailable());
        UNIT_ASSERT_VALUES_EQUAL(memory.AdmissionGeneration(), 0);

        memory.ArmResourceWait();
        // Earlier unarmed releases publish to the arm exchange; no event is needed
        UNIT_ASSERT_VALUES_EQUAL(memory.PayloadUsage(), 0);
        memory.DisarmResourceWait();
    }

    Y_UNIT_TEST(ResourceWaitReleaseDuringProbeOwnsOneWakeup) {
        TCacheBudget memory(0, 64, 64);
        ui64 usage = 0;
        UNIT_ASSERT(memory.TryReserve(usage, 64, 1));
        memory.ArmResourceWait();
        UNIT_ASSERT_VALUES_EQUAL(memory.PayloadUsage(), 64);
        memory.ReleaseReservation(64, 1);
        UNIT_ASSERT(memory.NotifyResourcesAvailable());
        // A second producer coalesces behind the notification already owned by the first
        UNIT_ASSERT(!memory.NotifyResourcesAvailable());
        UNIT_ASSERT_VALUES_EQUAL(memory.AdmissionGeneration(), 1);

        // The notification starts another pass, which arms before its fresh probe
        memory.ArmResourceWait();
        UNIT_ASSERT_VALUES_EQUAL(memory.PayloadUsage(), 0);
        memory.DisarmResourceWait();
        UNIT_ASSERT(!memory.NotifyResourcesAvailable());
        UNIT_ASSERT_VALUES_EQUAL(memory.AdmissionGeneration(), 1);
    }

    Y_UNIT_TEST(ResourceWaitNewWaiterAfterEmptyPassArmsAgain) {
        TCacheBudget memory(0, 64, 64);
        memory.ArmResourceWait();
        memory.DisarmResourceWait();
        UNIT_ASSERT(!memory.NotifyResourcesAvailable());
        memory.ArmResourceWait();
        UNIT_ASSERT(memory.NotifyResourcesAvailable());
        UNIT_ASSERT(!memory.NotifyResourcesAvailable());
        UNIT_ASSERT_VALUES_EQUAL(memory.AdmissionGeneration(), 1);
    }

    void CheckHotResizeAdmissionNotification(bool armBeforeUnlock) {
        ui32 notifications = 0;
        TFixture fixture;
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        auto owner = TCacheTestAccess::LockHotResize(*fixture.Cache);
        UNIT_ASSERT(owner);
        UNIT_ASSERT(!TCacheTestAccess::LockHotResize(*fixture.Cache));
        UNIT_ASSERT(!TCacheTestAccess::LockHotResize(*fixture.Cache));
        if (armBeforeUnlock) {
            fixture.Cache->ArmResourceWait();
        }
        UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
        owner = {};
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforeUnlock);
        UNIT_ASSERT_VALUES_EQUAL(notifications, armBeforeUnlock ? 1 : 0);
        if (!armBeforeUnlock) {
            fixture.Cache->ArmResourceWait();
            auto retry = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(retry);
        }
        UNIT_ASSERT_VALUES_EQUAL(notifications, armBeforeUnlock ? 1 : 0);

        fixture.Cache->ArmResourceWait();
        {
            auto uncontended = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(uncontended);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforeUnlock);
        UNIT_ASSERT_VALUES_EQUAL(notifications, armBeforeUnlock ? 1 : 0);
        fixture.Cache->DisarmResourceWait();
    }

    Y_UNIT_TEST(HotResizeUnlockNotifiesArmedAdmissionWaiter) {
        CheckHotResizeAdmissionNotification(true);
    }

    Y_UNIT_TEST(HotResizeUnlockBeforeAdmissionArmDoesNotLoseWakeup) {
        CheckHotResizeAdmissionNotification(false);
    }

    enum class ECollectionPublication {
        Ready,
        Attach,
        Detach,
    };

    void CheckCollectionAdmissionNotification(
        ECollectionPublication publication, bool armBeforePublication)
    {
        struct TObservation {
            TTestCache* Cache = nullptr;
            TCollectionCacheItem Item;
            TLogoBlobID Id;
            bool Attached = true;
            ui32 Notifications = 0;
            bool Published = true;

            void Probe() noexcept {
                const auto state = TCacheTestAccess::HandleState(*Cache, Item.Index());
                const bool stable = state.IsReady()
                    && (Attached ? state.IsStickyField() : state.IsStickyNoneField());
                TTestCacheCollectionRef found;
                Published &= stable
                    && Cache->Find(Id, found) == ECacheResultStatus::Hit
                    && found.CacheItem() == Item;
            }
        } observation;

        TFixture fixture;
        const TLogoBlobID id(205, 206, 1);
        const TCollectionLocation location{ .Id = id, .BackingSize = 0 };
        TCollectionCacheItem item;
        TTestCacheCollectionRef held;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert(location, item, held) == ECacheResultStatus::Inserted);
        if (publication != ECollectionPublication::Ready) {
            UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->Find(id, held) == ECacheResultStatus::Hit);
            if (publication == ECollectionPublication::Attach) {
                UNIT_ASSERT(fixture.Cache->DetachCollection(item));
            }
        } else {
            TCollectionCacheItem pending;
            UNIT_ASSERT(
                fixture.Cache->FindOrInsert(location, pending, held)
                == ECacheResultStatus::Pending);
        }
        observation.Cache = fixture.Cache.Get();
        observation.Item = item;
        observation.Id = id;
        observation.Attached = publication != ECollectionPublication::Detach;
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point != ECacheHookPoint::ResourcesAvailable) {
                    return;
                }
                auto& observation = *static_cast<TObservation*>(context);
                ++observation.Notifications;
                observation.Probe();
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforePublication) {
            fixture.Cache->ArmResourceWait();
        }
        switch (publication) {
            case ECollectionPublication::Ready:
                UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
                break;
            case ECollectionPublication::Attach: {
                TCollectionCacheItem inserted;
                TTestCacheCollectionRef hit;
                UNIT_ASSERT(
                    fixture.Cache->FindOrInsert(location, inserted, hit)
                    == ECacheResultStatus::Hit);
                break;
            }
            case ECollectionPublication::Detach:
                UNIT_ASSERT(fixture.Cache->DetachCollection(item));
                break;
        }
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforePublication);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        if (!armBeforePublication) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        UNIT_ASSERT(observation.Published);

        const ui64 stableGeneration = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        if (publication == ECollectionPublication::Detach) {
            UNIT_ASSERT(!fixture.Cache->DetachCollection(item));
        } else {
            TCollectionCacheItem inserted;
            TTestCacheCollectionRef hit;
            UNIT_ASSERT(
                fixture.Cache->FindOrInsert(location, inserted, hit) == ECacheResultStatus::Hit);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), stableGeneration);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        fixture.Cache->DisarmResourceWait();
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
    }

    Y_UNIT_TEST(EmptyReservationRefundDoesNotWakeAdmissionWaiter) {
        TFixture fixture;
        ui32 notifications = 0;
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        ui32 expected = 0;
        for (auto [bytes, pages] : { std::pair<ui64, ui64>{ 0, 0 }, { 1, 0 }, { 0, 1 } }) {
            const ui64 generation = fixture.Cache->AdmissionGeneration();
            fixture.Cache->ArmResourceWait();
            UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes, pages));
            TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes, pages);
            expected += bytes != 0 || pages != 0;
            UNIT_ASSERT_VALUES_EQUAL(notifications, expected);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->AdmissionGeneration(), generation + (bytes != 0 || pages != 0));
        }
    }

    Y_UNIT_TEST(CollectionReadinessNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckCollectionAdmissionNotification(ECollectionPublication::Ready, armed);
        }
    }

    Y_UNIT_TEST(CollectionAttachmentNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckCollectionAdmissionNotification(ECollectionPublication::Attach, armed);
        }
    }

    Y_UNIT_TEST(CollectionDetachmentNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckCollectionAdmissionNotification(ECollectionPublication::Detach, armed);
        }
    }

    void CheckShutdownResourceNotification(bool sticky) {
        ui32 notifications = 0;
        TFixture fixture;
        const TLogoBlobID id(37, 38, 40);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
            collection, sticky ? ECacheMode::Sticky : ECacheMode::Regular));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));

        TTestCachePageRef held;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
        TTestCachePageRef hit;
        TTestPageFetch fetch;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(1),
                sticky ? EStickyState::Sticky : EStickyState::None, waiter, hit, fetch)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem page = fetch.CacheItem();
        auto data = MakePageData(page.Index());
        auto payload = data;
        UNIT_ASSERT(MakeFetchReady(fetch, std::move(data)));
        UNIT_ASSERT(held);
        const THandleState resident = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(sticky ? resident.IsSticky() : resident.IsCold());
        if (sticky) {
            held.Drop();
        }

        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        constexpr ui64 reservedBytes = 1;
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, reservedBytes));
        fixture.Cache->ArmResourceWait();
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, reservedBytes);
        UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
        UNIT_ASSERT(!payload.IsPrivate());

        fixture.Cache->ArmResourceWait();
        TCacheThreadTestAccess::ClearTestCache();
        held.Drop();
        fixture.Cache.Drop();
        UNIT_ASSERT_VALUES_EQUAL(notifications, 1);
        UNIT_ASSERT(payload.IsPrivate());
    }

    Y_UNIT_TEST(ShutdownDoesNotNotifyResourcesForStickyPages) {
        CheckShutdownResourceNotification(true);
    }
    Y_UNIT_TEST(ShutdownDoesNotNotifyResourcesForHeldPages) {
        CheckShutdownResourceNotification(false);
    }

    Y_UNIT_TEST(ReviewR12UnboundFetchDestructionAbandonsWaiters) {
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        auto first = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
        auto second = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
        TFixture fixture;
        const auto collection = MakeCollectionCacheItem(63, 64);
        const auto location = MakePageLocation(9);
        {
            TTestCachePageRef hit;
            TTestPageFetch fetch;
            TTestPageFetch duplicate;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, first, hit, fetch)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, second, hit,
                    duplicate)
                == ECacheResultStatus::Pending);
            TCacheThreadTestAccess::ClearTestCache();
            UNIT_ASSERT(!TTestCache::TryGet());
        }
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(first->RefCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(second->RefCount(), 1);
        fixture.Cache.Drop();
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
    }

    Y_UNIT_TEST(ReviewR12UnboundFetchMoveAssignmentAbandonsPreviousWaiters) {
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        auto firstWaiter = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
        auto secondWaiter = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
        TFixture fixture;
        const auto collection = MakeCollectionCacheItem(64, 65);
        TTestCachePageRef hit;
        TTestPageFetch first;
        TTestPageFetch second;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(10), EStickyState::None, firstWaiter,
                hit, first)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(11), EStickyState::None, secondWaiter,
                hit, second)
            == ECacheResultStatus::Inserted);
        TCacheThreadTestAccess::ClearTestCache();
        first = std::move(second);
        UNIT_ASSERT(first);
        UNIT_ASSERT(!second);
        UNIT_ASSERT_VALUES_EQUAL(firstWaiter->RefCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondWaiter->RefCount(), 2);
        first = {};
        UNIT_ASSERT_VALUES_EQUAL(secondWaiter->RefCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
        fixture.Cache.Drop();
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
    }

    Y_UNIT_TEST(ReviewR12FetchOutlivesCacheWithoutCallbacks) {
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        auto waiter = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
        TTestPageFetch fetch;
        {
            TFixture fixture;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, MakeCollectionCacheItem(65, 66), MakePageLocation(12),
                    EStickyState::None, waiter, hit, fetch)
                == ECacheResultStatus::Inserted);
            TCacheThreadTestAccess::ClearTestCache();
            fixture.Cache.Drop();
            UNIT_ASSERT_VALUES_EQUAL(waiter->RefCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
        }
        UNIT_ASSERT(fetch);
        fetch = {};
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
    }

    Y_UNIT_TEST(ReviewR12FinalSweepAbandonsDeferredCompletions) {
        for (bool successful : { false, true }) {
            std::atomic<ui32> completed = 0;
            std::atomic<ui32> ready = 0;
            std::atomic<ui64> completedItem = 0;
            auto waiter = MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem);
            NActors::TSharedData payload;
            TFixture fixture;
            const auto collection = MakeCollectionCacheItem(66, 67);
            const auto location = MakePageLocation(13);
            TTestCachePageRef hit;
            TTestPageFetch fetch;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, waiter, hit, fetch)
                == ECacheResultStatus::Inserted);
            auto structural = TCacheTestAccess::AcquirePending(
                *fixture.Cache, TCacheKey::Page(collection, static_cast<ui64>(location.Offset)));
            UNIT_ASSERT(structural);
            auto retainedFetch = [&] {
                auto cacheOp = fixture.Cache->BeginOperation();
                TOperationItemRef<TTestTraits> owner(cacheOp);
                return TCacheTestAccess::AcquireFetch(cacheOp, fetch.CacheItem(), owner);
            }();
            UNIT_ASSERT(retainedFetch);
            if (successful) {
                auto data = MakePageData(fetch.CacheItem().Index());
                payload = data;
                UNIT_ASSERT(MakeFetchReady(fetch, std::move(data)));
            } else {
                UNIT_ASSERT(FailFetch(fetch));
            }
            UNIT_ASSERT(!fetch);
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(waiter->RefCount(), 2);
            TCacheThreadTestAccess::ClearTestCache();
            structural.Drop();
            fixture.Cache.Drop();
            retainedFetch.Drop();
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(waiter->RefCount(), 1);
            if (successful) {
                UNIT_ASSERT(payload.IsPrivate());
                payload = {};
            }
        }
    }

    Y_UNIT_TEST(OwnedCollectionRegistryLifecycle) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(12, 34, 56) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert(location, collection, hit) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(location.Id)));
        UNIT_ASSERT(!fixture.Cache->EraseCollection(collection));

        bool visited = false;
        fixture.Cache->ForEachCollection([&](TCollection& value) {
            UNIT_ASSERT(!visited);
            visited = true;
            UNIT_ASSERT_VALUES_EQUAL(value.Id(), location.Id);
            UNIT_ASSERT(fixture.Cache->DetachCollection(value.CacheItem));
        });
        UNIT_ASSERT(visited);
        UNIT_ASSERT(fixture.Cache->EraseCollection(collection));
        fixture.Cache->ForEachCollection([](TCollection&) {
            UNIT_FAIL("Detached collection remained registered");
        });
    }

    Y_UNIT_TEST(CacheOperationMovesGuardAndSharesHelperScope) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 100);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        TSpaceHazard* hazard = nullptr;
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            hazard = &cacheOp.Hazard();
            UNIT_ASSERT_VALUES_EQUAL(
                SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
            NDetail::TFoundItem found;
            UNIT_ASSERT(
                cacheOp.FindPage(PageCollection(key), key.Word(1), found)
                == ECacheResultStatus::Hit);
            UNIT_ASSERT(found.Item == page.CacheItem());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);
            {
                auto movedOp = std::move(cacheOp);
                UNIT_ASSERT(&movedOp.SpaceOperation() == static_cast<TSpaceOperation*>(&movedOp));
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
                TOperationItemRef<TTestTraits> acquired(movedOp);
                UNIT_ASSERT(
                    movedOp.TryAcquire(found, false, acquired.Get())
                    == TTestCache::TOperation::EAcquireStatus::Ready);
                UNIT_ASSERT(acquired.CacheItem() == found.Item);
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 1);
            }
            UNIT_ASSERT(!SpaceHazardIsActive(hazard->State.load(std::memory_order_acquire)));
        }
        UNIT_ASSERT(!SpaceHazardIsActive(hazard->State.load(std::memory_order_acquire)));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);
    }

    Y_UNIT_TEST(BorrowedCacheOperationPreservesExistingGuard) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 100);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        TSpaceHazard* hazard = nullptr;
        {
            auto spaceOp = fixture.Space->BeginOperation();
            hazard = &spaceOp.Hazard();
            {
                auto cacheOp = TCacheTestAccess::BindOperation(*fixture.Cache, spaceOp);
                UNIT_ASSERT(&cacheOp.SpaceOperation() == &spaceOp);
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
                NDetail::TFoundItem found;
                UNIT_ASSERT(
                    cacheOp.FindPage(PageCollection(key), key.Word(1), found)
                    == ECacheResultStatus::Hit);
                UNIT_ASSERT(found.Item == page.CacheItem());
                {
                    TOperationItemRef<TTestTraits> acquired(cacheOp.SpaceOperation());
                    UNIT_ASSERT(
                        cacheOp.TryAcquire(found, false, acquired.Get())
                        == TTestCache::TOperation::EAcquireStatus::Ready);
                    UNIT_ASSERT(acquired.CacheItem() == found.Item);
                    UNIT_ASSERT_VALUES_EQUAL(
                        SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
                }
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
            }
            UNIT_ASSERT_VALUES_EQUAL(
                SpaceHazardActiveCount(hazard->State.load(std::memory_order_acquire)), 1);
        }
        UNIT_ASSERT(!SpaceHazardIsActive(hazard->State.load(std::memory_order_acquire)));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);
    }

    Y_UNIT_TEST(BeginEraseAcquiresOwnerAndFinishErasePreservesHeldItem) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 100);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));

        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& cacheOp) {
            TOperationItemRef<TTestTraits> held(
                cacheOp, cacheOp.TryAcquireStructural(page.CacheItem()));
            UNIT_ASSERT(held);
            THandle& handle = cacheOp.Handles()[page.Index()];
            const THandleState before =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            UNIT_ASSERT(before.IsCold());
            UNIT_ASSERT_VALUES_EQUAL(before.Refs(), 1);
            {
                TOperationItemRef<TTestTraits> owner(cacheOp);
                THandleState expected = before.IncrementRefs();
                UNIT_ASSERT(!cacheOp.TryBeginErase(page.CacheItem(), expected, owner.Get()));
                UNIT_ASSERT(!owner);
                UNIT_ASSERT_VALUES_EQUAL(expected.Raw(), before.Raw());
                UNIT_ASSERT_VALUES_EQUAL(
                    handle.State.load(std::memory_order_acquire), before.Raw());

                UNIT_ASSERT(cacheOp.TryBeginErase(page.CacheItem(), expected, owner.Get()));
                UNIT_ASSERT(owner.CacheItem() == page.CacheItem());
                const THandleState deleted =
                    THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
                UNIT_ASSERT(deleted.IsTombstone());
                UNIT_ASSERT_VALUES_EQUAL(deleted.Refs(), 2);
                NDetail::TFoundItem found;
                UNIT_ASSERT(
                    cacheOp.FindPage(PageCollection(key), key.Word(1), found)
                    == ECacheResultStatus::Miss);

                cacheOp.FinishErase(owner.CacheItem(), key);
                cacheOp.FinishErase(owner.CacheItem(), key);
                UNIT_ASSERT_VALUES_EQUAL(
                    handle.State.load(std::memory_order_acquire), deleted.Raw());
            }
            const THandleState retained =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            UNIT_ASSERT(retained.IsTombstone());
            UNIT_ASSERT_VALUES_EQUAL(retained.Refs(), 1);
        });
        const THandleState released = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(released.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(released.Version(), AdvanceItemVersion(page.Version()));
    }

    Y_UNIT_TEST(BeginEraseReusesOwnerWithoutReferenceIncrement) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 100);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));

        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& cacheOp) {
            TOperationItemRef<TTestTraits> owner(
                cacheOp, cacheOp.TryAcquireStructural(page.CacheItem()));
            UNIT_ASSERT(owner);
            THandle& handle = cacheOp.Handles()[page.Index()];
            const THandleState before =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            UNIT_ASSERT(before.IsCold());
            UNIT_ASSERT_VALUES_EQUAL(before.Refs(), 1);

            THandleState expected = before.IncrementRefs();
            UNIT_ASSERT(!cacheOp.TryBeginErase(owner.Get(), expected));
            UNIT_ASSERT(owner.CacheItem() == page.CacheItem());
            UNIT_ASSERT_VALUES_EQUAL(expected.Raw(), before.Raw());
            UNIT_ASSERT_VALUES_EQUAL(handle.State.load(std::memory_order_acquire), before.Raw());

            UNIT_ASSERT(cacheOp.TryBeginErase(owner.Get(), expected));
            const THandleState deleted =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            UNIT_ASSERT(deleted.IsTombstone());
            UNIT_ASSERT_VALUES_EQUAL(deleted.Refs(), 1);
            cacheOp.FinishErase(owner.CacheItem(), key);
            cacheOp.FinishErase(owner.CacheItem(), key);
            UNIT_ASSERT(owner.CacheItem() == page.CacheItem());
            UNIT_ASSERT_VALUES_EQUAL(handle.State.load(std::memory_order_acquire), deleted.Raw());
        });
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
    }

    Y_UNIT_TEST(InsertFindAndRollback) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 100);
        const auto candidate = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(candidate);

        auto inserted = FindOrInsertPage(*fixture.Cache, key, candidate);
        UNIT_ASSERT(inserted.Status == ECacheResultStatus::Inserted);
        inserted.Ref.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, candidate, MakePageData(candidate.Index())));

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.Ref);
        UNIT_ASSERT(found.Ref.CacheItem() == candidate);
        found.Ref.Drop();

        const auto duplicate = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(duplicate);
        auto existing = FindOrInsertPage(*fixture.Cache, key, duplicate);
        UNIT_ASSERT(existing.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(existing.Ref);
        existing.Ref.Drop();
    }
    Y_UNIT_TEST(PageFindOrInsertAllocatesOnlyAfterMiss) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 104);
        const ui64 freeBefore = TCacheTestAccess::FreeCount(*fixture.Cache);

        TPageCacheItem inserted;
        TTestCachePageRef page;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, PageCollection(key),
                MakePageLocation(key.Word(1), 4096, NTable::NPage::EPage::DataPage, 123),
                EStickyState::None, inserted, page)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(!page);
        const ui64 spare = TCacheTestAccess::SpareItem(
            *fixture.Cache, TCacheTestAccess::HazardCount(*fixture.Cache) - 1);
        UNIT_ASSERT_VALUES_EQUAL(spare, 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore - 1);

        TPageCacheItem pendingItem;
        TTestCachePageRef pendingPage;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, PageCollection(key),
                MakePageLocation(key.Word(1), 4096, NTable::NPage::EPage::DataPage, 123),
                EStickyState::None, pendingItem, pendingPage)
            == ECacheResultStatus::Pending);
        UNIT_ASSERT(!pendingItem);
        UNIT_ASSERT(!pendingPage);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::SpareItem(
                *fixture.Cache, TCacheTestAccess::HazardCount(*fixture.Cache) - 1),
            spare);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore - 1);

        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
        TPageCacheItem duplicate;
        TTestCachePageRef hitPage;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, PageCollection(key),
                MakePageLocation(key.Word(1), 4096, NTable::NPage::EPage::DataPage, 123),
                EStickyState::None, duplicate, hitPage)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(hitPage.CacheItem() == inserted);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore - 1);
        hitPage.Drop();
    }
    Y_UNIT_TEST(PageFindOrInsertSubscribesAndCompletesFetch) {
        TFixture fixture;
        const TLogoBlobID id(61, 62, 63);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto location = NTable::NPage::TPageLocation::FromPageIndex(
            7, 4096, NTable::NPage::EPage::DataPage, 123);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;

        TTestCachePageRef hit;
        TTestPageFetch fetch;
        TIntrusivePtr<TPageFetchWaiter> first =
            new TTestPageFetchWaiter(completed, ready, completedItem);
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, location, EStickyState::Sticky, first, hit, fetch)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fetch);
        UNIT_ASSERT(!hit);
        UNIT_ASSERT(fetch.Location() == location);
        const TPageCacheItem page = fetch.CacheItem();
        const auto before = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT_VALUES_EQUAL(fetch.ReservedSize().value(), location.Size);
        UNIT_ASSERT_VALUES_EQUAL(fetch.ReservedSize().value(), location.Size);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()) == before);
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));

        TTestPageFetch duplicateFetch;
        TIntrusivePtr<TPageFetchWaiter> second =
            new TTestPageFetchWaiter(completed, ready, completedItem);
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, location, EStickyState::Sticky, second, hit,
                duplicateFetch)
            == ECacheResultStatus::Pending);
        UNIT_ASSERT(!duplicateFetch);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_relaxed), 0);

        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(page.Index())));
        UNIT_ASSERT(!fetch);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            completedItem.load(std::memory_order_relaxed), page.CacheItem().Raw());

        UNIT_ASSERT(
            fixture.Cache->Find(collection, static_cast<ui64>(location.Offset), hit)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(hit.CacheItem() == page);
        hit.Drop();
    }
    Y_UNIT_TEST(ReviewR13WrittenBatchCoalescesAndAccountsOnce) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 121);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        const ui64 overallBefore = fixture.Cache->OverallUsage();
        auto body = MakePageData(1);
        const char* pointer = body.data();
        const ui64 allocationBytes = body.GetAllocationSize();
        auto duplicateBody = MakePageData(1);
        std::atomic<ui32> completed = 0, ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 2; ++index) {
            requests.emplace_back(
                MakePageLocation(1), new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertWrittenBatch(*fixture.Cache, collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 1);
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), std::move(body)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore + allocationBytes);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
        UNIT_ASSERT(duplicateBody);
        TTestCachePageRequest hit(MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertWrittenBatch(*fixture.Cache, collection, { &hit, 1 }));
        UNIT_ASSERT(hit.Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(hit.Page().data(), pointer);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 2 * bytes);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
    }

    Y_UNIT_TEST(ReviewR13WrittenAdmissionSurvivesEvictedPresenceSnapshot) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 122);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        const auto source = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, source));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        auto body = MakePageData(1);

        struct TContext {
            TFixture& Fixture;
            TCollectionCacheItem Collection;
            TPageCacheItem Source;
            ui64 Bytes;
            bool Evicted = false;
        } context{ fixture, collection, source, bytes };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::AfterPageBatchPrepared
                    && item == ctx.Collection.CacheItem()
                    && !ctx.Evicted)
                {
                    ctx.Evicted = true;
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::EraseCold(
                            *ctx.Fixture.Cache,
                            MakeColdItem(*ctx.Fixture.Cache, ctx.Source.Index())));
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::TryReserve(*ctx.Fixture.Cache, ctx.Bytes));
                    Y_ABORT_UNLESS(ctx.Fixture.Cache->SetCollectionPagesCacheMode(
                        ctx.Collection, ECacheMode::Sticky));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        TTestCachePageRequest request(MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertWrittenBatch(
                *fixture.Cache, collection, { &request, 1 }));
        UNIT_ASSERT(context.Evicted);
        UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
        const auto page = request.Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(request.Fetch(), std::move(body)));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
    }

    Y_UNIT_TEST(ReviewR13WrittenBatchRollsBackHandlePressure) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 123);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        TVector<TTestCachePageRef> held;
        for (ui64 offset = 100; AvailableFreeHandles(*fixture.Cache) > 1; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            TTestCachePageRef page;
            UNIT_ASSERT(fixture.Cache->Find(collection, offset, page) == ECacheResultStatus::Hit);
            held.push_back(std::move(page));
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(1));
        const ui64 usageBefore = fixture.Cache->PayloadUsage();
        const ui64 overallBefore = fixture.Cache->OverallUsage();
        const std::array bodies{ MakePageData(1), MakePageData(2) };
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(
                MakePageLocation(offset), MakeIntrusive<TPageFetchWaiter>(), true);
        }
        UNIT_ASSERT(
            !TCacheTestAccess::FindOrInsertWrittenBatch(*fixture.Cache, collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), usageBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT(bodies[0] && bodies[1]);
    }

    TTestCacheCollectionRef MakeReviewRetainedCollection(
        TFixture & fixture, const TLogoBlobID& id)
    {
        TCollectionCacheItem item;
        TTestCacheCollectionRef ref;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert(TCollectionLocation{ .Id = id }, item, ref)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->Find(id, ref) == ECacheResultStatus::Hit);
        return ref;
    }

    Y_UNIT_TEST(UniformCollectionLookupChecksThirdWord) {
        TFixture fixture;
        std::array<TLogoBlobID, 3> ids;
        ui32 foundIds = 0;
        for (ui64 value = 1; foundIds < ids.size(); ++value) {
            UNIT_ASSERT(value < (1u << 20));
            const TLogoBlobID id(130, 50024, value);
            if ((HashCollectionKey(id) & 63) == 0) {
                ids[foundIds++] = id;
            }
        }
        auto first = MakeReviewRetainedCollection(fixture, ids[0]);
        TTestCacheCollectionRef result;
        UNIT_ASSERT(fixture.Cache->Find(ids[1], result) == ECacheResultStatus::Miss);
        auto second = MakeReviewRetainedCollection(fixture, ids[1]);
        UNIT_ASSERT(fixture.Cache->Find(ids[0], result) == ECacheResultStatus::Hit);
        UNIT_ASSERT(result.CacheItem() == first.CacheItem());
        UNIT_ASSERT(fixture.Cache->Find(ids[1], result) == ECacheResultStatus::Hit);
        UNIT_ASSERT(result.CacheItem() == second.CacheItem());
        UNIT_ASSERT(fixture.Cache->Find(ids[2], result) == ECacheResultStatus::Miss);
    }

    Y_UNIT_TEST(UniformLookupChecksStoredKindBeforeEquality) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto parent = MakeCollectionCacheItem(17, 100003);
        ui64 offset = 0;
        TLogoBlobID id;
        for (;; ++offset) {
            UNIT_ASSERT(offset < (1u << 20));
            id = TLogoBlobID(parent.Raw(), offset, 0);
            if ((HashPageKey(parent, offset) & 63) == (HashCollectionKey(id) & 63)) {
                break;
            }
        }
        auto collection = MakeReviewRetainedCollection(fixture, id);
        {
            auto operation = cache.BeginOperation();
            NDetail::TFoundItem found;
            UNIT_ASSERT(operation.FindPage(parent, offset, found) == ECacheResultStatus::Miss);
        }
        const auto item = collection.CacheItem();
        UNIT_ASSERT(cache.DetachCollection(item));
        UNIT_ASSERT(cache.EraseCollection(item));
        collection.Drop();
        const auto page = InsertReadyPage(cache, TCacheKey::Page(parent, offset));
        auto operation = cache.BeginOperation();
        NDetail::TFoundItem found;
        UNIT_ASSERT(operation.FindCollection(id, found) == ECacheResultStatus::Miss);
        UNIT_ASSERT(operation.FindPage(parent, offset, found) == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.Item == page.CacheItem());
    }

    Y_UNIT_TEST(LookupSnapshotRetriesPageReferenceChange) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = MakeCollectionCacheItem(61, 62);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef source;
        UNIT_ASSERT(cache.Find(collection, 0, source) == ECacheResultStatus::Hit);
        const auto before = TCacheTestAccess::HandleState(cache, item.Index()).Refs();

        struct TContext {
            TTestCachePageRef& Source;
            TTestCachePageRef Extra;
            bool Changed = false;
        } context{ source, {} };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::BeforeLookupItemAcquire
                    && !ctx.Changed)
                {
                    ctx.Changed = true;
                    ctx.Extra = ctx.Source.Acquire();
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCachePageRef result;
        UNIT_ASSERT(cache.Find(collection, 0, result) == ECacheResultStatus::Hit);
        UNIT_ASSERT(context.Changed);
        UNIT_ASSERT(result.CacheItem() == item);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(cache, item.Index()).Refs(), before + 2);
    }

    Y_UNIT_TEST(LookupSnapshotRetriesCollectionReferenceChange) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(310, 312, 10);
        auto source = MakeReviewRetainedCollection(fixture, id);
        const auto item = source.CacheItem();
        const auto before = TCacheTestAccess::HandleState(cache, item.Index()).Refs();

        struct TContext {
            TTestCacheCollectionRef& Source;
            TTestCacheCollectionRef Extra;
            bool Changed = false;
        } context{ source, {} };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::BeforeLookupItemAcquire
                    && !ctx.Changed)
                {
                    ctx.Changed = true;
                    ctx.Extra = ctx.Source.Acquire();
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCacheCollectionRef result;
        UNIT_ASSERT(cache.Find(id, result) == ECacheResultStatus::Hit);
        UNIT_ASSERT(context.Changed);
        UNIT_ASSERT(result.CacheItem() == item);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(cache, item.Index()).Refs(), before + 2);
    }

    Y_UNIT_TEST(LookupSnapshotRetriesAfterPageErase) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = MakeCollectionCacheItem(61, 62);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 0));

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Item;
            bool Erased = false;
        } context{ cache, item };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::BeforeLookupItemAcquire && !ctx.Erased) {
                    ctx.Erased = true;
                    Y_ABORT_UNLESS(TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Item));
                    Y_ABORT_UNLESS(TCacheTestAccess::RetirePageResult(ctx.Cache, ctx.Item));
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCachePageRef result;
        UNIT_ASSERT(cache.Find(collection, 0, result) == ECacheResultStatus::Miss);
        UNIT_ASSERT(context.Erased);
        UNIT_ASSERT(!result);
    }

    Y_UNIT_TEST(LookupSnapshotRetriesAfterPageReplacement) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = MakeCollectionCacheItem(61, 62);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef source;
        UNIT_ASSERT(cache.Find(collection, 0, source) == ECacheResultStatus::Hit);

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Item;
            bool Replaced = false;
        } context{ cache, item };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::BeforeLookupItemAcquire
                    && !ctx.Replaced)
                {
                    ctx.Replaced = true;
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::RelocatePage(ctx.Cache, ctx.Item));
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCachePageRef result;
        UNIT_ASSERT(cache.Find(collection, 0, result) == ECacheResultStatus::Hit);
        UNIT_ASSERT(context.Replaced);
        UNIT_ASSERT(result.CacheItem() != item);
        UNIT_ASSERT_VALUES_EQUAL(result.data()[0], source.data()[0]);
    }

    void AddReviewRetainedPage(TFixture & fixture, TCollectionCacheItem collection, ui64 offset) {
        TPageCacheItem item;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(offset, 16), EStickyState::Sticky,
                item, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, item, MakePageData(item.Index(), 16)));
    }

    Y_UNIT_TEST(ReviewR20RetainedPseudoCollectionConsumesAHandle) {
        TCacheWorkingSetStats workingSetStats;
        TFixture fixture(5);
        auto main = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 1));
        auto pseudo = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 2));
        TVector<NTable::NPage::TPageLocation> pages;
        for (ui64 offset = 100;
             pages.size() < fixture.Cache->TargetHandleCount() - TTestCache::RequestHandleOverhead;
             ++offset)
        {
            pages.push_back(MakePageLocation(offset, 16));
        }
        const TCacheHandleRequirement requirement{ main->Id(), pages };
        const std::array retained{ main.CacheItem(), pseudo.CacheItem(), main.CacheItem() };
        UNIT_ASSERT_GT(
            fixture.Cache->CurrentLimit(),
            (pages.size() + 1) * (16 + NActors::TSharedData::OverheadSize));
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity(
            { &retained[0], 1 }, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT(fixture.Cache->WorkingSetExceedsCapacity(
            retained, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT_VALUES_EQUAL(workingSetStats.RetainedCollections, 2);
        UNIT_ASSERT_VALUES_EQUAL(workingSetStats.CollectionHandles, 2);
        UNIT_ASSERT_VALUES_EQUAL(workingSetStats.PageHandles, pages.size());
        UNIT_ASSERT_VALUES_EQUAL(
            workingSetStats.PageBytes, pages.size() * (16 + TSharedData::OverheadSize));
        UNIT_ASSERT_VALUES_EQUAL(
            workingSetStats.HandleLimit, fixture.Cache->TargetHandleCount() - 2);
        UNIT_ASSERT_VALUES_EQUAL(workingSetStats.ByteLimit, fixture.Cache->CurrentLimit());
        UNIT_ASSERT(workingSetStats.LimitsUnchanged);
    }

    Y_UNIT_TEST(ReviewR20IndependentStickyPagesRemainGlobalPressure) {
        TCacheWorkingSetStats workingSetStats;
        TFixture fixture(5);
        auto main = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 3));
        auto foreign = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 4));
        AddReviewRetainedPage(fixture, main.CacheItem(), 1);
        AddReviewRetainedPage(fixture, foreign.CacheItem(), 1);
        const ui64 pageBytes = 16 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(2 * pageBytes));
        const std::array pages{ MakePageLocation(1, 16), MakePageLocation(2, 16) };
        const TCacheHandleRequirement requirement{ main->Id(), pages };
        const std::array retained{ main.CacheItem(), foreign.CacheItem() };
        const ui64 before = fixture.Cache->PayloadUsage();
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity(
            { &retained[0], 1 }, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT(!fixture.Cache->CanReserve(pageBytes));
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity(
            retained, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), before);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(ReviewR20RetiredAndCurrentCollectionGenerationsAreDistinct) {
        TCacheWorkingSetStats workingSetStats;
        TFixture fixture(5);
        const TLogoBlobID id(120, 50020, 5);
        auto retired = MakeReviewRetainedCollection(fixture, id);
        UNIT_ASSERT(fixture.Cache->DetachCollection(retired.CacheItem()));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, retired.CacheItem().Index()).IsSticky());
        UNIT_ASSERT(fixture.Cache->EraseCollection(retired.CacheItem()));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, retired.CacheItem().Index())
                .IsTombstone());
        auto current = MakeReviewRetainedCollection(fixture, id);
        UNIT_ASSERT(retired.CacheItem() != current.CacheItem());
        TVector<NTable::NPage::TPageLocation> pages;
        for (ui64 offset = 100;
             pages.size() < fixture.Cache->TargetHandleCount() - TTestCache::RequestHandleOverhead;
             ++offset)
        {
            pages.push_back(MakePageLocation(offset, 16));
        }
        const TCacheHandleRequirement requirement{ id, pages };
        const std::array retained{ retired.CacheItem(), current.CacheItem() };
        UNIT_ASSERT(fixture.Cache->WorkingSetExceedsCapacity(
            { &retained[0], 1 }, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT(fixture.Cache->WorkingSetExceedsCapacity(
            retained, { &requirement, 1 }, workingSetStats));
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity(
            { &retained[1], 1 }, { &requirement, 1 }, workingSetStats));
        retired.Drop();
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity(
            retained, { &requirement, 1 }, workingSetStats));
    }

    Y_UNIT_TEST(WorkingSetDiagnosticsCountAllBytesAndDeduplicatePages) {
        TFixture fixture(5);
        auto main = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 6));
        const ui64 byteLimit = 16 + TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(byteLimit));
        const std::array pages{
            MakePageLocation(1, 16),
            MakePageLocation(2, 32),
            MakePageLocation(1, 16),
            MakePageLocation(3, 48),
        };
        const std::array<TCacheHandleRequirement, 2> requirements{
            TCacheHandleRequirement{ main->Id(), pages },
            TCacheHandleRequirement{ main->Id(), { pages.data(), 1 } },
        };
        const std::array retained{ main.CacheItem(), main.CacheItem() };
        TCacheWorkingSetStats stats;
        UNIT_ASSERT(fixture.Cache->WorkingSetExceedsCapacity(retained, requirements, stats));
        UNIT_ASSERT_VALUES_EQUAL(stats.RetainedCollections, 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.CollectionHandles, 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.PageHandles, 3);
        UNIT_ASSERT_VALUES_EQUAL(stats.PageBytes, 16 + 32 + 48 + 3 * TSharedData::OverheadSize);
        UNIT_ASSERT_GT(stats.PageBytes, stats.ByteLimit);
        UNIT_ASSERT_VALUES_EQUAL(stats.ByteLimit, byteLimit);
        UNIT_ASSERT_LE(stats.CollectionHandles + stats.PageHandles, stats.HandleLimit);
        UNIT_ASSERT(stats.LimitsUnchanged);
    }

    Y_UNIT_TEST(WorkingSetDiagnosticsRecordAConcurrentLimitChange) {
        TFixture fixture(5);
        auto main = MakeReviewRetainedCollection(fixture, TLogoBlobID(120, 50020, 7));
        const ui64 byteLimit = 16 + TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(byteLimit));

        struct TContext {
            TTestCache& Cache;
            ui64 NewLimit;
            bool Changed = false;
        } context{ *fixture.Cache, 2 * byteLimit };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::BeforeTableItemValidation
                    && !ctx.Changed)
                {
                    ctx.Changed = true;
                    Y_ABORT_UNLESS(ctx.Cache.UpdateCurrentLimit(ctx.NewLimit));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        const std::array pages{ MakePageLocation(1, 32), MakePageLocation(2, 48) };
        const TCacheHandleRequirement requirement{ main->Id(), pages };
        TCacheWorkingSetStats stats;
        UNIT_ASSERT(!fixture.Cache->WorkingSetExceedsCapacity({}, { &requirement, 1 }, stats));
        UNIT_ASSERT(context.Changed);
        UNIT_ASSERT_VALUES_EQUAL(stats.ByteLimit, byteLimit);
        UNIT_ASSERT_VALUES_EQUAL(stats.PageBytes, 32 + 48 + 2 * TSharedData::OverheadSize);
        UNIT_ASSERT_GT(stats.PageBytes, stats.ByteLimit);
        UNIT_ASSERT(!stats.LimitsUnchanged);
    }

    void CheckHandleReturnAdmissionNotification(bool reserved, bool armBeforeReturn) {
        struct TObservation {
            TTestCache* Cache = nullptr;
            TCacheHandleRequirement Requirement{ TLogoBlobID(207, 208, 1), {} };
            ui32 Notifications = 0;
            bool Published = true;
        } observation;

        TFixture fixture(5);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        TPageCacheItem page;
        TCollectionCacheItem collection;
        TVector<TCollectionCacheItem> others;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
            if (page) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, page);
            }
            if (collection) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, collection);
            }
            for (const auto item : others) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        if (reserved) {
            page = AllocatePage(
                *fixture.Cache, TCacheKey::Page(MakeCollectionCacheItem(579, 580), 0), 16);
            UNIT_ASSERT(page);
        } else {
            collection =
                AllocateCollection(*fixture.Cache, TCacheKey::Collection(TLogoBlobID(209, 210, 1)));
            UNIT_ASSERT(collection);
        }
        for (ui32 index = 0; index < fixture.Capacity.HandleCount() - 3; ++index) {
            const auto item = AllocateCollection(
                *fixture.Cache, TCacheKey::Collection(TLogoBlobID(211, 212, index + 1)));
            UNIT_ASSERT(item);
            others.push_back(item);
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        observation.Cache = fixture.Cache.Get();
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    auto& observation = *static_cast<TObservation*>(context);
                    ++observation.Notifications;
                    observation.Published &= observation.Cache->ReservedBytes() == 0
                        && observation.Cache->CanAllocateHandles({ &observation.Requirement, 1 });
                    const auto candidate = AllocateCollection(
                        *observation.Cache,
                        TCacheKey::Collection(observation.Requirement.CollectionId));
                    observation.Published &= static_cast<bool>(candidate);
                    if (candidate) {
                        TCacheTestAccess::DiscardCandidate(*observation.Cache, candidate);
                    }
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforeReturn) {
            fixture.Cache->ArmResourceWait();
        }
        if (reserved) {
            TCacheTestAccess::DiscardCandidate(*fixture.Cache, page);
            page = {};
        } else {
            TCacheTestAccess::DiscardCandidate(*fixture.Cache, collection);
            collection = {};
        }
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforeReturn);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeReturn ? 1 : 0);
        if (!armBeforeReturn) {
            fixture.Cache->ArmResourceWait();
            UNIT_ASSERT(fixture.Cache->CanAllocateHandles({ &observation.Requirement, 1 }));
            fixture.Cache->DisarmResourceWait();
            const auto candidate = AllocateCollection(
                *fixture.Cache, TCacheKey::Collection(observation.Requirement.CollectionId));
            UNIT_ASSERT(candidate);
            TCacheTestAccess::DiscardCandidate(*fixture.Cache, candidate);
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeReturn ? 1 : 0);
        UNIT_ASSERT(observation.Published);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(ZeroByteHandleReturnNotifiesAfterPublication) {
        for (bool armed : { false, true }) {
            CheckHandleReturnAdmissionNotification(false, armed);
        }
    }

    Y_UNIT_TEST(ReservedHandleReturnNotifiesAfterPublication) {
        for (bool armed : { false, true }) {
            CheckHandleReturnAdmissionNotification(true, armed);
        }
    }

    void SeedLocalSpare(TTestCache & cache) {
        const auto candidate =
            AllocateCollection(cache, TCacheKey::Collection(TLogoBlobID(239, 240, 1)));
        UNIT_ASSERT(candidate);
        auto cacheOp = cache.BeginOperation();
        cacheOp.RecycleCandidate(candidate.CacheItem());
    }

    Y_UNIT_TEST(HandleReadinessPeekPreservesLocalSpare) {
        ui32 notifications = 0;
        TFixture fixture(5, 1);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        TVector<TCollectionCacheItem> held;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
            for (const auto item : held) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        for (ui32 index = 0; index < fixture.Capacity.HandleCount() - 2; ++index) {
            const auto item = AllocateCollection(
                *fixture.Cache, TCacheKey::Collection(TLogoBlobID(213, 214, index + 1)));
            UNIT_ASSERT(item);
            held.push_back(item);
        }
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, held.back());
        held.pop_back();
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        SeedLocalSpare(*fixture.Cache);
        const ui64 spare = TCacheTestAccess::SpareItem(*fixture.Cache, 0);
        UNIT_ASSERT(spare);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), 0);
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        const std::array locations{ MakePageLocation(0, 16) };
        const TLogoBlobID id(215, 216, 1);
        const TCacheHandleRequirement one{ id, {} };
        const TCacheHandleRequirement two{ id, locations };
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            UNIT_ASSERT(fixture.Cache->CanAllocateHandles({ &one, 1 }));
            UNIT_ASSERT(!fixture.Cache->CanAllocateHandles({ &two, 1 }));
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), 0);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), spare);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        }
    }

    Y_UNIT_TEST(WorkingSetReadinessPeekDoesNotReserveOrReclaim) {
        ui32 notifications = 0;
        TFixture fixture(5, 1);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(bytes));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(2 * bytes));
        const auto collection = MakeCollectionCacheItem(581, 582);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        const ui64 state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Raw();
        const ui64 free = AvailableFreeHandles(*fixture.Cache);
        const ui64 overall = fixture.Cache->OverallUsage();
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        fixture.Cache->ArmResourceWait();
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            UNIT_ASSERT(fixture.Cache->CanReserve(0));
            UNIT_ASSERT(fixture.Cache->CanReserve(bytes));
            UNIT_ASSERT(!fixture.Cache->CanReserve(bytes + 1));
            UNIT_ASSERT(!fixture.Cache->CanReserve(Max<ui64>()));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overall);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Raw(), state);
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), free);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
        }
        UNIT_ASSERT(fixture.Cache->ReclaimForAdmission(bytes + 1));
        UNIT_ASSERT(fixture.Cache->CanReserve(bytes + 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
    }

    Y_UNIT_TEST(ExplicitRetryReclaimsHandlesAfterReadOnlyPeek) {
        TFixture fixture(5, 1);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(bytes));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const auto collection = MakeCollectionCacheItem(583, 584);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        for (ui32 touch = 0; touch < 2; ++touch) {
            TTestCachePageRef held;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        }
        for (ui32 index = 0; index < fixture.Capacity.HandleCount() - 3; ++index) {
            const TLogoBlobID id(217, 218, index + 1);
            const auto item = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(item);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, item, MakeCollection(id)));
        }
        const TCacheHandleRequirement requirement{ TLogoBlobID(219, 220, 1), {} };
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT(!fixture.Cache->CanAllocateHandles({ &requirement, 1 }));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Frequency(), 2);
        for (ui32 step = 0; !fixture.Cache->CanAllocateHandles({ &requirement, 1 }); ++step) {
            UNIT_ASSERT(step < CacheTransitionWorkBatch);
            UNIT_ASSERT(fixture.Cache->ReclaimForAdmission(0));
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    void CheckGrowthHandleNotification(bool laterBatch, bool armBeforePublication) {
        struct TObservation {
            TTestCache* Cache = nullptr;
            TCollectionCacheItem Claimed;
            ui64 MinimumIndex = 0;
            ui32 Notifications = 0;
            bool Published = false;
            bool Unlocked = false;

            void Probe() noexcept {
                {
                    auto lock = TCacheTestAccess::LockHotResize(*Cache);
                    Unlocked = static_cast<bool>(lock);
                }
                Claimed =
                    AllocateCollection(*Cache, TCacheKey::Collection(TLogoBlobID(223, 224, 1)));
                Published = Claimed && Claimed.Index() >= MinimumIndex;
            }
        } observation;

        const ui8 addressBits = laterBatch ? 9 : 5;
        TFixture fixture(addressBits, 1, addressBits + 1);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        TTransition growth;
        TVector<TCollectionCacheItem> held;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
            if (observation.Claimed) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, observation.Claimed);
            }
            for (const auto item : held) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        const auto fillHandles = [&] {
            while (AvailableFreeHandles(*fixture.Cache) != 0) {
                const auto item = AllocateCollection(
                    *fixture.Cache, TCacheKey::Collection(TLogoBlobID(221, 222, held.size() + 1)));
                UNIT_ASSERT(item);
                held.push_back(item);
            }
        };
        fillHandles();
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        do {
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        } while (growth.Phase() == ETransitionPhase::InitializeGrowth);
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, addressBits + 1));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        observation.MinimumIndex = fixture.Capacity.HandleCount();
        if (laterBatch) {
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
            UNIT_ASSERT(growth.Phase() == ETransitionPhase::AppendGrowth);
            UNIT_ASSERT_VALUES_EQUAL(
                AvailableFreeHandles(*fixture.Cache), CacheTransitionWorkBatch);
            fillHandles();
            observation.MinimumIndex += CacheTransitionWorkBatch;
        }
        observation.Cache = fixture.Cache.Get();
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point != ECacheHookPoint::ResourcesAvailable) {
                    return;
                }
                auto& observation = *static_cast<TObservation*>(context);
                ++observation.Notifications;
                observation.Probe();
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforePublication) {
            fixture.Cache->ArmResourceWait();
        }
        TTransition idle;
        UNIT_ASSERT(!TCacheTestAccess::PublishFinalView(*fixture.Cache, idle));
        UNIT_ASSERT(!TCacheTestAccess::AppendFreeHandles(*fixture.Cache, idle));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 0);
        if (laterBatch) {
            UNIT_ASSERT(TCacheTestAccess::AppendFreeHandles(*fixture.Cache, growth));
        } else {
            UNIT_ASSERT(!TCacheTestAccess::AppendFreeHandles(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
        }
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforePublication);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        if (!armBeforePublication) {
            fixture.Cache->ArmResourceWait();
            const TCacheHandleRequirement requirement{ TLogoBlobID(223, 224, 1), {} };
            UNIT_ASSERT(fixture.Cache->CanAllocateHandles({ &requirement, 1 }));
            fixture.Cache->DisarmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        UNIT_ASSERT(observation.Published);
        UNIT_ASSERT(observation.Unlocked);
        UNIT_ASSERT(growth.Phase() == ETransitionPhase::FinalDrain);
        const ui64 afterPublication = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        UNIT_ASSERT(!TCacheTestAccess::AppendFreeHandles(*fixture.Cache, growth));
        UNIT_ASSERT(!TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), afterPublication);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));
    }

    Y_UNIT_TEST(FirstGrowthBatchNotifiesAfterHandlePublication) {
        for (bool armed : { false, true }) {
            CheckGrowthHandleNotification(false, armed);
        }
    }

    Y_UNIT_TEST(LaterGrowthBatchNotifiesAfterHandlePublication) {
        for (bool armed : { false, true }) {
            CheckGrowthHandleNotification(true, armed);
        }
    }

    void SeedWorkerSpare(TTestCache & cache, ui32 index) {
        std::thread worker([&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, index);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            SeedLocalSpare(cache);
        });
        worker.join();
    }

    TVector<TCollectionCacheItem> AllocateAvailableHandleCandidates(TTestCache & cache) {
        TVector<TCollectionCacheItem> held;
        const TCacheHandleRequirement requirement{ TLogoBlobID(225, 226, 1), {} };
        while (cache.CanAllocateHandles({ &requirement, 1 })) {
            const auto item = AllocateCollection(
                cache, TCacheKey::Collection(TLogoBlobID(227, 228, held.size() + 1)));
            UNIT_ASSERT(item);
            held.push_back(item);
        }
        return held;
    }

    Y_UNIT_TEST(RetiredPageSuppliesWorkerSpareOnlyUnderHandlePressure) {
        for (bool pressure : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(111, 112, 166), ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 1, 64, 'p', held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            TVector<TCollectionCacheItem> candidates;
            Y_DEFER {
                for (const auto candidate : candidates) {
                    TCacheTestAccess::DiscardCandidate(cache, candidate);
                }
            };
            if (pressure) {
                candidates = AllocateAvailableHandleCandidates(cache);
            }
            const auto initialSpare = CurrentThreadHazard().SpareItem.load();
            held.Drop();
            UNIT_ASSERT(cache.ReclaimCold());
            auto op = cache.BeginOperation();
            const auto spare = TCacheItem::FromRaw(op.SpaceOperation().Hazard().SpareItem.load());
            if (pressure) {
                UNIT_ASSERT_VALUES_EQUAL(spare.Index(), page.Index());
                UNIT_ASSERT_VALUES_EQUAL(spare.Version(), AdvanceItemVersion(page.Version()));
                const auto state = TCacheTestAccess::HandleState(cache, spare.Index());
                UNIT_ASSERT(spare.Matches(state) && state.IsBegin() && !state.Refs());
                UNIT_ASSERT_VALUES_EQUAL(op.TryAllocateHandle(), page.Index());
                op.DiscardCandidate(spare, EItemKind::Page, 0);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(spare.Raw(), initialSpare);
                UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsFree());
            }
        }
    }

    void CheckForeignSpareRecovery(bool controller) {
        struct TObservation {
            TTestCache* Cache = nullptr;
            ui32 Index = 0;
            ui32 Notifications = 0;
            bool Published = false;
        } observation;

        TFixture fixture(5, 2);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        SeedWorkerSpare(*fixture.Cache, 0);
        const auto spare = TCacheItem::FromRaw(TCacheTestAccess::SpareItem(*fixture.Cache, 0));
        UNIT_ASSERT(!spare.IsNull());
        auto held = AllocateAvailableHandleCandidates(*fixture.Cache);
        TCollectionCacheItem claimed;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
            if (claimed) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, claimed);
            }
            for (const auto item : held) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        const TCacheHandleRequirement requirement{ TLogoBlobID(229, 230, 1), {} };
        UNIT_ASSERT(!fixture.Cache->CanAllocateHandles({ &requirement, 1 }));
        observation.Cache = fixture.Cache.Get();
        observation.Index = spare.Index();
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    auto& observation = *static_cast<TObservation*>(context);
                    ++observation.Notifications;
                    observation.Published =
                        TCacheTestAccess::FreeCount(*observation.Cache) != 0
                        && TCacheTestAccess::HandleState(
                               *observation.Cache, observation.Index)
                               .IsFree();
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        fixture.Cache->ArmResourceWait();
        if (controller) {
            UNIT_ASSERT(fixture.Cache->ReclaimSpareHandle());
            UNIT_ASSERT(fixture.Cache->CanAllocateHandles({ &requirement, 1 }));
        }
        claimed =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(requirement.CollectionId));
        UNIT_ASSERT(claimed);
        UNIT_ASSERT_VALUES_EQUAL(claimed.Index(), spare.Index());
        UNIT_ASSERT_VALUES_EQUAL(claimed.Version(), spare.Version());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), 0);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 1);
        UNIT_ASSERT(observation.Published);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        UNIT_ASSERT(!fixture.Cache->ReclaimSpareHandle());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 1);
    }

    Y_UNIT_TEST(HandlePressureReclaimsColdBeforeForeignSpare) {
        TFixture fixture(5, 2);
        auto& cache = *fixture.Cache;
        TCacheTestAccess::ShrinkHotToMinimum(cache);
        SeedWorkerSpare(cache, 0);
        const ui64 spare = TCacheTestAccess::SpareItem(cache, 0);
        UNIT_ASSERT(spare);
        const auto collection = MakeCollectionCacheItem(47, 48);
        const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        auto held = AllocateAvailableHandleCandidates(cache);
        Y_DEFER {
            for (const auto item : held) {
                TCacheTestAccess::DiscardCandidate(cache, item);
            }
        };
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(cache), 0);
        const auto claimed =
            AllocateCollection(cache, TCacheKey::Collection(TLogoBlobID(229, 230, 1)));
        UNIT_ASSERT(claimed);
        held.push_back(claimed);
        UNIT_ASSERT_VALUES_EQUAL(claimed.Index(), page.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(cache, 0), spare);
    }

    Y_UNIT_TEST(HandlePressureReclaimsForeignSpare) {
        CheckForeignSpareRecovery(false);
    }

    Y_UNIT_TEST(ControllerHandlePressureReclaimsForeignSpare) {
        CheckForeignSpareRecovery(true);
    }

    Y_UNIT_TEST(HandleAllocationPreservesForeignSpareWithoutPressure) {
        TFixture fixture(5, 2);
        SeedWorkerSpare(*fixture.Cache, 0);
        const ui64 spare = TCacheTestAccess::SpareItem(*fixture.Cache, 0);
        UNIT_ASSERT(spare);
        const auto first =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(TLogoBlobID(231, 232, 1)));
        const auto second =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(TLogoBlobID(231, 232, 2)));
        UNIT_ASSERT(first && second);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), spare);
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, first);
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, second);
    }

    Y_UNIT_TEST(OwnerAndPressureRecoveryClaimSpareOnce) {
        for (ui32 attempt = 0; attempt < 32; ++attempt) {
            TFixture fixture(5, 2);
            TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
            SeedWorkerSpare(*fixture.Cache, 0);
            const auto spare = TCacheItem::FromRaw(TCacheTestAccess::SpareItem(*fixture.Cache, 0));
            UNIT_ASSERT(!spare.IsNull());
            auto held = AllocateAvailableHandleCandidates(*fixture.Cache);
            TCollectionCacheItem owner;
            TCollectionCacheItem pressure;
            Y_DEFER {
                if (owner) {
                    TCacheTestAccess::DiscardCandidate(*fixture.Cache, owner);
                }
                if (pressure) {
                    TCacheTestAccess::DiscardCandidate(*fixture.Cache, pressure);
                }
                for (const auto item : held) {
                    TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
                }
            };
            std::atomic<bool> start{ false };
            std::thread worker([&] {
                Y_ABORT_UNLESS(!HasCacheThreadIndex());
                TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
                Y_DEFER {
                    TCacheThreadTestAccess::ClearTestCache();
                };
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                owner = AllocateCollection(
                    *fixture.Cache, TCacheKey::Collection(TLogoBlobID(233, 234, 1)));
            });
            start.store(true, std::memory_order_release);
            pressure =
                AllocateCollection(*fixture.Cache, TCacheKey::Collection(TLogoBlobID(233, 234, 2)));
            worker.join();
            UNIT_ASSERT(static_cast<bool>(owner) != static_cast<bool>(pressure));
            UNIT_ASSERT_VALUES_EQUAL((owner ? owner : pressure).Index(), spare.Index());
            UNIT_ASSERT_VALUES_EQUAL((owner ? owner : pressure).Version(), spare.Version());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), 0);
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        }
    }

    void CheckSparePublication(bool armBeforePublication, EItemKind kind) {
        struct TObservation {
            TTestCache* Cache = nullptr;
            ui32 Notifications = 0;
            bool RearmedBeforeStore = false;
            bool Published = false;

            void Probe() noexcept {
                if (TCacheTestAccess::SpareItem(*Cache, 0) == 0) {
                    RearmedBeforeStore = true;
                    Cache->ArmResourceWait();
                } else {
                    Published = true;
                }
            }
        } observation;

        TFixture fixture(5, 1);
        TCacheItem candidate;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
            if (!candidate.IsNull()) {
                if (kind == EItemKind::Page) {
                    TCacheTestAccess::DiscardCandidate(
                        *fixture.Cache, TPageCacheItem::FromValidated(candidate));
                } else {
                    TCacheTestAccess::DiscardCandidate(
                        *fixture.Cache, TCollectionCacheItem::FromValidated(candidate));
                }
            }
        };
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            if (kind == EItemKind::Page) {
                constexpr ui64 size = 64;
                candidate = cacheOp.TryAllocateReservedItem(size + TSharedData::OverheadSize, 1);
                UNIT_ASSERT(!candidate.IsNull());
                const auto hashHigh16 = static_cast<ui16>(HashPageKey({}, 1) >> 16);
                cacheOp.Items().InitializePage(
                    candidate, {}, 1, hashHigh16, size, NTable::NPage::EPage::DataPage, 0,
                    EStickyState::None, true, false);
            } else {
                candidate = cacheOp.Allocate();
                UNIT_ASSERT(!candidate.IsNull());
                const TLogoBlobID id(235, 236, 1);
                cacheOp.Items().InitializeCollection(
                    candidate, id, static_cast<ui16>(HashCollectionKey(id) >> 16));
            }
        }
        observation.Cache = fixture.Cache.Get();
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point != ECacheHookPoint::ResourcesAvailable) {
                    return;
                }
                auto& observation = *static_cast<TObservation*>(context);
                ++observation.Notifications;
                observation.Probe();
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforePublication) {
            fixture.Cache->ArmResourceWait();
        }
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            cacheOp.RecycleCandidate(candidate);
            candidate = {};
        }
        const bool refundsReservation = kind == EItemKind::Page;
        UNIT_ASSERT_VALUES_EQUAL(
            observation.Notifications, armBeforePublication ? (refundsReservation ? 2 : 1) : 0);
        if (!armBeforePublication) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT(observation.Published);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + observation.Notifications);
        UNIT_ASSERT_VALUES_EQUAL(
            observation.RearmedBeforeStore, refundsReservation && armBeforePublication);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        UNIT_ASSERT(fixture.Cache->ReclaimSpareHandle());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::FreeCount(*fixture.Cache), fixture.Capacity.HandleCount() - 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
    }

    Y_UNIT_TEST(SpareRecycleNotifiesAfterPublication) {
        for (auto kind : { EItemKind::Collection, EItemKind::Page }) {
            for (bool armed : { false, true }) {
                CheckSparePublication(armed, kind);
            }
        }
    }

    Y_UNIT_TEST(SpareRecoveryQuarantinesShrinkCutHandles) {
        TFixture fixture(6, 2);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(5, 4096, 0, 2, target));
        TVector<TCollectionCacheItem> held;
        Y_DEFER {
            for (const auto item : held) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        for (ui32 index = 0; index < target.HandleCount() - 2; ++index) {
            const auto item = AllocateCollection(
                *fixture.Cache, TCacheKey::Collection(TLogoBlobID(237, 238, index + 1)));
            UNIT_ASSERT(item);
            UNIT_ASSERT(item.Index() < target.HandleCount());
            held.push_back(item);
        }
        SeedLocalSpare(*fixture.Cache);
        SeedWorkerSpare(*fixture.Cache, 0);
        const std::array spares{
            TCacheItem::FromRaw(TCacheTestAccess::SpareItem(*fixture.Cache, 0)),
            TCacheItem::FromRaw(TCacheTestAccess::SpareItem(*fixture.Cache, 1)),
        };
        for (const auto spare : spares) {
            UNIT_ASSERT(!spare.IsNull() && spare.Index() >= target.HandleCount());
        }
        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, target, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, target.AddressBits));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            UNIT_ASSERT_VALUES_EQUAL(cacheOp.SpaceOperation().TryAllocateHandle(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), 0);
        UNIT_ASSERT(fixture.Cache->ReclaimSpareHandle());
        UNIT_ASSERT(fixture.Cache->ReclaimSpareHandle());
        UNIT_ASSERT(!fixture.Cache->ReclaimSpareHandle());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), 0);
        for (const auto spare : spares) {
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, spare.Index()).IsFree());
        }
        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, shrink));
    }

    void CheckGuardDrainNotification(bool finalDrain, bool armBeforeDrain, bool nested) {
        struct TObservation {
            TTestCache* Cache = nullptr;
            TSpaceHazard* Hazard = nullptr;
            ui64 PublishedGeneration = 0;
            ui32 Notifications = 0;
            bool Inactive = true;
            bool CurrentView = true;

            void Probe() noexcept {
                Inactive &= !SpaceHazardIsActive(Hazard->State.load(std::memory_order_acquire));
                auto cacheOp = Cache->BeginOperation();
                CurrentView &= cacheOp.SpaceOperation().EntryGeneration() == PublishedGeneration;
            }
        } observation;

        TFixture fixture(5, 1, 6);
        TTransition growth;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
        };
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        if (finalDrain) {
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
            UNIT_ASSERT(
                TCacheTestAccess::BeginBucketResize(
                    *fixture.Cache, fixture.ReservedCapacity.AddressBits));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);
        }
        observation.Cache = fixture.Cache.Get();
        observation.Hazard = &CurrentThreadHazard();
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point != ECacheHookPoint::ResourcesAvailable) {
                    return;
                }
                auto& observation = *static_cast<TObservation*>(context);
                ++observation.Notifications;
                observation.Probe();
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        ui64 generation = 0;
        {
            auto original = fixture.Cache->BeginOperation();
            auto moved = std::move(original);
            if (finalDrain) {
                UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
            } else {
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            }
            observation.PublishedGeneration =
                TCacheTestAccess::CurrentSpaceState(*fixture.Space).Generation();
            UNIT_ASSERT(
                moved.SpaceOperation().EntryGeneration() != observation.PublishedGeneration);
            generation = fixture.Cache->AdmissionGeneration();
            if (armBeforeDrain) {
                fixture.Cache->ArmResourceWait();
            }
            if (nested) {
                auto inner = fixture.Cache->BeginOperation();
                UNIT_ASSERT(!TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
                UNIT_ASSERT_VALUES_EQUAL(
                    SpaceHazardActiveCount(observation.Hazard->State.load()), 2);
            } else {
                UNIT_ASSERT(!TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
            }
            const ui64 state = observation.Hazard->State.load(std::memory_order_acquire);
            UNIT_ASSERT(state & SpaceHazardDrainWaiter);
            UNIT_ASSERT_VALUES_EQUAL(SpaceHazardActiveCount(state), 1);
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        }
        UNIT_ASSERT(
            !SpaceHazardIsActive(observation.Hazard->State.load(std::memory_order_acquire)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + armBeforeDrain);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeDrain ? 1 : 0);
        if (!armBeforeDrain) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeDrain ? 1 : 0);
        UNIT_ASSERT(observation.Inactive && observation.CurrentView);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + armBeforeDrain);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        if (!finalDrain) {
            UNIT_ASSERT(
                TCacheTestAccess::BeginBucketResize(
                    *fixture.Cache, fixture.ReservedCapacity.AddressBits));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));
    }

    Y_UNIT_TEST(MigrationGuardDrainNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckGuardDrainNotification(false, armed, false);
        }
    }

    Y_UNIT_TEST(FinalGuardDrainNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckGuardDrainNotification(true, armed, false);
        }
    }

    Y_UNIT_TEST(NestedMovedGuardDrainNotifiesOnlyAfterLastExit) {
        for (bool finalDrain : { false, true }) {
            CheckGuardDrainNotification(finalDrain, true, true);
        }
    }

    void CheckQuietGuardExit(bool currentGeneration) {
        ui32 notifications = 0;
        TFixture fixture(5, 1, 6);
        TTransition growth;
        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
        };
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        if (currentGeneration) {
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
            auto guard = fixture.Cache->BeginOperation();
            UNIT_ASSERT_VALUES_EQUAL(
                guard.SpaceOperation().EntryGeneration(),
                TCacheTestAccess::CurrentSpaceState(*fixture.Space).Generation());
            UNIT_ASSERT(!(CurrentThreadHazard().State.load() & SpaceHazardDrainWaiter));
        } else {
            {
                auto guard = fixture.Cache->BeginOperation();
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            }
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        }
        UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        UNIT_ASSERT(
            TCacheTestAccess::BeginBucketResize(
                *fixture.Cache, fixture.ReservedCapacity.AddressBits));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
    }

    Y_UNIT_TEST(UnregisteredGuardExitDoesNotNotify) {
        CheckQuietGuardExit(false);
    }

    Y_UNIT_TEST(CurrentGenerationGuardExitDoesNotNotify) {
        CheckQuietGuardExit(true);
    }

    Y_UNIT_TEST(ReviewR15DuplicateBatchNeedsOneHandle) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 124);
        TCollectionCacheItem collection;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert(TCollectionLocation{ .Id = id }, collection, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        TVector<TTestCachePageRef> held;
        for (ui64 offset = 100; AvailableFreeHandles(*fixture.Cache) > 1; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            TTestCachePageRef page;
            UNIT_ASSERT(fixture.Cache->Find(collection, offset, page) == ECacheResultStatus::Hit);
            held.push_back(std::move(page));
        }
        const std::array locations{ MakePageLocation(1), MakePageLocation(2) };
        const TCacheHandleRequirement requirement{ id, locations };
        const ui64 bytesBefore = fixture.Cache->PayloadUsage();
        UNIT_ASSERT(!fixture.Cache->CanAllocateHandles({ &requirement, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytesBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);

        std::atomic<ui32> completed = 0, ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 2; ++index) {
            requests.emplace_back(
                locations[0], new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        const TCacheHandleRequirement pending{ id, { &locations[0], 1 } };
        UNIT_ASSERT(fixture.Cache->CanAllocateHandles({ &pending, 1 }));
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(1)));
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
    }

    Y_UNIT_TEST(ReviewR15PresenceRaceReportsOnlyCompletedAdmissions) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 125);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        const auto source = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 2));
        TVector<TTestCachePageRef> held;
        TTestCachePageRef first;
        UNIT_ASSERT(fixture.Cache->Find(collection, 1, first) == ECacheResultStatus::Hit);
        TTestCachePageRef second;
        UNIT_ASSERT(fixture.Cache->Find(collection, 2, second) == ECacheResultStatus::Hit);
        for (ui64 offset = 100; AvailableFreeHandles(*fixture.Cache) != 0; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            TTestCachePageRef page;
            UNIT_ASSERT(fixture.Cache->Find(collection, offset, page) == ECacheResultStatus::Hit);
            held.push_back(std::move(page));
        }

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Source;
            TTestCachePageRef& SourceHold;
            TTestCachePageRef Replacement;
            bool Evicted = false;
        } context{ *fixture.Cache, collection, source, first, {}, false };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::AfterPageBatchPrepared && !ctx.Evicted) {
                    ctx.Evicted = true;
                    ctx.SourceHold.Drop();
                    if (TCacheTestAccess::HandleState(ctx.Cache, ctx.Source.Index()).IsHot()) {
                        Y_ABORT_UNLESS(TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Source));
                    }
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::EraseCold(
                            ctx.Cache, MakeColdItem(ctx.Cache, ctx.Source.Index())));
                    InsertReadyPage(ctx.Cache, TCacheKey::Page(ctx.Collection, 9000));
                    Y_ABORT_UNLESS(
                        ctx.Cache.Find(ctx.Collection, 9000, ctx.Replacement)
                        == ECacheResultStatus::Hit);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        const auto before = fixture.Cache->Stats();
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(MakePageLocation(offset), MakeIntrusive<TPageFetchWaiter>());
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        UNIT_ASSERT(context.Evicted);
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::NoResource);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().RequestedPages, before.RequestedPages + 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().HitPages, before.HitPages + 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().MissPages, before.MissPages);

        context.Replacement.Drop();
        TTestCachePageRequest retry(MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &retry, 1 }, true, true));
        UNIT_ASSERT(retry.Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(MakeFetchReady(retry.Fetch(), MakePageData(1)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().RequestedPages, before.RequestedPages + 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().MissPages, before.MissPages + 1);
    }

    void CheckPreloadHandlePressure(ui32 freeHandles) {
        TFixture fixture;
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * pageBytes));
        const TLogoBlobID id(83, 84, 126);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        const auto resident = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 100));
        TVector<TCollectionCacheItem> metadata;
        for (ui64 value = 1000; AvailableFreeHandles(*fixture.Cache) > freeHandles; ++value) {
            const TLogoBlobID fillerId(83, 84, value);
            const auto filler = AllocateCollection(*fixture.Cache, TCacheKey::Collection(fillerId));
            UNIT_ASSERT(fixture.Cache->MakeReady(filler, MakeCollection(fillerId)));
            metadata.push_back(filler);
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freeHandles);
        const ui64 bytes = fixture.Cache->PayloadUsage();
        const ui64 reservations = fixture.Cache->ReservedBytes();
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(MakePageLocation(offset), MakeIntrusive<TPageFetchWaiter>());
        }
        UNIT_ASSERT(fixture.Cache->CanReserve(2 * pageBytes));
        UNIT_ASSERT(!fixture.Cache->FindOrInsertInMemoryPreloadBatch(collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freeHandles);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), reservations);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), 0);
        AssertPageHit(*fixture.Cache, TCacheKey::Page(collection, 100), resident);
        for (auto filler : metadata) {
            const auto state = TCacheTestAccess::HandleState(*fixture.Cache, filler.Index());
            UNIT_ASSERT(filler.Matches(state) && state.IsSticky());
        }
    }

    Y_UNIT_TEST(PreloadDoesNotEvictToAllocateHandles) {
        CheckPreloadHandlePressure(0);
    }

    Y_UNIT_TEST(PreloadRollsBackPartialHandleAllocationWithoutEviction) {
        CheckPreloadHandlePressure(1);
    }

    void CheckPreloadByteReservationWaitsForRoom(bool regularOwned, bool cold = false) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui32 size = 4096;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        const auto keep = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 1), ECacheMode::TryKeepInMemory);
        const auto regular = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 2), ECacheMode::Regular);
        const ui64 metadata = cache.MetadataBytes();
        UNIT_ASSERT_LT(metadata, bytes);
        const ui64 limit = 5 * bytes + metadata;
        UNIT_ASSERT(cache.UpdateCurrentLimit(limit));
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(limit));
        UNIT_ASSERT(ConfigureInMemory(cache, 2 * bytes));
        cache.EnforceCurrentLimit();
        TTestCachePageRef keepRef;
        const auto protectedPage = InsertOwnedSizedPage(cache, keep, 0, size, 'k', keepRef);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, protectedPage));
        keepRef.Drop();
        TTestCachePageRef held;
        const ui32 regularSize =
            static_cast<ui32>(limit - bytes - NActors::TSharedData::OverheadSize);
        const auto victim = InsertOwnedSizedPage(cache, regular, 0, regularSize, 'r', held);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, victim.Index()).IsHot());
        if (cold) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, victim));
        }
        if (!regularOwned) {
            held.Drop();
        }
        UNIT_ASSERT_GE(cache.InMemoryLimit(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), cache.CurrentLimit());
        UNIT_ASSERT_GT(cache.PayloadUsage() + bytes, cache.CurrentLimit());
        TTestCachePageRequest request(MakePageLocation(1, size), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!cache.FindOrInsertInMemoryPreloadBatch(keep, { &request, 1 }));
        const auto state = TCacheTestAccess::HandleState(cache, protectedPage.Index());
        UNIT_ASSERT(protectedPage.Matches(state) && state.IsInMemoryCold());
        UNIT_ASSERT(victim.Matches(TCacheTestAccess::HandleState(cache, victim.Index())));
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), limit);

        if (regularOwned) {
            UNIT_ASSERT(!cache.ReclaimRegularForInMemory(bytes, bytes));
            UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), limit);
            held.Drop();
        }
        UNIT_ASSERT(cache.ReclaimRegularForInMemory(bytes, bytes));
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, victim.Index()).IsFree());
        UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch(keep, { &request, 1 }));
        UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 2 * bytes);
        UNIT_ASSERT(FailFetch(request.Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), bytes);
        TTestCachePageRef found;
        UNIT_ASSERT(cache.Find(keep, 0, found) == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.CacheItem() == protectedPage && found.data()[0] == 'k');
    }

    Y_UNIT_TEST(PreloadWaitsForBytesWithRegularHotVictim) {
        CheckPreloadByteReservationWaitsForRoom(false);
    }

    Y_UNIT_TEST(PreloadWaitsForBytesWithReferencedRegularPage) {
        CheckPreloadByteReservationWaitsForRoom(true);
    }

    Y_UNIT_TEST(PreloadMaintenanceReclaimsRegularCold) {
        CheckPreloadByteReservationWaitsForRoom(false, true);
    }

    Y_UNIT_TEST(PreloadMaintenanceMovesResidentBeforeEvictingIt) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto moving = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 11), ECacheMode::Regular);
        const auto regular = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 12), ECacheMode::Regular);
        const ui64 limit = 4 * bytes + cache.MetadataBytes();
        UNIT_ASSERT(cache.UpdateCurrentLimit(limit));
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(limit));
        UNIT_ASSERT(ConfigureInMemory(cache, 2 * bytes));

        const auto resident = InsertReadyPage(cache, TCacheKey::Page(moving, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, resident));
        TTestCachePageRef held;
        const ui32 regularSize = static_cast<ui32>(3 * bytes - NActors::TSharedData::OverheadSize);
        const auto victim = InsertOwnedSizedPage(cache, regular, 0, regularSize, 'r', held);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 4 * bytes);
        UNIT_ASSERT(!cache.CanReserve(bytes, true));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(moving, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(cache, resident.Index())
                .IsColdInTier(ECacheTier::Regular));

        TTestCachePageRequest request(MakePageLocation(0), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!cache.FindOrInsertInMemoryPreloadBatch(moving, { &request, 1 }));
        UNIT_ASSERT(cache.ReclaimRegularForInMemory(bytes, bytes));
        const auto state = TCacheTestAccess::HandleState(cache, resident.Index());
        UNIT_ASSERT(resident.Matches(state) && state.IsInMemoryCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, victim.Index()).IsFree());
        UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch(moving, { &request, 1 }));
        UNIT_ASSERT(FailFetch(request.Fetch()));

        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(moving, ECacheMode::Regular));
        UNIT_ASSERT(cache.BeginOperation().Eviction().ReclaimCold(ECacheTier::InMemory));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(cache, resident.Index())
                .IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 0);
    }

    Y_UNIT_TEST(RegularReclaimReportsAnEvictedPageThatDidNotFitInMemory) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto moving = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 13), ECacheMode::Regular);
        UNIT_ASSERT(ConfigureInMemory(cache, bytes / 2));
        const auto resident = InsertReadyPage(cache, TCacheKey::Page(moving, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, resident));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(moving, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(cache.ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, resident.Index()).IsFree());
    }

    Y_UNIT_TEST(RegularReclaimPreservesInMemoryPageThatTakesTheLastSlot) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        // Give both pages in-memory credit while preserving the initial one-slot Cold ring
        UNIT_ASSERT(cache.UpdateInMemoryLimit(3 * bytes));
        TCacheTestAccess::WithSpace(cache, [](TSpaceOperation& spaceOp) {
            UNIT_ASSERT_VALUES_EQUAL(
                spaceOp.View().Tiers[ECacheTier::InMemory].ColdStorage.SlotCount, 1);
        });
        const auto regular = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 16), ECacheMode::Regular);
        const auto keep = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 17), ECacheMode::TryKeepInMemory);
        const auto moving = InsertReadyPage(cache, TCacheKey::Page(regular, 0));
        const auto resident = InsertReadyPage(cache, TCacheKey::Page(keep, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, moving));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(regular, ECacheMode::TryKeepInMemory));

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Moving;
            TPageCacheItem Resident;
            bool Filled = false;
        } context{ cache, moving, resident };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::BeforeInMemoryRingPut
                    && item == ctx.Moving.CacheItem()
                    && !ctx.Filled)
                {
                    ctx.Filled = true;
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Resident));
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        UNIT_ASSERT(cache.ReclaimCold());
        UNIT_ASSERT(context.Filled);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, moving.Index()).IsFree());
        const auto state = TCacheTestAccess::HandleState(cache, resident.Index());
        UNIT_ASSERT(resident.Matches(state) && state.IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdEntries(cache, ECacheTier::InMemory), 1);
    }

    Y_UNIT_TEST(InMemoryMaintenanceContinuesPastAnEmptyReclaimChunk) {
        for (const bool cold : { false, true }) {
            TFixture fixture(10);
            auto& cache = *fixture.Cache;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(83, 85, 18), ECacheMode::Regular);
            const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
            if (cold) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            }
            const ui64 raw =
                cold ? MakeColdItem(cache, page.Index()).Raw() : page.CacheItem().Raw();
            TCacheTestAccess::WithSpace(cache, [&](TSpaceOperation& spaceOp) {
                const auto& regular = spaceOp.View().Tiers[ECacheTier::Regular];
                const auto& storage = cold ? regular.ColdStorage : regular.HotStorage;
                bool removed = false;
                for (ui64 slot = 0; slot < storage.SlotCount; ++slot) {
                    ui64 expected = raw;
                    if (storage.Slots[slot].compare_exchange_strong(expected, 0)) {
                        removed = true;
                        break;
                    }
                }
                UNIT_ASSERT(removed);
                const ui64 afterFirstChunk =
                    cold ? CacheTransitionWorkBatch : CacheTransitionWorkBatch / HotLevelCount;
                const auto hot = regular.MakeHotRing(EHotLevel::L0);
                UNIT_ASSERT_LT(afterFirstChunk, cold ? storage.SlotCount : hot.Capacity());
                auto* slots = cold ? storage.Slots : TCacheTestAccess::RingSlots(hot);
                UNIT_ASSERT_VALUES_EQUAL(slots[afterFirstChunk].exchange(raw), 0);
            });

            TInMemoryReclaimScan scan;
            UNIT_ASSERT(!cache.ReclaimRegularTo(0, 0, &scan));
            UNIT_ASSERT(scan.HasMore());
            UNIT_ASSERT(cache.ReclaimRegularTo(0, 0, &scan));
            UNIT_ASSERT(!scan.HasMore());
            UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsFree());
        }
    }

    Y_UNIT_TEST(InMemoryMaintenanceParksAfterScanningPinnedPages) {
        TFixture fixture(10);
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 19), ECacheMode::Regular);
        const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        auto held = TCacheTestAccess::AcquireStructural(cache, page.CacheItem());
        UNIT_ASSERT(held);

        TInMemoryReclaimScan scan;
        UNIT_ASSERT(!cache.ReclaimRegularTo(0, 0, &scan));
        UNIT_ASSERT(scan.HasMore());
        for (ui32 step = 0; step < 32 && scan.HasMore(); ++step) {
            UNIT_ASSERT(!cache.ReclaimRegularTo(0, 0, &scan));
        }
        UNIT_ASSERT(!scan.HasMore());
        UNIT_ASSERT(!cache.ReclaimRegularTo(0, 0, &scan));
        UNIT_ASSERT(!scan.HasMore());
        held.Drop();
        scan.Reset();
        for (ui32 step = 0; step < 32; ++step) {
            if (cache.ReclaimRegularTo(0, 0, &scan)) {
                break;
            }
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsFree());
    }

    Y_UNIT_TEST(PreloadMaintenanceReleasesStaleInMemoryCreditWithoutEviction) {
        for (bool pageLimited : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            constexpr ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT(ConfigureInMemory(cache, (pageLimited ? 4 : 2) * bytes));
            const auto moving = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(83, 85, 14), ECacheMode::TryKeepInMemory);
            const auto keep = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(83, 85, 15), ECacheMode::TryKeepInMemory);
            const auto resident = InsertReadyPage(cache, TCacheKey::Page(moving, 0));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, resident));
            const auto protectedPage = InsertReadyPage(cache, TCacheKey::Page(keep, 0));
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 2 * bytes);
            TVector<TInMemoryReservation> credits;
            if (pageLimited) {
                const ui64 freePages = cache.BeginOperation().InMemoryTierRoom().Pages;
                for (ui64 index = 0; index < freePages; ++index) {
                    auto credit = TCacheTestAccess::ReserveInMemoryCandidate(cache, 1);
                    UNIT_ASSERT(credit);
                    credits.push_back(std::move(credit));
                }
                const auto room = cache.BeginOperation().InMemoryTierRoom();
                UNIT_ASSERT_VALUES_EQUAL(room.Pages, 0);
                UNIT_ASSERT_GE(room.Bytes, bytes);
            }
            UNIT_ASSERT(cache.SetCollectionPagesCacheMode(moving, ECacheMode::Regular));
            UNIT_ASSERT(cache.ReclaimStaleInMemory(bytes));
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), bytes + credits.size());
            const auto state = TCacheTestAccess::HandleState(cache, resident.Index());
            UNIT_ASSERT(resident.Matches(state) && state.IsColdInTier(ECacheTier::Regular));
            AssertPageHit(cache, TCacheKey::Page(keep, 0), protectedPage);
        }
    }

    Y_UNIT_TEST(PreloadHitsUseFreeCreditsWithoutReclaimingInMemoryPartners) {
        for (bool batch : { false, true }) {
            for (bool freeCredit : { false, true }) {
                TFixture fixture;
                auto& cache = *fixture.Cache;
                constexpr ui32 size = 4096;
                const ui64 bytes = size + TSharedData::OverheadSize;
                const auto keep = CreateModeCollection(
                    cache, fixture.Registry, TLogoBlobID(83, 85, 5), ECacheMode::TryKeepInMemory);
                const auto regular = CreateModeCollection(
                    cache, fixture.Registry, TLogoBlobID(83, 85, 6), ECacheMode::Regular);
                UNIT_ASSERT(cache.UpdateSoftLimitOverride(10 * bytes + cache.MetadataBytes()));
                UNIT_ASSERT(ConfigureInMemory(cache, 2 * bytes));
                std::array<TPageCacheItem, 2> partners;
                for (ui32 offset = 0; offset < partners.size(); ++offset) {
                    TTestCachePageRef ref;
                    partners[offset] = InsertOwnedSizedPage(cache, keep, offset, size, 'k', ref);
                    UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, partners[offset]));
                    ref.Drop();
                }
                TTestCachePageRef owner;
                const auto page = InsertOwnedSizedPage(cache, regular, 0, size, 'r', owner);
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
                UNIT_ASSERT(
                    cache.SetCollectionPagesCacheMode(regular, ECacheMode::TryKeepInMemory));
                if (freeCredit) {
                    UNIT_ASSERT(
                        TCacheTestAccess::EraseCold(
                            cache, MakeColdItem(cache, partners[0].Index())));
                }
                if (batch) {
                    TTestCachePageRequest request(
                        MakePageLocation(0, size), MakeIntrusive<TPageFetchWaiter>());
                    UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch(regular, { &request, 1 }));
                    UNIT_ASSERT(request.Status() == ECacheResultStatus::Hit);
                    UNIT_ASSERT(request.Page().CacheItem() == page);
                    UNIT_ASSERT_VALUES_EQUAL(request.Page().data(), owner.data());
                } else {
                    TTestCachePageRef found;
                    UNIT_ASSERT(
                        TCacheTestAccess::FindForPreload(cache, regular, 0, found)
                        == ECacheResultStatus::Hit);
                    UNIT_ASSERT(found.CacheItem() == page);
                    UNIT_ASSERT_VALUES_EQUAL(found.data(), owner.data());
                }
                for (ui32 index = freeCredit ? 1 : 0; index < partners.size(); ++index) {
                    const auto state =
                        TCacheTestAccess::HandleState(cache, partners[index].Index());
                    UNIT_ASSERT(partners[index].Matches(state) && state.IsInMemoryCold());
                }
                const auto state = TCacheTestAccess::HandleState(cache, page.Index());
                UNIT_ASSERT(
                    state.IsColdInTier(freeCredit ? ECacheTier::InMemory : ECacheTier::Regular));
                UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 2 * bytes);
                UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
            }
        }
    }

    Y_UNIT_TEST(PreloadColdHitRoutesAConcurrentReheat) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 8), ECacheMode::Regular);
        UNIT_ASSERT(ConfigureInMemory(cache, 2 * (4096 + TSharedData::OverheadSize)));
        TTestCachePageRef owner;
        const auto page = InsertOwnedSizedPage(cache, collection, 0, 4096, 'r', owner);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        owner.Drop();

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Page;
            bool Visited = false;
        } context{ cache, collection, page };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::AfterColdRefAcquired
                    || item != ctx.Page.CacheItem()
                    || ctx.Visited)
                {
                    return;
                }
                ctx.Visited = true;
                TTestCachePageRef heated;
                Y_ABORT_UNLESS(
                    ctx.Cache.Find(ctx.Collection, 0, heated)
                    == ECacheResultStatus::Hit);
                Y_ABORT_UNLESS(ctx.Cache.SetCollectionPagesCacheMode(
                    ctx.Collection, ECacheMode::TryKeepInMemory));
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCachePageRef found;
        UNIT_ASSERT(
            TCacheTestAccess::FindForPreload(cache, collection, 0, found)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(context.Visited && found.CacheItem() == page);
        found.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(cache, page.Index()).IsHotInTier(ECacheTier::InMemory));
        const ui32 routed = TCacheTestAccess::WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            const auto& storage = spaceOp.View().Tiers[ECacheTier::InMemory].HotStorage;
            ui32 count = 0;
            for (ui64 slot = 0; slot < storage.SlotCount; ++slot) {
                count +=
                    storage.Slots[slot].load(std::memory_order_relaxed) == page.CacheItem().Raw();
            }
            return count;
        });
        UNIT_ASSERT_VALUES_EQUAL(routed, 1);
    }

    Y_UNIT_TEST(PreloadCompletionReclaimsInMemoryOnlyAfterRealDemandJoins) {
        for (bool demand : { false, true }) {
            for (bool delayed : { false, true }) {
                TFixture fixture;
                auto& cache = *fixture.Cache;
                constexpr ui32 size = 4096;
                const ui64 bytes = size + TSharedData::OverheadSize;
                const auto collection = CreateModeCollection(
                    cache, fixture.Registry, TLogoBlobID(83, 85, 7), ECacheMode::TryKeepInMemory);
                UNIT_ASSERT(cache.UpdateSoftLimitOverride(10 * bytes + cache.MetadataBytes()));
                UNIT_ASSERT(ConfigureInMemory(cache, 2 * bytes));
                TTestCachePageRef ref;
                const auto partner = InsertOwnedSizedPage(cache, collection, 0, size, 'k', ref);
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, partner));
                ref.Drop();
                TTestCachePageRef result;
                auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, result);
                TTestCachePageRequest preload(MakePageLocation(1, size), waiter);
                UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch(collection, { &preload, 1 }));
                const auto page = preload.Fetch().CacheItem();
                auto guard = delayed ? TCacheTestAccess::AcquireStructural(cache, page.CacheItem())
                                     : TTestCacheItemRef{};
                auto subscribe = [&] {
                    TTestCachePageRequest request(
                        MakePageLocation(1, size), MakeIntrusive<TPageFetchWaiter>());
                    UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &request, 1 }));
                    UNIT_ASSERT(request.Status() == ECacheResultStatus::Pending);
                };
                if (demand && !delayed) {
                    subscribe();
                }
                // The limit changes before completion, without a separate maintenance pass
                UNIT_ASSERT(cache.UpdateInMemoryLimit(bytes));
                UNIT_ASSERT(MakeFetchReady(preload.Fetch(), TSharedData::Copy(TString(size, 'p'))));
                if (delayed) {
                    UNIT_ASSERT(!waiter->Ready());
                    if (demand) {
                        subscribe();
                    }
                    guard.Drop();
                }
                UNIT_ASSERT(waiter->Ready() && result && result.data()[0] == 'p');
                const auto before = TCacheTestAccess::HandleState(cache, partner.Index());
                const auto after = TCacheTestAccess::HandleState(cache, result.CacheItem().Index());
                if (demand) {
                    UNIT_ASSERT(before.IsFree());
                    UNIT_ASSERT(after.Tier() == ECacheTier::InMemory);
                } else {
                    UNIT_ASSERT(partner.Matches(before) && before.IsInMemoryCold());
                    UNIT_ASSERT(after.IsColdInTier(ECacheTier::Regular));
                }
                UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), bytes);
                UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
            }
        }
    }

    Y_UNIT_TEST(PendingPreloadBuffersPreserveInMemoryUntilResidentPublication) {
        for (bool delayed : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            constexpr ui32 size = 4096;
            const ui64 bytes = size + TSharedData::OverheadSize;
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(83, 85, 3), ECacheMode::TryKeepInMemory);
            UNIT_ASSERT(cache.UpdateSoftLimitOverride(10 * bytes + cache.MetadataBytes()));
            UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
            TVector<TPageCacheItem> protectedPages;
            for (ui32 offset = 0; offset < 3; ++offset) {
                TTestCachePageRef ref;
                const auto page = InsertOwnedSizedPage(cache, collection, offset, size, 'k', ref);
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
                ref.Drop();
                protectedPages.push_back(page);
            }
            TTestCachePageRef result;
            auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, result);
            TTestCachePageRequest request(MakePageLocation(3, size), waiter);
            UNIT_ASSERT(cache.FindOrInsertInMemoryPreloadBatch(collection, { &request, 1 }));
            const auto page = request.Fetch().CacheItem();
            auto subscriber = delayed ? TCacheTestAccess::AcquireStructural(cache, page.CacheItem())
                                      : TTestCacheItemRef{};
            auto data = TSharedData::Copy(TString(size, 'p'));
            auto pending = cache.TrackPendingBuffers();
            pending.AccountBuffer(cache.Accounting(), data);
            UNIT_ASSERT_VALUES_EQUAL(cache.PendingBufferBytes(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryLimit(), 4 * bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 4 * bytes);
            // GC can run between BIO allocation, its statistics event and delivery of the actual data
            for (ui32 step = 0; step < 100; ++step) {
                cache.RunMaintenance();
            }
            for (auto kept : protectedPages) {
                const auto state = TCacheTestAccess::HandleState(cache, kept.Index());
                UNIT_ASSERT(kept.Matches(state) && state.IsInMemoryCold());
            }
            UNIT_ASSERT(MakeFetchReady(request.Fetch(), std::move(data), &pending));
            if (delayed) {
                UNIT_ASSERT(!waiter->Ready());
                UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsPending());
                UNIT_ASSERT_VALUES_EQUAL(cache.PendingBufferBytes(), bytes);
                UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryLimit(), 4 * bytes);
                subscriber.Drop();
            }
            UNIT_ASSERT(waiter->Ready() && result && result.data()[0] == 'p');
            UNIT_ASSERT_VALUES_EQUAL(cache.PendingBufferBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 4 * bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryLimit(), 4 * bytes);
        }
    }

    Y_UNIT_TEST(UnallocatedReservationsDoNotHideExternalBufferBytes) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 85, 4), ECacheMode::Regular);
        const ui64 bytes = 4096 + TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(10 * bytes + cache.MetadataBytes()));
        auto external = TSharedData::Uninitialized(4096);
        auto charge = cache.TrackMetadataBuffers();
        charge.AccountBuffer(cache.Accounting(), external);
        Y_DEFER {
            charge.Reset(cache.Accounting());
        };
        UNIT_ASSERT_VALUES_EQUAL(cache.RetentionLimit(), 9 * bytes);
        TTestCachePageRequest request(MakePageLocation(0), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &request, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.PendingBufferBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.RetentionLimit(), 9 * bytes);
        UNIT_ASSERT(FailFetch(request.Fetch()));
    }

    void CheckPreloadWaitsForHandles(bool cold) {
        TFixture fixture;
        const TLogoBlobID keepId(83, 84, 128), regularId(83, 84, 129), stickyId(83, 84, 130);
        const auto keep = AllocateCollection(*fixture.Cache, TCacheKey::Collection(keepId));
        const auto regular = AllocateCollection(*fixture.Cache, TCacheKey::Collection(regularId));
        const auto sticky = AllocateCollection(*fixture.Cache, TCacheKey::Collection(stickyId));
        UNIT_ASSERT(fixture.Cache->MakeReady(keep, MakeCollection(keepId)));
        UNIT_ASSERT(fixture.Cache->MakeReady(regular, MakeCollection(regularId)));
        UNIT_ASSERT(fixture.Cache->MakeReady(sticky, MakeCollection(stickyId)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(keep, ECacheMode::Regular));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(regular, ECacheMode::Regular));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 16 * 4096));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(keep, ECacheMode::TryKeepInMemory));
        const auto hotKeep = InsertReadyPage(*fixture.Cache, TCacheKey::Page(keep, 1));
        const auto keepCold = InsertReadyPage(*fixture.Cache, TCacheKey::Page(keep, 2));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, keepCold));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, keepCold.Index()).IsInMemoryCold());
        const auto victim = InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, 1));
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, 2));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(regular, 2, held) == ECacheResultStatus::Hit);
        if (cold) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, victim));
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, victim.Index()).IsCold());
        }
        TTestCachePageRequest stickyRequest(
            MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>(), true);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(sticky, { &stickyRequest, 1 }));
        const auto stickyPage = stickyRequest.Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(stickyRequest.Fetch(), MakePageData(1)));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, stickyPage.Index()).IsSticky());
        for (ui64 id = 1000; AvailableFreeHandles(*fixture.Cache) != 0; ++id) {
            const TLogoBlobID fillerId(83, 84, id);
            const auto filler = AllocateCollection(*fixture.Cache, TCacheKey::Collection(fillerId));
            UNIT_ASSERT(fixture.Cache->MakeReady(filler, MakeCollection(fillerId)));
        }
        const auto hotState = TCacheTestAccess::HandleState(*fixture.Cache, hotKeep.Index());
        const auto keepColdState = TCacheTestAccess::HandleState(*fixture.Cache, keepCold.Index());
        const auto victimState = TCacheTestAccess::HandleState(*fixture.Cache, victim.Index());
        TTestCachePageRequest request(MakePageLocation(100), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!fixture.Cache->FindOrInsertInMemoryPreloadBatch(keep, { &request, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, hotKeep.Index()).Raw(), hotState.Raw());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, keepCold.Index()).Raw(),
            keepColdState.Raw());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, victim.Index()).Raw(), victimState.Raw());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, stickyPage.Index()).IsSticky());
        UNIT_ASSERT(held && held.data()[0] == static_cast<char>(held.CacheItem().Index()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
    }

    Y_UNIT_TEST(PreloadWaitsForHandlesWithRegularColdVictim) {
        CheckPreloadWaitsForHandles(true);
    }

    Y_UNIT_TEST(PreloadWaitsForHandlesWithRegularHotVictim) {
        CheckPreloadWaitsForHandles(false);
    }

    Y_UNIT_TEST(PreloadPresenceRetryDoesNotEvictToAllocateHandle) {
        TFixture fixture;
        UNIT_ASSERT(
            ConfigureInMemory(*fixture.Cache, 4 * (4096 + NActors::TSharedData::OverheadSize)));
        const TLogoBlobID id(83, 84, 127);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(fixture.Cache->MakeReady(collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        const auto source = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        const auto other = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 2));
        TTestCachePageRef sourceHold;
        UNIT_ASSERT(fixture.Cache->Find(collection, 1, sourceHold) == ECacheResultStatus::Hit);
        for (ui64 value = 1000; AvailableFreeHandles(*fixture.Cache) != 0; ++value) {
            const TLogoBlobID fillerId(83, 84, value);
            const auto filler = AllocateCollection(*fixture.Cache, TCacheKey::Collection(fillerId));
            UNIT_ASSERT(fixture.Cache->MakeReady(filler, MakeCollection(fillerId)));
        }

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Source;
            TTestCachePageRef& SourceHold;
            TTestCachePageRef Replacement;
            bool Evicted = false;
        } context{ *fixture.Cache, collection, source, sourceHold, {} };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::AfterPageBatchPrepared && !ctx.Evicted) {
                    ctx.Evicted = true;
                    ctx.SourceHold.Drop();
                    if (TCacheTestAccess::HandleState(ctx.Cache, ctx.Source.Index()).IsHot()) {
                        Y_ABORT_UNLESS(TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Source));
                    }
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::EraseCold(
                            ctx.Cache, MakeColdItem(ctx.Cache, ctx.Source.Index())));
                    InsertReadyPage(ctx.Cache, TCacheKey::Page(ctx.Collection, 9000));
                    Y_ABORT_UNLESS(
                        ctx.Cache.Find(ctx.Collection, 9000, ctx.Replacement)
                        == ECacheResultStatus::Hit);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(MakePageLocation(offset), MakeIntrusive<TPageFetchWaiter>());
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertInMemoryPreloadBatch(collection, requests));
        UNIT_ASSERT(context.Evicted);
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::NoResource);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(requests[1].Page().CacheItem() == other);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
    }

    Y_UNIT_TEST(PageBatchRejectsReservationAboveCurrentLimit) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 85);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(
                MakePageLocation(offset),
                new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        const ui64 freeBefore = TCacheTestAccess::FreeCount(*fixture.Cache);
        const ui64 pageBytes = requests[0].Location.Size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(pageBytes));
        const ui64 overallBefore = fixture.Cache->OverallUsage();
        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_relaxed), 0);
    }
    Y_UNIT_TEST(ReviewR13WaitingStickyPagesPreserveRetention) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 95);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto location = MakePageLocation(1);
        const ui64 bytes = location.Size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 2; ++index) {
            requests.emplace_back(
                location, new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        auto& fetch = requests[0].Fetch();
        const auto page = fetch.CacheItem();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, fetch.CacheItem().Index())
                .IsWaitingForMemory());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, fetch.CacheItem().Index())
                .IsStickyField());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT(!fetch.ReservedSize());
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        UNIT_ASSERT(!TTestCache::Get().TryReserveFetchBatch({ &fetch, 1 }));
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
        UNIT_ASSERT(fixture.Cache->AdmissionGeneration() > generation);
        UNIT_ASSERT_VALUES_EQUAL(
            TTestCache::Get().TryReserveFetchBatch({ &fetch, 1 }).value(), location.Size);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TTestCache::Get().TryReserveFetchBatch({ &fetch, 1 }).value(), location.Size);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT(fetch.ReservedSize());
        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(fetch.CacheItem().Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
    }

    Y_UNIT_TEST(CancellingMemoryWaitingPageDoesNotRefundUnownedBytes) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 96);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto location = MakePageLocation(1);
        const ui64 bytes = location.Size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        UNIT_ASSERT(FailFetch(requests[0].Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
    }

    Y_UNIT_TEST(MixedFetchBatchOnlyReservesWaitingPagesOnce) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 84, 193), ECacheMode::Regular);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        TVector<TTestPageFetch> pages;
        for (ui32 i = 0; i < 3; ++i) {
            TTestCachePageRequest request(MakePageLocation(i), MakeIntrusive<TPageFetchWaiter>());
            if (i == 1) {
                UNIT_ASSERT(cache.FindOrInsertDemandBatch(collection, { &request, 1 }));
            } else {
                UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &request, 1 }));
            }
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
            pages.push_back(std::move(request.Fetch()));
            UNIT_ASSERT(!request.Fetch().ReservedSize());
        }
        UNIT_ASSERT(pages[0].ReservedSize() && !pages[1].ReservedSize() && pages[2].ReservedSize());
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 2);
        TFetchBatchSize measured;
        ui32 visited = 0;
        for (const auto& page : pages) {
            page.MeasureAndVisitWaiters(cache, measured, [&](const TPageFetchWaiter&) {
                ++visited;
            });
        }
        UNIT_ASSERT_VALUES_EQUAL(visited, pages.size());
        UNIT_ASSERT_VALUES_EQUAL(measured.Waiting, 1);
        UNIT_ASSERT_VALUES_EQUAL(measured.ReservationBytes, bytes);
        UNIT_ASSERT_VALUES_EQUAL(measured.PayloadBytes, 3 * 4096);
        for (ui32 pass = 0; pass < 2; ++pass) {
            const auto reserved = pass ? cache.TryReserveFetchBatch(pages)
                                       : cache.TryReserveFetchBatch(pages, false, &measured);
            UNIT_ASSERT_VALUES_EQUAL(reserved.value(), 3 * 4096);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 3 * bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 3);
            for (const auto& page : pages) {
                UNIT_ASSERT_VALUES_EQUAL(page.ReservedSize().value(), 4096);
            }
        }
        for (auto& page : pages) {
            UNIT_ASSERT(FailFetch(page));
        }
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
    }

    Y_UNIT_TEST(ReadAheadBatchAccountsPagesAboveTheCacheByteLimit) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 84, 191), ECacheMode::Regular);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateCurrentLimit(bytes));
        std::array<TTestCachePageRef, 2> held;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < held.size(); ++index) {
            requests.emplace_back(
                MakePageLocation(index),
                MakeIntrusive<TAcquiringPageFetchWaiter>(cache, held[index]));
        }
        UNIT_ASSERT(cache.FindOrInsertReadAheadBatch(collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 2 * bytes);
        for (auto& request : requests) {
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
            auto& fetch = request.Fetch();
            UNIT_ASSERT(fetch.ReservedSize());
            UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(fetch.CacheItem().Index())));
        }
        UNIT_ASSERT(held[0] && held[1]);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
    }

    Y_UNIT_TEST(ReadAheadReservesAnExistingWaitingFetchOnlyOnce) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 84, 192), ECacheMode::Regular);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateCurrentLimit(bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(cache, bytes));
        std::atomic<ui32> completed = 0, ready = 0;
        std::atomic<ui64> completedItem = 0;
        TTestCachePageRequest original(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(cache.FindOrInsertBatch(collection, { &original, 1 }, true, true));
        TTestCachePageRequest readAhead(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(cache.FindOrInsertReadAheadBatch(collection, { &readAhead, 1 }));
        UNIT_ASSERT(readAhead.Status() == ECacheResultStatus::Pending);
        TVector<TTestPageFetch> fetches;
        fetches.push_back(std::move(original.Fetch()));
        UNIT_ASSERT(!cache.TryReserveFetchBatch(fetches));
        UNIT_ASSERT(!fetches[0].ReservedSize());
        UNIT_ASSERT_VALUES_EQUAL(cache.TryReserveFetchBatch(fetches, true).value(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.TryReserveFetchBatch(fetches, true).value(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 1);
        UNIT_ASSERT(fetches[0].ReservedSize());
        UNIT_ASSERT(MakeFetchReady(fetches[0], MakePageData(fetches[0].CacheItem().Index())));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
        TCacheTestAccess::ReleaseReservation(cache, bytes);
    }

    Y_UNIT_TEST(FailedReadAheadFetchRefundsItsOverBudgetReservation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 84, 193), ECacheMode::Regular);
        UNIT_ASSERT(cache.UpdateCurrentLimit(1));
        std::atomic<ui32> completed = 0, ready = 0;
        std::atomic<ui64> completedItem = 0;
        TTestCachePageRequest request(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(cache.FindOrInsertReadAheadBatch(collection, { &request, 1 }));
        UNIT_ASSERT_GT(cache.ReservedBytes(), cache.CurrentLimit());
        UNIT_ASSERT(FailFetch(request.Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(ReadAheadHandleFailureRefundsTheReservation) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(83, 84, 194), ECacheMode::Regular);
        for (ui64 id = 1000; AvailableFreeHandles(cache) != 0; ++id) {
            const TLogoBlobID label(83, 84, id);
            const auto item = AllocateCollection(cache, TCacheKey::Collection(label));
            UNIT_ASSERT(cache.MakeReady(item, MakeCollection(label)));
        }
        const ui64 usage = cache.PayloadUsage();
        TTestCachePageRequest request(MakePageLocation(0), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(!cache.FindOrInsertReadAheadBatch(collection, { &request, 1 }));
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), usage);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
    }

    Y_UNIT_TEST(MemoryWaitingBatchReservesAllPagesTogether) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 97);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto location = MakePageLocation(1);
        const ui64 bytes = location.Size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(2 * bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui64 offset : { 1, 2 }) {
            requests.emplace_back(
                MakePageLocation(offset),
                new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        TVector<TTestPageFetch> fetches;
        for (auto& request : requests) {
            fetches.push_back(std::move(request.Fetch()));
        }
        UNIT_ASSERT(!fixture.Cache->TryReserveFetchBatch(fetches));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        for (auto& fetch : fetches) {
            UNIT_ASSERT(!fetch.ReservedSize());
        }
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
        UNIT_ASSERT(fixture.Cache->TryReserveFetchBatch(fetches));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 2 * bytes);
        for (auto& fetch : fetches) {
            UNIT_ASSERT(fetch.ReservedSize());
            UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(fetch.CacheItem().Index())));
        }
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(MemoryWaitingAdmissionSurvivesInvalidationAfterBatchPresenceCheck) {
        TFixture fixture;
        const TLogoBlobID id(83, 84, 98);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 1, held) == ECacheResultStatus::Hit);
        const ui64 bytes = held.size() + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Page;
            bool Evicted = false;
        } context{ *fixture.Cache, page };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& context = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::AfterPageBatchPrepared && !context.Evicted) {
                    context.Evicted = true;
                    Y_ABORT_UNLESS(TCacheTestAccess::EvictFromHot(context.Cache, context.Page));
                    Y_ABORT_UNLESS(TCacheTestAccess::RetirePageResult(context.Cache, context.Page));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(1), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        UNIT_ASSERT(context.Evicted);
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(!TTestCache::Get().TryReserveFetchBatch({ &requests[0].Fetch(), 1 }));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        held.Drop();
        UNIT_ASSERT(TTestCache::Get().TryReserveFetchBatch({ &requests[0].Fetch(), 1 }));
        UNIT_ASSERT(MakeFetchReady(
            requests[0].Fetch(), MakePageData(requests[0].Fetch().CacheItem().Index())));
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 1);
    }

    Y_UNIT_TEST(PageBatchWorksAtMinimumTestCapacity) {
        TFixture fixture(MinCacheAddressBits);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Capacity.HotSlotCount(), 24);
        const TLogoBlobID id(83, 84, 86);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        const auto location = MakePageLocation(1);
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        requests.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);

        const TPageCacheItem page = requests[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);

        TVector<TTestCachePageRequest> hit;
        hit.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hit));
        UNIT_ASSERT(hit[0].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(hit[0].Page().CacheItem() == page);
    }
    Y_UNIT_TEST(PageBatchUsesCollectionStickyMode) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 87);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(1), new TTestPageFetchWaiter(completed, ready, completedItem));
        requests.emplace_back(
            MakePageLocation(2), new TTestPageFetchWaiter(completed, ready, completedItem));

        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, false));
        std::array<TPageCacheItem, 2> pageItems;
        for (ui32 index = 0; index < requests.size(); ++index) {
            auto& request = requests[index];
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
            pageItems[index] = request.Fetch().CacheItem();
            UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(pageItems[index].Index())));
        }
        const auto stickyState =
            TCacheTestAccess::HandleState(*fixture.Cache, pageItems[0].Index());
        const auto secondState =
            TCacheTestAccess::HandleState(*fixture.Cache, pageItems[1].Index());
        UNIT_ASSERT(stickyState.IsSticky());
        UNIT_ASSERT(secondState.IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->StickyOwnedBytes(),
            2 * (requests[0].Location.Size + NActors::TSharedData::OverheadSize));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Stats().RequestedPages, 0);

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        TVector<TTestCachePageRequest> regular;
        regular.emplace_back(
            MakePageLocation(3), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, regular));
        UNIT_ASSERT(regular[0].Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem ordinary = regular[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(regular[0].Fetch(), MakePageData(ordinary.Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, ordinary.Index()).IsHot());

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));
        TVector<TTestCachePageRequest> hits;
        hits.emplace_back(
            requests[0].Location, new TTestPageFetchWaiter(completed, ready, completedItem));
        hits.emplace_back(
            regular[0].Location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hits));
        UNIT_ASSERT(hits[0].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(hits[1].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(hits[0].Page().IsSticky());
        UNIT_ASSERT(hits[1].Page().IsSticky());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, pageItems[0].Index()).IsSticky());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, ordinary.Index()).IsSticky());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, pageItems[1].Index()).IsHot());
    }
    Y_UNIT_TEST(RegularPageBatchUsesExplicitStickyHints) {
        TFixture fixture;
        UNIT_ASSERT(
            ConfigureInMemory(*fixture.Cache, 4 * (4096 + NActors::TSharedData::OverheadSize)));
        const TLogoBlobID id(85, 86, 89);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 4; ++index) {
            requests.emplace_back(
                MakePageLocation(
                    index, 4096,
                    index % 2 ? NTable::NPage::EPage::FlatIndex : NTable::NPage::EPage::DataPage),
                new TTestPageFetchWaiter(completed, ready, completedItem), index >= 2);
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        for (ui32 index = 0; index < requests.size(); ++index) {
            const auto page = requests[index].Fetch().CacheItem();
            UNIT_ASSERT(MakeFetchReady(requests[index].Fetch(), MakePageData(page.Index())));
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT_VALUES_EQUAL(state.IsSticky(), index >= 2);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 2);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 2);
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        for (ui32 index = 2; index < requests.size(); ++index) {
            const auto& location = requests[index].Location;
            TVector<TTestCachePageRequest> hits;
            hits.emplace_back(
                location, new TTestPageFetchWaiter(completed, ready, completedItem), true);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hits));
            UNIT_ASSERT(hits[0].Status() == ECacheResultStatus::Hit);
            UNIT_ASSERT(hits[0].Page().IsSticky());
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 2);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }
    Y_UNIT_TEST(ExplicitStickyHintPromotesAnOrdinaryPendingFetch) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 92);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> ordinary;
        ordinary.emplace_back(
            MakePageLocation(0, 4096, NTable::NPage::EPage::FlatIndex),
            new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, ordinary));
        const auto page = ordinary[0].Fetch().CacheItem();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsStickyNoneField());
        TVector<TTestCachePageRequest> sticky;
        sticky.emplace_back(
            ordinary[0].Location, new TTestPageFetchWaiter(completed, ready, completedItem), true);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, sticky));
        UNIT_ASSERT(sticky[0].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT(MakeFetchReady(ordinary[0].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 1);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }
    Y_UNIT_TEST(FailedStickyFetchUnlinksOnlyItsPage) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 93);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 2; ++index) {
            requests.emplace_back(
                MakePageLocation(index), new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        const auto failed = requests[0].Fetch().CacheItem();
        const auto kept = requests[1].Fetch().CacheItem();
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 2 * bytes);
        UNIT_ASSERT(FailFetch(requests[0].Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), kept.Index());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, failed.Index()).IsFree());
        UNIT_ASSERT(MakeFetchReady(requests[1].Fetch(), MakePageData(kept.Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, kept.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 1);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }
    Y_UNIT_TEST(StickyBatchCompletionHonorsModeWithdrawal) {
        for (bool explicitSticky : { false, true }) {
            TFixture fixture;
            const TLogoBlobID id(85, 86, 90);
            const TCollectionCacheItem collection =
                AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            std::atomic<ui32> completed = 0;
            std::atomic<ui32> ready = 0;
            std::atomic<ui64> completedItem = 0;
            TVector<TTestCachePageRequest> requests;
            requests.emplace_back(
                MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem),
                explicitSticky);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
            const auto page = requests[0].Fetch().CacheItem();
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsPending());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), page.Index());
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsStickyNoneField());
            UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(page.Index())));
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        }
    }
    Y_UNIT_TEST(RegularStickyPageLinkedAfterDetachIsReleased) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 91);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem), true);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        const auto page = requests[0].Fetch().CacheItem();
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforePageReadyState, page.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        bool succeeded = false;
        auto fetch = std::move(requests[0].Fetch());
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            succeeded = MakeFetchReady(fetch, MakePageData(page.Index()));
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(succeeded);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
    }
    Y_UNIT_TEST(RegularStickyPageLinkedAfterInMemoryTransitionIsReleased) {
        TFixture fixture;
        UNIT_ASSERT(
            ConfigureInMemory(*fixture.Cache, 4 * (4096 + NActors::TSharedData::OverheadSize)));
        const TLogoBlobID id(85, 86, 91);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem), true);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        const auto page = requests[0].Fetch().CacheItem();
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforePageReadyState, page.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        bool succeeded = false;
        auto fetch = std::move(requests[0].Fetch());
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            succeeded = MakeFetchReady(fetch, MakePageData(page.Index()));
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(succeeded);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
    }
    Y_UNIT_TEST(PageBatchResultMovesActiveMember) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 88);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        const auto location = MakePageLocation(1);
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));

        TTestCachePageRequest fetchResult(
            MakePageLocation(2), new TTestPageFetchWaiter(completed, ready, completedItem));
        fetchResult = std::move(requests[0]);
        UNIT_ASSERT(fetchResult.Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem page = fetchResult.Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(fetchResult.Fetch(), MakePageData(page.Index())));

        TVector<TTestCachePageRequest> hits;
        hits.emplace_back(location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hits));
        TTestCachePageRequest hitResult(std::move(hits[0]));
        UNIT_ASSERT(hitResult.Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(hitResult.Page().CacheItem() == page);
    }
    Y_UNIT_TEST(PageBatchOverflowLeavesOutputsUntouched) {
        TFixture fixture;
        const TLogoBlobID id(89, 90, 91);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const ui64 overallBefore = fixture.Cache->OverallUsage();
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(1, Max<ui64>() / 2),
            new TTestPageFetchWaiter(completed, ready, completedItem));
        requests.emplace_back(
            MakePageLocation(2, Max<ui64>() / 2),
            new TTestPageFetchWaiter(completed, ready, completedItem));
        requests[0].SetHit({});
        requests[1].SetPending();

        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore);
    }
    Y_UNIT_TEST(PageBatchHandleClaimRollsBack) {
        TFixture fixture;
        const TLogoBlobID id(87, 88, 89);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const ui64 overallBefore = fixture.Cache->OverallUsage();
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        const ui32 requestCount = static_cast<ui32>(fixture.Capacity.HandleCount());
        for (ui32 index = 0; index < requestCount; ++index) {
            requests.emplace_back(
                MakePageLocation(index + 1, 1),
                new TTestPageFetchWaiter(completed, ready, completedItem));
        }
        const ui64 availableBefore = AvailableFreeHandles(*fixture.Cache);

        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), availableBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overallBefore);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_relaxed), 0);
        for (const TTestCachePageRequest& request : requests) {
            TTestCachePageRef missing;
            UNIT_ASSERT(
                fixture.Cache->Find(collection, static_cast<ui64>(request.Location.Offset), missing)
                == ECacheResultStatus::Miss);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        UNIT_ASSERT(
            TCacheTestAccess::EraseCollection(*fixture.Cache, fixture.Registry, collection));
    }
    Y_UNIT_TEST(UnorderedBatchReservesOnlyFirstMissPerOffset) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 87);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        const ui64 initial = fixture.Cache->PayloadUsage();
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(initial + 2 * pageBytes));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 offset : { 3u, 1u, 3u, 1u }) {
            requests.emplace_back(
                MakePageLocation(offset),
                new TTestPageFetchWaiter(completed, ready, completedItem));
        }

        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 2 * pageBytes);
        for (ui32 i = 0; i < 2; ++i) {
            UNIT_ASSERT(requests[i].Status() == ECacheResultStatus::Inserted);
            UNIT_ASSERT(requests[i + 2].Status() == ECacheResultStatus::Pending);
            auto& fetch = requests[i].Fetch();
            UNIT_ASSERT(fetch.Location() == requests[i].Location);
            UNIT_ASSERT(fetch.ReservedSize());
            UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(fetch.CacheItem().Index())));
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 2 * (i + 1));
            UNIT_ASSERT_VALUES_EQUAL(ready.load(), 2 * (i + 1));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), (1 - i) * pageBytes);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), initial + 2 * pageBytes);
    }

    Y_UNIT_TEST(PageBatchCoalescesDuplicateCandidates) {
        TFixture fixture;
        const TLogoBlobID id(85, 86, 87);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto location = MakePageLocation(3);
        const ui64 pageBytes = location.Size + NActors::TSharedData::OverheadSize;
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        for (ui32 index = 0; index < 2; ++index) {
            requests.emplace_back(
                location, new TTestPageFetchWaiter(completed, ready, completedItem));
        }

        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        ui32 inserted = 0;
        ui32 owner = 0;
        for (ui32 index = 0; index < requests.size(); ++index) {
            if (requests[index].Status() == ECacheResultStatus::Inserted) {
                ++inserted;
                owner = index;
                UNIT_ASSERT(requests[index].Fetch());
            } else {
                UNIT_ASSERT(requests[index].Status() == ECacheResultStatus::Pending);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(inserted, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        const TPageCacheItem page = requests[owner].Fetch().CacheItem();
        UNIT_ASSERT(requests[owner].Fetch().ReservedSize());
        UNIT_ASSERT(MakeFetchReady(requests[owner].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(PageBatchTelemetryCountsAdmissionOutcomes) {
        TFixture fixture;
        const TLogoBlobID id(93, 94, 95);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto first = MakePageLocation(1, 4096);
        const auto second = MakePageLocation(2, 8192);
        const ui64 requestedBytes = first.Size + second.Size;
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;

        const auto addRequest = [&](TVector<TTestCachePageRequest>& requests,
                                    const NTable::NPage::TPageLocation& location)
        {
            requests.emplace_back(
                location, new TTestPageFetchWaiter(completed, ready, completedItem));
        };

        const TTestCache::TStats empty = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(empty.RequestedPages, 0);
        UNIT_ASSERT_VALUES_EQUAL(empty.RequestedBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(empty.MissBytes, 0);

        TVector<TTestCachePageRequest> misses;
        addRequest(misses, first);
        addRequest(misses, second);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, misses));
        for (TTestCachePageRequest& request : misses) {
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
            UNIT_ASSERT(request.Fetch());
            const TPageCacheItem page = request.Fetch().CacheItem();
            UNIT_ASSERT(
                MakeFetchReady(request.Fetch(), MakePageData(page.Index(), request.Location.Size)));
        }

        const TTestCache::TStats admitted = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(admitted.RequestedPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(admitted.RequestedBytes, requestedBytes);
        UNIT_ASSERT_VALUES_EQUAL(admitted.HitPages, 0);
        UNIT_ASSERT_VALUES_EQUAL(admitted.HitBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(admitted.MissPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(admitted.MissBytes, requestedBytes);

        TVector<TTestCachePageRequest> resident;
        addRequest(resident, first);
        addRequest(resident, second);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, resident));
        for (const TTestCachePageRequest& request : resident) {
            UNIT_ASSERT(request.Status() == ECacheResultStatus::Hit);
            UNIT_ASSERT(request.Page());
        }

        const TTestCache::TStats served = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(served.RequestedPages, 4);
        UNIT_ASSERT_VALUES_EQUAL(served.HitPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(served.HitBytes, requestedBytes);
        UNIT_ASSERT_VALUES_EQUAL(served.MissPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(served.MissBytes, requestedBytes);

        TVector<TTestCachePageRequest> keepRequest;
        addRequest(keepRequest, MakePageLocation(3, 4096));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, keepRequest));
        UNIT_ASSERT(keepRequest[0].Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem sticky = keepRequest[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(
            keepRequest[0].Fetch(), MakePageData(sticky.Index(), keepRequest[0].Location.Size)));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, sticky.Index()).IsSticky());

        const TTestCache::TStats kept = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(kept.RequestedPages, 5);
        UNIT_ASSERT_VALUES_EQUAL(kept.MissPages, 3);

        TVector<TTestCachePageRequest> anotherSticky;
        addRequest(anotherSticky, MakePageLocation(4, 4096));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, anotherSticky));
        UNIT_ASSERT(anotherSticky[0].Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem anotherPage = anotherSticky[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(
            anotherSticky[0].Fetch(),
            MakePageData(anotherPage.Index(), anotherSticky[0].Location.Size)));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, anotherPage.Index()).IsSticky());

        const TTestCache::TStats moreKept = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(moreKept.RequestedPages, 6);
        UNIT_ASSERT_VALUES_EQUAL(moreKept.MissPages, 4);

        TVector<TTestCachePageRequest> rejected;
        addRequest(rejected, MakePageLocation(5, Max<ui64>() / 2));
        addRequest(rejected, MakePageLocation(6, Max<ui64>() / 2));
        UNIT_ASSERT(!fixture.Cache->FindOrInsertBatch(collection, rejected));

        const TTestCache::TStats unchanged = fixture.Cache->Stats();
        UNIT_ASSERT_VALUES_EQUAL(unchanged.RequestedPages, moreKept.RequestedPages);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.RequestedBytes, moreKept.RequestedBytes);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.HitPages, moreKept.HitPages);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.MissPages, moreKept.MissPages);
        UNIT_ASSERT_VALUES_EQUAL(unchanged.MissBytes, moreKept.MissBytes);
    }
    Y_UNIT_TEST(PageCountersFollowResidency) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(95, 96);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 0);

        TPageCacheItem hotItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(1, 4096), EStickyState::None, hotItem,
                hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, hotItem, MakePageData(hotItem.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 0);

        const TCollectionLocation location{ .Id = TLogoBlobID(95, 96, 97), .BackingSize = 113 };
        TCollectionCacheItem insertedCollection;
        TTestCacheCollectionRef collectionRef;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertUnregistered(
                *fixture.Cache, location, insertedCollection, collectionRef)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyUnregistered(
                *fixture.Cache, insertedCollection, MakeCollection(location.Id)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 1);

        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(insertedCollection, ECacheMode::Sticky));
        TPageCacheItem keepItem;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, insertedCollection, MakePageLocation(2, 4096), EStickyState::Sticky,
                keepItem, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, keepItem, MakePageData(keepItem.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 0);
    }
    Y_UNIT_TEST(CollectionPagesCacheModeTransitionsAreExclusive) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 104);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        TCollection* value = TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index());
        const ui64 generation = value->InMemoryGeneration();
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(4 * bytes));
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> pending;
        pending.emplace_back(
            MakePageLocation(0), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, pending));
        const auto page = pending[0].Fetch().CacheItem();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT_VALUES_EQUAL(value->InMemoryGeneration(), generation + 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT_VALUES_EQUAL(value->InMemoryGeneration(), generation + 1);
        UNIT_ASSERT(MakeFetchReady(pending[0].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsInMemoryCold());
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));
        UNIT_ASSERT_VALUES_EQUAL(value->InMemoryGeneration(), generation + 2);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsInMemoryCold());
        TVector<TTestCachePageRequest> hits;
        hits.emplace_back(
            pending[0].Location, new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hits));
        UNIT_ASSERT(hits[0].Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT(hits[0].Page().IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(value->InMemoryGeneration(), generation + 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        TVector<TTestCachePageRequest> explicitSticky;
        explicitSticky.emplace_back(
            pending[0].Location, new TTestPageFetchWaiter(completed, ready, completedItem), true);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, explicitSticky));
        UNIT_ASSERT(explicitSticky[0].Page().IsSticky());
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }
    Y_UNIT_TEST(AttachmentTransitionRejectsCollectionPagesCacheModeChanges) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 105);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto page = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 0), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageListDetached, collection.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        bool detached = false;
        TGateThread detacher(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            detached =
                TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).IsTransitionField());
        for (ECacheMode mode :
             { ECacheMode::Regular, ECacheMode::Sticky, ECacheMode::TryKeepInMemory })
        {
            UNIT_ASSERT(!fixture.Cache->SetCollectionPagesCacheMode(collection, mode));
        }
        gate.Slots[0].Release();
        detacher.Join();
        UNIT_ASSERT(detached);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }

    enum class ELazyFollower {
        None,
        DuringRelease,
        DuringPublication,
        DelayedSubscriber,
    };

    void CheckLazyPageInsertion(ELazyFollower follower) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        const auto location = MakePageLocation(0);

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            ELazyFollower Follower;
            TIntrusivePtr<TPageFetchWaiter> Subscriber;
            ui32 Positions = 0;
            ui32 Allocations = 0;
            bool Released = false;
            bool Completing = false;
            bool Shared = false;
        } context{ cache, fixture.Item, follower, {} };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::AfterInsertPositionFound) {
                    ++ctx.Positions;
                } else if (
                    at == ECacheHookPoint::AfterTableLinkCas
                    && ctx.Follower == ELazyFollower::DuringPublication) {
                    auto pin = TCacheTestAccess::AcquirePending(
                        ctx.Cache, TCacheKey::Page(ctx.Collection, 0));
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::HandleState(ctx.Cache, pin.Index()).Refs() == 2);
                    pin.Drop();
                    ctx.Released = true;
                } else if (at == ECacheHookPoint::BeforePendingFetchRefRelease && ctx.Subscriber) {
                    auto waiter = std::move(ctx.Subscriber);
                    auto pin = TCacheTestAccess::AcquirePending(
                        ctx.Cache, TCacheKey::Page(ctx.Collection, 0));
                    ctx.Cache.SubscribePending(std::move(pin), std::move(waiter));
                } else if (at == ECacheHookPoint::BeforeFetchStateAllocation) {
                    ++ctx.Allocations;
                } else if (at == ECacheHookPoint::AfterFetchCompletingClaim) {
                    auto op = ctx.Cache.BeginOperation();
                    const auto& payload = op.Handles()[item.Index()].Payload.PendingPage;
                    ctx.Shared = payload.Fetch.load(std::memory_order_acquire) != nullptr;
                    ctx.Completing = true;
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        const bool early = follower == ELazyFollower::DuringPublication;
        const bool subscribe = follower == ELazyFollower::DelayedSubscriber;
        const bool shared = subscribe || follower == ELazyFollower::DuringRelease;
        TTestCachePageRef hit;
        TTestPageFetch fetch;
        TTestCacheItemRef pending;
        {
            auto cacheOp = cache.BeginOperation();
            const auto status = cacheOp.FindOrInsertPage(
                fixture.Owner.GetCollection(cache), location.Offset,
                HashPageKey(fixture.Item, static_cast<ui64>(location.Offset)),
                [location] {
                    return location;
                },
                hit, fetch, pending);
            UNIT_ASSERT(status == ECacheResultStatus::Inserted);
            UNIT_ASSERT_VALUES_EQUAL(context.Positions, 1);
            UNIT_ASSERT_VALUES_EQUAL(context.Released, early);
        }
        const auto page = fetch.CacheItem();
        UNIT_ASSERT(cache.TryReserveFetchBatch({ &fetch, 1 }));
        UNIT_ASSERT(fetch.ReservedSize());
        {
            auto op = cache.BeginOperation();
            const auto& payload = op.Handles()[page.Index()].Payload.PendingPage;
            UNIT_ASSERT(!payload.Fetch.load(std::memory_order_acquire));
        }
        UNIT_ASSERT_VALUES_EQUAL(context.Allocations, 0u);
        TTestCachePageRef result;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, result);
        if (subscribe) {
            pending = TCacheTestAccess::AcquirePending(cache, TCacheKey::Page(fixture.Item, 0));
        }
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        if (follower == ELazyFollower::DuringRelease) {
            context.Subscriber = new TTestPageFetchWaiter(completed, ready, completedItem);
        }
        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(page.Index())));
        if (follower == ELazyFollower::DuringRelease) {
            UNIT_ASSERT_VALUES_EQUAL(completed.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(ready.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(completedItem.load(), page.CacheItem().Raw());
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(context.Allocations, shared ? 1u : 0u);
        if (subscribe) {
            UNIT_ASSERT(!context.Completing);
            cache.SubscribePending(std::move(pending), waiter);
            UNIT_ASSERT(waiter->Ready() && result.CacheItem() == page);
        }
        UNIT_ASSERT(context.Completing);
        UNIT_ASSERT_VALUES_EQUAL(context.Shared, shared);
        UNIT_ASSERT_VALUES_EQUAL(context.Allocations, shared ? 1u : 0u);
    }

    Y_UNIT_TEST(LazyPageInsertionFindsInsertPositionOnce) {
        CheckLazyPageInsertion(ELazyFollower::None);
    }

    Y_UNIT_TEST(LazyPageInsertionHandlesPinReleasedDuringPublication) {
        CheckLazyPageInsertion(ELazyFollower::DuringPublication);
    }

    Y_UNIT_TEST(PrefetchedPagesAreIndependentAndValidateTheirKeys) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        auto& collection = fixture.Owner.GetCollection(cache);
        const auto mask = TCacheTestAccess::CurrentSpaceState(*fixture.Space).BucketMask();
        const auto key = ReviewKeyForBucket(
            fixture.Item, mask, (TCacheKey::Collection(collection.Id()).Hash() + 1) & mask, 1000);
        const auto page = InsertReadyPage(cache, key);
        const auto location = MakePageLocation(key.Word(1));
        auto batch = cache.BeginOpBatch();
        const auto hint = batch.PrefetchHandleAndBucket(key.Hash(), std::nullopt);
        UNIT_ASSERT(hint && hint->Hash() == key.Hash());
        const auto secondKey =
            ReviewKeyForBucket(fixture.Item, mask, (key.Hash() + 1) & mask, 2000);
        const auto second = InsertReadyPage(cache, secondKey);
        const auto secondHint = batch.PrefetchHandleAndBucket(secondKey.Hash(), std::nullopt);
        UNIT_ASSERT(secondHint);
        const TLogoBlobID id(321, 322, 1);
        TCollectionCacheItem other;
        TTestCacheCollectionRef otherOwner;
        UNIT_ASSERT(
            cache.FindOrInsert({ .Id = id }, other, otherOwner) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(cache.MakeReady(other, MakeCollection(id), otherOwner));
        TTestCachePageRef hit;
        UNIT_ASSERT(batch.TryGetPrefetchedPage(
            *secondHint, collection, MakePageLocation(secondKey.Word(1)).Offset, hit));
        UNIT_ASSERT(hit.CacheItem() == second);
        hit.Drop();
        UNIT_ASSERT(
            !batch.TryGetPrefetchedPage(*hint, collection, MakePageLocation(0).Offset, hit));
        UNIT_ASSERT(!batch.TryGetPrefetchedPage(
            *hint, otherOwner.GetCollection(cache), location.Offset, hit));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::Sticky));
        UNIT_ASSERT(batch.TryGetPrefetchedPage(*hint, collection, location.Offset, hit));
        UNIT_ASSERT(hit.IsSticky(cache));
        UNIT_ASSERT(hit.CacheItem() == page);
        hit.Drop();
        batch.Restart();
        UNIT_ASSERT(!batch.TryGetPrefetchedPage(*hint, collection, location.Offset, hit));
        std::optional<TTestCache::TOpBatch> reused;
        reused.emplace(cache.BeginOpBatch());
        const auto saved = reused->PrefetchHandleAndBucket(key.Hash(), std::nullopt);
        UNIT_ASSERT(saved);
        reused.reset();
        reused.emplace(cache.BeginOpBatch());
        UNIT_ASSERT(!reused->TryGetPrefetchedPage(*saved, collection, location.Offset, hit));
    }

    Y_UNIT_TEST(PrefetchedPageRejectsSameKeyAfterSlotReuse) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        auto& collection = fixture.Owner.GetCollection(cache);
        const auto mask = TCacheTestAccess::CurrentSpaceState(*fixture.Space).BucketMask();
        const auto key = ReviewKeyForBucket(
            fixture.Item, mask, (TCacheKey::Collection(collection.Id()).Hash() + 1) & mask, 1000);
        const auto page = InsertReadyPage(cache, key);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        TVector<TCollectionCacheItem> candidates;
        Y_DEFER {
            for (const auto candidate : candidates) {
                TCacheTestAccess::DiscardCandidate(cache, candidate);
            }
        };
        while (AvailableFreeHandles(cache)) {
            const auto candidate = AllocateCollection(
                cache, TCacheKey::Collection(TLogoBlobID(243, 244, candidates.size() + 1)));
            UNIT_ASSERT(candidate);
            candidates.push_back(candidate);
        }
        auto batch = cache.BeginOpBatch();
        const auto hint = batch.PrefetchHandleAndBucket(key.Hash(), std::nullopt);
        UNIT_ASSERT(hint && hint->Hash() == key.Hash());
        UNIT_ASSERT(TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, page.Index())));
        const auto replacement = InsertReadyPage(cache, key);
        UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), page.Index());
        UNIT_ASSERT(replacement.Version() != page.Version());
        TTestCachePageRef hit;
        const auto location = MakePageLocation(key.Word(1));
        UNIT_ASSERT(!batch.TryGetPrefetchedPage(*hint, collection, location.Offset, hit));
        UNIT_ASSERT(cache.Find(fixture.Item, key.Word(1), hit) == ECacheResultStatus::Hit);
        UNIT_ASSERT(hit.CacheItem() == replacement);
    }

    Y_UNIT_TEST(LosingLazyPageInsertReturnsTheUnpublishedProducerRef) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        const auto location = MakePageLocation(0);
        const auto free = AvailableFreeHandles(cache);

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            bool Racing = false;
            TPageCacheItem Winner;
        } context{ cache, fixture.Item, false, {} };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::BeforeTableLinkCas && !ctx.Racing) {
                    ctx.Racing = true;
                    ctx.Winner = InsertReadyPage(ctx.Cache, TCacheKey::Page(ctx.Collection, 0));
                }
            },
        };
        TCacheHookGuard guard(cache, hooks);
        TTestCachePageRef hit;
        TTestPageFetch fetch;
        TTestCacheItemRef pending;
        {
            auto op = cache.BeginOperation();
            const auto status = op.FindOrInsertPage(
                fixture.Owner.GetCollection(cache), location.Offset,
                HashPageKey(fixture.Item, static_cast<ui64>(location.Offset)),
                [location] {
                    return location;
                },
                hit, fetch, pending);
            UNIT_ASSERT(status == ECacheResultStatus::Hit);
        }
        UNIT_ASSERT(hit && hit.CacheItem() == context.Winner);
        UNIT_ASSERT(!fetch && !pending);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), free - 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 1);
    }

    Y_UNIT_TEST(LazyPageInsertionDefersReadyForDelayedSubscriber) {
        CheckLazyPageInsertion(ELazyFollower::DelayedSubscriber);
    }

    Y_UNIT_TEST(LazyPageInsertionRechecksSubscriberAfterRefCountReturnsToOne) {
        CheckLazyPageInsertion(ELazyFollower::DuringRelease);
    }

    Y_UNIT_TEST(DemandBatchSharesOneLazyInsertionAcrossSubscribers) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;

        struct TCounts {
            ui32 Positions = 0;
            ui32 Prepared = 0;
        } counts;

        TTestTraits hooks{
            &counts,
            [](void* ptr, ECacheHookPoint at, TCacheItem) noexcept {
                auto& counters = *static_cast<TCounts*>(ptr);
                if (at == ECacheHookPoint::AfterInsertPositionFound) {
                    ++counters.Positions;
                }
                if (at == ECacheHookPoint::AfterPageBatchPrepared) {
                    ++counters.Prepared;
                }
            },
        };
        TTestCachePageRef first;
        TTestCachePageRef second;
        auto publisher = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, first);
        auto subscriber = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, second);
        const auto location = MakePageLocation(0);
        TTestCachePageRequest requests[] = {
            { location, publisher },
            { location, subscriber },
        };
        const auto reserved = cache.ReservedBytes();
        TCacheHookGuard guard(cache, hooks);
        const auto freeHandles = AvailableFreeHandles(cache);
        UNIT_ASSERT(cache.FindOrInsertDemandBatch(fixture.Item, requests, true, true));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), freeHandles - 1);
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), reserved);
        UNIT_ASSERT(cache.TryReserveFetchBatch({ &requests[0].Fetch(), 1 }));
        const auto page = requests[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(publisher->Ready() && subscriber->Ready());
        UNIT_ASSERT(first.CacheItem() == second.CacheItem());

        TTestCachePageRequest hit(location, MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(cache.FindOrInsertDemandBatch(fixture.Item, { &hit, 1 }));
        UNIT_ASSERT(hit.Status() == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(counts.Prepared, 0);
        UNIT_ASSERT_VALUES_EQUAL(counts.Positions, 1);
    }

    Y_UNIT_TEST(DemandBatchKeepsSubscribersWhenTheLastHandleIsUsed) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        for (ui64 id = 1000; AvailableFreeHandles(cache) > 1; ++id) {
            const TLogoBlobID label(83, 84, id);
            const auto item = AllocateCollection(cache, TCacheKey::Collection(label));
            UNIT_ASSERT(cache.MakeReady(item, MakeCollection(label)));
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), 1);
        TTestCachePageRef page;
        auto subscriber = MakeIntrusive<TAcquiringPageFetchWaiter>(cache, page);
        TTestCachePageRequest requests[] = {
            { MakePageLocation(0), MakeIntrusive<TPageFetchWaiter>() },
            { MakePageLocation(1), MakeIntrusive<TPageFetchWaiter>() },
            { MakePageLocation(0), subscriber },
        };
        UNIT_ASSERT(!cache.FindOrInsertDemandBatch(fixture.Item, requests, true, true));
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(cache), 1);
        UNIT_ASSERT(requests[0].Waiter && requests[1].Waiter && requests[2].Waiter);
        UNIT_ASSERT(cache.FindOrInsertDemandBatch(fixture.Item, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::NoResource);
        UNIT_ASSERT(requests[2].Status() == ECacheResultStatus::Pending);
        auto& fetch = requests[0].Fetch();
        UNIT_ASSERT(cache.TryReserveFetchBatch({ &fetch, 1 }));
        const auto item = fetch.CacheItem();
        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(item.Index())));
        UNIT_ASSERT(subscriber->Ready());
        UNIT_ASSERT(page.CacheItem() == item);
        UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
    }

    Y_UNIT_TEST(PairedInMemoryCreditsBoundUniquePendingAndIgnoreSubscribers) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 1),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, bytes));
        TTestCachePageRef first;
        TTestCachePageRef second;
        auto firstWaiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, first);
        auto secondWaiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, second);
        TTestCachePageRequest requests[] = {
            { MakePageLocation(0), firstWaiter },
            { MakePageLocation(0), secondWaiter },
        };
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT(requests[1].Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), bytes);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        for (ui32 probe = 0; probe < 32; ++probe) {
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->BeginOperation().InMemoryTierRoom().Bytes, 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        const auto page = requests[0].Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(firstWaiter->Ready() && secondWaiter->Ready());
        UNIT_ASSERT(first.CacheItem() == second.CacheItem());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
    }

    Y_UNIT_TEST(PairedInMemoryRefusalPreservesOwnedColdLookupUntilRelease) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 2),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 2 * bytes));
        TTestCachePageRef first;
        TTestCachePageRef second;
        TTestCachePageRef overflow;
        const auto a = InsertOwnedPage(*fixture.Cache, collection, 0, first);
        const auto b = InsertOwnedPage(*fixture.Cache, collection, 1, second);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, a));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, b));
        const auto uncached = InsertOwnedPage(*fixture.Cache, collection, 2, overflow);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 2);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, uncached.Index())
                .IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(overflow.size(), 4096);
        TTestCachePageRef found;
        UNIT_ASSERT(fixture.Cache->Find(collection, 2, found) == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.CacheItem() == uncached && found.data() == overflow.data());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 3 * bytes);
        overflow.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 3 * bytes);
        found.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 2 * bytes);
    }

    Y_UNIT_TEST(PairedHeldColdFinalReleaseReconcilesBothModeDirections) {
        for (bool fromKeep : { false, true }) {
            TFixture fixture;
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            const auto collection = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 3u + fromKeep),
                fromKeep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
            UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 2 * bytes));
            TTestCachePageRef held;
            const auto page = InsertOwnedPage(*fixture.Cache, collection, 0, held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                collection, fromKeep ? ECacheMode::Regular : ECacheMode::TryKeepInMemory));
            for (ui32 step = 0; step < 1024 && fixture.Cache->RunMaintenance(); ++step) {
            }
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                    .IsColdInTier(fromKeep ? ECacheTier::InMemory : ECacheTier::Regular));
            held.Drop();
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                    .IsColdInTier(fromKeep ? ECacheTier::Regular : ECacheTier::InMemory));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), fromKeep ? 0 : bytes);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        }
    }

    Y_UNIT_TEST(PairedInMemoryModeOffPreservesColdPageWithZeroInMemoryBudget) {
        for (bool heldDuringModeChange : { false, true }) {
            TFixture fixture;
            constexpr ui32 size = 128;
            const ui64 bytes = size + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
            const auto collection = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 55u + heldDuringModeChange),
                ECacheMode::TryKeepInMemory);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(*fixture.Cache, collection, 0, size, 'r', held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            if (!heldDuringModeChange) {
                held.Drop();
            }
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(0));
            if (heldDuringModeChange) {
                held.Drop();
            }
            UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 0));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
            TTestCachePageRef found;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, found) == ECacheResultStatus::Hit);
            UNIT_ASSERT(found.CacheItem() == page);
            UNIT_ASSERT_VALUES_EQUAL(found.data()[0], 'r');
        }
    }

    Y_UNIT_TEST(PairedStructuralColdReleasePreservesSingleSlotResident) {
        TFixture fixture;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 50),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            UNIT_ASSERT_VALUES_EQUAL(
                spaceOp.View().Tiers[ECacheTier::InMemory].MakeColdRing().Capacity(), 1);
        });
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(*fixture.Cache, collection, 0, size, 'a', held);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        held.Drop();
        const ui32 membership = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
        auto structural = TCacheTestAccess::AcquireStructural(*fixture.Cache, page.CacheItem());
        UNIT_ASSERT(structural);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), membership);
        structural.Drop();
        const auto state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(page.CacheItem().Matches(state) && state.IsInMemoryCold() && state.Refs() == 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 1);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PairedClaimedColdPublicationSurvivesStructuralAcquire) {
        for (ECacheTier tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
            TFixture fixture;
            constexpr ui32 size = 128;
            const ui64 bytes = size + NActors::TSharedData::OverheadSize;
            const ECacheMode mode =
                tier == ECacheTier::InMemory ? ECacheMode::TryKeepInMemory : ECacheMode::Regular;
            const auto collection = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 52), mode);
            UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(*fixture.Cache, collection, 0, size, 'a', held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            const ui32 coldVersion = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());

            struct TContext {
                TTestCache& Cache;
                TPageCacheItem Page;
                TTestCacheItemRef Structural;
                ui32 Claims = 0;
                ui32 Exchanges = 0;
            } context{ *fixture.Cache, page, {} };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                    auto& ctx = *static_cast<TContext*>(ptr);
                    if (item.Index() != ctx.Page.Index()) {
                        return;
                    }
                    if (at == ECacheHookPoint::AfterColdTicketClaim
                        && ++ctx.Claims == 1)
                    {
                        ctx.Structural = TCacheTestAccess::AcquireStructural(
                            ctx.Cache, ctx.Page.CacheItem());
                        Y_ABORT_UNLESS(ctx.Structural);
                    } else if (at == ECacheHookPoint::BeforeColdExchange) {
                        ++ctx.Exchanges;
                    }
                },
            };
            TCacheHookGuard guard(*fixture.Cache, hooks);
            held.Drop();
            UNIT_ASSERT(context.Structural && context.Structural.CacheItem() == page.CacheItem());
            const auto heldState = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(page.CacheItem().Matches(heldState) && heldState.IsColdInTier(tier));
            UNIT_ASSERT_VALUES_EQUAL(heldState.Refs(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), coldVersion);
            UNIT_ASSERT_VALUES_EQUAL(context.Claims, 1);
            UNIT_ASSERT_VALUES_EQUAL(context.Exchanges, 1);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdEntries(*fixture.Cache, tier), 1);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
            context.Structural.Drop();
            const auto releasedState = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(
                page.CacheItem().Matches(releasedState) && releasedState.IsColdInTier(tier));
            UNIT_ASSERT_VALUES_EQUAL(releasedState.Refs(), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), coldVersion);
            UNIT_ASSERT_VALUES_EQUAL(context.Claims, 1);
            UNIT_ASSERT_VALUES_EQUAL(context.Exchanges, 1);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdEntries(*fixture.Cache, tier), 1);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 1);
            UNIT_ASSERT(fixture.Cache->ReclaimCold());
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        }
    }

    Y_UNIT_TEST(PairedDuplicateColdPublicationPreservesSingleSlotResident) {
        TFixture fixture;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 51),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(*fixture.Cache, collection, 0, size, 'a', held);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        held.Drop();
        auto& policy = TCacheTestAccess::ColdPolicy(*fixture.Cache);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            const auto& keep = spaceOp.View().Tiers[ECacheTier::InMemory];
            UNIT_ASSERT_VALUES_EQUAL(keep.MakeColdRing().Capacity(), 1);
            policy.PublishCold(spaceOp, keep, page.CacheItem());
            UNIT_ASSERT_VALUES_EQUAL(keep.Rings->ColdEntries(), 1);
        });
        const auto state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(page.CacheItem().Matches(state) && state.IsInMemoryCold() && state.Refs() == 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(HandleOwnershipKeepsColdPagesFindableDuringEviction) {
        for (bool keep : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            constexpr ui32 size = 128;
            const ui64 bytes = size + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
            UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(195, 199, 1),
                keep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 'o', held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            held.Drop();
            UNIT_ASSERT(TCacheTestAccess::AcquirePage(cache, page, held));
            const char* data = held.data();
            UNIT_ASSERT(!cache.ReclaimCold());
            const auto state = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT(page.Matches(state) && state.IsCold());
            UNIT_ASSERT_VALUES_EQUAL(cache.RetiredBytes(), 0);
            TTestCachePageRef reused;
            UNIT_ASSERT(cache.Find(collection, 0, reused) == ECacheResultStatus::Hit);
            UNIT_ASSERT(reused.CacheItem() == page && reused.data() == data);
            UNIT_ASSERT_VALUES_EQUAL(reused.data()[0], 'o');
        }
    }

    Y_UNIT_TEST(HandleOwnershipKeepsUncreditedInMemoryPagesFindableUntilLastDrop) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
        UNIT_ASSERT(ConfigureInMemory(cache, 1));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(195, 199, 2), ECacheMode::TryKeepInMemory);
        TTestCachePageRef first;
        const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 'k', first);
        const auto state = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(page.Matches(state) && state.IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.RetiredBytes(), 0);
        TTestCachePageRef second;
        UNIT_ASSERT(cache.Find(collection, 0, second) == ECacheResultStatus::Hit);
        UNIT_ASSERT(second.CacheItem() == page && second.data() == first.data());
        first.Drop();
        UNIT_ASSERT_VALUES_EQUAL(second.data()[0], 'k');
        second.Drop();
        TTestCachePageRef missing;
        UNIT_ASSERT(cache.Find(collection, 0, missing) == ECacheResultStatus::Miss);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(HandleOwnershipDemotesHotRetentionWithoutUnlinking) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
        UNIT_ASSERT(ConfigureInMemory(cache, 1));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(195, 199, 3), ECacheMode::Regular);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 'h', held);
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsHot());
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        for (ui32 step = 0;
             step < 4096 && TCacheTestAccess::HandleState(cache, page.Index()).IsHot(); ++step)
        {
            cache.BeginOperation().Eviction().ProcessHotAtMinimum();
        }
        const auto state = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(page.Matches(state) && state.IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(cache.RetainedBytes(), 0);
        TTestCachePageRef reused;
        UNIT_ASSERT(cache.Find(collection, 0, reused) == ECacheResultStatus::Hit);
        UNIT_ASSERT(reused.CacheItem() == page && reused.data() == held.data());
    }

    Y_UNIT_TEST(HandleOwnershipRoutingPreservesItsSoleOwner) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
        UNIT_ASSERT(ConfigureInMemory(cache, 1));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(195, 199, 6), ECacheMode::Regular);
        TTestCachePageRef original;
        const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 's', original);
        original.Drop();
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        TTestCachePageRef result;
        {
            auto cacheOp = cache.BeginOperation();
            TOperationItemRef<TTestTraits> owner(
                cacheOp.SpaceOperation(), cacheOp.TryAcquireStructural(page.CacheItem()));
            UNIT_ASSERT(owner);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 1);
            cacheOp.Eviction().RouteOwnedHot(owner.Get(), EHotLevel::L1);
            const auto state = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT(page.Matches(state) && state.IsColdInTier(ECacheTier::Regular));
            result = cacheOp.BuildPageRef(owner.Take());
        }
        TTestCachePageRef reused;
        UNIT_ASSERT(cache.Find(collection, 0, reused) == ECacheResultStatus::Hit);
        UNIT_ASSERT(reused.CacheItem() == page && reused.data() == result.data());
        UNIT_ASSERT_VALUES_EQUAL(result.data()[0], 's');
        reused.Drop();
        result.Drop();
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(HandleOwnershipRepublishesColdTicketAfterConcurrentLastDrop) {
        for (bool keep : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            constexpr ui32 size = 128;
            const ui64 bytes = size + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
            UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(195, 199, 4),
                keep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
            TTestCachePageRef held;
            const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 'r', held);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            held.Drop();
            UNIT_ASSERT(TCacheTestAccess::AcquirePage(cache, page, held));
            TCacheGate gate;
            gate.Slots[0].Arm(ECacheHookPoint::BeforeReferencedColdTicketReset, page.CacheItem());
            TCacheHookGuard guard(cache, gate.Hooks);
            TGateThread evictor(gate, [&] {
                Y_ABORT_UNLESS(!HasCacheThreadIndex());
                TCacheThreadTestAccess::SetTestCache(cache, 0);
                Y_DEFER {
                    TCacheThreadTestAccess::ClearTestCache();
                };
                cache.ReclaimCold();
            });
            gate.Slots[0].Wait();
            held.Drop();
            const auto protectedState = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT(page.Matches(protectedState) && protectedState.IsCold());
            UNIT_ASSERT_VALUES_EQUAL(protectedState.Refs(), 1);
            gate.Slots[0].Release();
            evictor.Join();
            if (cache.PayloadUsage()) {
                UNIT_ASSERT(cache.ReclaimCold());
            }
            UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
        }
    }

    Y_UNIT_TEST(HandleOwnershipStaleColdVictimPreservesNewMembership) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(16 * bytes));
        UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(195, 199, 5), ECacheMode::TryKeepInMemory);
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, collection, 0, size, 'v', held);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        held.Drop();
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(cache, page, held));
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeReferencedColdTicketReset, page.CacheItem());
        TCacheHookGuard guard(cache, gate.Hooks);
        TGateThread evictor(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            cache.ReclaimCold();
        });
        gate.Slots[0].Wait();
        TTestCachePageRef reused;
        UNIT_ASSERT(cache.Find(collection, 0, reused) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        const auto current = MakeColdItem(cache, page.Index());
        gate.Slots[0].Release();
        evictor.Join();
        UNIT_ASSERT_VALUES_EQUAL(
            MakeColdItem(cache, page.Index()).ColdVersion(), current.ColdVersion());
        UNIT_ASSERT(reused.CacheItem() == page && reused.data() == held.data());
        reused.Drop();
        held.Drop();
        UNIT_ASSERT(cache.ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PairedInMemoryColdOverflowPreservesHeldVictim) {
        TFixture fixture;
        constexpr ui32 size = 128;
        const ui64 bytes = size + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 5),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
        TTestCachePageRef first;
        const auto a = InsertOwnedSizedPage(*fixture.Cache, collection, 0, size, 'a', first);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, a));
        first.Drop();
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, a, first));
        TTestCachePageRef second;
        const auto b = InsertOwnedSizedPage(*fixture.Cache, collection, 1, size, 'b', second);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, b));
        second.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, a.Index()).IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(first.data()[0], 'a');
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 2 * bytes);
        first.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PairedStickyGrowthImmediatelyLowersForeignInMemoryAdmission) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(100 * bytes));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(10 * bytes));
        const auto keep = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 6),
            ECacheMode::TryKeepInMemory);
        const auto sticky = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 7), ECacheMode::Sticky);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 10 * bytes));
        TTestCachePageRef a;
        TTestCachePageRef b;
        const auto ap = InsertOwnedPage(*fixture.Cache, keep, 0, a);
        const auto bp = InsertOwnedPage(*fixture.Cache, keep, 1, b);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, ap));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, bp));
        for (ui32 offset = 0; offset < 9; ++offset) {
            TTestCachePageRef data;
            InsertOwnedPage(*fixture.Cache, sticky, offset, data);
            UNIT_ASSERT(data.IsSticky());
        }
        UNIT_ASSERT(fixture.Cache->InMemoryLimit() < bytes);
        TTestCachePageRef refused;
        const auto page = InsertOwnedPage(*fixture.Cache, keep, 2, refused);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 2 * bytes);
        const auto refusedState = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(page.Matches(refusedState) && refusedState.IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(refused.size(), 4096);
    }

    Y_UNIT_TEST(PairedReadyCallbacksReadRetiredAndRelocatedResults) {
        for (bool relocate : { false, true }) {
            TFixture fixture;
            const auto collection = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(195, 197, 1u + relocate),
                ECacheMode::Regular);
            TTestCachePageRef first;
            TTestCachePageRef second;
            auto a = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, first);
            auto b = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, second);
            TTestCachePageRequest requests[] = {
                { MakePageLocation(0), a },
                { MakePageLocation(0), b },
            };
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
            const auto original = requests[0].Fetch().CacheItem();

            struct TContext {
                TTestCache& Cache;
                TPageCacheItem Original;
                bool Relocate;
                bool Visited = false;
                bool Moved = false;
                bool Erased = false;
            } context{ *fixture.Cache, original, relocate };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                    auto& ctx = *static_cast<TContext*>(ptr);
                    if (at == ECacheHookPoint::BeforeReadyWaiters
                        && item == ctx.Original.CacheItem()
                        && !ctx.Visited)
                    {
                        ctx.Visited = true;
                        if (ctx.Relocate) {
                            ctx.Moved = TCacheTestAccess::RelocatePage(ctx.Cache, ctx.Original);
                        }
                        TTestCachePageRef current;
                        if (TCacheTestAccess::AcquirePage(ctx.Cache, ctx.Original, current)) {
                            ctx.Erased =
                                TCacheTestAccess::RetirePageResult(ctx.Cache, current.CacheItem());
                        }
                    }
                },
            };
            TCacheHookGuard guard(*fixture.Cache, hooks);
            UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(original.Index())));
            UNIT_ASSERT(context.Visited && context.Erased && (!relocate || context.Moved));
            UNIT_ASSERT(a->Ready() && b->Ready());
            UNIT_ASSERT_VALUES_EQUAL(first.size(), 4096);
            UNIT_ASSERT_VALUES_EQUAL(second.size(), 4096);
            UNIT_ASSERT_VALUES_EQUAL(first.data(), second.data());
            UNIT_ASSERT_VALUES_EQUAL(first.data()[0], second.data()[0]);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->PayloadUsage(), 4096 + NActors::TSharedData::OverheadSize);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), fixture.Cache->PayloadUsage());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 1);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), fixture.Cache->RetiredBytes());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RegularBytesAfterInMemoryMoves(0), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
            TTestCachePageRef missing;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, missing) == ECacheResultStatus::Miss);
            first.Drop();
            second.Drop();
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RegularBytesAfterInMemoryMoves(0), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
            UNIT_ASSERT(!TCacheTestAccess::AcquirePage(*fixture.Cache, original, missing));
        }
    }

    Y_UNIT_TEST(PairedPostDeliveryReconciliationPreservesInMemoryAndStickyOwners) {
        for (bool sticky : { false, true }) {
            TFixture fixture;
            const auto collection = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(195, 197, 3u + sticky),
                ECacheMode::Regular);
            TTestCachePageRef result;
            auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, result);
            TTestCachePageRequest request(MakePageLocation(0), waiter);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
            const auto page = request.Fetch().CacheItem();

            struct TContext {
                TTestCache& Cache;
                TCollectionCacheItem Collection;
                TPageCacheItem Page;
                bool Sticky;
                bool Visited = false;
                bool Changed = false;
            } context{ *fixture.Cache, collection, page, sticky };

            TTestTraits hooks{
                &context,
                [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                    auto& ctx = *static_cast<TContext*>(ptr);
                    if (at == ECacheHookPoint::BeforeReadyWaiters
                        && item == ctx.Page.CacheItem()
                        && !ctx.Visited)
                    {
                        ctx.Visited = true;
                        if (ctx.Sticky) {
                            ctx.Changed = TCacheTestAccess::MakePageSticky(
                                ctx.Cache, ctx.Page);
                        } else {
                            ctx.Changed =
                                ctx.Cache.SetCollectionPagesCacheMode(
                                    ctx.Collection, ECacheMode::TryKeepInMemory)
                                && ctx.Cache.UpdateInMemoryLimit(
                                    4096 + NActors::TSharedData::OverheadSize);
                            TCacheTestAccess::RouteOwnedPage(ctx.Cache, ctx.Page);
                        }
                    }
                },
            };
            TCacheHookGuard guard(*fixture.Cache, hooks);
            UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(page.Index())));
            UNIT_ASSERT(context.Visited && context.Changed && waiter->Ready());
            const auto state =
                TCacheTestAccess::HandleState(*fixture.Cache, result.CacheItem().Index());
            UNIT_ASSERT(sticky ? state.IsSticky() : state.IsHotInTier(ECacheTier::InMemory));
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->InMemoryOwnedBytes(),
                sticky ? 0 : 4096 + NActors::TSharedData::OverheadSize);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
            result.Drop();
            TTestCachePageRef cached;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, cached) == ECacheResultStatus::Hit);
        }
    }

    Y_UNIT_TEST(PairedReconciliationFollowsRelocationAfterOwnerAcquisition) {
        TFixture fixture;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 197, 9), ECacheMode::Regular);
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(0));
        TTestCachePageRef result;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, result);
        TTestCachePageRequest request(MakePageLocation(0), waiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        const auto page = request.Fetch().CacheItem();

        struct TContext {
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Page;
            bool Visited = false;
            bool Moved = false;
        } context{ *fixture.Cache, collection, page };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::BeforeReadyReconcile
                    && item == ctx.Page.CacheItem()
                    && !ctx.Visited)
                {
                    ctx.Visited = true;
                    ctx.Moved = TCacheTestAccess::RelocatePage(ctx.Cache, ctx.Page);
                    Y_ABORT_UNLESS(ctx.Cache.SetCollectionPagesCacheMode(
                        ctx.Collection, ECacheMode::TryKeepInMemory));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(context.Visited && context.Moved && waiter->Ready());
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 4096);
        TTestCachePageRef current;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, current));
        UNIT_ASSERT(current.CacheItem().Index() != page.Index());
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, current.CacheItem().Index())
                .IsColdInTier(ECacheTier::Regular));
        TTestCachePageRef found;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, found) == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.CacheItem() == current.CacheItem() && found.data() == current.data());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetiredBytes(), 0);
        current.Drop();
        found.Drop();
        result.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PairedColdObserverRoutesConcurrentHotRetier) {
        for (bool releasing : { false, true }) {
            for (bool fromKeep : { false, true }) {
                TFixture fixture;
                const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
                UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
                const auto collection = CreateModeCollection(
                    *fixture.Cache, fixture.Registry,
                    TLogoBlobID(195, 198, 1u + releasing * 2 + fromKeep),
                    fromKeep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
                TTestCachePageRef owned;
                const auto page = InsertOwnedPage(*fixture.Cache, collection, 0, owned);
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
                if (!releasing) {
                    owned.Drop();
                }
                TCacheGate gate;
                gate.Slots[0].Arm(
                    releasing ? ECacheHookPoint::BeforeLastColdModeCheck
                              : ECacheHookPoint::AfterColdRefAcquired,
                    page.CacheItem());
                TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
                TTestCachePageRef first;
                auto cache = fixture.Cache;
                TGateThread observer(gate, [&] {
                    Y_ABORT_UNLESS(!HasCacheThreadIndex());
                    TCacheThreadTestAccess::SetTestCache(*cache, 0);
                    Y_DEFER {
                        TCacheThreadTestAccess::ClearTestCache();
                    };
                    if (releasing) {
                        owned.Drop();
                    } else {
                        Y_ABORT_UNLESS(
                            cache->Find(collection, 0, first) == ECacheResultStatus::Hit);
                    }
                });
                gate.Slots[0].Wait();
                TTestCachePageRef second;
                UNIT_ASSERT(cache->Find(collection, 0, second) == ECacheResultStatus::Hit);
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(*cache, page.Index())
                        .IsHotInTier(fromKeep ? ECacheTier::InMemory : ECacheTier::Regular));
                second.Drop();
                UNIT_ASSERT(cache->SetCollectionPagesCacheMode(
                    collection, fromKeep ? ECacheMode::Regular : ECacheMode::TryKeepInMemory));
                gate.Slots[0].Release();
                observer.Join();
                first.Drop();
                const ECacheTier destination =
                    fromKeep ? ECacheTier::Regular : ECacheTier::InMemory;
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(*cache, page.Index()).IsHotInTier(destination));
                const bool queued = TCacheTestAccess::WithSpace(*cache, [&](auto& op) {
                    const auto& storage = op.View().Tiers[destination].HotStorage;
                    for (ui64 slot = 0; slot < storage.SlotCount; ++slot) {
                        if (storage.Slots[slot].load(std::memory_order_acquire)
                            == page.CacheItem().Raw())
                        {
                            return true;
                        }
                    }
                    return false;
                });
                UNIT_ASSERT_C(
                    queued, "A successful Hot retier must publish a token in its destination tier");
                UNIT_ASSERT_VALUES_EQUAL(cache->InMemoryOwnedBytes(), fromKeep ? 0 : bytes);
                UNIT_ASSERT(cache->UpdateCurrentLimit(1));
                UNIT_ASSERT(cache->UpdateSoftLimitOverride(0));
                for (ui32 step = 0; step < 4096 && cache->PayloadUsage(); ++step) {
                    cache->EnforceCurrentLimit();
                    cache->RunMaintenance();
                }
                UNIT_ASSERT_VALUES_EQUAL(cache->PayloadUsage(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache->InMemoryOwnedBytes(), 0);
            }
        }
    }

    Y_UNIT_TEST(PairedGlobalColdReclaimPrioritizesRegularThenInMemory) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 3 * bytes));
        const auto regular = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 5), ECacheMode::Regular);
        const auto keep = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 6),
            ECacheMode::TryKeepInMemory);
        const auto r = InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, 0));
        const auto k = InsertReadyPage(*fixture.Cache, TCacheKey::Page(keep, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, r));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, k));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 2 * bytes);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, r.Index()).IsFree());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, k.Index()).IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, k.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
    }

    Y_UNIT_TEST(PairedModeChangeDoesNotAgeUnchangedHotTier) {
        TFixture fixture(8);
        const ui64 largePageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(32 * largePageBytes));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * largePageBytes));
        const auto keep = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 7),
            ECacheMode::TryKeepInMemory);
        const auto other = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 8), ECacheMode::Regular);
        for (ui32 step = 0; step < 4096 && fixture.Cache->RunMaintenance(); ++step) {
        }
        const ui64 count = TCacheTestAccess::WithSpace(*fixture.Cache, [](auto& op) {
            return op.View().Tiers[ECacheTier::InMemory].MakeHotRing(EHotLevel::L0).Capacity();
        });
        UNIT_ASSERT(count > 1);
        TVector<TPageCacheItem> pages;
        for (ui32 offset = 0; offset < count; ++offset) {
            TTestCachePageRef owned;
            const auto page = InsertOwnedSizedPage(*fixture.Cache, keep, offset, 1, 'x', owned);
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& op) {
                const auto& tier = op.View().Tiers[ECacheTier::InMemory];
                const auto l1 = tier.MakeHotRing(EHotLevel::L1);
                bool moved = false;
                for (ui64 slot = 0; slot < l1.Capacity(); ++slot) {
                    ui64 expected = page.CacheItem().Raw();
                    if (TCacheTestAccess::RingSlots(l1)[slot].compare_exchange_strong(
                            expected, 0))
                    {
                        UNIT_ASSERT_VALUES_EQUAL(
                            tier.MakeHotRing(EHotLevel::L0).PutAndPop(page.CacheItem().Raw()), 0);
                        moved = true;
                        break;
                    }
                }
                UNIT_ASSERT(moved);
            });
            pages.push_back(page);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), count);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryColdPages(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(other, ECacheMode::TryKeepInMemory));
        for (ui32 step = 0; step < 4096 && fixture.Cache->RunMaintenance(); ++step) {
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), count);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryColdPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), count);
        for (auto page : pages) {
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                    .IsHotInTier(ECacheTier::InMemory));
        }
    }

    Y_UNIT_TEST(PairedInMemoryLimitRefreshDoesNotInspectResidentModes) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(10 * bytes));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 3 * bytes));
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 9),
            ECacheMode::TryKeepInMemory);
        for (ui32 step = 0; step < 4096 && fixture.Cache->RunMaintenance(); ++step) {
        }
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        const ui32 membership = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), membership);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
    }

    Y_UNIT_TEST(PairedShadowSelectionReconcilesDuringReclaim) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(32 * bytes));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 198, 11),
            ECacheMode::TryKeepInMemory);
        TTestCachePageRef held;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
        TTestCachePageRequest request(
            MakePageLocation(0, 4096, NTable::NPage::EPage::BTreeIndex), waiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        const auto page = request.Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(waiter->Ready());
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, true));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                .IsHotInTier(ECacheTier::InMemory));
        for (ui32 step = 0; step < 4096
             && TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                    .IsHotInTier(ECacheTier::InMemory);
             ++step)
        {
            fixture.Cache->BeginOperation().Eviction().ProcessHotAtMinimum(ECacheTier::InMemory);
        }
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                .IsHotInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, true));
        UNIT_ASSERT(!fixture.Cache->RunMaintenance());
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, false));
        for (ui32 step = 0; step < 4096
             && TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                    .IsHotInTier(ECacheTier::Regular);
             ++step)
        {
            fixture.Cache->BeginOperation().Eviction().ProcessHotAtMinimum();
        }
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                .IsHotInTier(ECacheTier::InMemory));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(held.size(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
    }

    Y_UNIT_TEST(PairedEmptyFailedFetchTombstoneDoesNotProduceAResult) {
        TFixture fixture;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 197, 5), ECacheMode::Regular);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TTestCachePageRequest request(
            MakePageLocation(0),
            MakeIntrusive<TTestPageFetchWaiter>(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        const auto page = request.Fetch().CacheItem();

        struct TContext {
            TTestCache& Cache;
            TPageCacheItem Page;
            bool Visited = false;
            bool Acquired = false;
        } context{ *fixture.Cache, page };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint at, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (at == ECacheHookPoint::AfterTombstoneOwnerClaim
                    && item == ctx.Page.CacheItem()
                    && !ctx.Visited)
                {
                    ctx.Visited = true;
                    TTestCachePageRef result;
                    ctx.Acquired =
                        TCacheTestAccess::AcquirePage(ctx.Cache, ctx.Page, result);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(FailFetch(request.Fetch()));
        UNIT_ASSERT(context.Visited && !context.Acquired);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 0);
        TTestCachePageRef result;
        UNIT_ASSERT(!TCacheTestAccess::AcquirePage(*fixture.Cache, page, result));
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, result) == ECacheResultStatus::Miss);
    }

    Y_UNIT_TEST(PairedCapReductionDrainsHeldAndPendingCredits) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 8),
            ECacheMode::TryKeepInMemory);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 2 * bytes));
        TTestCachePageRef held;
        const auto page = InsertOwnedPage(*fixture.Cache, collection, 0, held);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        TTestCachePageRef arriving;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, arriving);
        TTestCachePageRequest request(MakePageLocation(1), waiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 2 * bytes);
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(0));
        const auto pending = request.Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(request.Fetch(), MakePageData(pending.Index())));
        UNIT_ASSERT(waiter->Ready());
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, arriving.CacheItem().Index())
                .IsColdInTier(ECacheTier::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 0);
        arriving.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PageFetchWaiterAcquiresReadyPageBeforeFinalizerDrops) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(81, 82);
        const auto location = MakePageLocation(17);
        TTestCachePageRef completedPage;
        TIntrusivePtr<TAcquiringPageFetchWaiter> waiter =
            new TAcquiringPageFetchWaiter(*fixture.Cache, completedPage);
        TTestCachePageRef hit;
        TTestPageFetch fetch;

        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, location, EStickyState::None, waiter, hit, fetch)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem page = fetch.CacheItem();
        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(page.Index())));
        UNIT_ASSERT(waiter->Ready());
        UNIT_ASSERT(completedPage);
        UNIT_ASSERT(completedPage.CacheItem() == page);
        const THandleState referenced = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT_VALUES_EQUAL(referenced.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(referenced.Frequency(), 0);

        completedPage.Drop();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);
    }
    Y_UNIT_TEST(PageFetchCompletionIsInheritedByLastSubscriber) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(65, 66);
        const auto location = MakePageLocation(11);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;

        TTestCachePageRef hit;
        TTestPageFetch fetch;
        TIntrusivePtr<TPageFetchWaiter> first =
            new TTestPageFetchWaiter(completed, ready, completedItem);
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, location, EStickyState::None, first, hit, fetch)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem page = fetch.CacheItem();

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterFetchWaiterSubscribed, page.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        ECacheResultStatus subscribeStatus = ECacheResultStatus::Miss;
        TGateThread subscriber(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            TTestCachePageRef subscriberHit;
            TTestPageFetch subscriberFetch;
            TIntrusivePtr<TPageFetchWaiter> second =
                new TTestPageFetchWaiter(completed, ready, completedItem);
            subscribeStatus = TCacheTestAccess::FindOrInsert(
                *cache, collection, location, EStickyState::None, second, subscriberHit,
                subscriberFetch);
        });

        gate.Slots[0].Wait();
        UNIT_ASSERT(MakeFetchReady(fetch, MakePageData(page.Index())));
        const THandleState pending = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(pending.IsBegin());
        UNIT_ASSERT_VALUES_EQUAL(pending.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_relaxed), 0);

        gate.Slots[0].Release();
        subscriber.Join();
        UNIT_ASSERT(subscribeStatus == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 2);
        const THandleState resident = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(resident.IsHot());
        UNIT_ASSERT_VALUES_EQUAL(resident.Refs(), 0);
    }
    Y_UNIT_TEST(PageFetchReleaseRelaysCompletionAfterOwnerDrop) {
        for (bool failed : { false, true }) {
            for (bool duringCheck : { false, true }) {
                TFixture fixture;
                auto& cache = *fixture.Cache;
                const TCollectionCacheItem collection = MakeCollectionCacheItem(65, 67);
                const auto location = MakePageLocation(12);
                std::atomic<ui32> completed = 0;
                std::atomic<ui32> ready = 0;
                std::atomic<ui64> completedItem = 0;
                TTestCachePageRef hit;
                TTestPageFetch fetch;
                TIntrusivePtr<TPageFetchWaiter> waiter =
                    new TTestPageFetchWaiter(completed, ready, completedItem);
                UNIT_ASSERT(
                    TCacheTestAccess::FindOrInsert(
                        cache, collection, location, EStickyState::None, waiter, hit, fetch)
                    == ECacheResultStatus::Inserted);
                const TPageCacheItem page = fetch.CacheItem();
                auto subscriber = TCacheTestAccess::AcquireStructural(cache, page.CacheItem());
                UNIT_ASSERT(subscriber);
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::HandleState(cache, page.Index()).Refs(), 2);

                struct TContext {
                    TTestPageFetch& Fetch;
                    TPageCacheItem Page;
                    bool Failed;
                    bool Publishing = false;
                    bool Published = false;
                    ui32 Checks = 0;

                    void Publish() noexcept {
                        Publishing = true;
                        Y_ABORT_UNLESS(
                            Failed ? FailFetch(Fetch)
                                   : MakeFetchReady(Fetch, MakePageData(Page.Index())));
                        Publishing = false;
                        Published = true;
                    }
                } context{ fetch, page, failed };

                if (!duringCheck) {
                    context.Publish();
                }
                TTestTraits hooks{
                    &context,
                    [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                        auto& ctx = *static_cast<TContext*>(ptr);
                        if (point != ECacheHookPoint::BeforePendingFetchRefRelease
                            || item != ctx.Page.CacheItem()
                            || ctx.Publishing)
                        {
                            return;
                        }
                        ++ctx.Checks;
                        if (!ctx.Published) {
                            ctx.Publish();
                        }
                    },
                };
                TCacheHookGuard guard(cache, hooks);
                UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 0);
                subscriber.Drop();
                UNIT_ASSERT(context.Checks >= (duringCheck ? 2u : 1u));
                UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 1);
                UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), failed ? 0 : 1);
                UNIT_ASSERT_VALUES_EQUAL(
                    completedItem.load(std::memory_order_relaxed), page.CacheItem().Raw());
                UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
                TTestCachePageRef result;
                const auto status =
                    cache.Find(collection, static_cast<ui64>(location.Offset), result);
                UNIT_ASSERT(
                    status == (failed ? ECacheResultStatus::Miss : ECacheResultStatus::Hit));
                if (result) {
                    UNIT_ASSERT_VALUES_EQUAL(result.data()[0], static_cast<char>(page.Index()));
                }
            }
        }
    }

    Y_UNIT_TEST(InsertRetriesSuccessfullyCompletingFetch) {
        InsertRetriesCompletingFetch(true);
    }
    Y_UNIT_TEST(InsertRetriesFailedCompletingFetch) {
        InsertRetriesCompletingFetch(false);
    }
    void FailedStickyFetchWithdrawsBeforeCompletion(bool externalDrain) {
        TFixture fixture(5);
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(83, 84, 85));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));

        const ui32 bucketMask = static_cast<ui32>(CurrentBucketCount(*fixture.Space) - 1);
        const ui32 bucket = (collectionKey.Hash() + 1) & bucketMask;
        const auto sourceKey = ReviewKeyForBucket(collection, bucketMask, bucket, 1000);
        const auto victimKey =
            ReviewKeyForBucket(collection, bucketMask, bucket, sourceKey.Word(1) + 1, &sourceKey);
        const auto restoredKey =
            ReviewKeyForBucket(collection, bucketMask, (bucket + 1) & bucketMask, 2000);
        const TPageCacheItem victim = InsertReadyPage(*fixture.Cache, victimKey);
        const ui64 hotPages =
            TCacheTestAccess::WithSpace(*fixture.Cache, [](TSpaceOperation& spaceOp) {
                return spaceOp.MakeHotRing(EHotLevel::L0).Capacity()
                    + spaceOp.MakeHotRing(EHotLevel::L1).Capacity();
            });
        ui64 nextOffset = restoredKey.Word(1) + 1;
        for (ui64 index = 1; index < hotPages; ++index) {
            const auto fillerKey =
                ReviewKeyForBucket(collection, bucketMask, (bucket + 1) & bucketMask, nextOffset);
            InsertReadyPage(*fixture.Cache, fillerKey);
            nextOffset = fillerKey.Word(1) + 1;
        }
        // The oldest zero-frequency page will be evicted when a restored sibling enters the full L1/L0 rings
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, victim.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, victim.Index()).Frequency(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));

        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TIntrusivePtr<TPageFetchWaiter> waiter =
            new TTestPageFetchWaiter(completed, ready, completedItem);
        TTestCachePageRef hit;
        TTestPageFetch fetch;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(sourceKey.Word(1)),
                EStickyState::Sticky, waiter, hit, fetch)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem source = fetch.CacheItem();
        const THandleState pending = TCacheTestAccess::HandleState(*fixture.Cache, source.Index());
        UNIT_ASSERT(pending.IsPending() && pending.IsStickyField());
        TPageCacheItem restored;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(restoredKey.Word(1)),
                EStickyState::Sticky, restored, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, restored, MakePageData(restored.Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, restored.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleNext(*fixture.Cache, source.Index()), victim.CacheItem().Raw());
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageListDetached, collection.CacheItem());
        if (externalDrain) {
            gate.Slots[1].Arm(ECacheHookPoint::AfterStickyPageListDetached, collection.CacheItem());
        }

        struct TDrainHook {
            TCacheGate& Gate;
            TTestCache& Cache;
            TCollectionCacheItem Collection;
            TPageCacheItem Source;
            TPageCacheItem Victim;
            TSpaceHazard* WaitingFinisher;
            bool Evicted = false;

            static void Invoke(void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& self = *static_cast<TDrainHook*>(context);
                if (point == ECacheHookPoint::AfterStickyPageListDetached
                    && item == self.Collection.CacheItem())
                {
                    auto& slot =
                        self.Gate.Slots[&CurrentThreadHazard() == self.WaitingFinisher ? 1 : 0];
                    slot.TryInvoke(point, item);
                }
                if (point == ECacheHookPoint::AfterTombstoneOwnerClaim
                    && item == self.Victim.CacheItem())
                {
                    // Fail before an early drain waits on its own Completing predecessor
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::HandleState(self.Cache, self.Source.Index()).IsPending(),
                        "Failed fetch must remain pending while a Sticky list owner can still need "
                        "its predecessor");
                    self.Evicted = true;
                }
            }
        } drainHook{
            gate,       *fixture.Cache,
            collection, source,
            victim,     externalDrain ? &TCacheThreadTestAccess::Hazard(*fixture.Cache, 1) : nullptr
        };

        TTestTraits hooks{ &drainHook, &TDrainHook::Invoke };
        TCacheHookGuard hookGuard(*fixture.Cache, hooks);
        auto cache = fixture.Cache;
        bool failed = false;
        const auto failFetch = [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*cache, externalDrain ? 1 : 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            failed = FailFetch(fetch);
        };
        bool modeChanged = false;
        if (externalDrain) {
            TGateThread drainer(gate, [&] {
                Y_ABORT_UNLESS(!HasCacheThreadIndex());
                TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    TCacheThreadTestAccess::ClearTestCache();
                };
                modeChanged = cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular);
            });
            gate.Slots[0].Wait();
            TGateThread finisher(gate, failFetch);
            gate.Slots[1].Wait();
            const THandleState waiting = TCacheTestAccess::HandleState(*cache, source.Index());
            UNIT_ASSERT(waiting.IsPending() && waiting.IsStickyField());
            UNIT_ASSERT_VALUES_EQUAL(waiting.Refs(), 1);
            UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 0);
            gate.Slots[1].Release();
            gate.Slots[0].Release();
            drainer.Join();
            finisher.Join();
        } else {
            TGateThread finisher(gate, failFetch);
            gate.Slots[0].Wait();
            UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, source.Index()).IsPending());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::StickyPageListHead(*cache, collection), 0);
            modeChanged = cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular);
            gate.Slots[0].Release();
            finisher.Join();
        }

        UNIT_ASSERT(modeChanged);
        UNIT_ASSERT(failed);
        UNIT_ASSERT(drainHook.Evicted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, source.Index()).IsFree());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, victim.Index()).IsFree());
        const THandleState restoredState = TCacheTestAccess::HandleState(*cache, restored.Index());
        UNIT_ASSERT(restoredState.IsHot() && restoredState.IsStickyNoneField());
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            completedItem.load(std::memory_order_relaxed), source.CacheItem().Raw());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::StickyPageListHead(*cache, collection), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(FailedStickyFetchDrainsBeforeExclusiveCompletion) {
        FailedStickyFetchWithdrawsBeforeCompletion(false);
    }
    Y_UNIT_TEST(FailedStickyFetchWaitsForDetachedListBeforeExclusiveCompletion) {
        FailedStickyFetchWithdrawsBeforeCompletion(true);
    }
    Y_UNIT_TEST(ConcurrentPageFetchFindOrInsertCoalescesWaiters) {
        constexpr ui32 ThreadCount = 8;
        TFixture fixture(6, ThreadCount + 1);
        const TCollectionCacheItem collection = MakeCollectionCacheItem(67, 68);
        const auto location = MakePageLocation(13);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        std::atomic<bool> start = false;
        std::array<ECacheResultStatus, ThreadCount> statuses;
        std::array<TTestPageFetch, ThreadCount> fetches;
        TVector<std::thread> threads;

        for (ui32 thread = 0; thread < ThreadCount; ++thread) {
            threads.emplace_back([&, thread] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, thread);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                TTestCachePageRef hit;
                TIntrusivePtr<TPageFetchWaiter> waiter =
                    new TTestPageFetchWaiter(completed, ready, completedItem);
                statuses[thread] = TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, waiter, hit,
                    fetches[thread]);
            });
        }
        start.store(true, std::memory_order_release);
        for (std::thread& thread : threads) {
            thread.join();
        }

        ui32 inserted = 0;
        ui32 winner = 0;
        for (ui32 thread = 0; thread < ThreadCount; ++thread) {
            if (statuses[thread] == ECacheResultStatus::Inserted) {
                ++inserted;
                winner = thread;
                UNIT_ASSERT(fetches[thread]);
            } else {
                UNIT_ASSERT(statuses[thread] == ECacheResultStatus::Pending);
                UNIT_ASSERT(!fetches[thread]);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(inserted, 1);
        const TPageCacheItem page = fetches[winner].CacheItem();
        UNIT_ASSERT(MakeFetchReady(fetches[winner], MakePageData(page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), ThreadCount);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), ThreadCount);
        UNIT_ASSERT_VALUES_EQUAL(
            completedItem.load(std::memory_order_relaxed), page.CacheItem().Raw());
    }
    Y_UNIT_TEST(PageFetchAbandonmentFailsAllWaiters) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(63, 64);
        const auto location = MakePageLocation(9);
        const ui64 pageBytes = location.Size + NActors::TSharedData::OverheadSize;
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;

        TPageCacheItem page;
        {
            TTestCachePageRef hit;
            TTestPageFetch fetch;
            TIntrusivePtr<TPageFetchWaiter> first =
                new TTestPageFetchWaiter(completed, ready, completedItem);
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, first, hit, fetch)
                == ECacheResultStatus::Inserted);
            page = fetch.CacheItem();
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);

            TTestPageFetch duplicateFetch;
            TIntrusivePtr<TPageFetchWaiter> second =
                new TTestPageFetchWaiter(completed, ready, completedItem);
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, location, EStickyState::None, second, hit,
                    duplicateFetch)
                == ECacheResultStatus::Pending);
        }

        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            completedItem.load(std::memory_order_relaxed), page.CacheItem().Raw());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Cache->StaticBytes());
        TTestCachePageRef missing;
        UNIT_ASSERT(
            fixture.Cache->Find(collection, static_cast<ui64>(location.Offset), missing)
            == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(PageFetchMoveAssignmentReleasesPreviousFetch) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(64, 65);
        const auto firstLocation = MakePageLocation(10);
        const auto secondLocation = MakePageLocation(11);
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TTestCachePageRef hit;
        TTestPageFetch first;
        TTestPageFetch second;
        TIntrusivePtr<TPageFetchWaiter> firstWaiter =
            new TTestPageFetchWaiter(completed, ready, completedItem);
        TIntrusivePtr<TPageFetchWaiter> secondWaiter =
            new TTestPageFetchWaiter(completed, ready, completedItem);

        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, firstLocation, EStickyState::None, firstWaiter, hit,
                first)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, secondLocation, EStickyState::None, secondWaiter, hit,
                second)
            == ECacheResultStatus::Inserted);
        const TPageCacheItem secondPage = second.CacheItem();

        first = std::move(second);
        UNIT_ASSERT(first);
        UNIT_ASSERT(!second);
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 0);
        UNIT_ASSERT(MakeFetchReady(first, MakePageData(secondPage.Index())));
        UNIT_ASSERT_VALUES_EQUAL(completed.load(std::memory_order_acquire), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(std::memory_order_relaxed), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(PublicCollectionFindOrInsertAllocatesOnlyAfterMiss) {
        TFixture fixture;
        const TLogoBlobID id(4, 5, 7);
        const ui64 freeBefore = TCacheTestAccess::FreeCount(*fixture.Cache);
        const TCollectionLocation location{ .Id = id, .BackingSize = 113 };

        TCollectionCacheItem inserted;
        TTestCacheCollectionRef collection;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, inserted, collection)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(!collection);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), location.AccountedBytes());
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, inserted,
                MakeCollection(id, location.BackingSize)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Collections(), 1);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore - 1);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(fixture.Registry), inserted.Index());

        TCollectionCacheItem duplicate;
        TTestCacheCollectionRef hitCollection;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, duplicate, hitCollection)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(hitCollection.CacheItem() == inserted);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore - 1);
        hitCollection.Drop();
    }
    Y_UNIT_TEST(FindCollectionMissAndPendingDoNotAllocate) {
        TFixture fixture;
        const TLogoBlobID id(207, 208, 1);
        TTestCacheCollectionRef found;
        const ui64 freeBefore = AvailableFreeHandles(*fixture.Cache);
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Miss);
        UNIT_ASSERT(!found);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freeBefore);

        TCollectionCacheItem item;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert({ .Id = id }, item, found) == ECacheResultStatus::Inserted);
        const ui64 freePending = AvailableFreeHandles(*fixture.Cache);
        UNIT_ASSERT(
            fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Pending);
        UNIT_ASSERT(!found);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freePending);
        UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Hit);
        UNIT_ASSERT(found.CacheItem() == item);
        UNIT_ASSERT(
            fixture.Cache->FindCollection(TLogoBlobID(207, 208, 2), found)
            == ECacheCollectionLookupStatus::Miss);
        UNIT_ASSERT(!found);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freePending);
    }

    Y_UNIT_TEST(FindCollectionAttachesUnregisteredAndDetachedReady) {
        for (bool unregistered : { false, true }) {
            TFixture fixture;
            const TLogoBlobID id(207, 208, 3);
            TCollectionCacheItem item;
            TTestCacheCollectionRef held;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsertUnregistered(*fixture.Cache, { .Id = id }, item, held)
                == ECacheResultStatus::Inserted);
            auto value = MakeCollection(id);
            auto* canonical = value.Get();
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyUnregistered(*fixture.Cache, item, std::move(value)));
            UNIT_ASSERT(fixture.Cache->Find(id, held) == ECacheResultStatus::Hit);
            if (!unregistered) {
                TTestCacheCollectionRef attached;
                UNIT_ASSERT(
                    fixture.Cache->FindCollection(id, attached)
                    == ECacheCollectionLookupStatus::Hit);
                UNIT_ASSERT(fixture.Cache->DetachCollection(item));
            }
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*fixture.Cache, item), unregistered ? 1 : 0);
            const ui64 freeBefore = AvailableFreeHandles(*fixture.Cache);
            TTestCacheCollectionRef found;
            UNIT_ASSERT(
                fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Hit);
            UNIT_ASSERT(found.Get() == canonical && found.CacheItem() == item);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*fixture.Cache, item), 1);
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), freeBefore);
            ui32 attached = 0;
            fixture.Cache->ForEachCollection([&](TCollection& collection) {
                UNIT_ASSERT(&collection == canonical);
                ++attached;
            });
            UNIT_ASSERT_VALUES_EQUAL(attached, 1);
            TTestCacheCollectionRef joined;
            UNIT_ASSERT(
                fixture.Cache->FindCollection(id, joined) == ECacheCollectionLookupStatus::Hit);
            UNIT_ASSERT(joined.Get() == canonical);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*fixture.Cache, item), 1);
        }
    }

    Y_UNIT_TEST(FindCollectionMovesRegistryAndPreservesStickyPages) {
        TFixture fixture;
        TCollectionRegistry destination;
        const TLogoBlobID id(207, 208, 4);
        TCollectionCacheItem item;
        TTestCacheCollectionRef found;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, { .Id = id }, item, found)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, item, MakeCollection(id)));
        const auto page = AllocatePage(
            *fixture.Cache, TCacheKey::Page(item, 1), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(
            page
            && TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        const ui64 references = TCacheTestAccess::CollectionReferences(*fixture.Cache, item);
        UNIT_ASSERT(
            TCacheTestAccess::FindCollection(*fixture.Cache, destination, id, found)
            == ECacheCollectionLookupStatus::Hit);
        UNIT_ASSERT(found.CacheItem() == item);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(destination), item.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, item), references);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, item), page.Index());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT(TCacheTestAccess::DetachCollection(*fixture.Cache, destination, item));
    }

    void CheckFindCollectionTransitionWait(bool attaching, bool armBeforeCompletion) {
        TFixture fixture;
        const TLogoBlobID id(207, 208, 5);
        TCollectionCacheItem item;
        TTestCacheCollectionRef held;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert({ .Id = id }, item, held) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->Find(id, held) == ECacheResultStatus::Hit);
        if (attaching) {
            UNIT_ASSERT(fixture.Cache->DetachCollection(item));
        } else {
            const auto page = AllocatePage(
                *fixture.Cache, TCacheKey::Page(item, 1), 4096, NTable::NPage::EPage::DataPage, 0,
                EStickyState::Sticky);
            UNIT_ASSERT(
                page
                && TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, page, MakePageData(page.Index())));
        }
        TCacheGate gate;
        gate.Slots[0].Arm(
            attaching ? ECacheHookPoint::BeforeCollectionAttachPublished
                      : ECacheHookPoint::AfterStickyPageListDetached,
            item.CacheItem());

        struct TObservation {
            TCacheGate& Gate;
            std::atomic<ui32> Notifications = 0;
        } observation{ gate };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem cacheItem) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                observation.Gate.Hooks.Invoke(point, cacheItem);
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    observation.Notifications.fetch_add(
                        1, std::memory_order_relaxed);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        bool completed = false;
        TTestCacheCollectionRef attached;
        TGateThread worker(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            completed = attaching
                ? fixture.Cache->FindCollection(id, attached) == ECacheCollectionLookupStatus::Hit
                : fixture.Cache->DetachCollection(item);
        });
        gate.Slots[0].Wait();
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforeCompletion) {
            fixture.Cache->ArmResourceWait();
        }
        TTestCacheCollectionRef found;
        UNIT_ASSERT(
            fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Pending);
        UNIT_ASSERT(!found);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), 0);
        gate.Slots[0].Release();
        worker.Join();
        UNIT_ASSERT(completed);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforeCompletion);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), armBeforeCompletion ? 1 : 0);
        if (!armBeforeCompletion) {
            fixture.Cache->ArmResourceWait();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), armBeforeCompletion ? 1 : 0);
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Hit);
        UNIT_ASSERT(found.Get() == held.Get());
        fixture.Cache->DisarmResourceWait();
    }

    Y_UNIT_TEST(FindCollectionWaitsDuringAttachment) {
        CheckFindCollectionTransitionWait(true, true);
        CheckFindCollectionTransitionWait(true, false);
    }

    Y_UNIT_TEST(FindCollectionWaitsDuringDetachment) {
        CheckFindCollectionTransitionWait(false, true);
        CheckFindCollectionTransitionWait(false, false);
    }

    Y_UNIT_TEST(FindCollectionFollowsConcurrentReplacement) {
        TFixture fixture;
        const TLogoBlobID id(207, 208, 6);
        TCollectionCacheItem original;
        TTestCacheCollectionRef found;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert({ .Id = id }, original, found)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(original, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->DetachCollection(original));

        struct TObservation {
            TTestCache* Cache;
            TLogoBlobID Id;
            TCollectionCacheItem Original;
            TCollectionCacheItem Replacement = {};
            bool Replaced = false;
        } observation{ fixture.Cache.Get(), id, original };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                if (point == ECacheHookPoint::BeforeCollectionRefAcquired
                    && !observation.Replaced)
                {
                    observation.Replaced = true;
                    Y_ABORT_UNLESS(observation.Cache->EraseCollection(observation.Original));
                    TTestCacheCollectionRef duplicate;
                    Y_ABORT_UNLESS(
                        observation.Cache->FindOrInsert(
                            { .Id = observation.Id }, observation.Replacement, duplicate)
                        == ECacheResultStatus::Inserted);
                    Y_ABORT_UNLESS(observation.Cache->MakeReady(
                        observation.Replacement, MakeCollection(observation.Id)));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Hit);
        UNIT_ASSERT(observation.Replaced && observation.Replacement != original);
        UNIT_ASSERT(found.CacheItem() == observation.Replacement);
    }

    Y_UNIT_TEST(FindCollectionReturnsMissAfterConcurrentErase) {
        TFixture fixture;
        const TLogoBlobID id(207, 208, 8);
        TCollectionCacheItem item;
        TTestCacheCollectionRef found;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert({ .Id = id }, item, found) == ECacheResultStatus::Inserted);
        UNIT_ASSERT(fixture.Cache->MakeReady(item, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->DetachCollection(item));

        struct TObservation {
            TTestCache* Cache;
            TCollectionCacheItem Item;
            bool Erased = false;
        } observation{ fixture.Cache.Get(), item };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                if (point == ECacheHookPoint::BeforeCollectionRefAcquired && !observation.Erased) {
                    observation.Erased = true;
                    Y_ABORT_UNLESS(observation.Cache->EraseCollection(observation.Item));
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Miss);
        UNIT_ASSERT(observation.Erased && !found);
    }

    Y_UNIT_TEST(CollectionReadyHintFollowsOwnershipTransfer) {
        TFixture fixture;
        const TLogoBlobID id(207, 208, 7);
        TCollectionCacheItem item;
        TTestCacheCollectionRef found;
        UNIT_ASSERT(
            fixture.Cache->FindOrInsert({ .Id = id }, item, found) == ECacheResultStatus::Inserted);
        auto value = MakeCollection(id);

        struct TObservation {
            TTestCache* Cache;
            THolder<TCollection>* ConstructorOwner;
            TLogoBlobID Id;
            TCollectionCacheItem Item;
            ui32 Notifications = 0;
            bool Released = false;
            bool Ready = false;
        } observation{ fixture.Cache.Get(), &value, id, item };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                if (point == ECacheHookPoint::CollectionReady) {
                    auto& observation = *static_cast<TObservation*>(context);
                    ++observation.Notifications;
                    observation.Released = !*observation.ConstructorOwner;
                    TTestCacheCollectionRef found;
                    observation.Ready = item == observation.Item.CacheItem()
                        && observation.Cache->FindCollection(observation.Id, found)
                            == ECacheCollectionLookupStatus::Hit
                        && found.CacheItem() == observation.Item;
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(fixture.Cache->MakeReady(item, std::move(value)));
        UNIT_ASSERT(observation.Released && observation.Ready);
        UNIT_ASSERT(fixture.Cache->FindCollection(id, found) == ECacheCollectionLookupStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 1);
    }

    Y_UNIT_TEST(UnattachedCollectionAttachesWithoutTemporaryRegistry) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(5, 6, 8) };

        TCollectionCacheItem inserted;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertUnregistered(*fixture.Cache, location, inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyUnregistered(
                *fixture.Cache, inserted, MakeCollection(location.Id)));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, inserted.Index()), 0);

        TCollectionCacheItem duplicate;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, duplicate, hit)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(hit.CacheItem() == inserted);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(fixture.Registry), inserted.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, inserted.Index()), 0);
        hit.Drop();

        UNIT_ASSERT(
            TCacheTestAccess::UnlinkCollectionRegistry(*fixture.Cache, fixture.Registry, inserted));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
        const THandleState retained =
            TCacheTestAccess::HandleState(*fixture.Cache, inserted.Index());
        UNIT_ASSERT(retained.IsSticky());
        UNIT_ASSERT(retained.IsStickyField());
        UNIT_ASSERT(fixture.Cache->EraseCollection(inserted));
    }
    Y_UNIT_TEST(UnattachedCollectionCanBeDeleted) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(6, 7, 9) };

        TCollectionCacheItem inserted;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsertUnregistered(*fixture.Cache, location, inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyUnregistered(
                *fixture.Cache, inserted, MakeCollection(location.Id)));
        UNIT_ASSERT(fixture.Cache->EraseCollection(inserted));

        UNIT_ASSERT(fixture.Cache->Find(location.Id, hit) == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(CollectionRegistryDetachesAndReattaches) {
        TFixture fixture;
        const TLogoBlobID firstId(4, 6, 8);
        const TLogoBlobID secondId(5, 7, 9);
        const TCollectionLocation firstLocation{ .Id = firstId };
        const TCollectionLocation secondLocation{ .Id = secondId };

        TCollectionCacheItem first;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, firstLocation, first, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, first, MakeCollection(firstId)));

        TCollectionCacheItem second;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, secondLocation, second, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, second, MakeCollection(secondId)));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(fixture.Registry), second.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, second.Index()), first.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, first.Index()), 0);

        /* a detached, unreferenced record goes to the eviction control, so it can be re-attached
         * while it is still there */
        UNIT_ASSERT(TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, first));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(fixture.Registry), second.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, second.Index()), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, first.Index()).IsHot());
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, first));
        const auto staleColdEntry = MakeColdItem(*fixture.Cache, first.Index());

        TCollectionCacheItem duplicate;
        TTestCacheCollectionRef reattached;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, firstLocation, duplicate, reattached)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(reattached.CacheItem() == first);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, first.Index()).IsSticky());
        UNIT_ASSERT(!TCacheTestAccess::EraseCold(*fixture.Cache, staleColdEntry));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(fixture.Registry), first.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, first.Index()), second.Index());

        reattached.Drop();
        UNIT_ASSERT(TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, first));
        UNIT_ASSERT(TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, second));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
    }
    Y_UNIT_TEST(CollectionReattachRestoresOwnReferenceWithResidentPage) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(15, 17, 19) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionHit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, collection, collectionHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(location.Id)));

        TPageCacheItem page;
        TTestCachePageRef pageHit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(1), EStickyState::None, page, pageHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));

        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        TCollectionCacheItem duplicate;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, duplicate, collectionHit)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 2);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(
            TCacheTestAccess::EraseCold(
                *fixture.Cache, MakeColdItem(*fixture.Cache, page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 0);
    }
    Y_UNIT_TEST(CollectionAttachRetriesHandleReferenceChanges) {
        for (EHandleState sourceState :
             { EHandleState::Sticky, EHandleState::Hot, EHandleState::Cold })
        {
            TFixture fixture;
            const TCollectionLocation location{ .Id = TLogoBlobID(15, 17, 20) };
            TCollectionCacheItem collection;
            TTestCacheCollectionRef collectionHit;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, fixture.Registry, location, collection, collectionHit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(collection);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(location.Id)));
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            TPageCacheItem page;
            if (sourceState == EHandleState::Sticky) {
                page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
            }
            UNIT_ASSERT(
                TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
            if (sourceState == EHandleState::Cold) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, collection));
            }
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).State()
                == sourceState);
            const ui64 pageOwners = page ? 1 : 0;
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners);

            TCacheGate gate;
            gate.Slots[0].Arm(ECacheHookPoint::BeforeCollectionAttachClaim, collection.CacheItem());
            gate.Slots[1].Arm(
                ECacheHookPoint::BeforeCollectionAttachPublished, collection.CacheItem());
            TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
            auto cache = fixture.Cache;
            TTestCacheCollectionRef attached;
            ECacheResultStatus status = ECacheResultStatus::Miss;
            TGateThread attacher(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                TCollectionCacheItem duplicate;
                status = TCacheTestAccess::FindOrInsert(
                    *cache, fixture.Registry, location, duplicate, attached);
            });
            gate.Slots[0].Wait();
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*cache, collection.Index()).IsStickyNoneField());
            TTestCacheCollectionRef claimReader;
            UNIT_ASSERT(cache->Find(location.Id, claimReader) == ECacheResultStatus::Hit);
            gate.Slots[0].Release();

            gate.Slots[1].Wait();
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*cache, collection.Index()).IsTransitionField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionListHead(fixture.Registry), collection.Index());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*cache, collection.Index()), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*cache, collection), pageOwners + 1);
            TTestCacheCollectionRef publishReader;
            UNIT_ASSERT(cache->Find(location.Id, publishReader) == ECacheResultStatus::Hit);
            gate.Slots[1].Release();
            attacher.Join();

            UNIT_ASSERT(status == ECacheResultStatus::Hit);
            UNIT_ASSERT(attached.CacheItem() == collection);
            const THandleState ready = TCacheTestAccess::HandleState(*cache, collection.Index());
            UNIT_ASSERT(ready.IsSticky() && ready.IsStickyField());
            UNIT_ASSERT_VALUES_EQUAL(ready.Refs(), 3);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionListHead(fixture.Registry), collection.Index());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*cache, collection.Index()), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*cache, collection), pageOwners + 1);
            claimReader.Drop();
            publishReader.Drop();
            attached.Drop();
            UNIT_ASSERT(TCacheTestAccess::DetachCollection(*cache, fixture.Registry, collection));
            if (page) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*cache, page));
                UNIT_ASSERT(
                    TCacheTestAccess::EraseCold(*cache, MakeColdItem(*cache, page.Index())));
            }
            UNIT_ASSERT(cache->EraseCollection(collection));
            UNIT_ASSERT_VALUES_EQUAL(cache->Collections(), 0);
        }
    }
    Y_UNIT_TEST(InMemoryAccountingFollowsShadowSelectionAcrossReclaim) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(15, 17, 19) };
        TIntrusiveConstPtr<NPageCollection::IPageCollection> source =
            new TTestPageCollection(location.Id, 0);
        TCollectionCacheItem collection;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, collection, hit)
            == ECacheResultStatus::Inserted);
        auto value = fixture.Cache->PrepareCollection(source);
        auto* owner = value.Get();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, std::move(value)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        TPageCacheItem shadow;
        TTestCachePageRef pageHit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection,
                MakePageLocation(1, 4096, NTable::NPage::EPage::BTreeIndex), EStickyState::None,
                shadow, pageHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, shadow, MakePageData(shadow.Index())));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleResidentBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleReadyBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleResidentBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), bytes);
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, true));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleReadyBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), 0);
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, false));
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleResidentBytes(), bytes);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleReadyBytes(), 0);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, shadow));
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), bytes);
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleResidentBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleReadyBytes(), bytes);
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, true));
        UNIT_ASSERT(
            TCacheTestAccess::EraseCold(
                *fixture.Cache, MakeColdItem(*fixture.Cache, shadow.Index())));
        UNIT_ASSERT(fixture.Cache->SetCollectionSkipBTreeIndexV1Shadow(collection, false));
        UNIT_ASSERT_VALUES_EQUAL(owner->ResidentPageBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(owner->InMemoryEligibleReadyBytes(), 0);
    }

    Y_UNIT_TEST(InMemoryAggregatesIncludeModeChangeDuringPagePublication) {
        for (bool initiallyKeep : { false, true }) {
            TFixture fixture;
            UNIT_ASSERT(
                ConfigureInMemory(*fixture.Cache, 4 * (4096 + NActors::TSharedData::OverheadSize)));
            const TLogoBlobID id(16, 18, 20);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(collection);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                collection, initiallyKeep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular));
            TTestCachePageRef hit;
            TTestPageFetch fetch;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, collection, MakePageLocation(1), EStickyState::None,
                    MakeIntrusive<TPageFetchWaiter>(), hit, fetch)
                == ECacheResultStatus::Inserted);
            const auto page = fetch.CacheItem();
            TCacheGate gate;
            if (initiallyKeep) {
                gate.Slots[0].Arm(
                    ECacheHookPoint::BeforeInMemoryEligibleBytesPublished, collection.CacheItem());
            } else {
                gate.Slots[0].Arm(ECacheHookPoint::BeforeReadyStatePublication, page.CacheItem());
            }
            TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
            bool ready = false;
            TGateThread publisher(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                ready = MakeFetchReady(fetch, MakePageData(page.Index()));
            });
            gate.Slots[0].Wait();
            // The mode update must complete while the page thread is paused.
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                collection, initiallyKeep ? ECacheMode::Regular : ECacheMode::TryKeepInMemory));
            gate.Slots[0].Release();
            publisher.Join();
            UNIT_ASSERT(ready);
            const ui64 bytes = fixture.Cache->PayloadUsage();
            UNIT_ASSERT_GT(bytes, 0);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->InMemoryEligibleResidentBytes(), initiallyKeep ? 0 : bytes);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->InMemoryEligibleReadyBytes(), initiallyKeep ? 0 : bytes);
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleResidentBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryEligibleReadyBytes(), 0);
        }
    }

    Y_UNIT_TEST(CollectionLogicalDeleteDefersPhysicalDestruction) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(15, 16, 17) };

        TCollectionCacheItem inserted;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, inserted, MakeCollection(location.Id)));

        TTestCacheCollectionRef held;
        UNIT_ASSERT(fixture.Cache->Find(location.Id, held) == ECacheResultStatus::Hit);
        const TCollection* value = &held.GetCollection();
        UNIT_ASSERT(TCacheTestAccess::EraseCollection(*fixture.Cache, fixture.Registry, inserted));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);

        TTestCacheCollectionRef missing;
        UNIT_ASSERT(fixture.Cache->Find(location.Id, missing) == ECacheResultStatus::Miss);
        const THandleState tombstone =
            TCacheTestAccess::HandleState(*fixture.Cache, inserted.Index());
        UNIT_ASSERT(tombstone.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(tombstone.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(&held.GetCollection(), value);

        auto acquired = held.Acquire();
        UNIT_ASSERT(acquired.CacheItem() == inserted);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, inserted.Index()).Refs(), 2);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(&acquired.GetCollection(), value);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Id(), location.Id);
        acquired.Drop();
        const THandleState free = TCacheTestAccess::HandleState(*fixture.Cache, inserted.Index());
        UNIT_ASSERT(free.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(free.Version(), AdvanceItemVersion(inserted.Version()));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*fixture.Cache, inserted.Index()), nullptr);
    }
    Y_UNIT_TEST(CompletedPageDecrementDoesNotPinCollectionDuringReclaim) {
        for (bool lastOwner : { false, true }) {
            TFixture fixture;
            const TLogoBlobID id(15, 16, 18);
            TCollectionCacheItem collection;
            TTestCacheCollectionRef collectionHit;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, fixture.Registry, { .Id = id }, collection, collectionHit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(collection);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));

            const ui32 pageCount = lastOwner ? 1 : 2;
            TVector<TPageCacheItem> pages;
            for (ui32 offset = 1; offset <= pageCount; ++offset) {
                pages.push_back(
                    InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages.back()));
            }
            UNIT_ASSERT(
                TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageCount);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).Refs(), 0);
            TCacheGate gate;
            gate.Slots[0].Arm(
                lastOwner ? ECacheHookPoint::BeforeCollectionHotPublished
                          : ECacheHookPoint::AfterCollectionOwnerReferenceDropped,
                collection.CacheItem());
            TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
            auto cache = fixture.Cache;
            bool erased = false;
            TGateThread releaser(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                erased =
                    TCacheTestAccess::EraseCold(*cache, MakeColdItem(*cache, pages[0].Index()));
            });
            gate.Slots[0].Wait();

            if (!lastOwner) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::CollectionReferences(*cache, collection), 1);
                UNIT_ASSERT(
                    TCacheTestAccess::EraseCold(*cache, MakeColdItem(*cache, pages[1].Index())));
                const auto state = TCacheTestAccess::HandleState(*cache, collection.Index());
                UNIT_ASSERT(state.IsHot() && !state.HasPageAttachment());
                UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
            }
            // Neither delayed Hot publication nor a completed non-last decrement may pin metadata
            UNIT_ASSERT(cache->EraseCollection(collection));
            UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, collection.Index()).IsFree());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionValue(*cache, collection.Index()), nullptr);
            UNIT_ASSERT_VALUES_EQUAL(cache->Collections(), 0);
            TTestCacheCollectionRef missing;
            UNIT_ASSERT(cache->Find(id, missing) == ECacheResultStatus::Miss);

            gate.Slots[0].Release();
            releaser.Join();
            UNIT_ASSERT(erased);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, collection.Index()).IsFree());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::CollectionValue(*cache, collection.Index()), nullptr);
            UNIT_ASSERT_VALUES_EQUAL(cache->Collections(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->ResidentBytes(), 0);
        }
    }
    Y_UNIT_TEST(CollectionLogicalDeleteUnstickysPagesAndRetainsRecord) {
        TFixture fixture;
        const TCollectionLocation location{ .Id = TLogoBlobID(15, 16, 17) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionHit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, collection, collectionHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(location.Id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));

        std::array<TPageCacheItem, 2> pages;
        for (ui32 index = 0; index < pages.size(); ++index) {
            TTestCachePageRef pageHit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(index + 1), EStickyState::Sticky,
                    pages[index], pageHit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, pages[index], MakePageData(pages[index].Index())));
        }
        UNIT_ASSERT_VALUES_UNEQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
        UNIT_ASSERT(!fixture.Cache->EraseCollection(collection));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).IsSticky());
        for (ui32 index = 0; index < pages.size(); ++index) {
            const THandleState state =
                TCacheTestAccess::HandleState(*fixture.Cache, pages[index].Index());
            UNIT_ASSERT(state.IsHot());
            UNIT_ASSERT(state.IsStickyNoneField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, pages[index].Index()), 0);
            TTestCachePageRef found;
            UNIT_ASSERT(
                fixture.Cache->Find(collection, index + 1, found) == ECacheResultStatus::Hit);
        }

        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 2);
        for (ui32 index = 0; index < pages.size(); ++index) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages[index]));
            UNIT_ASSERT(
                TCacheTestAccess::EraseCold(
                    *fixture.Cache, MakeColdItem(*fixture.Cache, pages[index].Index())));
            if (index + 1 < pages.size()) {
                /* the record is still referenced by the remaining page items */
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::CollectionReferences(*fixture.Cache, collection),
                    pages.size() - index - 1);
            }
        }

        /* the last page item's release handed the unreferenced record to the eviction control,
         * which reclaims it like any other item */
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).IsHot());
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, collection));
        UNIT_ASSERT(
            TCacheTestAccess::EraseCold(
                *fixture.Cache, MakeColdItem(*fixture.Cache, collection.Index())));
        TTestCacheCollectionRef missing;
        UNIT_ASSERT(fixture.Cache->Find(location.Id, missing) == ECacheResultStatus::Miss);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).IsFree());
    }
    Y_UNIT_TEST(CollectionRegistryMovePreservesStickyPages) {
        TFixture fixture;
        TCollectionRegistry destination;
        const TCollectionLocation location{ .Id = TLogoBlobID(18, 19, 20) };

        TCollectionCacheItem collection;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, collection, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(location.Id)));

        const TPageCacheItem page = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 1), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));

        TCollectionCacheItem duplicate;
        TTestCacheCollectionRef moved;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(*fixture.Cache, destination, location, duplicate, moved)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(moved.CacheItem() == collection);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::CollectionListHead(fixture.Registry), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionListHead(destination), collection.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), page.Index());
        const THandleState pageState = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(pageState.IsSticky());
        UNIT_ASSERT(pageState.IsStickyField());
        moved.Drop();
    }
    Y_UNIT_TEST(ConcurrentCollectionReadyPreservesRegistryList) {
        TFixture fixture;
        const std::array<TCollectionLocation, 2> locations{
            TCollectionLocation{ .Id = TLogoBlobID(8, 10, 12) },
            TCollectionLocation{ .Id = TLogoBlobID(9, 11, 13) },
        };
        std::array<THolder<TCollection>, 2> values;
        std::array<TCollectionCacheItem, 2> collections;
        TTestCacheCollectionRef hit;
        for (ui32 index = 0; index < collections.size(); ++index) {
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, fixture.Registry, locations[index], collections[index], hit)
                == ECacheResultStatus::Inserted);
            values[index] = MakeCollection(locations[index].Id);
        }

        std::atomic<bool> start = false;
        std::array<bool, 2> ready{};
        std::array<std::thread, 2> workers;
        for (ui32 index = 0; index < workers.size(); ++index) {
            workers[index] = std::thread([&, index] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, index);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                ready[index] = TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collections[index], std::move(values[index]));
            });
        }
        start.store(true, std::memory_order_release);
        for (std::thread& worker : workers) {
            worker.join();
        }
        UNIT_ASSERT(ready[0] && ready[1]);

        const ui32 head = TCacheTestAccess::CollectionListHead(fixture.Registry);
        UNIT_ASSERT(head == collections[0].Index() || head == collections[1].Index());
        const ui32 tail = TCacheTestAccess::NextInOwner(*fixture.Cache, head);
        UNIT_ASSERT(tail == collections[0].Index() || tail == collections[1].Index());
        UNIT_ASSERT_VALUES_UNEQUAL(head, tail);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, tail), 0);
    }
    Y_UNIT_TEST(PublicFindOrInsertHitNeedsNoAdmissionHeadroom) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(45, 46);
        const TCacheKey key = TCacheKey::Page(collection, 0);
        const TPageCacheItem inserted = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Cache->OverallUsage()));

        TPageCacheItem duplicate;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(key.Word(1)), EStickyState::None,
                duplicate, hit)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(!duplicate);
        UNIT_ASSERT(hit.CacheItem() == inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(PublicFindOrInsertHitDoesNotFillEmptyWorkerSpare) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(47, 48);
        const TCacheKey key = TCacheKey::Page(collection, 0);
        const TPageCacheItem inserted = InsertReadyPage(*fixture.Cache, key);
        const ui64 freeBefore = TCacheTestAccess::FreeCount(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), 0);

        ECacheResultStatus status = ECacheResultStatus::Miss;
        TPageCacheItem duplicate;
        TTestCachePageRef hit;
        std::thread worker([&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            status = FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(key.Word(1)), EStickyState::None,
                duplicate, hit);
            UNIT_ASSERT(hit.CacheItem() == inserted);
        });
        worker.join();

        UNIT_ASSERT(status == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 0), 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::FreeCount(*fixture.Cache), freeBefore);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(InsertPositionRetriesAfterBucketRouteChange) {
        TFixture fixture(6, 8, 7);
        const TCollectionCacheItem collection = MakeCollectionCacheItem(49, 50);
        const ui32 splitBit = static_cast<ui32>(CacheBucketCount(5));
        const TCacheKey key = [&] {
            for (ui64 offset = 1000; offset < 1000 + (1 << 20); ++offset) {
                const TCacheKey candidate = TCacheKey::Page(collection, offset);
                if (candidate.Hash() & splitBit) {
                    return candidate;
                }
            }
            Y_UNREACHABLE();
        }();

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterInsertPositionFound);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        ECacheResultStatus status = ECacheResultStatus::Miss;
        TPageCacheItem inserted;
        TTestCachePageRef hit;
        TGateThread writer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            status = FindOrInsertPage(
                *cache, PageCollection(key), MakePageLocation(key.Word(1)), EStickyState::None,
                inserted, hit);
        });
        gate.Slots[0].Wait();

        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 5));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT_VALUES_EQUAL(CurrentBucketCount(*fixture.Space), CacheBucketCount(5));

        gate.Slots[0].Release();
        writer.Join();
        UNIT_ASSERT(status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(!hit);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
        AssertPageHit(*fixture.Cache, key, inserted);
    }
    Y_UNIT_TEST(IncrementalBucketGrowthAndShrink) {
        TFixture fixture(6, 8, 7);
        const auto keys = MakeResizeKeys(*fixture.Space, MakeCollectionCacheItem(7, 11), 500);

        const auto low = AllocatePage(*fixture.Cache, keys[0], 4096);
        UNIT_ASSERT(low);
        auto lowInsert = FindOrInsertPage(*fixture.Cache, keys[0], low);
        UNIT_ASSERT(lowInsert.Status == ECacheResultStatus::Inserted);
        lowInsert.Ref.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, low, MakePageData(low.Index())));

        const auto high = AllocatePage(*fixture.Cache, keys[1], 4096);
        UNIT_ASSERT(high);
        auto highInsert = FindOrInsertPage(*fixture.Cache, keys[1], high);
        UNIT_ASSERT(highInsert.Status == ECacheResultStatus::Inserted);
        highInsert.Ref.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, high, MakePageData(high.Index())));

        const auto assertHit = [&](const TCacheKey& key) {
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            found.Ref.Drop();
        };

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        auto resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        UNIT_ASSERT(resize.Direction() == EBucketResize::Growing);
        UNIT_ASSERT(resize.Phase() == EBucketResizePhase::Prepared);
        UNIT_ASSERT_VALUES_EQUAL(resize.Cursor(), 0);
        do {
            resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
            UNIT_ASSERT_C(
                resize.Phase() == EBucketResizePhase::Prepared,
                TStringBuilder()
                    << "growth phase=" << static_cast<ui32>(resize.Phase())
                    << " cursor=" << resize.Cursor());
            const bool firstPair = resize.Cursor() == 0;
            UNIT_ASSERT_C(
                TCacheTestAccess::PrepareBucketSplit(*fixture.Cache),
                TStringBuilder() << "growth cursor=" << resize.Cursor());
            if (firstPair) {
                assertHit(keys[0]);
                assertHit(keys[1]);
            }
            UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
            if (firstPair) {
                assertHit(keys[0]);
                assertHit(keys[1]);
                const auto redirected = AllocatePage(*fixture.Cache, keys[2], 4096);
                UNIT_ASSERT(redirected);
                auto redirectedInsert = FindOrInsertPage(*fixture.Cache, keys[2], redirected);
                UNIT_ASSERT(redirectedInsert.Status == ECacheResultStatus::Inserted);
                redirectedInsert.Ref.Drop();
                UNIT_ASSERT(
                    TCacheTestAccess::MakeReadyPage(
                        *fixture.Cache, redirected, MakePageData(redirected.Index())));
                assertHit(keys[2]);
            }
            UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
            if (firstPair) {
                assertHit(keys[0]);
                assertHit(keys[1]);
            }
            UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
            resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        } while (resize.Cursor() < resize.PairCount());
        UNIT_ASSERT(TCacheTestAccess::FinishBucketResize(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(CurrentBucketCount(*fixture.Space), 128);
        UNIT_ASSERT(!TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing());

        assertHit(keys[0]);
        assertHit(keys[1]);
        assertHit(keys[2]);

        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));

        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.Capacity, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 6));
        resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        UNIT_ASSERT(resize.Direction() == EBucketResize::Shrinking);
        do {
            resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
            UNIT_ASSERT_C(
                resize.Phase() == EBucketResizePhase::Prepared,
                TStringBuilder()
                    << "shrink phase=" << static_cast<ui32>(resize.Phase())
                    << " cursor=" << resize.Cursor());
            const bool firstPair = resize.Cursor() == 0;
            UNIT_ASSERT_C(
                TCacheTestAccess::PrepareBucketSplit(*fixture.Cache),
                TStringBuilder() << "shrink cursor=" << resize.Cursor());
            if (firstPair) {
                assertHit(keys[1]);
            }
            UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
            if (firstPair) {
                assertHit(keys[1]);
            }
            UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
            UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
            if (firstPair) {
                assertHit(keys[1]);
            }
            UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
            resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        } while (resize.Cursor() < resize.PairCount());
        UNIT_ASSERT(TCacheTestAccess::FinishBucketResize(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(CurrentBucketCount(*fixture.Space), 64);

        assertHit(keys[0]);
        assertHit(keys[1]);
        assertHit(keys[2]);

        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, shrink));
    }
    void CheckTypedLookupAcrossResize(
        bool growing, bool entryActive, bool assignedEntry = false, ui8 addressBits = 6)
    {
        const ui8 grownAddressBits = addressBits + 1;
        const ui32 splitBit = ui32{ 1 } << addressBits;
        const ui32 mask = (splitBit << 1) - 1;
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(grownAddressBits, 4096, 0, 8, reserved));
        TFixture fixture(addressBits, 8, grownAddressBits, reserved.Limit);
        auto& cache = *fixture.Cache;
        if (!growing) {
            TTransition growth;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            do {
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(cache, growth));
            } while (growth.Phase() == ETransitionPhase::InitializeGrowth);
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(cache, growth));
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(cache, grownAddressBits));
            CompleteBucketResize(cache, *fixture.Space);
            CommitTransition(cache, growth);
        }

        auto parent = MakeReviewRetainedCollection(fixture, TLogoBlobID(111, 50021, 1));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(parent.CacheItem(), ECacheMode::Regular));
        const auto pageKey = ReviewKeyForBucket(parent.CacheItem(), mask, splitBit, 110000);
        const auto missingPageKey =
            ReviewKeyForBucket(parent.CacheItem(), mask, splitBit, pageKey.Word(1) + 1);
        const auto page = InsertReadyPage(cache, pageKey);
        TLogoBlobID collectionId;
        TLogoBlobID missingCollectionId;
        for (ui64 value = 1; !missingCollectionId; ++value) {
            UNIT_ASSERT(value < (1u << 20));
            const TLogoBlobID id(111, 50022 + value, 1);
            if ((HashCollectionKey(id) & mask) == splitBit) {
                if (!collectionId) {
                    collectionId = id;
                } else {
                    missingCollectionId = id;
                }
            }
        }
        auto collection = MakeReviewRetainedCollection(fixture, collectionId);
        const auto& target = growing ? fixture.ReservedCapacity : fixture.Capacity;
        TTransition transition;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(cache, target, transition)
            == EPrepareResult::Prepared);
        do {
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(cache, transition));
        } while (transition.Phase() == ETransitionPhase::InitializeGrowth);
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(cache, transition));
        if (entryActive) {
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(cache, target.AddressBits));
        }
        {
            std::optional<TTestCache::TOperation> outer;
            if (entryActive && !assignedEntry) {
                outer.emplace(cache.BeginOperation());
            }
            auto operation = cache.BeginOperation();
            UNIT_ASSERT_VALUES_EQUAL(
                operation.SpaceOperation().EntrySpaceState().Resizing(),
                entryActive && !assignedEntry);
            const auto check = [&] {
                NDetail::TFoundItem found;
                UNIT_ASSERT(
                    operation.FindPage(parent.CacheItem(), pageKey.Word(1), found)
                    == ECacheResultStatus::Hit);
                UNIT_ASSERT(found.Item == page.CacheItem());
                UNIT_ASSERT(
                    operation.FindPage(parent.CacheItem(), missingPageKey.Word(1), found)
                    == ECacheResultStatus::Miss);
                UNIT_ASSERT(found.Item.IsNull());
                UNIT_ASSERT(
                    operation.FindCollection(collectionId, found) == ECacheResultStatus::Hit);
                UNIT_ASSERT(found.Item == collection.CacheItem().CacheItem());
                UNIT_ASSERT(
                    operation.FindCollection(missingCollectionId, found)
                    == ECacheResultStatus::Miss);
                UNIT_ASSERT(found.Item.IsNull());
            };
            if (entryActive) {
                CompleteBucketResize(cache, *fixture.Space);
            } else {
                UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(cache, target.AddressBits));
                UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(cache));
                UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(cache));
                UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(cache));
                if (!growing) {
                    UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(cache));
                }
                UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(cache));
                UNIT_ASSERT(TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing());
                check();
                CompleteBucketResize(cache, *fixture.Space);
            }
            check();
        }
        CommitTransition(cache, transition);
    }

    Y_UNIT_TEST(TypedLookupRechecksResizeStartingDuringGrowth) {
        CheckTypedLookupAcrossResize(true, false);
    }

    Y_UNIT_TEST(TypedLookupRechecksResizeStartingDuringShrink) {
        CheckTypedLookupAcrossResize(false, false);
    }

    Y_UNIT_TEST(TypedLookupRechecksResizeFinishingGrowth) {
        CheckTypedLookupAcrossResize(true, true);
    }

    Y_UNIT_TEST(TypedLookupRechecksResizeFinishingShrink) {
        CheckTypedLookupAcrossResize(false, true);
    }

    Y_UNIT_TEST(TypedLookupUsesAssignedRoutingSeedAcrossGrowth) {
        CheckTypedLookupAcrossResize(true, true, true);
    }

    Y_UNIT_TEST(TypedLookupUsesAssignedRoutingSeedAcrossShrink) {
        CheckTypedLookupAcrossResize(false, true, true);
    }

    Y_UNIT_TEST(TypedLookupUsesStoredHashAcrossResize) {
        CheckTypedLookupAcrossResize(true, false, false, 16);
        CheckTypedLookupAcrossResize(false, false, false, 16);
    }

    Y_UNIT_TEST(LiveColdReferenceDoesNotPinRingAlias) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        auto& cache = *fixture.Cache;
        auto parent = MakeReviewRetainedCollection(fixture, TLogoBlobID(111, 50023, 1));
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(parent.CacheItem(), ECacheMode::Regular));
        TTestCachePageRef held;
        const auto page = InsertOwnedSizedPage(cache, parent.CacheItem(), 1, 64, 'p', held);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        const auto before = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(before.IsCold() && before.Refs() == 1);
        const auto oldAddress = [&] {
            auto operation = cache.BeginOperation();
            return reinterpret_cast<uintptr_t>(
                operation.SpaceOperation().View().Tiers[ECacheTier::Regular].ColdStorage.Slots);
        }();
        ui32 unmaps = 0;
        bool ownedDuringUnmap = false;
        auto hook = [&](TSpaceMappingTestAccess::EStep step) noexcept {
            if (step == TSpaceMappingTestAccess::EStep::Unmap) {
                ++unmaps;
                const auto state = TCacheTestAccess::HandleState(cache, page.Index());
                ownedDuringUnmap = state.IsCold() && state.Refs() == 1 && held.data()[0] == 'p';
            }
            return true;
        };
        auto& mapping = TCacheTestAccess::RingMapping(cache, ESpaceMap::RegularCold);
        TSpaceMappingTestAccess::SetHook(mapping, hook);
        Y_DEFER {
            TSpaceMappingTestAccess::ClearHook(mapping);
        };
        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(cache, 7));
        CompleteBucketResize(cache, *fixture.Space);
        CommitTransition(cache, growth);
        const auto newAddress = [&] {
            auto operation = cache.BeginOperation();
            return reinterpret_cast<uintptr_t>(
                operation.SpaceOperation().View().Tiers[ECacheTier::Regular].ColdStorage.Slots);
        }();
        if (oldAddress != newAddress) {
            UNIT_ASSERT_VALUES_EQUAL(unmaps, 1);
            UNIT_ASSERT(ownedDuringUnmap);
        }
        const auto after = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(after.IsCold() && after.Refs() == 1);
        UNIT_ASSERT_VALUES_EQUAL(held.data()[0], 'p');
        held.Drop();
        UNIT_ASSERT(TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, page.Index())));
    }

    Y_UNIT_TEST(HotPolicyUsesProtectedViewAcrossCapacityCommit) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        for (const bool growing : { true, false }) {
            TFixture fixture(6, 8, 7, reserved.Limit);
            if (!growing) {
                TTransition growth;
                UNIT_ASSERT(
                    TCacheTestAccess::PrepareTransition(
                        *fixture.Cache, fixture.ReservedCapacity, growth)
                    == EPrepareResult::Prepared);
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
                UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
                UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
                CompleteBucketResize(*fixture.Cache, *fixture.Space);
                CommitTransition(*fixture.Cache, growth);
            }
            UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.ReservedCapacity.Limit));
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(fixture.ReservedCapacity.Limit));
            const auto& target = growing ? fixture.ReservedCapacity : fixture.Capacity;
            TTransition transition;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(*fixture.Cache, target, transition)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, target.AddressBits));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);

            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& oldOp) {
                const auto oldPolicy = TCacheTestAccess::HotPolicy(*fixture.Cache, oldOp);
                UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, transition));
                TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& newOp) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        newOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount,
                        target.Tiers[ECacheTier::Regular].HotSlots);
                    const auto policy = TCacheTestAccess::HotPolicy(*fixture.Cache, newOp);
                    for (ui64 bound : policy) {
                        UNIT_ASSERT(bound <= target.Tiers[ECacheTier::Regular].HotSlots);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(policy[1], 15);
                    UNIT_ASSERT_VALUES_EQUAL(policy[1], oldPolicy[1]);
                    if (growing) {
                        UNIT_ASSERT(policy[3] > oldPolicy[3]);
                        UNIT_ASSERT_VALUES_EQUAL(
                            oldOp.EffectiveHotSlots(),
                            oldOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount);
                    }
                    for (ui64 bound : TCacheTestAccess::HotPolicy(*fixture.Cache, oldOp)) {
                        UNIT_ASSERT(
                            bound <= oldOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount);
                    }
                });
                UNIT_ASSERT(!TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            });

            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
            UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(target.Limit));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
                const auto before = TCacheTestAccess::HotPolicy(*fixture.Cache, spaceOp);
                UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
                UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, transition));
                UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, transition));
                UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, transition));
                UNIT_ASSERT(before == TCacheTestAccess::HotPolicy(*fixture.Cache, spaceOp));
            });
        }
    }

    Y_UNIT_TEST(HotMaintenanceRefreshesOperationAfterGrowth) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.ReservedCapacity.Limit));
        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        {
            auto lock = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(lock);
            UNIT_ASSERT(!TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        TVector<TTestCachePageRef> held;
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& oldOp) {
            {
                auto lock = TCacheTestAccess::LockHotResize(*fixture.Cache);
                UNIT_ASSERT(lock);
                UNIT_ASSERT(!TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
            }
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
            UNIT_ASSERT(
                TCacheTestAccess::BeginHotResize(
                    *fixture.Cache, fixture.ReservedCapacity.Tiers[ECacheTier::Regular].HotSlots));
            const auto collection = MakeCollectionCacheItem(701, 702);
            TPageCacheItem highPage;
            for (ui64 offset = 0; offset < fixture.Capacity.HandleCount() - 1; ++offset) {
                const auto key = TCacheKey::Page(collection, offset);
                highPage = InsertReadyPage(*fixture.Cache, key);
                auto found = FindPage(*fixture.Cache, key);
                UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
                held.push_back(std::move(found.Ref));
            }
            UNIT_ASSERT(highPage.Index() >= oldOp.HandleCount());
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& newOp) {
                auto& handle = newOp.Handles()[highPage.Index()];
                const auto state =
                    THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
                UNIT_ASSERT(state.IsHot());
                handle.State.store(state.WithFrequency(0).Raw(), std::memory_order_relaxed);
                bool moved = false;
                for (ui64 slot = 0;
                     slot < newOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount; ++slot)
                {
                    auto& word = newOp.View().Tiers[ECacheTier::Regular].HotStorage.Slots[slot];
                    if (word.load(std::memory_order_relaxed) == highPage.CacheItem().Raw()) {
                        const ui64 displaced =
                            newOp.View()
                                .Tiers[ECacheTier::Regular]
                                .HotStorage
                                .Slots
                                    [newOp.View().Tiers[ECacheTier::Regular].HotStorage.SlotCount
                                     - 1]
                                .exchange(highPage.CacheItem().Raw(), std::memory_order_relaxed);
                        word.store(displaced, std::memory_order_relaxed);
                        moved = true;
                        break;
                    }
                }
                UNIT_ASSERT(moved);
            });
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
            TCacheTestAccess::EnforceWithOperation(*fixture.Cache, oldOp);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, highPage.Index()).IsCold());
        });
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));
    }

    Y_UNIT_TEST(HotPolicyRunsWhileCapacityCommits) {
        for (const bool growing : { true, false }) {
            TFixture fixture(6, 8, 7);
            if (!growing) {
                TTransition growth;
                UNIT_ASSERT(
                    TCacheTestAccess::PrepareTransition(
                        *fixture.Cache, fixture.ReservedCapacity, growth)
                    == EPrepareResult::Prepared);
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
                UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
                UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
                CompleteBucketResize(*fixture.Cache, *fixture.Space);
                CommitTransition(*fixture.Cache, growth);
            }
            const auto& target = growing ? fixture.ReservedCapacity : fixture.Capacity;
            TTransition transition;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(*fixture.Cache, target, transition)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, target.AddressBits));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            const ui32 publishedGeneration =
                TCacheTestAccess::CurrentSpaceState(*fixture.Space).Generation();

            auto commitLock = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(commitLock);
            std::atomic<bool> ready = false;
            std::atomic<bool> done = false;
            std::atomic<bool> policyValid = true;
            std::thread worker([&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
                    if (spaceOp.EntryGeneration() != publishedGeneration) {
                        policyValid.store(false, std::memory_order_relaxed);
                    }
                    ready.store(true, std::memory_order_release);
                    do {
                        const auto policy = TCacheTestAccess::HotPolicy(*fixture.Cache, spaceOp);
                        for (ui64 bound : policy) {
                            if (bound > target.HotSlotCount()) {
                                policyValid.store(false, std::memory_order_relaxed);
                            }
                        }
                        fixture.Cache->EnforceCurrentLimit();
                    } while (!done.load(std::memory_order_acquire));
                });
            });
            Y_DEFER {
                done.store(true, std::memory_order_release);
                if (worker.joinable()) {
                    worker.join();
                }
            };
            while (!ready.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, transition));
            UNIT_ASSERT(!TCacheTestAccess::CommitTransition(*fixture.Cache, transition));
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::Commit);
            commitLock = {};
            const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
            while (!TCacheTestAccess::CommitTransition(*fixture.Cache, transition)) {
                UNIT_ASSERT_C(
                    TInstant::Now() < deadline,
                    "Capacity commit did not finish while Hot policy ran");
                std::this_thread::yield();
            }
            done.store(true, std::memory_order_release);
            worker.join();
            UNIT_ASSERT(policyValid.load(std::memory_order_relaxed));
        }
    }

    Y_UNIT_TEST(OldViewReclaimsHighColdAndInMemoryColdPages) {
        enum class ECase {
            Cold,
            InMemoryCold,
            RetierCold
        };
        for (ECase scenario : { ECase::Cold, ECase::InMemoryCold, ECase::RetierCold }) {
            const bool keep = scenario != ECase::Cold;
            TCacheCapacityConfig reserved;
            UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
            TFixture fixture(6, 8, 7, reserved.Limit);
            const TLogoBlobID baseId(901, 902, 903);
            TCollectionCacheItem base;
            TTestCacheCollectionRef collectionHit;
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsert(
                    *fixture.Cache, fixture.Registry, { .Id = baseId }, base, collectionHit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, base, MakeCollection(baseId)));
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(base, ECacheMode::Regular));

            TVector<TTestCachePageRef> held;
            for (ui64 offset = 0; offset < fixture.Capacity.HandleCount() - 3; ++offset) {
                const TCacheKey key = TCacheKey::Page(base, offset);
                const TPageCacheItem page = InsertReadyPage(*fixture.Cache, key);
                auto found = FindPage(*fixture.Cache, key);
                UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
                UNIT_ASSERT(found.Ref.CacheItem() == page);
                held.push_back(std::move(found.Ref));
            }
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);

            TTransition growth;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(
                    *fixture.Cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);

            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& oldOp) {
                UNIT_ASSERT_VALUES_EQUAL(oldOp.HandleCount(), fixture.Capacity.HandleCount());
                UNIT_ASSERT_VALUES_EQUAL(
                    oldOp.AccessibleHandleCount(), fixture.ReservedCapacity.HandleCount());
                UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, growth));
                while (growth.Phase() == ETransitionPhase::AppendGrowth) {
                    UNIT_ASSERT(TCacheTestAccess::AppendFreeHandles(*fixture.Cache, growth));
                }

                const TLogoBlobID id(901, 902, keep ? 905 : 904);
                TCollectionCacheItem collection;
                TTestCacheCollectionRef hit;
                UNIT_ASSERT(
                    TCacheTestAccess::FindOrInsert(
                        *fixture.Cache, fixture.Registry, { .Id = id }, collection, hit)
                    == ECacheResultStatus::Inserted);
                UNIT_ASSERT(collection.Index() >= oldOp.HandleCount());
                UNIT_ASSERT(
                    TCacheTestAccess::MakeReady(
                        *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
                UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                    collection, keep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular));
                const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
                if (keep) {
                    UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(4 * bytes));
                }

                const TCacheKey key = TCacheKey::Page(collection, 1);
                const TPageCacheItem page = InsertReadyPage(*fixture.Cache, key);
                UNIT_ASSERT(page.Index() >= oldOp.HandleCount());
                auto found = FindPage(*fixture.Cache, key);
                UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
                TCollection* value =
                    TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index());
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 2);
                UNIT_ASSERT_VALUES_EQUAL(value->ResidentPageBytes(), bytes);

                if (keep) {
                    found.Ref.Drop();
                    UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
                    UNIT_ASSERT(
                        TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                            .IsInMemoryCold());
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
                    if (scenario == ECase::InMemoryCold) {
                        UNIT_ASSERT(TCacheTestAccess::ReclaimInMemoryCold(*fixture.Cache, oldOp));
                    } else {
                        UNIT_ASSERT(
                            TCacheTestAccess::RetierColdToRegular(
                                *fixture.Cache, MakeColdItem(*fixture.Cache, page.Index())));
                        UNIT_ASSERT(
                            TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                                .IsColdInTier(ECacheTier::Regular));
                        UNIT_ASSERT(TCacheTestAccess::ReclaimCold(*fixture.Cache, oldOp));
                    }
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 0);
                } else {
                    UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
                    found.Ref.Drop();
                    UNIT_ASSERT(
                        TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 1);
                    UNIT_ASSERT(TCacheTestAccess::ReclaimCold(*fixture.Cache, oldOp));
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
                }
                UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
                UNIT_ASSERT_VALUES_EQUAL(value->ResidentPageBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(value->InMemoryEligibleReadyBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
                UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Miss);
            });

            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));
        }
    }

    Y_UNIT_TEST(PageBatchAdmitsHighHandleThroughMigrationOperation) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.ReservedCapacity.Limit));

        const TLogoBlobID id(901, 902, 906);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));

        TVector<TTestCachePageRef> held;
        for (ui64 offset = 0; offset < fixture.Capacity.HandleCount() - 3; ++offset) {
            const auto key = TCacheKey::Page(collection, offset);
            InsertReadyPage(*fixture.Cache, key);
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            held.push_back(std::move(found.Ref));
        }
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::SpareItem(*fixture.Cache, 7), 0);

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);

        struct TContext {
            TTestCache& Cache;
            TTransition& Growth;
            bool Published = false;
        } context{ *fixture.Cache, growth };

        TTestTraits hooks{
            &context,
            [](void* opaque, ECacheHookPoint point, TCacheItem) noexcept {
                auto& context = *static_cast<TContext*>(opaque);
                if (point == ECacheHookPoint::AfterPageBatchPrepared) {
                    Y_ABORT_UNLESS(!context.Published);
                    Y_ABORT_UNLESS(
                        TCacheTestAccess::PublishFinalView(
                            context.Cache, context.Growth));
                    while (context.Growth.Phase() == ETransitionPhase::AppendGrowth) {
                        Y_ABORT_UNLESS(
                            TCacheTestAccess::AppendFreeHandles(
                                context.Cache, context.Growth));
                    }
                    context.Published = true;
                }
            },
        };
        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(1000), new TTestPageFetchWaiter(completed, ready, completedItem));
        {
            TCacheHookGuard guard(*fixture.Cache, hooks);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests, true, true));
        }
        UNIT_ASSERT(context.Published);
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem page = requests[0].Fetch().CacheItem();
        UNIT_ASSERT(page.Index() >= fixture.Capacity.HandleCount());
        UNIT_ASSERT(MakeFetchReady(requests[0].Fetch(), MakePageData(page.Index())));
        AssertPageHit(*fixture.Cache, TCacheKey::Page(collection, 1000), page);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 1);

        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, growth));
    }

    Y_UNIT_TEST(FinalDrainHot) {
        TFixture fixture(6, 8, 7);

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);

        const TCollectionCacheItem collection = MakeCollectionCacheItem(20, 21);
        TVector<TPageCacheItem> pages;
        for (ui64 offset = 0; offset < 32; ++offset) {
            pages.push_back(InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
            UNIT_ASSERT(pages.back().Index() < fixture.Capacity.HandleCount());
        }

        const auto countHotWords = [&] {
            TVector<ui32> counts(fixture.ReservedCapacity.HandleCount(), 0);
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
                for (ui32 level = 0; level < 4; ++level) {
                    const auto ring = spaceOp.MakeHotRing(static_cast<EHotLevel>(level));
                    for (ui64 slot = 0; slot < ring.Capacity(); ++slot) {
                        const TCacheItem cacheItem = TCacheItem::FromRaw(
                            TCacheTestAccess::RingSlots(ring)[slot].load(
                                std::memory_order_relaxed));
                        if (!cacheItem.IsNull() && cacheItem.Index() < counts.size()) {
                            ++counts[cacheItem.Index()];
                        }
                    }
                }
            });
            return counts;
        };

        auto counts = countHotWords();
        for (TPageCacheItem page : pages) {
            UNIT_ASSERT_VALUES_EQUAL(counts[page.Index()], 1);
        }

        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.Capacity, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 6));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, shrink));

        counts = countHotWords();
        for (TPageCacheItem page : pages) {
            UNIT_ASSERT_VALUES_EQUAL(counts[page.Index()], 1);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        }
    }
    Y_UNIT_TEST(FinalDrainCold) {
        TFixture fixture(6, 8, 7);

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.ReservedCapacity.Limit));

        const TCollectionCacheItem collection = MakeCollectionCacheItem(22, 23);
        TVector<TCacheKey> keys;
        TVector<TPageCacheItem> pages;
        for (ui64 offset = 0; offset < fixture.Capacity.HandleCount() - 2; ++offset) {
            keys.push_back(TCacheKey::Page(collection, offset));
            pages.push_back(InsertReadyPage(*fixture.Cache, keys.back()));
            UNIT_ASSERT(pages.back().Index() < fixture.Capacity.HandleCount());
        }
        for (TPageCacheItem page : pages) {
            const EHandleState state =
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).State();
            if (state == EHandleState::Hot) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            } else {
                UNIT_ASSERT(state == EHandleState::Cold);
            }
        }
        for (ui32 index = 0; index < 8; ++index) {
            auto found = FindPage(*fixture.Cache, keys[index]);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            found.Ref.Drop();
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages[index]));
        }
        const ui32 target = 2;
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, pages[target].Index()).IsCold());

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Capacity.Limit));
        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.Capacity, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 6));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, shrink));

        while (fixture.Cache->ReclaimCold()) {
        }
        UNIT_ASSERT(FindPage(*fixture.Cache, keys[target]).Status == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(TransitionStaticAccounting) {
        TFixture fixture(6, 8, 7);
        const ui64 growthDelta =
            fixture.ReservedCapacity.StaticBytes - fixture.Capacity.StaticBytes;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticBytes(), fixture.Capacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Capacity.StaticBytes);

        TTransition canceled;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, canceled)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticBytes(), fixture.Capacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), growthDelta);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), fixture.ReservedCapacity.StaticBytes);
        UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, canceled));
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticBytes(), fixture.Capacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Capacity.StaticBytes);

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->StaticBytes(), fixture.ReservedCapacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->TargetHandleCount(), fixture.ReservedCapacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), fixture.ReservedCapacity.StaticBytes);

        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.Capacity, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->StaticBytes(), fixture.ReservedCapacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), fixture.ReservedCapacity.StaticBytes);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 6));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, shrink);
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticBytes(), fixture.Capacity.StaticBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->TargetHandleCount(), fixture.Capacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Capacity.StaticBytes);
    }

    Y_UNIT_TEST(CapacityCleanupRetainsOwnerAndReservationUntilAcknowledged) {
        using EStep = TSpaceMappingTestAccess::EStep;
        TFixture fixture(6, 8, 7);
        auto& mapping = TCacheTestAccess::BucketsMapping(*fixture.Cache);
        bool failCleanup = true;
        ui32 maps = 0;
        auto hook = [&](EStep step) noexcept {
            if (step == EStep::Map) {
                ++maps;
            }
            if (step == EStep::AfterMap) {
                return false;
            }
            return !failCleanup
                || (step != EStep::Unmap
                    && step != EStep::ShrinkBacking
                    && step != EStep::DiscardTail);
        };
        TSpaceMappingTestAccess::SetHook(mapping, hook);
        TTransition transition;
        // Register cleanup before any assertion can unwind the retained owner
        Y_DEFER {
            TSpaceMappingTestAccess::ClearHook(mapping);
            if (transition.Phase() != ETransitionPhase::Idle) {
                TCacheTestAccess::AbandonTransition(*fixture.Cache, transition);
            }
        };
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        const auto result = TCacheTestAccess::PrepareTransition(
            *fixture.Cache, fixture.ReservedCapacity, transition);
        if (maps == 0) {
            return;
        }
        UNIT_ASSERT(result == EPrepareResult::CleanupPending);
        UNIT_ASSERT(transition.Phase() == ETransitionPhase::CancelRetry);
        const ui64 pending = fixture.ReservedCapacity.StaticBytes - fixture.Capacity.StaticBytes;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), pending);
        UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(!TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
        TTransition contender;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, contender)
            == EPrepareResult::Rejected);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), pending);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        failCleanup = false;
        UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
        UNIT_ASSERT(transition.Phase() == ETransitionPhase::Idle);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + 1);
        UNIT_ASSERT(!TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + 1);
    }

    Y_UNIT_TEST(FailedCapacityPreparationAndCleanupYieldToPeriodicRetry) {
        using EStep = TSpaceMappingTestAccess::EStep;
        for (bool delayed : { false, true }) {
            TFixture fixture(6, 8, 7);
            auto& mapping = TCacheTestAccess::BucketsMapping(*fixture.Cache);
            bool failCleanup = delayed;
            ui32 prepares = 0;
            auto hook = [&](EStep step) noexcept {
                if (step == EStep::Map) {
                    ++prepares;
                }
                return step != EStep::AfterMap
                    && (!failCleanup
                        || (step != EStep::Unmap
                            && step != EStep::ShrinkBacking
                            && step != EStep::DiscardTail));
            };
            TSpaceMappingTestAccess::SetHook(mapping, hook);
            auto& transition = TCacheTestAccess::CapacityTransition(*fixture.Cache);
            Y_DEFER {
                TSpaceMappingTestAccess::ClearHook(mapping);
                if (transition.Phase() != ETransitionPhase::Idle) {
                    TCacheTestAccess::AbandonTransition(*fixture.Cache, transition);
                }
            };
            TCacheTestAccess::SetCapacityTarget(*fixture.Cache, fixture.ReservedCapacity);
            const ui64 generation = fixture.Cache->AdmissionGeneration();
            fixture.Cache->ArmResourceWait();
            const bool moreWork = fixture.Cache->RunMaintenance();
            if (prepares == 0) {
                return;
            }
            UNIT_ASSERT(!moreWork);
            if (!delayed) {
                UNIT_ASSERT(transition.Phase() == ETransitionPhase::Idle);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
                continue;
            }
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::CancelRetry);
            for (ui32 attempt = 0; attempt < 3; ++attempt) {
                UNIT_ASSERT(!fixture.Cache->RunMaintenance());
            }
            UNIT_ASSERT_VALUES_EQUAL(prepares, 1);
            failCleanup = false;
            UNIT_ASSERT(!fixture.Cache->RunMaintenance());
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::Idle);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(prepares, 1);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + 1);
        }
    }

    Y_UNIT_TEST(CapacityTierTransferRetainsOwnerThroughPostDonorCleanup) {
        using EStep = TSpaceMappingTestAccess::EStep;
        for (bool abandon : { false, true }) {
            TFixture fixture(16, 2);
            auto target = fixture.Capacity;
            target.Tiers[ECacheTier::Regular].ColdSlots = target.HandleCount() / 4;
            target.Tiers[ECacheTier::InMemory].ColdSlots = target.HandleCount() * 3 / 4;
            UNIT_ASSERT(target.HasValidTierCapacity());
            TTransition transition;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(*fixture.Cache, target, transition)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, transition));
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::PrepareReceiver);
            const ui64 generation = fixture.Cache->AdmissionGeneration();
            fixture.Cache->ArmResourceWait();
            UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
            UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
            auto& mapping = TCacheTestAccess::RingMapping(*fixture.Cache, ESpaceMap::InMemoryCold);
            bool fail = true;
            auto cleanup = [&](EStep step) noexcept {
                return !fail
                    || (step != EStep::Unmap
                        && step != EStep::ShrinkBacking
                        && step != EStep::DiscardTail);
            };
            TSpaceMappingTestAccess::SetHook(mapping, cleanup);
            Y_DEFER {
                TSpaceMappingTestAccess::ClearHook(mapping);
                if (transition.Phase() != ETransitionPhase::Idle
                    && transition.Phase() != ETransitionPhase::AbandonedForShutdown)
                {
                    TCacheTestAccess::AbandonTransition(*fixture.Cache, transition);
                }
            };
            auto prepare = [](ESpaceMap mapping) noexcept {
                return mapping != ESpaceMap::Free;
            };
            UNIT_ASSERT(!TCacheTestAccess::PrepareReceiver(*fixture.Cache, transition, prepare));
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::CancelReceiver);
            UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
            UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Capacity.StaticBytes);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            if (abandon) {
                UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
                UNIT_ASSERT(transition.Phase() == ETransitionPhase::AbandonedForShutdown);
                UNIT_ASSERT(!TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
                UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
                TTransition next;
                UNIT_ASSERT(
                    TCacheTestAccess::PrepareTransition(*fixture.Cache, target, next)
                    == EPrepareResult::Rejected);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
                continue;
            }
            fail = false;
            UNIT_ASSERT(!TCacheTestAccess::PrepareReceiver(*fixture.Cache, transition));
            UNIT_ASSERT(transition.Phase() == ETransitionPhase::PrepareReceiver);
            UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            TSpaceMappingTestAccess::ClearHook(mapping);
            UNIT_ASSERT(TCacheTestAccess::PrepareReceiver(*fixture.Cache, transition));
            do {
                UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
            } while (transition.Phase() == ETransitionPhase::InitializeGrowth);
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Capacity.StaticBytes);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + 1);
            UNIT_ASSERT(fixture.Space->CurrentConfiguration().Tiers == target.Tiers);
        }
    }

    Y_UNIT_TEST(CapacityPreparationExcludesOtherResizeOwners) {
        TFixture fixture(6, 8, 7);
        TTransition first;
        TTransition second;
        {
            auto guard = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(guard);
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, first)
                == EPrepareResult::Rejected);
        }
        UNIT_ASSERT(first.Phase() == ETransitionPhase::Idle);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
        auto invalid = fixture.ReservedCapacity;
        ++invalid.ExpectedPageSize;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, invalid, first)
            == EPrepareResult::Rejected);
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, first)
            == EPrepareResult::Prepared);
        const ui64 pendingBytes = fixture.Cache->StaticDeltaBytes();
        UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, first));
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, second)
            == EPrepareResult::Rejected);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), pendingBytes);

        auto [foreignThreads, foreignSpace] =
            TCacheThreadTestAccess::MakeSpace(fixture.Capacity, fixture.ReservedCapacity, 1);
        UNIT_ASSERT(foreignSpace);
        UNIT_ASSERT(
            foreignSpace->PrepareTransition(fixture.ReservedCapacity, second)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(!TCacheTestAccess::PublishMigrationView(*fixture.Cache, second));
        UNIT_ASSERT(!TCacheTestAccess::PublishFinalView(*fixture.Cache, second));
        UNIT_ASSERT(!TCacheTestAccess::CommitTransition(*fixture.Cache, second));
        UNIT_ASSERT(!TCacheTestAccess::AbandonTransition(*fixture.Cache, second));
        UNIT_ASSERT(second.Phase() == ETransitionPhase::Prepare);
        UNIT_ASSERT(foreignSpace->AbandonTransition(second));
        UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, first));
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StaticDeltaBytes(), 0);
    }

    Y_UNIT_TEST(CapacityOwnershipAllowsLegacyHotShrink) {
        TFixture fixture(6, 8, 7);
        TTransition transition;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(
                *fixture.Cache, fixture.ReservedCapacity, transition)
            == EPrepareResult::Prepared);
        {
            auto guard = TCacheTestAccess::LockHotResize(*fixture.Cache);
            UNIT_ASSERT(guard);
            const ui32 target =
                static_cast<ui32>(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) - 1);
            UNIT_ASSERT(TCacheTestAccess::BeginHotResize(*fixture.Cache, target));
        }
        while (TCacheTestAccess::HotResizePhase(*fixture.Cache) == EHotResizePhase::Cut) {
            UNIT_ASSERT(TCacheTestAccess::DrainHotResize(*fixture.Cache));
        }
        UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
    }

    Y_UNIT_TEST(PublishedCapacityAbandonmentKeepsSpaceClosed) {
        TFixture fixture(6, 8, 7);
        TTransition transition;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(
                *fixture.Cache, fixture.ReservedCapacity, transition)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
        UNIT_ASSERT(TCacheTestAccess::AbandonTransition(*fixture.Cache, transition));
        UNIT_ASSERT(transition.Phase() == ETransitionPhase::AbandonedForShutdown);
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(!TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, transition));
        TTransition next;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, next)
            == EPrepareResult::Rejected);
        UNIT_ASSERT(!TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
        UNIT_ASSERT(!TCacheTestAccess::CommitTransition(*fixture.Cache, transition));
    }

    Y_UNIT_TEST(CapacityOwnershipSurvivesReleaseRetry) {
        TFixture fixture(11, 8, 11);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(
            10, fixture.Capacity.ExpectedPageSize, fixture.Capacity.FixedBytes,
            fixture.Space->HazardCount(), target));
        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, target, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 10));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(TCacheTestAccess::PublishFinalView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        while (shrink.Phase() == ETransitionPhase::FinalDrain) {
            UNIT_ASSERT(TCacheTestAccess::FinalDrain(*fixture.Cache, shrink));
        }
        auto failRelease = [](ESpaceMap, const void*, size_t) noexcept {
            return false;
        };
        UNIT_ASSERT(
            !TCacheTestAccess::TryReleaseTransitionWithHook(*fixture.Cache, shrink, failRelease));
        UNIT_ASSERT(shrink.Phase() == ETransitionPhase::ReleaseRetry);
        UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(!TCacheTestAccess::CanChangeTiers(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::TryReleaseTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::OwnsCapacityTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CommitTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::CanChangeTiers(*fixture.Cache));
    }
    Y_UNIT_TEST(ColdReclaimSkipsEmptyRingAndFindsSparseEntry) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(505, 506);
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        ui64 probes = 0;
        TTestTraits hooks{
            &probes,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::BeforeColdRingPop) {
                    ++*static_cast<ui64*>(context);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(probes, 0);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(probes > 0 && probes <= fixture.Capacity.ColdSlotCount());
        const ui64 sparseProbes = probes;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(probes, sparseProbes);
    }

    Y_UNIT_TEST(ColdReclaimPreservesInProgressPublication) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(507, 508);
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeColdExchange, TColdCacheItem{});
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        TGateThread publisher(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*cache, page));
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 1);
        UNIT_ASSERT(!cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 1);
        gate.Slots[0].Release();
        publisher.Join();
        UNIT_ASSERT(cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdReclaimableBytes(), 0);
    }

    Y_UNIT_TEST(ColdBytesSeparateHeldPayloadFromReclaimablePayload) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(501, 502);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 1);
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
        held.Drop();
        UNIT_ASSERT(
            !fixture.Cache
                 ->ReclaimCold()); // Removes the stale membership without charging it again.
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 1);
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
    }

    Y_UNIT_TEST(ColdCollectionMetadataIsReclaimableWhenUnowned) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(505, 506, 1);
        TCollectionCacheItem collection;
        TTestCacheCollectionRef held;
        UNIT_ASSERT(
            cache.FindOrInsert({ .Id = id }, collection, held) == ECacheResultStatus::Inserted);
        auto value = MakeCollection(id);
        const auto metadataBytes = value->PageCollection()->GetMetadataMemoryUsage();
        UNIT_ASSERT(cache.MakeReady(collection, std::move(value), held));
        UNIT_ASSERT(cache.DetachCollection(collection));
        held.Drop();

        const auto checkReclaimable = [&](ui64 bytes, ui64 items) {
            UNIT_ASSERT_VALUES_EQUAL(cache.ColdReclaimableBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache.ColdReclaimableBytes(EItemKind::Collection), bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.ColdReclaimableItems(), items);
        };

        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, collection));
        checkReclaimable(metadataBytes, 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.MetadataBytes(), metadataBytes);
        UNIT_ASSERT(cache.Find(id, held) == ECacheResultStatus::Hit);
        checkReclaimable(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.MetadataBytes(), metadataBytes);
        held.Drop();
        checkReclaimable(metadataBytes, 1);

        UNIT_ASSERT(cache.ReclaimCold());
        checkReclaimable(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.MetadataBytes(), 0);
        UNIT_ASSERT(cache.Find(id, held) == ECacheResultStatus::Miss);
    }

    Y_UNIT_TEST(HeldColdBytesDoNotSuppressHotShrinkUnderPressure) {
        TFixture fixture(7);
        const TCollectionCacheItem collection = MakeCollectionCacheItem(503, 504);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        TVector<TTestCachePageRef> held;
        for (ui64 offset = 0; offset < 8; ++offset) {
            const TPageCacheItem page =
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            held.emplace_back();
            UNIT_ASSERT(
                fixture.Cache->Find(collection, offset, held.back()) == ECacheResultStatus::Hit);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        }
        for (ui64 offset = 8; offset < 16; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 8 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 0);
        const ui64 softLimit = 12 * bytes;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(softLimit));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(softLimit));
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        for (ui32 step = 0; step < 1000 && fixture.Cache->PayloadUsage() > softLimit; ++step) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_LE(fixture.Cache->PayloadUsage(), softLimit);
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < hotSlots);
        for (const auto& page : held) {
            UNIT_ASSERT_VALUES_EQUAL(page.size(), 4096);
        }
    }

    Y_UNIT_TEST(PhysicalCapacityMayExceedExactHardLimit) {
        TCacheCapacityConfig capacity;
        UNIT_ASSERT(TryCalculateCacheFootprint(6, 4096, 0, 8, capacity));
        const ui64 hardLimit =
            capacity.StaticBytes + 8 * (4096 + NActors::TSharedData::OverheadSize);
        UNIT_ASSERT(hardLimit < capacity.TotalBytes);
        TFixture fixture(6, 8, 6, hardLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), hardLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), hardLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PhysicalHandleCount(), capacity.HandleCount());
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(hardLimit - 4096));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PhysicalHandleCount(), capacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), hardLimit);
    }

    Y_UNIT_TEST(DynamicCurrentAndHardLimits) {
        TFixture fixture(6, 8, 7);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), fixture.Capacity.Limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.Capacity.Limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservationLimit(), fixture.ReservedCapacity.Limit);

        const ui64 policyLimit = fixture.Capacity.Limit - 1;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(policyLimit));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), policyLimit);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), fixture.Capacity.HandleCount());
        UNIT_ASSERT(!fixture.Cache->UpdateCurrentLimit(fixture.Capacity.Limit + 1));
        UNIT_ASSERT(!fixture.Cache->UpdateHardLimit(policyLimit - 1));
        UNIT_ASSERT(!fixture.Cache->UpdateHardLimit(fixture.ReservedCapacity.Limit + 1));
        UNIT_ASSERT(!fixture.Cache->UpdateCurrentLimit(0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), policyLimit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), 1);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(policyLimit));

        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(fixture.ReservedCapacity.Limit));
        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache)
                     != fixture.ReservedCapacity.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "growth stalled at step " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), fixture.ReservedCapacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.ReservedCapacity.Limit);

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Capacity.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(fixture.Capacity.Limit));
        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != fixture.Capacity.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink stalled at step " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), fixture.Capacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), fixture.Capacity.Limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.Capacity.Limit);
    }
    Y_UNIT_TEST(HardLimitRetargetSurvivesIntermediateCommit) {
        constexpr ui32 HazardCount = 7;
        TFixture fixture(6, HazardCount, 8);
        TCacheCapacityConfig middle;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, HazardCount, middle));

        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(middle.Limit));
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Prepare);
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(fixture.ReservedCapacity.Limit));
        UNIT_ASSERT(middle.Limit + 1 < fixture.ReservedCapacity.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(middle.Limit + 1));

        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != middle.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "first growth step stalled at " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), middle.HandleCount());
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Idle);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.ReservedCapacity.Limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), middle.Limit + 1);

        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache)
                     != fixture.ReservedCapacity.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "second growth step stalled at " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), fixture.ReservedCapacity.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.ReservedCapacity.Limit);
    }
    Y_UNIT_TEST(HardShrinkCutScanIsBatched) {
        constexpr ui32 HazardCount = 1;
        TFixture fixture(11, HazardCount, 11);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(10, 4096, 0, HazardCount, target));
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(target.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(target.Limit));

        for (ui32 step = 0; step < 10000; ++step) {
            const TSpaceState state = TCacheTestAccess::CurrentSpaceState(*fixture.Space);
            if (TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate
                && !state.Resizing()
                && state.AddressBits() == target.AddressBits)
            {
                break;
            }
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink routing stalled at " << step);
        }

        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HardTransitionWorkIndex(*fixture.Cache), 0);
        UNIT_ASSERT(fixture.Cache->RunMaintenance());
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HardTransitionWorkIndex(*fixture.Cache),
            target.HandleCount() + CacheTransitionWorkBatch);

        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != target.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink completion stalled at " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), target.HandleCount());
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Idle);
    }

    struct TShrinkDependencyFixture : TFixture {
        explicit TShrinkDependencyFixture(
                ui8 addressBits = 6,
                ECacheMode mode = ECacheMode::Regular)
            : TFixture(addressBits, 2)
        {
            UNIT_ASSERT(TryCalculateCacheFootprint(addressBits - 1, 4096, 0, 2, Target));
            if (mode == ECacheMode::TryKeepInMemory) {
                UNIT_ASSERT(ConfigureInMemory(*Cache, 4096));
            }
            // Exhaust unpublished candidates to place metadata high and recycle all other handles low-first
            TVector<TCollectionCacheItem> candidates;
            Y_DEFER {
                for (auto item : candidates) {
                    TCacheTestAccess::DiscardCandidate(*Cache, item);
                }
            };
            for (ui64 index = 2; index < Capacity.HandleCount(); ++index) {
                TCollectionCacheItem item;
                if (index == Target.HandleCount()) {
                    const TLogoBlobID id(53, 54, 156);
                    UNIT_ASSERT(
                        TCacheTestAccess::FindOrInsert(
                            *Cache, Registry, { .Id = id }, item, CollectionOwner)
                        == ECacheResultStatus::Inserted);
                    UNIT_ASSERT(
                        TCacheTestAccess::MakeReady(*Cache, Registry, item, MakeCollection(id)));
                    UNIT_ASSERT(Cache->SetCollectionPagesCacheMode(item, mode));
                    Collection = item;
                    UNIT_ASSERT(Cache->Find(id, CollectionOwner) == ECacheResultStatus::Hit);
                } else {
                    item = AllocateCollection(
                        *Cache, TCacheKey::Collection(TLogoBlobID(53, 55, index)));
                    candidates.push_back(item);
                }
                UNIT_ASSERT_VALUES_EQUAL(item.Index(), index);
            }
        }

        TPageCacheItem AddPage(ui64 offset, TTestCachePageRef& owner) {
            const auto page = InsertOwnedSizedPage(*Cache, Collection, offset, 64, 'x', owner);
            UNIT_ASSERT(page.Index() < Target.HandleCount());
            return page;
        }

        void Detach(bool retainOwner = false) {
            UNIT_ASSERT(TCacheTestAccess::DetachCollection(*Cache, Registry, Collection));
            if (!retainOwner) {
                CollectionOwner.Drop();
            }
            const auto state = TCacheTestAccess::HandleState(*Cache, Collection.Index());
            UNIT_ASSERT(state.IsCollectionKind() && state.IsSticky() && state.IsStickyNoneField());
            UNIT_ASSERT_VALUES_EQUAL(state.Refs(), retainOwner ? 1 : 0);
        }

        void BeginShrink() {
            UNIT_ASSERT(Cache->PayloadUsage() < Cache->SoftLimit());
            UNIT_ASSERT(AvailableFreeHandles(*Cache) > Target.HandleCount() / 2);
            UNIT_ASSERT(Cache->UpdateCurrentLimit(Target.Limit));
            UNIT_ASSERT(Cache->UpdateHardLimit(Target.Limit));
            for (ui32 step = 0; step < 10000; ++step) {
                const auto state = TCacheTestAccess::CurrentSpaceState(*Space);
                if (TCacheTestAccess::HardTransitionPhase(*Cache) == ETransitionPhase::Migrate
                    && !state.Resizing()
                    && state.AddressBits() == Target.AddressBits)
                {
                    return;
                }
                UNIT_ASSERT_C(
                    Cache->RunMaintenance(),
                    TStringBuilder() << "shrink routing stalled at " << step);
            }
            UNIT_FAIL("shrink did not reach its handle cut");
        }

        void FinishShrink() {
            for (ui32 step = 0; step < 10000 && Cache->NeedsCapacityMaintenance(); ++step) {
                const bool progress = Cache->RunMaintenance();
                UNIT_ASSERT_C(
                    progress || !Cache->NeedsCapacityMaintenance(),
                    TStringBuilder() << "shrink completion stalled at " << step);
            }
            UNIT_ASSERT(!Cache->NeedsCapacityMaintenance());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleCount(*Cache), Target.HandleCount());
            UNIT_ASSERT_VALUES_EQUAL(Cache->StaticBytes(), Target.StaticBytes);
        }

        TCacheCapacityConfig Target;
        TCollectionCacheItem Collection;
        TTestCacheCollectionRef CollectionOwner;
    };

    Y_UNIT_TEST(DetachedHighCollectionReclaimsLowColdPagesBeforeShrink) {
        TShrinkDependencyFixture fixture;
        std::array<TPageCacheItem, 2> pages;
        for (ui32 index = 0; index < pages.size(); ++index) {
            TTestCachePageRef owner;
            pages[index] = fixture.AddPage(index, owner);
            owner.Drop();
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages[index]));
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, pages[index].Index()).IsCold());
        }
        fixture.Detach();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, fixture.Collection), 2);
        fixture.BeginShrink();
        fixture.FinishShrink();
        for (auto page : pages) {
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(RegisteredPageOnlyCollectionReclaimsLowDependenciesBeforeShrink) {
        TShrinkDependencyFixture fixture;
        auto& cache = *fixture.Cache;
        const auto id = fixture.CollectionOwner->Id();
        TTestCachePageRef owner;
        const auto page = fixture.AddPage(0, owner);
        owner.Drop();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
        fixture.CollectionOwner.Drop();
        const auto state = TCacheTestAccess::HandleState(cache, fixture.Collection.Index());
        UNIT_ASSERT(state.IsStickyField() && state.HasPageAttachment());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);

        struct TContext {
            TTestCache& Cache;
            TCollectionRegistry& Registry;
            TCollectionCacheItem Item;
            TLogoBlobID Id;
            ui32 Detached = 0;
        } context{ cache, fixture.Registry, fixture.Collection, id };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::CollectionReleased
                    || item != ctx.Item.CacheItem()
                    || !TCacheTestAccess::HandleState(ctx.Cache, item.Index()).IsStickyField())
                {
                    return;
                }
                // Deliver the normal deferred actorless cleanup hint after the page set disappears
                TTestCacheCollectionRef ref;
                if (TCacheTestAccess::FindCollection(ctx.Cache, ctx.Registry, ctx.Id, ref)
                    == ECacheCollectionLookupStatus::Hit)
                {
                    auto op = ctx.Cache.BeginOperation();
                    if (op.Collections().DetachReleased(ctx.Registry, ctx.Item.CacheItem())) {
                        ++ctx.Detached;
                    }
                }
            }
        };
        TCacheHookGuard guard(cache, hooks);
        fixture.BeginShrink();
        fixture.FinishShrink();
        UNIT_ASSERT_VALUES_EQUAL(context.Detached, 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(DetachedHighCollectionReclaimsSparseLowHotPagesBeforeShrink) {
        for (bool pendingCut : { false, true }) {
            TShrinkDependencyFixture fixture(10);
            TTestCachePageRef owner;
            const auto page = fixture.AddPage(0, owner);
            owner.Drop();
            fixture.Detach();
            fixture.BeginShrink();
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
                const auto& tier = op.View().Tiers[ECacheTier::Regular];
                ui32 removed = 0;
                for (ui64 slot = 0; slot < tier.HotStorage.SlotCount; ++slot) {
                    if (tier.HotStorage.Slots[slot].load() == page.CacheItem().Raw()) {
                        tier.HotStorage.Slots[slot].store(0);
                        ++removed;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(removed, 1);
                const auto ring = tier.MakeHotRing(EHotLevel::L0);
                constexpr ui64 batch = CacheTransitionWorkBatch / HotLevelCount;
                UNIT_ASSERT(ring.Capacity() > batch + 1);
                const ui64 next =
                    TCacheTestAccess::SelectPopSlot(ring) - TCacheTestAccess::RingSlots(ring) + 1;
                const ui64 slot =
                    pendingCut ? ring.Capacity() - 1 : (next + batch) % ring.Capacity();
                TCacheTestAccess::RingSlots(ring)[slot].store(page.CacheItem().Raw());
            });
            if (pendingCut) {
                UNIT_ASSERT(TCacheTestAccess::BeginHotResize(*fixture.Cache, 15));
                UNIT_ASSERT(
                    TCacheTestAccess::HotResizePhase(*fixture.Cache) == EHotResizePhase::Cut);
            }
            {
                auto op = fixture.Cache->BeginOperation();
                UNIT_ASSERT(
                    op.ReclaimShrinkHandle(fixture.Collection.Index())
                    == EShrinkCutStatus::Progress);
            }
            if (pendingCut) {
                UNIT_ASSERT(
                    TCacheTestAccess::HotResizePhase(*fixture.Cache) == EHotResizePhase::Idle);
            } else {
                // The first empty batch continued instead of parking before the sparse victim
                UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
            }
            fixture.FinishShrink();
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        }
    }

    Y_UNIT_TEST(DetachedHighInMemoryCollectionReclaimsItsDependenciesBeforeShrink) {
        TShrinkDependencyFixture fixture(6, ECacheMode::TryKeepInMemory);
        TTestCachePageRef owner;
        const auto page = fixture.AddPage(0, owner);
        owner.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index())
                .IsHotInTier(ECacheTier::InMemory));
        const auto keep = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(53, 54, 157),
            ECacheMode::TryKeepInMemory);
        TTestCachePageRef keepOwner;
        const auto keepPage = InsertOwnedSizedPage(*fixture.Cache, keep, 0, 64, 'k', keepOwner);
        keepOwner.Drop();
        UNIT_ASSERT(keep.Index() < fixture.Target.HandleCount());
        UNIT_ASSERT(keepPage.Index() < fixture.Target.HandleCount());
        fixture.Detach();
        fixture.BeginShrink();
        fixture.FinishShrink();
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, keepPage.Index())
                .IsHotInTier(ECacheTier::InMemory));
        TTestCachePageRef found;
        UNIT_ASSERT(fixture.Cache->Find(keep, 0, found) == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(found.data()[0], 'k');
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 1);
    }

    Y_UNIT_TEST(DetachedHighCollectionParksForRealOwnersBeforeShrink) {
        for (bool metadataOwner : { false, true }) {
            TShrinkDependencyFixture fixture;
            UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4096));
            TTestCachePageRef pageOwner;
            const auto page = fixture.AddPage(0, pageOwner);
            if (metadataOwner) {
                pageOwner.Drop();
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            }
            const auto keep = CreateModeCollection(
                *fixture.Cache, fixture.Registry, TLogoBlobID(53, 54, 158),
                ECacheMode::TryKeepInMemory);
            TTestCachePageRef keepOwner;
            const auto keepPage = InsertOwnedSizedPage(*fixture.Cache, keep, 0, 64, 'k', keepOwner);
            keepOwner.Drop();
            fixture.Detach(metadataOwner);
            fixture.BeginShrink();
            ui32 step = 0;
            while (step < 10000 && fixture.Cache->RunMaintenance()) {
                ++step;
            }
            UNIT_ASSERT(step < 10000);
            UNIT_ASSERT(fixture.Cache->NeedsCapacityMaintenance());
            UNIT_ASSERT(
                TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
            const auto generation = fixture.Cache->AdmissionGeneration();
            for (ui32 retry = 0; retry < 4; ++retry) {
                UNIT_ASSERT(!fixture.Cache->RunMaintenance());
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(*fixture.Cache, keepPage.Index())
                        .IsHotInTier(ECacheTier::InMemory));
            }
            if (metadataOwner) {
                UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(pageOwner.data()[0], 'x');
                UNIT_ASSERT_VALUES_EQUAL(pageOwner.size(), 64);
            }
            fixture.Cache->ArmResourceWait();
            Y_DEFER {
                fixture.Cache->DisarmResourceWait();
            };
            fixture.CollectionOwner.Drop();
            pageOwner.Drop();
            UNIT_ASSERT(fixture.Cache->AdmissionGeneration() != generation);
            fixture.FinishShrink();
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, keepPage.Index())
                    .IsHotInTier(ECacheTier::InMemory));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 1);
        }
    }

    void SeedShrinkCutSpare(TTestCache & cache, ui32 limit) {
        SeedLocalSpare(cache);
        const auto spare = TCacheItem::FromRaw(CurrentThreadHazard().SpareItem.load());
        UNIT_ASSERT(!spare.IsNull() && spare.Index() >= limit);
    }

    Y_UNIT_TEST(DetachedCollectionPagesRelocateBeforeShrink) {
        constexpr ui32 HazardCount = 8;
        TFixture fixture(6, HazardCount, 6);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(5, 4096, 0, HazardCount, target));

        const TCollectionLocation collectionLocation{ .Id = TLogoBlobID(53, 54, 55) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionRef;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, collectionLocation, collection, collectionRef)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(collectionLocation.Id)));
        TVector<TCacheKey> keys;
        TVector<TPageCacheItem> pages;
        for (ui64 offset = 0; offset < target.HandleCount() - 1; ++offset) {
            keys.push_back(TCacheKey::Page(collection, offset));
            pages.push_back(InsertReadyPage(*fixture.Cache, keys.back()));
        }
        const TPageCacheItem hotSource = pages[pages.size() - 2];
        const TPageCacheItem coldSource = pages.back();
        UNIT_ASSERT_VALUES_EQUAL(hotSource.Index(), target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(coldSource.Index(), target.HandleCount() + 1);
        SeedShrinkCutSpare(*fixture.Cache, target.HandleCount());

        for (ui32 index = 0; index < 2; ++index) {
            const TPageCacheItem page = pages[index];
            if (TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot()) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            }
            const ui32 coldVersion = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
            UNIT_ASSERT(
                TCacheTestAccess::EraseCold(
                    *fixture.Cache,
                    TColdCacheItem::Make(coldVersion & MaxItemVersion, page.Index())));
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
        }
        const ui64 pageOwners = target.HandleCount() - 3;
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners + 1);
        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        collectionRef.Drop();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners);

        auto oldHot = FindPage(*fixture.Cache, keys[keys.size() - 2]);
        auto oldCold = FindPage(*fixture.Cache, keys.back());
        UNIT_ASSERT(oldHot.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(oldCold.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(oldHot.Ref.CacheItem() == hotSource);
        UNIT_ASSERT(oldCold.Ref.CacheItem() == coldSource);
        const char* oldHotData = oldHot.Ref.data();
        const char* oldColdData = oldCold.Ref.data();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, coldSource));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, coldSource.Index()).IsCold());
        const ui64 residentBytes = fixture.Cache->ResidentBytes();

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(target.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(target.Limit));
        for (ui32 step = 0; step < 10000; ++step) {
            const TSpaceState state = TCacheTestAccess::CurrentSpaceState(*fixture.Space);
            if (TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate
                && !state.Resizing()
                && state.AddressBits() == target.AddressBits)
            {
                break;
            }
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink routing stalled at " << step);
        }
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // quarantine the high worker spare
        UNIT_ASSERT_VALUES_EQUAL(CurrentThreadHazard().SpareItem.load(), 0);

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterReplacingPublished, hotSource.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool relocated = false;
        TGateThread relocator(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            relocated = cache->RunMaintenance();
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners + 1);

        const THandleState forwarding =
            TCacheTestAccess::HandleState(*fixture.Cache, hotSource.Index());
        UNIT_ASSERT(forwarding.IsReplacing());
        const TCacheItem hotReplacement =
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, hotSource.Index()))
                .WithoutFrozen();
        UNIT_ASSERT(hotReplacement.Index() >= 2 && hotReplacement.Index() < target.HandleCount());

        TTestCachePageRef acquiredHot;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, hotSource, acquiredHot));
        UNIT_ASSERT(acquiredHot.CacheItem().CacheItem() == hotReplacement);
        acquiredHot.Drop();

        auto foundHot = FindPage(*fixture.Cache, keys[keys.size() - 2]);
        UNIT_ASSERT(foundHot.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(foundHot.Ref.CacheItem().CacheItem() == hotReplacement);
        UNIT_ASSERT_VALUES_EQUAL(foundHot.Ref.data(), oldHotData);
        UNIT_ASSERT_VALUES_EQUAL(oldHot.Ref.data(), oldHotData);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), residentBytes);
        foundHot.Ref.Drop();

        TPageCacheItem duplicate;
        TTestCachePageRef existing;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(keys[keys.size() - 2].Word(1)),
                EStickyState::None, duplicate, existing)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(existing.CacheItem().CacheItem() == hotReplacement);
        existing.Drop();
        oldHot.Ref.Drop();
        const THandleState relocationOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, hotSource.Index());
        UNIT_ASSERT(relocationOwner.IsReplacing());
        UNIT_ASSERT_VALUES_EQUAL(relocationOwner.Refs(), 1);

        gate.Slots[0].Release();
        relocator.Join();
        UNIT_ASSERT(relocated);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, hotSource.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners);

        gate.Slots[0].Arm(ECacheHookPoint::AfterReplacedPublished, coldSource.CacheItem());
        bool coldRelocated = false;
        TGateThread coldRelocator(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            coldRelocated = cache->RunMaintenance();
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners + 1);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, coldSource.Index()).IsReplaced());
        const TCacheItem coldReplacement =
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, coldSource.Index()))
                .WithoutFrozen();
        UNIT_ASSERT(coldReplacement.Index() >= 2 && coldReplacement.Index() < target.HandleCount());
        TTestCachePageRef acquiredCold;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, coldSource, acquiredCold));
        UNIT_ASSERT(acquiredCold.CacheItem().CacheItem() == coldReplacement);
        acquiredCold.Drop();
        auto foundCold = FindPage(*fixture.Cache, keys.back());
        UNIT_ASSERT(foundCold.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(foundCold.Ref.CacheItem().CacheItem() == coldReplacement);
        UNIT_ASSERT_VALUES_EQUAL(foundCold.Ref.data(), oldColdData);
        UNIT_ASSERT_VALUES_EQUAL(oldCold.Ref.data(), oldColdData);
        foundCold.Ref.Drop();
        gate.Slots[0].Release();
        coldRelocator.Join();
        UNIT_ASSERT(coldRelocated);
        const THandleState externalOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, coldSource.Index());
        UNIT_ASSERT(externalOwner.IsReplaced());
        UNIT_ASSERT_VALUES_EQUAL(externalOwner.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(oldCold.Ref.data(), oldColdData);
        oldCold.Ref.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, coldSource.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), pageOwners);

        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != target.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink completion stalled at " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), residentBytes);
        auto finalHot = FindPage(*fixture.Cache, keys[keys.size() - 2]);
        auto finalCold = FindPage(*fixture.Cache, keys.back());
        UNIT_ASSERT(finalHot.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(finalCold.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(finalHot.Ref.CacheItem().CacheItem() == hotReplacement);
        UNIT_ASSERT(finalCold.Ref.CacheItem().CacheItem() == coldReplacement);
    }
    Y_UNIT_TEST(StickyPagesUnlinkOnceThenRelocateBeforeShrink) {
        constexpr ui32 HazardCount = 8;
        TFixture fixture(6, HazardCount, 6);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(5, 4096, 0, HazardCount, target));

        const TCollectionLocation collectionLocation{ .Id = TLogoBlobID(70, 71, 72) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionRef;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, collectionLocation, collection, collectionRef)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(collectionLocation.Id)));

        TVector<TCacheKey> regularKeys;
        TVector<TPageCacheItem> regularPages;
        for (ui64 offset = 0; offset < target.HandleCount() - 3; ++offset) {
            regularKeys.push_back(TCacheKey::Page(collection, offset));
            regularPages.push_back(InsertReadyPage(*fixture.Cache, regularKeys.back()));
        }
        UNIT_ASSERT_VALUES_EQUAL(regularPages.back().Index(), target.HandleCount() - 1);

        auto insertSticky = [&](ui64 offset) {
            TPageCacheItem page;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(offset), EStickyState::Sticky,
                    page, hit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
            return page;
        };

        const ui64 firstStickyOffset = target.HandleCount();
        const ui64 secondStickyOffset = firstStickyOffset + 1;
        const TPageCacheItem firstSticky = insertSticky(firstStickyOffset);
        const TPageCacheItem secondSticky = insertSticky(secondStickyOffset);
        TTestCachePageRef heldFirst;
        TTestCachePageRef heldSecond;
        UNIT_ASSERT(
            fixture.Cache->Find(collection, firstStickyOffset, heldFirst)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(
            fixture.Cache->Find(collection, secondStickyOffset, heldSecond)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(heldFirst.IsSticky() && heldSecond.IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(firstSticky.Index(), target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(secondSticky.Index(), target.HandleCount() + 1);
        SeedShrinkCutSpare(*fixture.Cache, target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), secondSticky.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, secondSticky.Index()),
            firstSticky.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, firstSticky.Index()), 0);

        for (ui32 index = 0; index < 2; ++index) {
            const TPageCacheItem page = regularPages[index];
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            const ui32 coldVersion = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
            UNIT_ASSERT(
                TCacheTestAccess::EraseCold(
                    *fixture.Cache,
                    TColdCacheItem::Make(coldVersion & MaxItemVersion, page.Index())));
        }

        const ui64 residentBytes = fixture.Cache->ResidentBytes();
        const ui64 keepBytes = fixture.Cache->StickyBytes();
        const ui64 stickyOwnedBytes = fixture.Cache->StickyOwnedBytes();
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(target.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(target.Limit));
        for (ui32 step = 0; step < 10000; ++step) {
            const TSpaceState state = TCacheTestAccess::CurrentSpaceState(*fixture.Space);
            if (TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate
                && !state.Resizing()
                && state.AddressBits() == target.AddressBits)
            {
                break;
            }
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink routing stalled at " << step);
        }
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // quarantine the high worker spare
        UNIT_ASSERT_VALUES_EQUAL(CurrentThreadHazard().SpareItem.load(), 0);

        UNIT_ASSERT(
            fixture.Cache->RunMaintenance()); // detach the Sticky list and Unsticky every cut page
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        for (TPageCacheItem page : { firstSticky, secondSticky }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsSticky());
            UNIT_ASSERT(state.IsTransitionField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, page.Index()), 0);
        }

        UNIT_ASSERT(heldFirst.IsSticky() && heldSecond.IsSticky());
        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // relocate and re-Sticky the first cut page
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, firstSticky.Index()).IsReplaced());
        auto firstFound = FindPage(*fixture.Cache, TCacheKey::Page(collection, firstStickyOffset));
        UNIT_ASSERT(firstFound.Status == ECacheResultStatus::Hit);
        const TPageCacheItem firstReplacement = firstFound.Ref.CacheItem();
        firstFound.Ref.Drop();
        UNIT_ASSERT(firstReplacement.Index() < target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection),
            firstReplacement.Index());
        const THandleState firstReplacementState =
            TCacheTestAccess::HandleState(*fixture.Cache, firstReplacement.Index());
        UNIT_ASSERT(firstReplacementState.IsSticky());
        UNIT_ASSERT(firstReplacementState.IsStickyField());

        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // relocate and re-Sticky the second cut page
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, secondSticky.Index()).IsReplaced());
        auto secondFound =
            FindPage(*fixture.Cache, TCacheKey::Page(collection, secondStickyOffset));
        UNIT_ASSERT(secondFound.Status == ECacheResultStatus::Hit);
        const TPageCacheItem secondReplacement = secondFound.Ref.CacheItem();
        secondFound.Ref.Drop();
        UNIT_ASSERT(secondReplacement.Index() < target.HandleCount());
        const THandleState secondReplacementState =
            TCacheTestAccess::HandleState(*fixture.Cache, secondReplacement.Index());
        UNIT_ASSERT(secondReplacementState.IsSticky());
        UNIT_ASSERT(secondReplacementState.IsStickyField());
        UNIT_ASSERT(heldFirst.IsSticky() && heldSecond.IsSticky());
        heldFirst.Drop();
        heldSecond.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, firstSticky.Index()).IsFree());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, secondSticky.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection),
            secondReplacement.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, secondReplacement.Index()),
            firstReplacement.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, firstReplacement.Index()), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), residentBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), keepBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), stickyOwnedBytes);

        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != target.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            fixture.Cache->RunMaintenance();
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), target.HandleCount());
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Idle);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), residentBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), keepBytes);
    }
    Y_UNIT_TEST(DetachedStickyCutPagesFinishShrink) {
        constexpr ui32 HazardCount = 8;
        TFixture fixture(6, HazardCount, 6);
        TCacheCapacityConfig target;
        UNIT_ASSERT(TryCalculateCacheFootprint(5, 4096, 0, HazardCount, target));

        const TCollectionLocation collectionLocation{ .Id = TLogoBlobID(73, 74, 75) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionRef;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, collectionLocation, collection, collectionRef)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(collectionLocation.Id)));

        TVector<TPageCacheItem> regularPages;
        for (ui64 offset = 0; offset < target.HandleCount() - 3; ++offset) {
            regularPages.push_back(
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
        }
        const auto insertSticky = [&](ui64 offset) {
            TPageCacheItem page;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(offset), EStickyState::Sticky,
                    page, hit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
            return page;
        };
        const ui64 heldOffset = target.HandleCount();
        const TPageCacheItem heldPage = insertSticky(heldOffset);
        const TPageCacheItem unheldPage = insertSticky(heldOffset + 1);
        UNIT_ASSERT_VALUES_EQUAL(heldPage.Index(), target.HandleCount());
        UNIT_ASSERT_VALUES_EQUAL(unheldPage.Index(), target.HandleCount() + 1);
        SeedShrinkCutSpare(*fixture.Cache, target.HandleCount());
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, heldOffset, held) == ECacheResultStatus::Hit);
        const char* heldData = held.data();

        for (ui32 index = 0; index < 2; ++index) {
            const TPageCacheItem page = regularPages[index];
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            UNIT_ASSERT(
                TCacheTestAccess::EraseCold(
                    *fixture.Cache, MakeColdItem(*fixture.Cache, page.Index())));
        }

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(target.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(target.Limit));
        for (ui32 step = 0; step < 10000; ++step) {
            const TSpaceState state = TCacheTestAccess::CurrentSpaceState(*fixture.Space);
            if (TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate
                && !state.Resizing()
                && state.AddressBits() == target.AddressBits)
            {
                break;
            }
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "shrink routing stalled at " << step);
        }
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Migrate);
        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // quarantine the high worker spare
        UNIT_ASSERT_VALUES_EQUAL(CurrentThreadHazard().SpareItem.load(), 0);
        UNIT_ASSERT(fixture.Cache->RunMaintenance()); // unstick both cut pages
        for (TPageCacheItem page : { heldPage, unheldPage }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsSticky() && state.IsTransitionField());
        }

        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        collectionRef.Drop();
        for (ui32 step = 0; step < 10000; ++step) {
            if (TCacheTestAccess::HandleState(*fixture.Cache, heldPage.Index()).IsReplaced()
                && TCacheTestAccess::HandleState(*fixture.Cache, unheldPage.Index()).IsFree())
            {
                break;
            }
            UNIT_ASSERT_C(
                fixture.Cache->RunMaintenance(),
                TStringBuilder() << "detached cut stalled at " << step);
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, heldPage.Index()).IsReplaced());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, unheldPage.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(held.data(), heldData);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);

        held.Drop();
        for (ui32 step = 0; step < 10000
             && (TCacheTestAccess::HandleCount(*fixture.Cache) != target.HandleCount()
                 || TCacheTestAccess::HardTransitionPhase(*fixture.Cache)
                     != ETransitionPhase::Idle);
             ++step)
        {
            fixture.Cache->RunMaintenance();
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), target.HandleCount());
        UNIT_ASSERT(
            TCacheTestAccess::HardTransitionPhase(*fixture.Cache) == ETransitionPhase::Idle);
        auto found = FindPage(*fixture.Cache, TCacheKey::Page(collection, heldOffset));
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(found.Ref.data(), heldData);
    }
    Y_UNIT_TEST(PageBudgetExcludesStaticMetadataButConsumptionIncludesIt) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->StaticBytes() > bytes);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(bytes));
        const TCollectionCacheItem collection = MakeCollectionCacheItem(519, 520);
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), fixture.Cache->StaticBytes() + bytes);
        fixture.Cache->EnforceCurrentLimit();
        TTestCachePageRef ref;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, ref) == ECacheResultStatus::Hit);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        ref.Drop();
        for (ui32 step = 0; step < 100 && fixture.Cache->PayloadUsage() != 0; ++step) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Cache->StaticBytes());
    }
    Y_UNIT_TEST(AdmissionReclaimsLargeBatchInOneAttempt) {
        constexpr ui32 pages = 257;
        TFixture fixture(10);
        const auto collection = MakeCollectionCacheItem(571, 572);
        const ui32 bucketMask = static_cast<ui32>(CurrentBucketCount(*fixture.Space) - 1);
        for (ui32 bucket = 0; bucket < pages; ++bucket) {
            const auto key = ReviewKeyForBucket(collection, bucketMask, bucket, 10000);
            const auto page = InsertReadyPage(*fixture.Cache, key);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        }
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        const ui64 bytes = pages * pageBytes;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), pages);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes, pages));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), pages);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes, pages);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }

    Y_UNIT_TEST(AdmissionWithoutReclaimProgressRemainsQuiet) {
        ui32 notifications = 0;
        TFixture fixture(5);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(1));
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, 1));
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
        fixture.Cache->DisarmResourceWait();
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, 1);
    }

    Y_UNIT_TEST(HandleAdmissionContinuesFrequencyAgingAtFixedHotSize) {
        TFixture fixture(5, 1);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(bytes));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        const auto collection = MakeCollectionCacheItem(573, 574);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        for (ui32 touch = 0; touch < 2; ++touch) {
            TTestCachePageRef held;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        }
        for (ui32 index = 0; index < fixture.Capacity.HandleCount() - 3; ++index) {
            const TLogoBlobID id(201, 202, index + 1);
            const auto item = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(item);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, item, MakeCollection(id)));
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Frequency(), 2);
        const auto admitted =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(TLogoBlobID(203, 204, 1)));
        UNIT_ASSERT(admitted);
        UNIT_ASSERT_VALUES_EQUAL(admitted.Index(), page.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), hotSlots);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, admitted);
    }

    Y_UNIT_TEST(HotLayoutGrowthReportsMaintenanceProgress) {
        TFixture fixture(8);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const ui64 before = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::MinimumHotSlots(*fixture.Cache), before);
        UNIT_ASSERT(fixture.Cache->EnforceCurrentLimit());
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) > before);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(CurrentLimitReservation) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const ui64 limit = 2 * bytes;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(limit));

        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, 0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), limit);

        // In-flight commitment has no reclaimable buffer; rejected reservations change no counters.
        const ui64 overall = fixture.Cache->OverallUsage();
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), overall);

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(limit - bytes));
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), limit);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, limit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }
    Y_UNIT_TEST(OversizedReservationDoesNotEvictResidentsOrWakeWaiters) {
        for (bool keep : { false, true }) {
            TFixture fixture;
            auto& cache = *fixture.Cache;
            UNIT_ASSERT(ConfigureInMemory(cache, 64_KB));
            const auto collection = CreateModeCollection(
                cache, fixture.Registry, TLogoBlobID(541, 542, 1),
                keep ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);
            const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            const auto state = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT(state.IsColdInTier(keep ? ECacheTier::InMemory : ECacheTier::Regular));
            const ui64 bytes = cache.PayloadUsage();
            UNIT_ASSERT(cache.UpdateCurrentLimit(bytes));

            struct TObservation {
                ui32 Reclaims = 0;
                ui32 Notifications = 0;
            } observation;

            TTestTraits hooks{
                &observation,
                [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                    auto& observed = *static_cast<TObservation*>(context);
                    observed.Reclaims +=
                        point == ECacheHookPoint::AfterAdmissionReclaimStep;
                    observed.Notifications +=
                        point == ECacheHookPoint::ResourcesAvailable;
                },
            };
            TCacheHookGuard guard(cache, hooks);
            const ui64 generation = cache.AdmissionGeneration();
            const ui64 keepBytes = cache.InMemoryOwnedBytes();
            cache.ArmResourceWait();
            UNIT_ASSERT(!TCacheTestAccess::TryReserve(cache, 2 * bytes, 2));
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(cache, page.Index()).Raw(), state.Raw());
            UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), keepBytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(observation.Reclaims, 0);
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 0);
            cache.DisarmResourceWait();

            // A later limit increase makes the same reservation possible without evicting the page
            UNIT_ASSERT(cache.UpdateCurrentLimit(3 * bytes));
            UNIT_ASSERT(TCacheTestAccess::TryReserve(cache, 2 * bytes, 2));
            UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 3 * bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedBytes(), 2 * bytes);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReservedPages(), 2);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(cache, page.Index()).Raw(), state.Raw());
            TCacheTestAccess::ReleaseReservation(cache, 2 * bytes, 2);
        }
    }

    Y_UNIT_TEST(CurrentLimitRejectsReservationUntilHeldBufferIsReleased) {
        TFixture fixture;
        const auto collection = MakeCollectionCacheItem(541, 542);
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(held.size(), 4096);
        held.Drop();
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
    }

    Y_UNIT_TEST(ReservedPageMakeReadyTransfersReservation) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));

        const TCollectionCacheItem collection = MakeCollectionCacheItem(36, 37);
        TPageCacheItem cacheItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(0), EStickyState::None, cacheItem, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, cacheItem, MakePageData(cacheItem.Index())));

        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);

        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, cacheItem));
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }
    Y_UNIT_TEST(ReadyPageRejectsCompletionWithoutLeakingReference) {
        TFixture fixture;
        const auto collection = MakeCollectionCacheItem(36, 37);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsReady());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);

        UNIT_ASSERT(
            !TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);
        UNIT_ASSERT(!TCacheTestAccess::FailReadyPage(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 0);

        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
    }
    Y_UNIT_TEST(ReservationReclaimsCold) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(47, 48);
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        const ui64 bytes = fixture.Cache->PayloadUsage();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Cache->PayloadUsage()));

        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), fixture.Cache->CurrentLimit());

        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
    }
    Y_UNIT_TEST(CollectionStorageIsReportedOutsidePageReservations) {
        TFixture fixture;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Cache->StaticBytes()));
        const TCollectionLocation location{ .Id = TLogoBlobID(38, 39, 40) };
        TCollectionCacheItem inserted;
        TTestCacheCollectionRef hit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, location, inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(!hit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        auto value = MakeCollection(location.Id);
        const ui64 bytes = value->PageCollection()->GetMetadataMemoryUsage();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, inserted, std::move(value)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Collections(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->MetadataBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0, bytes));
    }
    Y_UNIT_TEST(FailedPageReadyRefundsReservation) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(41, 42);

        TPageCacheItem cacheItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(0), EStickyState::None, cacheItem, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), bytes);
        UNIT_ASSERT(TCacheTestAccess::FailReadyPage(*fixture.Cache, cacheItem));

        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->OverallUsage(), fixture.Cache->StaticBytes());
        const THandleState free = TCacheTestAccess::HandleState(*fixture.Cache, cacheItem.Index());
        UNIT_ASSERT(free.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(free.Version(), AdvanceItemVersion(cacheItem.Version()));
        UNIT_ASSERT(!TCacheTestAccess::FailReadyPage(*fixture.Cache, cacheItem));

        TTestCachePageRef missing;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, missing) == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(FailedStickyPageReadyRefundsOwnership) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const TLogoBlobID id(42, 43, 44);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        TPageCacheItem cacheItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(0), EStickyState::Sticky, cacheItem,
                hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT(TCacheTestAccess::FailReadyPage(*fixture.Cache, cacheItem));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
    }
    Y_UNIT_TEST(CurrentLimitUsesPolicyPath) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(30, 31);
        for (ui64 offset = 0; offset < 30; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
        }

        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        const ui64 currentLimit = 15 * pageBytes;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(currentLimit));
        UNIT_ASSERT(!fixture.Cache->RunMaintenance());

        ui32 steps = 0;
        while (steps < 10000 && fixture.Cache->PayloadUsage() > currentLimit) {
            fixture.Cache->EnforceCurrentLimit();
            ++steps;
        }
        UNIT_ASSERT_C(steps < 10000, "policy did not converge");
        UNIT_ASSERT_C(
            fixture.Cache->PayloadUsage() <= currentLimit,
            TStringBuilder()
                << "usage=" << fixture.Cache->PayloadUsage()
                << " limit=" << currentLimit
                << " steps=" << steps
                << " phase=" << static_cast<ui32>(TCacheTestAccess::HotResizePhase(*fixture.Cache))
                << " effectiveHot=" << TCacheTestAccess::EffectiveHotSlots(*fixture.Cache)
                << " coldBytes=" << fixture.Cache->ColdBytes());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HardLimit(), fixture.Capacity.Limit);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), fixture.Capacity.HandleCount());
    }
    Y_UNIT_TEST(CurrentLimitReclaimsToSoftLimit) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(45, 46);
        for (ui64 offset = 0; offset < 30; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
        }

        const ui64 currentLimit = fixture.Cache->PayloadUsage();
        const ui64 payloadLimit = currentLimit;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(currentLimit));
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->SoftLimit(), currentLimit - (payloadLimit * 3 + 19) / 20);

        ui32 steps = 0;
        while (steps < 10000 && fixture.Cache->RetainedBytes() > fixture.Cache->SoftLimit()) {
            fixture.Cache->EnforceCurrentLimit();
            ++steps;
        }
        UNIT_ASSERT_C(steps < 10000, "policy did not reach the soft limit");
        // Soft pressure limits active/protected bytes; passive Cold may remain within CurrentLimit.
        UNIT_ASSERT(fixture.Cache->RetainedBytes() <= fixture.Cache->SoftLimit());

        const ui64 usage = fixture.Cache->PayloadUsage();
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), usage);
    }
    Y_UNIT_TEST(CalculatedAndExplicitSoftLimitsUseSameRetentionWatermarks) {
        TFixture fixture;
        const auto checkWatermarks = [&] {
            const ui64 softLimit = fixture.Cache->SoftLimit();
            const auto [minimum, growth] = TCacheTestAccess::ColdByteWatermarks(*fixture.Cache);
            UNIT_ASSERT_VALUES_EQUAL(minimum, (softLimit + 4) / 5);
            UNIT_ASSERT_VALUES_EQUAL(growth, (softLimit * 3 + 9) / 10);
        };
        const ui64 calculated = fixture.Cache->SoftLimit();
        UNIT_ASSERT(calculated < fixture.Cache->CurrentLimit());
        checkWatermarks();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(calculated));
        checkWatermarks();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(Max<ui64>()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), calculated);
        checkWatermarks();
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Cache->CurrentLimit() - 4096));
        UNIT_ASSERT(fixture.Cache->SoftLimit() < calculated);
        checkWatermarks();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        checkWatermarks();
    }
    Y_UNIT_TEST(HotPolicyRejectsAnotherTiersPage) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(83, 84), 0);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        const auto before = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(before.IsHot());
        auto& policy = TCacheTestAccess::HotPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 64> slots{};
        TCacheTierRings rings;
        const TCacheTierView wrong{
            .Rings = &rings,
            .HotStorage = { slots.data(), sizeof(slots), slots.size() },
            .Id = ECacheTier::InMemory,
        };
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            policy.ProcessHot(spaceOp, wrong, EHotLevel::L0, page.CacheItem());
        });
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Raw(), before.Raw());
        for (const auto& slot : slots) {
            UNIT_ASSERT_VALUES_EQUAL(slot.load(), 0);
        }
    }

    Y_UNIT_TEST(HotCutDoesNotEvictAnotherTiersPage) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(83, 85), 0);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        const auto before = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(before.IsHot());
        auto& policy = TCacheTestAccess::HotPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 64> slots{};
        TCacheTierRings rings;
        std::atomic<ui64> limit = slots.size();
        const TCacheTierView wrong{
            .Rings = &rings,
            .HotStorage = { slots.data(), sizeof(slots), slots.size() },
            .EffectiveHotSlots = &limit,
            .Id = ECacheTier::InMemory,
        };

        struct TContext {
            std::atomic<ui64>& Limit;
            TCacheItem Page;
            bool Visited = false;
        } context{ limit, page.CacheItem() };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point == ECacheHookPoint::BeforeHotExchange
                    && item == ctx.Page)
                {
                    ctx.Visited = true;
                    ctx.Limit.store(HotLevelCount);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            UNIT_ASSERT(policy.PutHot(spaceOp, wrong, EHotLevel::L0, page.CacheItem()).IsNull());
        });
        UNIT_ASSERT(context.Visited);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Raw(), before.Raw());
        for (const auto& slot : slots) {
            UNIT_ASSERT_VALUES_EQUAL(slot.load(), 0);
        }
    }

    Y_UNIT_TEST(HotPolicyUsesTheSuppliedTierView) {
        TFixture fixture;
        auto& policy = TCacheTestAccess::HotPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 64> firstSlots{};
        std::array<std::atomic<ui64>, 32> secondSlots{};
        TCacheTierRings firstRings;
        TCacheTierRings secondRings;
        const TCacheTierView first{
            &firstRings,
            { firstSlots.data(), sizeof(firstSlots), firstSlots.size() },
            {},
        };
        const TCacheTierView second{
            &secondRings,
            { secondSlots.data(), sizeof(secondSlots), secondSlots.size() },
            {},
        };
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            ui32 index = 2;
            for (auto level : { EHotLevel::L0, EHotLevel::L1, EHotLevel::L2, EHotLevel::L3 }) {
                const auto a = TCacheItem::Make(1, index++);
                const auto b = TCacheItem::Make(1, index++);
                UNIT_ASSERT(policy.PutHot(spaceOp, first, level, a).IsNull());
                UNIT_ASSERT(policy.PutHot(spaceOp, second, level, b).IsNull());
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::RingSlots(first.MakeHotRing(level))[0].load(), a.Raw());
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::RingSlots(second.MakeHotRing(level))[0].load(), b.Raw());
            }
        });
    }

    Y_UNIT_TEST(ProductionHotMinimumFitsOneBoundedPass) {
        constexpr ui32 hotSlots = CachePolicyFor<TProdTraits>.MinHotSlots;
        UNIT_ASSERT(hotSlots >= 64 && hotSlots <= 1024);
        std::array<std::atomic<ui64>, hotSlots> slots{};
        TS5FifoRings rings;
        TSpaceView view;
        view.Tiers[ECacheTier::Regular] = {
            .Rings = &rings.Tier(ECacheTier::Regular),
            .HotStorage = { slots.data(), sizeof(slots), hotSlots },
        };
        for (ui32 level = 0; level < 4; ++level) {
            const auto hot = view.MakeHotRing(static_cast<EHotLevel>(level));
            UNIT_ASSERT(hot.Capacity() > 0);
            UNIT_ASSERT(hot.Capacity() <= CacheTransitionWorkBatch / 4);
            TCacheTestAccess::RingSlots(hot)[hot.Capacity() - 1].store(
                level + 1, std::memory_order_relaxed);
            ui32 found = 0;
            const ui64 attempts = Min<ui64>(hot.Capacity(), CacheTransitionWorkBatch / 4);
            for (ui64 attempt = 0; attempt < attempts; ++attempt) {
                if (const ui64 item = hot.Pop()) {
                    UNIT_ASSERT_VALUES_EQUAL(item, level + 1);
                    ++found;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(found, 1);
        }
    }

    Y_UNIT_TEST(PairedColdTargetCountsReadyAndAdmittedPendingPages) {
        TFixture fixture(8);
        constexpr ui32 size = 128;
        constexpr ui64 bytes = size + NActors::TSharedData::OverheadSize;
        constexpr ui64 limit = 16 * bytes;
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, limit));
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 58),
            ECacheMode::TryKeepInMemory);
        TVector<TTestCachePageRequest> requests;
        for (ui32 offset = 0; offset < 4; ++offset) {
            requests.emplace_back(
                MakePageLocation(offset, size), MakeIntrusive<TPageFetchWaiter>());
        }
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        TVector<TInMemoryReservation> speculative;
        for (ui32 index = 0; index < 3; ++index) {
            auto candidate = TCacheTestAccess::ReserveInMemoryCandidate(*fixture.Cache, bytes);
            UNIT_ASSERT(candidate);
            speculative.push_back(std::move(candidate));
        }
        const auto first = requests.front().Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(requests.front().Fetch(), MakePageData(first.Index(), size)));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, limit));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            const auto& tiers = op.View().Tiers;
            UNIT_ASSERT_VALUES_EQUAL(tiers[ECacheTier::InMemory].ColdStorage.SlotCount, 4);
            UNIT_ASSERT_VALUES_EQUAL(
                tiers[ECacheTier::Regular].ColdStorage.SlotCount
                    + tiers[ECacheTier::InMemory].ColdStorage.SlotCount,
                fixture.Capacity.HandleCount());
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 7);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), 3 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), limit);
        speculative.clear();
        for (ui32 index = 1; index < requests.size(); ++index) {
            const auto page = requests[index].Fetch().CacheItem();
            UNIT_ASSERT(MakeFetchReady(requests[index].Fetch(), MakePageData(page.Index(), size)));
        }
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, limit));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 4);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), limit);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->TargetHandleCount(), fixture.Capacity.HandleCount());
        for (ui32 offset = 0; offset < requests.size(); ++offset) {
            TTestCachePageRef page;
            UNIT_ASSERT(fixture.Cache->Find(collection, offset, page) == ECacheResultStatus::Hit);
            UNIT_ASSERT_VALUES_EQUAL(page.size(), size);
        }
    }

    Y_UNIT_TEST(PairedActiveHotMinimaShareTheExistingBudget) {
        constexpr auto production = CachePolicyFor<TProdTraits>.HotMinimums(true);
        static_assert(
            production[ECacheTier::Regular] == 64 && production[ECacheTier::InMemory] == 64);
        TFixture fixture(8);
        const ui64 handles = fixture.Cache->TargetHandleCount();
        const ui64 slots = fixture.Capacity.HotSlotCount();
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 1));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            const auto& tiers = op.View().Tiers;
            UNIT_ASSERT_VALUES_EQUAL(
                tiers[ECacheTier::Regular].HotStorage.SlotCount
                    + tiers[ECacheTier::InMemory].HotStorage.SlotCount,
                slots);
            UNIT_ASSERT(tiers[ECacheTier::InMemory].HotStorage.SlotCount >= 7);
        });
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), 8);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            UNIT_ASSERT_VALUES_EQUAL(
                op.View().Tiers[ECacheTier::InMemory].EffectiveHotSlotCount(), 7);
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->TargetHandleCount(), handles);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);

        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 0));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), 15);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            UNIT_ASSERT_VALUES_EQUAL(
                op.View().Tiers[ECacheTier::InMemory].HotStorage.SlotCount, HotLevelCount);
        });
    }

    Y_UNIT_TEST(PairedPendingInMemoryCreditRetainsTheActiveHotMinimum) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 2 * bytes));
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(195, 196, 57),
            ECacheMode::TryKeepInMemory);
        TTestCachePageRequest request(MakePageLocation(0), MakeIntrusive<TPageFetchWaiter>());
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, { &request, 1 }));
        UNIT_ASSERT(request.Status() == ECacheResultStatus::Inserted);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 1);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 0));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            UNIT_ASSERT(op.View().Tiers[ECacheTier::InMemory].HotStorage.SlotCount >= 7);
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryPendingBytes(), bytes);
        UNIT_ASSERT(FailFetch(request.Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedPages(), 0);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 0));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            UNIT_ASSERT_VALUES_EQUAL(
                op.View().Tiers[ECacheTier::InMemory].HotStorage.SlotCount, HotLevelCount);
        });
    }

    Y_UNIT_TEST(PairedActivationDuringCapacityShrinkKeepsTheIntermediateMonotone) {
        TFixture fixture(9);
        TCacheCapacityConfig smaller;
        UNIT_ASSERT(TryCalculateCacheFootprint(8, 4096, 0, 8, smaller));
        const auto before = fixture.Space->CurrentConfiguration().Tiers;
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 0));
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(1));
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(smaller.Limit));
        UNIT_ASSERT(fixture.Cache->UpdateHardLimit(smaller.Limit));
        const auto& transition = TCacheTestAccess::CapacityTransition(*fixture.Cache);
        UNIT_ASSERT(transition.Phase() != ETransitionPhase::Idle);
        const auto& intermediate = transition.TargetConfiguration().Tiers;
        UNIT_ASSERT(
            intermediate[ECacheTier::Regular].HotSlots <= before[ECacheTier::Regular].HotSlots);
        UNIT_ASSERT(
            intermediate[ECacheTier::InMemory].HotSlots <= before[ECacheTier::InMemory].HotSlots);
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 1));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleCount(*fixture.Cache), smaller.HandleCount());
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            UNIT_ASSERT(op.View().Tiers[ECacheTier::InMemory].HotStorage.SlotCount >= 7);
        });
    }

    Y_UNIT_TEST(HotMinimumIsAbsoluteAcrossBudgetsAndStickyUsage) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto ordinary = MakeCollectionCacheItem(531, 532);
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(ordinary, 0));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(100 * bytes));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::MinimumHotSlots(*fixture.Cache), 15);
        const TLogoBlobID id(95, 96, 121);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        for (ui32 offset = 0; offset < 20; ++offset) {
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        }
        for (ui64 limit : { ui64{ 0 }, bytes, 100 * bytes, fixture.Cache->CurrentLimit() }) {
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(limit));
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::MinimumHotSlots(*fixture.Cache), 15);
        }
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), 15);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            for (ui32 level = 0; level < 4; ++level) {
                UNIT_ASSERT(
                    spaceOp.MakeHotRing(static_cast<EHotLevel>(level)).Capacity()
                    <= CacheTransitionWorkBatch / 4);
            }
        });
    }
    Y_UNIT_TEST(InFlightPressureKeepsAbsoluteHotMinimumAndRecoveryCanGrow) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(MakeCollectionCacheItem(537, 538), 0));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(100 * bytes));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), 15);

        const ui64 reservation = fixture.Cache->CurrentLimit() - fixture.Cache->PayloadUsage();
        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, reservation));
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            for (ui32 pass = 0; pass < 200; ++pass) {
                TCacheTestAccess::EnforceWithOperation(*fixture.Cache, spaceOp, bytes + 1, false);
            }
        });
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), 15);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, reservation);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) > 15);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::MinimumHotSlots(*fixture.Cache), 15);
    }
    Y_UNIT_TEST(BoundedHotAgingVisitsEveryLevelOfLargeRings) {
        TFixture fixture(10);
        const auto collection = MakeCollectionCacheItem(535, 536);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        for (ui32 touch = 0; touch < 3; ++touch) {
            TTestCachePageRef ref;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, ref) == ECacheResultStatus::Hit);
        }
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            UNIT_ASSERT(spaceOp.MakeHotRing(EHotLevel::L0).Capacity() > CacheTransitionWorkBatch);
        });
        for (ui32 pass = 0; pass < 200 && fixture.Cache->HotPages() != 0; ++pass) {
            TCacheTestAccess::ProcessHotAtMinimum(*fixture.Cache);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
    }
    Y_UNIT_TEST(StickyBytesAreExcludedFromHotColdAndInMemoryBudgets) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(20 * bytes));
        const TLogoBlobID id(95, 96, 120);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const ui64 metadata = fixture.Cache->MetadataBytes();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(20 * bytes + metadata));
        for (ui32 offset = 0; offset < 4; ++offset) {
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), 4 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->EvictableByteBudget(), 16 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 16 * bytes);
        fixture.Cache->EnforceCurrentLimit();
        const auto [minimum, growth] = TCacheTestAccess::ColdByteWatermarks(*fixture.Cache);
        UNIT_ASSERT_VALUES_EQUAL(minimum, (16 * bytes + 4) / 5);
        UNIT_ASSERT_VALUES_EQUAL(growth, (16 * bytes * 3 + 9) / 10);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(3 * bytes + metadata));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->EvictableByteBudget(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 0);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(20 * bytes + metadata));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->EvictableByteBudget(), 20 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 20 * bytes);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->EvictableByteBudget(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 0);
    }

    Y_UNIT_TEST(InMemoryCanUseTheFullEvictableBudget) {
        TFixture fixture(8);
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(95, 96, 121), ECacheMode::TryKeepInMemory);
        constexpr ui64 budget = 2 * (4096 + NActors::TSharedData::OverheadSize);
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(budget + cache.MetadataBytes()));
        UNIT_ASSERT_VALUES_EQUAL(cache.EvictableByteBudget(), budget);
        UNIT_ASSERT(ConfigureInMemory(cache, budget));
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryLimit(), budget);
        TCacheTestAccess::WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            const auto& view = spaceOp.View();
            UNIT_ASSERT_VALUES_EQUAL(view.Tiers[ECacheTier::Regular].ColdStorage.SlotCount, 1);
            UNIT_ASSERT_VALUES_EQUAL(
                view.Tiers[ECacheTier::InMemory].ColdStorage.SlotCount, view.HandleCount - 1);
        });
        for (ui32 offset = 0; offset < 2; ++offset) {
            const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, offset));
            const auto state = TCacheTestAccess::HandleState(cache, page.Index());
            UNIT_ASSERT(state.IsHotInTier(ECacheTier::InMemory) || state.IsInMemoryCold());
        }
        UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), budget);
    }

    Y_UNIT_TEST(SoftLimitOverrideReclaimsAndSurvivesCurrentLimitChange) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(46, 47);
        for (ui64 offset = 0; offset < 30; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
        }

        const ui64 currentLimit = fixture.Cache->CurrentLimit();
        const ui64 defaultSoftLimit = fixture.Cache->SoftLimit();
        const ui64 softLimit = 15 * (4096 + NActors::TSharedData::OverheadSize);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), currentLimit);
        fixture.Cache->UpdateSoftLimitOverride(Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), defaultSoftLimit);
        fixture.Cache->UpdateSoftLimitOverride(softLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->CurrentLimit(), currentLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), softLimit);

        for (ui32 step = 0; step < 10000 && fixture.Cache->RetainedBytes() > softLimit; ++step) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_LE(fixture.Cache->RetainedBytes(), softLimit);

        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(softLimit - 1));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), softLimit - 1);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(currentLimit));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), softLimit);
        fixture.Cache->UpdateSoftLimitOverride(Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), defaultSoftLimit);
        fixture.Cache->UpdateSoftLimitOverride(Max<ui64>() - 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), currentLimit);
        fixture.Cache->UpdateSoftLimitOverride(Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->SoftLimit(), defaultSoftLimit);
    }
    Y_UNIT_TEST(CurrentPressureWithInFlightBytesReclaimsHotBelowSoftLimit) {
        for (bool atMinimum : { false, true }) {
            TFixture fixture;
            const TLogoBlobID id(95, 96, 119);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            if (atMinimum) {
                TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
            }
            const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
            // A frequent page at minimum Hot must age normally before reclamation.
            if (atMinimum) {
                for (ui32 touch = 0; touch < 2; ++touch) {
                    TTestCachePageRef ref;
                    UNIT_ASSERT(fixture.Cache->Find(collection, 0, ref) == ECacheResultStatus::Hit);
                }
            }
            const ui64 current = fixture.Cache->CurrentLimit();
            UNIT_ASSERT(fixture.Cache->SoftLimit() > 2 * bytes);
            UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, current - bytes));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), current);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), bytes);
            UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
            const ui64 usage = fixture.Cache->PayloadUsage();
            TCacheTestAccess::ReleaseReservation(*fixture.Cache, fixture.Cache->ReservedBytes());
            UNIT_ASSERT_LE(usage, current);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
            if (atMinimum) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::EffectiveHotSlots(*fixture.Cache),
                    TCacheTestAccess::MinimumHotSlots(*fixture.Cache));
            } else {
                UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < hotSlots);
            }
        }
    }
    Y_UNIT_TEST(StickyWithdrawalDuringCompletionUsesLiveRegularAdmission) {
        for (auto point : {
            ECacheHookPoint::BeforePageReadyState,
            ECacheHookPoint::BeforeReadyStatePublication,
        })
        {
            TFixture fixture;
            const TLogoBlobID id(95, 96, 120);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
            TTestCachePageRef held;
            auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
            TVector<TTestCachePageRequest> requests;
            requests.emplace_back(MakePageLocation(0), waiter);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
            const auto page = requests.front().Fetch().CacheItem();
            TCacheGate gate;
            gate.Slots[0].Arm(point, page.CacheItem());
            TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
            auto cache = fixture.Cache;
            bool ready = false;
            TGateThread writer(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                ready = MakeFetchReady(requests.front().Fetch(), MakePageData(page.Index()));
            });
            gate.Slots[0].Wait();
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            gate.Slots[0].Release();
            writer.Join();
            UNIT_ASSERT(ready && waiter->Ready());
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
            UNIT_ASSERT(!held.IsSticky());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
            held.Drop();
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        }
    }
    Y_UNIT_TEST(PageReferenceStickyQueryTracksWithdrawalAndPromotion) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 121);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        // Private single-page helpers admit explicitly ordinary pages; promote the held page first.
        UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        UNIT_ASSERT(held.IsSticky());
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT(!held.IsSticky());
        UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        UNIT_ASSERT(held.IsSticky());
    }

    struct TColdPoolFixture : TFixture {
        static constexpr ui64 PageBytes = 4096 + NActors::TSharedData::OverheadSize;
        TCollectionCacheItem Regular;
        TVector<TPageCacheItem> Fillers;

        TColdPoolFixture()
            : TFixture(8)
        {
            UNIT_ASSERT(Cache->UpdateCurrentLimit(100 * PageBytes));
            const TLogoBlobID keepId(95, 96, 123);
            const auto keep = AllocateCollection(*Cache, TCacheKey::Collection(keepId));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(*Cache, Registry, keep, MakeCollection(keepId)));
            UNIT_ASSERT(Cache->SetCollectionPagesCacheMode(keep, ECacheMode::Regular));
            for (ui32 offset = 0; offset < 20; ++offset) {
                Fillers.push_back(InsertReadyPage(*Cache, TCacheKey::Page(keep, offset)));
            }
            const TLogoBlobID regularId(95, 96, 124);
            Regular = AllocateCollection(*Cache, TCacheKey::Collection(regularId));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(*Cache, Registry, Regular, MakeCollection(regularId)));
            UNIT_ASSERT(Cache->SetCollectionPagesCacheMode(Regular, ECacheMode::Regular));
            // Warm under a roomy limit, then isolate the page budget from descriptor storage
            SetPageBudget(20 * PageBytes);
            UNIT_ASSERT_VALUES_EQUAL(Cache->RetainedBytes(), 20 * PageBytes);
        }

        void SetPageBudget(ui64 bytes) {
            UNIT_ASSERT(Cache->UpdateSoftLimitOverride(bytes + Cache->MetadataBytes()));
            UNIT_ASSERT_VALUES_EQUAL(Cache->RetentionLimit(), bytes);
        }

        TTestCachePageRef Fetch(ui32 offset) {
            TTestCachePageRef held;
            auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*Cache, held);
            TVector<TTestCachePageRequest> requests;
            requests.emplace_back(MakePageLocation(offset), waiter);
            UNIT_ASSERT(Cache->FindOrInsertBatch(Regular, requests));
            UNIT_ASSERT(requests.front().Status() == ECacheResultStatus::Inserted);
            const auto page = requests.front().Fetch().CacheItem();
            UNIT_ASSERT(MakeFetchReady(requests.front().Fetch(), MakePageData(page.Index())));
            UNIT_ASSERT(waiter->Ready());
            UNIT_ASSERT(TCacheTestAccess::HandleState(*Cache, page.Index()).IsCold());
            return held;
        }
    };

    Y_UNIT_TEST(ColdBuffersRemainOutsideSoftAfterFinalRelease) {
        TColdPoolFixture fixture;
        auto page = fixture.Fetch(0);
        const auto item = page.CacheItem();
        page.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 20 * fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 21 * fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 1);
        TTestCachePageRef hit;
        UNIT_ASSERT(fixture.Cache->Find(fixture.Regular, 0, hit) == ECacheResultStatus::Hit);
        UNIT_ASSERT(hit.CacheItem() == item);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, item.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 20 * fixture.PageBytes);
    }

    Y_UNIT_TEST(ColdPolicyRejectsAnotherTiersPage) {
        TColdPoolFixture fixture;
        auto held = fixture.Fetch(0);
        const auto page = held.CacheItem();
        held.Drop();
        const auto ticket = MakeColdItem(*fixture.Cache, page.Index());
        auto& policy = TCacheTestAccess::ColdPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 4> slots{};
        TCacheTierRings rings;
        const TCacheTierView wrong{
            .Rings = &rings,
            .ColdStorage = { slots.data(), sizeof(slots), slots.size() },
            .Id = ECacheTier::InMemory,
        };
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            policy.PublishCold(spaceOp, wrong, page.CacheItem());
            policy.RouteCold(spaceOp, wrong, ticket);
            UNIT_ASSERT_VALUES_EQUAL(rings.ColdEntries(), 0);
            UNIT_ASSERT(!TCacheTestAccess::BindOperation(*fixture.Cache, spaceOp)
                             .Eviction()
                             .EraseCold(ticket, ECacheTier::InMemory));
            rings.AddColdEntry();
            slots[0].store(ticket.Raw());
            UNIT_ASSERT(!policy.Reclaim(spaceOp, wrong));
            UNIT_ASSERT_VALUES_EQUAL(rings.ColdEntries(), 0);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        });
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
    }

    Y_UNIT_TEST(ColdPolicyUsesIndependentQueueOwnersAndDrainsStaleWords) {
        TColdPoolFixture fixture;
        auto held = fixture.Fetch(0);
        const auto page = held.CacheItem();
        held.Drop();
        const auto ticket = TColdCacheItem::Make(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), page.Index());
        auto& policy = TCacheTestAccess::ColdPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 4> firstSlots{};
        std::array<std::atomic<ui64>, 8> secondSlots{};
        TCacheTierRings firstRings;
        TCacheTierRings secondRings;
        const TCacheTierView first{
            &firstRings,
            {},
            { firstSlots.data(), sizeof(firstSlots), firstSlots.size() },
        };
        const TCacheTierView second{
            &secondRings,
            {},
            { secondSlots.data(), sizeof(secondSlots), secondSlots.size() },
        };
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            policy.RouteCold(spaceOp, first, ticket);
            UNIT_ASSERT_VALUES_EQUAL(firstRings.ColdEntries(), 1);
            UNIT_ASSERT_VALUES_EQUAL(secondRings.ColdEntries(), 0);
            policy.RouteCold(spaceOp, second, ticket);
            UNIT_ASSERT_VALUES_EQUAL(secondRings.ColdEntries(), 1);
            UNIT_ASSERT(policy.Reclaim(spaceOp, first));
            UNIT_ASSERT_VALUES_EQUAL(firstRings.ColdEntries(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
            UNIT_ASSERT(!policy.Reclaim(spaceOp, second));
            UNIT_ASSERT_VALUES_EQUAL(secondRings.ColdEntries(), 0);
        });
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 20 * fixture.PageBytes);
    }

    Y_UNIT_TEST(ColdFifoEvictsOldestOnOverflowAndReclaimsInOrder) {
        TColdPoolFixture fixture;
        auto& cache = *fixture.Cache;
        std::array<std::atomic<ui64>, 5> slots{};
        std::array<TColdCacheItem, 6> tickets;
        TCacheTierRings rings;
        const TCacheTierView tier{ &rings, {}, { slots.data(), sizeof(slots), slots.size() } };
        auto& policy = TCacheTestAccess::ColdPolicy(cache);
        const auto isEmpty = [](const std::atomic<ui64>& slot) {
            return slot.load(std::memory_order_relaxed) == 0;
        };

        for (ui32 offset = 0; offset < tickets.size(); ++offset) {
            auto held = fixture.Fetch(offset);
            const ui32 index = held.CacheItem().Index();
            tickets[offset] = MakeColdItem(cache, index);
            TCacheTestAccess::WithHandle(cache, index, [](THandle& handle) {
                handle.ColdVersion.fetch_or(ColdTicketOwnedMask);
            });
            held.Drop();
            TCacheTestAccess::WithSpace(cache, [&](TSpaceOperation& spaceOp) {
                policy.RouteCold(spaceOp, tier, tickets[offset]);
            });
            const ui64 occupied = Min<ui64>(offset + 1, slots.size());
            UNIT_ASSERT_VALUES_EQUAL(rings.ColdEntries(), occupied);
            UNIT_ASSERT_VALUES_EQUAL(CountIf(slots, isEmpty), slots.size() - occupied);
        }

        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, tickets.front().Index()).IsFree());
        TCacheTestAccess::WithSpace(cache, [&](TSpaceOperation& spaceOp) {
            for (ui32 index = 1; index < tickets.size(); ++index) {
                UNIT_ASSERT(!TCacheTestAccess::HandleState(cache, tickets[index].Index()).IsFree());
                UNIT_ASSERT(policy.Reclaim(spaceOp, tier));
                UNIT_ASSERT(TCacheTestAccess::HandleState(cache, tickets[index].Index()).IsFree());
                UNIT_ASSERT_VALUES_EQUAL(CountIf(slots, isEmpty), index);
            }
            UNIT_ASSERT_VALUES_EQUAL(rings.ColdEntries(), 0);
            UNIT_ASSERT(!policy.Reclaim(spaceOp, tier));
        });
    }

    Y_UNIT_TEST(ColdRoutingDoesNotRefreshAStaleMembership) {
        TColdPoolFixture fixture;
        auto held = fixture.Fetch(0);
        const auto page = held.CacheItem();
        const auto oldTicket = TColdCacheItem::Make(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()), page.Index());
        held.Drop();
        TTestCachePageRef reader;
        UNIT_ASSERT(fixture.Cache->Find(fixture.Regular, 0, reader) == ECacheResultStatus::Hit);
        reader.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index()) != oldTicket.ColdVersion());
        auto& policy = TCacheTestAccess::ColdPolicy(*fixture.Cache);
        std::array<std::atomic<ui64>, 4> slots{};
        TCacheTierRings rings;
        const TCacheTierView tier{ &rings, {}, { slots.data(), sizeof(slots), slots.size() } };
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            policy.RouteCold(spaceOp, tier, oldTicket);
            UNIT_ASSERT_VALUES_EQUAL(rings.ColdEntries(), 0);
            UNIT_ASSERT(!policy.Reclaim(spaceOp, tier));
        });
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
    }

    Y_UNIT_TEST(ColdEraseRetryRejectsAReusedHandleIdentity) {
        TFixture fixture(5, 2);
        auto& cache = *fixture.Cache;
        const auto collection = MakeCollectionCacheItem(541, 542);
        const auto oldPage = InsertReadyPage(cache, TCacheKey::Page(collection, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, oldPage));
        const auto oldTicket = MakeColdItem(cache, oldPage.Index());
        TVector<TCollectionCacheItem> candidates;
        Y_DEFER {
            for (auto candidate : candidates) {
                TCacheTestAccess::DiscardCandidate(cache, candidate);
            }
        };
        while (AvailableFreeHandles(cache)) {
            const auto candidate = AllocateCollection(
                cache, TCacheKey::Collection(TLogoBlobID(243, 244, candidates.size() + 1)));
            UNIT_ASSERT(candidate);
            candidates.push_back(candidate);
        }

        struct TContext {
            TTestCache& Cache;
            TColdCacheItem Ticket;
            TCacheKey NewKey;
            TPageCacheItem Replacement{};
            bool Reused = false;
        } context{ cache, oldTicket, TCacheKey::Page(collection, 1) };

        TTestTraits hooks{
            &context,
            [](void* ptr, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& ctx = *static_cast<TContext*>(ptr);
                if (point != ECacheHookPoint::BeforeColdEraseClaim
                    || item.Index() != ctx.Ticket.Index()
                    || ctx.Reused)
                {
                    return;
                }
                ctx.Reused = true;
                Y_ABORT_UNLESS(TCacheTestAccess::EraseCold(ctx.Cache, ctx.Ticket));
                ctx.Replacement = InsertReadyPage(ctx.Cache, ctx.NewKey);
                Y_ABORT_UNLESS(ctx.Replacement.Index() == ctx.Ticket.Index());
                Y_ABORT_UNLESS(
                    TCacheTestAccess::EvictFromHot(ctx.Cache, ctx.Replacement));
            },
        };
        TCacheHookGuard guard(cache, hooks);
        UNIT_ASSERT(!TCacheTestAccess::EraseCold(cache, oldTicket));
        UNIT_ASSERT(context.Reused);
        UNIT_ASSERT_VALUES_EQUAL(context.Replacement.Index(), oldPage.Index());
        UNIT_ASSERT(context.Replacement.Version() != oldPage.Version());
        UNIT_ASSERT(
            MakeColdItem(cache, context.Replacement.Index()).ColdVersion()
            != oldTicket.ColdVersion());
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, context.Replacement.Index()).IsCold());
        auto found = FindPage(cache, context.NewKey);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.Ref.CacheItem() == context.Replacement);
    }

    Y_UNIT_TEST(ColdPublicationRejectsAReusedHandleIdentity) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 126);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        const auto key = TCacheKey::Page(collection, 0);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        auto held = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(held.Ref);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        auto fillers = HoldReviewFillers(fixture, 63, key.Hash() & 63);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(1));
        held.Ref.Drop();
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        const auto replacement = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), page.Index());
        UNIT_ASSERT(replacement.Version() != page.Version());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, replacement.Index()).IsCold());
        const ui64 entries = fixture.Cache->ColdRingEntries();
        const ui32 membership = TCacheTestAccess::ColdVersion(*fixture.Cache, replacement.Index());
        auto& policy = TCacheTestAccess::ColdPolicy(*fixture.Cache);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& spaceOp) {
            policy.PublishCold(
                spaceOp, spaceOp.View().Tiers[ECacheTier::Regular], page.CacheItem());
        });
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), entries);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*fixture.Cache, replacement.Index()), membership);
    }

    Y_UNIT_TEST(InMemoryColdPhysicalOccupancyIncludesStaleWords) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 127);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * TColdPoolFixture::PageBytes));
        const auto key = TCacheKey::Page(collection, 0);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 1);
        auto held = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(
            held.Ref && TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), TColdPoolFixture::PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 1);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](TSpaceOperation& op) {
            TCacheTestAccess::ReclaimInMemoryCold(*fixture.Cache, op);
        });
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
    }

    Y_UNIT_TEST(LastColdReleasePublishesAfterRefcountABA) {
        TColdPoolFixture fixture;
        auto held = fixture.Fetch(0);
        const auto page = held.CacheItem();
        const auto before = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        const ui32 coldVersion = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
        UNIT_ASSERT(before.IsCold() && before.Refs() == 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeLastColdRefRelease, page.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        TGateThread releaser(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            held.Drop();
        });
        gate.Slots[0].Wait();
        TTestCachePageRef other;
        UNIT_ASSERT(cache->Find(fixture.Regular, 0, other) == ECacheResultStatus::Hit);
        const auto acquired = TCacheTestAccess::HandleState(*cache, page.Index());
        UNIT_ASSERT(acquired.IsCold() && acquired.Refs() == 2);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*cache, page.Index()), AdvanceColdVersion(coldVersion));
        other.Drop();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*cache, page.Index()).Raw(), before.Raw());
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 0);
        gate.Slots[0].Release();
        releaser.Join();
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdReclaimableItems(), 1);
        UNIT_ASSERT(cache->ReclaimCold());
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdRingEntries(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->RetainedBytes(), 20 * fixture.PageBytes);
        UNIT_ASSERT(cache->Find(fixture.Regular, 0, other) == ECacheResultStatus::Miss);
    }

    Y_UNIT_TEST(CurrentPressureReclaimsOrdinaryColdBeforeProtectedInMemory) {
        TColdPoolFixture fixture;
        auto first = fixture.Fetch(0);
        const auto firstItem = first.CacheItem();
        first.Drop();
        auto second = fixture.Fetch(1);
        second.Drop();
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(21 * fixture.PageBytes));
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, firstItem.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 21 * fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 20 * fixture.PageBytes);
        for (auto keep : fixture.Fillers) {
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, keep.Index()).IsReady());
        }
    }

    Y_UNIT_TEST(ColdPromotionClaimsSoftBudgetWhenRoomAppears) {
        TColdPoolFixture fixture;
        auto page = fixture.Fetch(0);
        const auto item = page.CacheItem();
        page.Drop();
        fixture.SetPageBudget(21 * fixture.PageBytes);
        TTestCachePageRef hit;
        UNIT_ASSERT(fixture.Cache->Find(fixture.Regular, 0, hit) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, item.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 21 * fixture.PageBytes);
    }

    Y_UNIT_TEST(SoftPressureDemotesHotWithoutFreeingItsBuffer) {
        TColdPoolFixture fixture;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, fixture.Fillers.front()));
        fixture.SetPageBudget(19 * fixture.PageBytes);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT_LE(fixture.Cache->RetainedBytes(), 19 * fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 20 * fixture.PageBytes);
        for (auto keep : fixture.Fillers) {
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, keep.Index()).IsReady());
        }
    }

    Y_UNIT_TEST(SoftPressurePreservesHeldColdUntilRelease) {
        TColdPoolFixture fixture;
        const auto page = fixture.Fillers.front();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        auto held = TCacheTestAccess::AcquireStructural(*fixture.Cache, page.CacheItem());
        UNIT_ASSERT(held);
        fixture.SetPageBudget(19 * fixture.PageBytes);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        held.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 19 * fixture.PageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 20 * fixture.PageBytes);
    }

    Y_UNIT_TEST(ColdFreeByteBalanceSubtractsInFlightCommitment) {
        TFixture fixture(8);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(200 * bytes));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(100 * bytes));
        const auto collection = MakeCollectionCacheItem(539, 540);
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(
            TCacheTestAccess::TryReserve(
                *fixture.Cache, fixture.Cache->CurrentLimit() - fixture.Cache->PayloadUsage()));
        UNIT_ASSERT(fixture.Cache->RetainedBytes() < fixture.Cache->SoftLimit());
        const ui64 before = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < before);
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, fixture.Cache->ReservedBytes());
    }

    Y_UNIT_TEST(ColdOutsideSoftRegularPagesShareFetchAndLiveUntilLastReference) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const TLogoBlobID id(95, 96, 113);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        TTestCachePageRef first;
        TTestCachePageRef second;
        auto firstWaiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, first);
        auto secondWaiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, second);
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(MakePageLocation(0), firstWaiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        const auto page = requests.front().Fetch().CacheItem();
        TTestCachePageRef hit;
        TVector<TTestCachePageRequest> duplicate;
        duplicate.emplace_back(MakePageLocation(0), secondWaiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, duplicate));
        UNIT_ASSERT(duplicate.front().Status() == ECacheResultStatus::Pending);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), bytes);
        UNIT_ASSERT(MakeFetchReady(requests.front().Fetch(), MakePageData(page.Index())));
        UNIT_ASSERT(firstWaiter->Ready() && secondWaiter->Ready());
        UNIT_ASSERT(first.CacheItem() == second.CacheItem());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), 0);
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, hit) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        first.Drop();
        second.Drop();
        UNIT_ASSERT_VALUES_EQUAL(hit.size(), 4096);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        hit.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, hit) == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(ColdOutsideSoftLastReleaseCannotResurrectTheOldPage) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 117);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        TTestCachePageRef held;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(MakePageLocation(0), waiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        const auto oldPage = requests.front().Fetch().CacheItem();
        UNIT_ASSERT(MakeFetchReady(requests.front().Fetch(), MakePageData(oldPage.Index())));
        UNIT_ASSERT(waiter->Ready());
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterTombstoneOwnerClaim, oldPage.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        TGateThread releaser(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            held.Drop();
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, oldPage.Index()).IsTombstone());
        TTestCachePageRef hit;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, hit) == ECacheResultStatus::Miss);
        TTestCachePageRef replacement;
        auto nextWaiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, replacement);
        TVector<TTestCachePageRequest> next;
        next.emplace_back(MakePageLocation(0), nextWaiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, next));
        UNIT_ASSERT(next.front().Status() == ECacheResultStatus::Inserted);
        const auto nextPage = next.front().Fetch().CacheItem();
        UNIT_ASSERT(nextPage != oldPage);
        gate.Slots[0].Release();
        releaser.Join();
        UNIT_ASSERT(MakeFetchReady(next.front().Fetch(), MakePageData(nextPage.Index())));
        UNIT_ASSERT(nextWaiter->Ready());
        replacement.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
    }
    Y_UNIT_TEST(ColdOutsideSoftRegularDataDoesNotCreateSoftPressureOnInMemory) {
        TFixture fixture;
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        const TLogoBlobID keepId(95, 96, 114);
        const auto keep = AllocateCollection(*fixture.Cache, TCacheKey::Collection(keepId));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, keep, MakeCollection(keepId)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(keep, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 2 * bytes));
        const auto kept = InsertReadyPage(*fixture.Cache, TCacheKey::Page(keep, 0));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, kept));
        const TLogoBlobID regularId(95, 96, 115);
        const auto regular = AllocateCollection(*fixture.Cache, TCacheKey::Collection(regularId));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, regular, MakeCollection(regularId)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(regular, ECacheMode::Regular));
        for (ui32 offset = 1; offset <= 10; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, offset));
        }
        UNIT_ASSERT(
            fixture.Cache->UpdateSoftLimitOverride(10 * bytes + fixture.Cache->MetadataBytes()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetentionLimit(), 10 * bytes);
        TTestCachePageRef ref;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, ref);
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(MakePageLocation(0), waiter);
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(regular, requests));
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, kept.Index()).IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 10 * bytes);
        UNIT_ASSERT(MakeFetchReady(
            requests.front().Fetch(), MakePageData(requests.front().Fetch().CacheItem().Index())));
        UNIT_ASSERT(waiter->Ready());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 10 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 12 * bytes);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, kept.Index()).IsInMemoryCold());
        ref.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 12 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 10 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableBytes(), 2 * bytes);
    }
    Y_UNIT_TEST(ColdOutsideSoftPagePromotesAfterCollectionBecomesInMemoryOrSticky) {
        for (ECacheMode mode : { ECacheMode::TryKeepInMemory, ECacheMode::Sticky }) {
            TFixture fixture;
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            const TLogoBlobID id(95, 96, 116);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
            TTestCachePageRef held;
            auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
            TVector<TTestCachePageRequest> requests;
            requests.emplace_back(MakePageLocation(0), waiter);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
            const auto page = requests.front().Fetch().CacheItem();
            UNIT_ASSERT(MakeFetchReady(requests.front().Fetch(), MakePageData(page.Index())));
            UNIT_ASSERT(waiter->Ready());
            if (mode == ECacheMode::TryKeepInMemory) {
                UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(10 * bytes));
                UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, bytes));
            }
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, mode));
            TVector<TTestCachePageRequest> hits;
            hits.emplace_back(MakePageLocation(0), waiter);
            UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, hits));
            UNIT_ASSERT(hits.front().Status() == ECacheResultStatus::Hit);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), bytes);
            if (mode == ECacheMode::Sticky) {
                UNIT_ASSERT(hits.front().Page().IsSticky());
            } else {
                UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
            }
        }
    }
    Y_UNIT_TEST(HotAtMinimumRetainsFrequencyAging) {
        TFixture fixture(5);
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const ui64 minimum = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        const TCollectionCacheItem collection = MakeCollectionCacheItem(515, 516);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        for (ui32 hit = 0; hit < 2; ++hit) {
            TTestCachePageRef ref;
            UNIT_ASSERT(fixture.Cache->Find(collection, 0, ref) == ECacheResultStatus::Hit);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Frequency(), 2);
        UNIT_ASSERT(TCacheTestAccess::ProcessHotAtMinimum(*fixture.Cache));
        const auto aged = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(aged.IsHot());
        UNIT_ASSERT_VALUES_EQUAL(aged.Frequency(), 0);
        UNIT_ASSERT(TCacheTestAccess::ProcessHotAtMinimum(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), minimum);
    }
    Y_UNIT_TEST(PressureEvictsHotPagesAtMinimumWithoutScanningHandles) {
        for (bool zeroPayload : { false, true }) {
            TFixture fixture(5);
            TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
            const TCollectionCacheItem collection = MakeCollectionCacheItem(517, 518);
            for (ui64 offset = 0; offset < 4; ++offset) {
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            }
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            const ui64 limit = zeroPayload ? 0 : bytes;
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(limit));
            const ui64 minimum = TCacheTestAccess::MinimumHotSlots(*fixture.Cache);
            const ui64 target = zeroPayload ? 0 : bytes;
            for (ui32 step = 0; step < 100
                 && (zeroPayload ? fixture.Cache->PayloadUsage() : fixture.Cache->RetainedBytes())
                     > target;
                 ++step)
            {
                fixture.Cache->EnforceCurrentLimit();
            }
            UNIT_ASSERT_LE(
                (zeroPayload ? fixture.Cache->PayloadUsage() : fixture.Cache->RetainedBytes()),
                target);
            UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) >= minimum);
        }
    }
    Y_UNIT_TEST(PressureAtMinimumPreservesStickyAndHeldData) {
        TFixture fixture(5);
        const TLogoBlobID id(95, 96, 107);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const auto heldItem = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, held) == ECacheResultStatus::Hit);
        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        const auto sticky = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 2), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, sticky, MakePageData(sticky.Index())));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(0));
        for (ui32 step = 0; step < 30; ++step) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_VALUES_EQUAL(held.size(), 4096);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, heldItem.Index()).IsCold());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, sticky.Index()).IsSticky());
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->StickyOwnedBytes(), 4096 + NActors::TSharedData::OverheadSize);
        TTestCachePageRef missing;
        UNIT_ASSERT(fixture.Cache->Find(collection, 1, missing) == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(InMemoryColdRemainsProtectedWhenPhysicalHeadroomAllowsHotGrowth) {
        TFixture fixture;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const ui64 minimum = TCacheTestAccess::MinimumHotSlots(*fixture.Cache);
        const TLogoBlobID id(95, 96, 108);
        const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 5 * bytes));
        TVector<TPageCacheItem> keep;
        for (ui32 offset = 0; offset < 4; ++offset) {
            keep.push_back(InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, keep.back()));
            InsertReadyPage(
                *fixture.Cache, TCacheKey::Page(MakeCollectionCacheItem(521, 522), offset));
        }
        UNIT_ASSERT(
            fixture.Cache->UpdateSoftLimitOverride(10 * bytes + fixture.Cache->MetadataBytes()));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetentionLimit(), 10 * bytes);
        for (ui32 step = 0; step < 10; ++step) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 4);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 5 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 4 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 4 * bytes);
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) >= minimum);
        for (const auto page : keep) {
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsInMemoryCold());
        }
    }
    Y_UNIT_TEST(InMemoryCapReductionConvergesAcrossBoundedFifoBatches) {
        TFixture fixture(10);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(10 * bytes));
        ConfigureInMemory(*fixture.Cache, 3 * bytes);
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(95, 96, 112),
            ECacheMode::TryKeepInMemory);
        TVector<TPageCacheItem> pages;
        for (ui32 offset = 0; offset < 3; ++offset) {
            pages.push_back(InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages.back()));
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 3 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(bytes));
        for (ui32 step = 0; step < 8192 && fixture.Cache->InMemoryOwnedBytes() > bytes; ++step) {
            fixture.Cache->RunMaintenance();
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), bytes);
        UNIT_ASSERT_LE(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, pages.front().Index()).IsFree());
        UNIT_ASSERT_LE(fixture.Cache->PayloadUsage(), bytes);
    }

    Y_UNIT_TEST(OrdinaryColdRemainsCachedDespiteInMemoryPressureWhileCurrentLimitFits) {
        for (bool pressure : { false, true }) {
            for (bool held : { false, true }) {
                TFixture fixture;
                TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
                const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
                const TLogoBlobID id(95, 96, 109);
                const auto collection =
                    AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
                UNIT_ASSERT(
                    TCacheTestAccess::MakeReady(
                        *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
                UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                    collection, ECacheMode::TryKeepInMemory));
                UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 4 * bytes));
                TPageCacheItem ordinary;
                const auto regular = MakeCollectionCacheItem(523, 524);
                for (ui32 offset = 0; offset < 4; ++offset) {
                    const auto page =
                        InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
                    UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
                    const auto regularPage =
                        InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, offset));
                    if (offset == 0) {
                        ordinary = regularPage;
                    }
                }
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(regular, 4));
                UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(
                    10 * bytes + fixture.Cache->MetadataBytes()));
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetentionLimit(), 10 * bytes);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 4 * bytes);
                if (pressure) {
                    UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(3 * bytes));
                    UNIT_ASSERT(
                        fixture.Cache->InMemoryOwnedBytes() > fixture.Cache->InMemoryLimit());
                }
                UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, 1));
                const ui64 entries = fixture.Cache->ColdRingEntries();
                TTestCachePageRef ref;
                if (held) {
                    UNIT_ASSERT(fixture.Cache->Find(regular, 0, ref) == ECacheResultStatus::Hit);
                }
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, ordinary));
                if (held) {
                    UNIT_ASSERT_VALUES_EQUAL(ref.size(), 4096);
                    UNIT_ASSERT(
                        TCacheTestAccess::HandleState(*fixture.Cache, ordinary.Index()).IsCold());
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), entries);
                    ref.Drop();
                }
                UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdRingEntries(), entries + 1);
                UNIT_ASSERT(fixture.Cache->Find(regular, 0, ref) == ECacheResultStatus::Hit);
                TCacheTestAccess::ReleaseReservation(*fixture.Cache, 1);
            }
        }
    }
    Y_UNIT_TEST(InMemoryColdProvidesHandlesUnderSlotPressureWithoutChangingItsCap) {
        TFixture fixture(6, 8, 8, ui64(1) << 20);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(92 * bytes));
        const auto collection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(95, 96, 110),
            ECacheMode::TryKeepInMemory);
        const auto stickyCollection = CreateModeCollection(
            *fixture.Cache, fixture.Registry, TLogoBlobID(95, 96, 111), ECacheMode::Sticky);
        TVector<TPageCacheItem> sticky;
        for (ui32 offset = 0; offset < 30; ++offset) {
            const auto page = AllocatePage(
                *fixture.Cache, TCacheKey::Page(stickyCollection, offset), 4096,
                NTable::NPage::EPage::DataPage, 0, EStickyState::Sticky);
            auto inserted =
                FindOrInsertPage(*fixture.Cache, TCacheKey::Page(stickyCollection, offset), page);
            UNIT_ASSERT(inserted.Status == ECacheResultStatus::Inserted);
            inserted.Ref.Drop();
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
            sticky.push_back(page);
        }
        UNIT_ASSERT(ConfigureInMemory(*fixture.Cache, 24 * bytes));
        TVector<TPageCacheItem> keep;
        for (ui32 offset = 0; offset < 24; ++offset) {
            keep.push_back(InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, keep.back()));
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), 24 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 24);
        const ui64 free = AvailableFreeHandles(*fixture.Cache);
        UNIT_ASSERT(free < 8);
        const auto regular = MakeCollectionCacheItem(525, 526);
        TVector<TTestCachePageRef> heldRegular;
        for (ui32 offset = 0; offset <= free; ++offset) {
            const auto key = TCacheKey::Page(regular, offset);
            InsertReadyPage(*fixture.Cache, key);
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            heldRegular.push_back(std::move(found.Ref));
        }
        bool reclaimed = false;
        for (auto page : keep) {
            const auto state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            reclaimed |= !page.Matches(state) || !state.IsReady();
        }
        UNIT_ASSERT(reclaimed);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryLimit(), 24 * bytes);
        for (auto page : sticky) {
            const auto state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(page.Matches(state) && state.IsSticky());
        }
    }
    Y_UNIT_TEST(CurrentLimitShrinksHotAndReclaimsCold) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(34, 35);
        TVector<TPageCacheItem> pages;
        for (ui64 offset = 0; offset < 30; ++offset) {
            pages.push_back(InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset)));
        }
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages.front()));

        const ui64 usage = fixture.Cache->PayloadUsage();
        const ui64 coldBytes = fixture.Cache->ColdBytes();
        const ui64 effectiveHotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(usage - 1));
        UNIT_ASSERT(coldBytes < (usage - 1) / 5);

        UNIT_ASSERT(fixture.Cache->EnforceCurrentLimit());
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < effectiveHotSlots);
        UNIT_ASSERT(fixture.Cache->PayloadUsage() < usage);
    }
    Y_UNIT_TEST(IncomingPayloadShrinksHotUsingRemainingByteHeadroom) {
        for (bool exceedsFree : { false, true }) {
            TFixture fixture;
            const TCollectionCacheItem collection = MakeCollectionCacheItem(505, 506);
            for (ui64 offset = 0; offset < 8; ++offset) {
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            }
            const ui64 limit = fixture.Cache->CurrentLimit();
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(limit));
            const ui64 freeBytes = limit - fixture.Cache->PayloadUsage();
            UNIT_ASSERT(freeBytes > limit / 10);
            const ui64 incomingBytes = exceedsFree ? Max<ui64>() : freeBytes - limit / 10;
            const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
            TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
                TCacheTestAccess::EnforceWithOperation(
                    *fixture.Cache, spaceOp, incomingBytes, false);
            });
            UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < hotSlots);
        }
    }
    Y_UNIT_TEST(IncomingPayloadPreventsHotGrowthWithoutCrossingShrinkWatermark) {
        TFixture fixture;
        const ui64 limit = fixture.Cache->CurrentLimit();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(limit));
        const ui64 freeBytes = limit - fixture.Cache->PayloadUsage();
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            TCacheTestAccess::EnforceWithOperation(*fixture.Cache, spaceOp, freeBytes, false);
        });
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        UNIT_ASSERT(hotSlots < fixture.Capacity.HotSlotCount());
        const ui64 incomingBytes = freeBytes - limit / 4;
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            TCacheTestAccess::EnforceWithOperation(*fixture.Cache, spaceOp, incomingBytes, false);
        });
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), hotSlots);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) > hotSlots);
    }
    Y_UNIT_TEST(ColdReplacementKeepsHotSizeInsideHysteresisBand) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        const ui64 limit = 20 * pageBytes;
        UNIT_ASSERT(cache.UpdateCurrentLimit(limit));
        UNIT_ASSERT(cache.UpdateSoftLimitOverride(limit));
        const auto collection = MakeCollectionCacheItem(507, 508);
        for (ui32 offset = 0; offset < 20; ++offset) {
            const auto page = InsertReadyPage(cache, TCacheKey::Page(collection, offset));
            if (offset < 6) {
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
            }
        }

        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(cache);
        UNIT_ASSERT(hotSlots > TCacheTestAccess::MinimumHotSlots(cache));
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), limit);
        UNIT_ASSERT(TCacheTestAccess::TryReserve(cache, pageBytes, 1));
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), limit);
        UNIT_ASSERT(cache.RetainedBytes() < cache.RetentionLimit());
        // The remaining five cold pages provide 25% headroom, between shrink and growth
        UNIT_ASSERT_VALUES_EQUAL(cache.ColdReclaimableBytes(), limit / 4);
        cache.EnforceCurrentLimit();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(cache), hotSlots);
        TCacheTestAccess::ReleaseReservation(cache, pageBytes, 1);
    }
    Y_UNIT_TEST(IncomingPayloadPreventsHotGrowthAbovePolicyLimitWithColdHeadroom) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(509, 510);
        for (ui64 offset = 0; offset < 8; ++offset) {
            TPageCacheItem page;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(offset, 16384), EStickyState::None,
                    page, hit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, page, MakePageData(page.Index(), 16384)));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        }
        const ui64 limit = fixture.Cache->CurrentLimit();
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(limit));
        UNIT_ASSERT(fixture.Cache->ColdReclaimableBytes() > limit * 3 / 10 + 1);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            UNIT_ASSERT(
                fixture.Cache->ColdReclaimableItems() + spaceOp.View().FreeState->Count()
                > spaceOp.View().ColdGrowHandles);
            TCacheTestAccess::EnforceWithOperation(*fixture.Cache, spaceOp, 0, true);
        });
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        UNIT_ASSERT(hotSlots < fixture.Capacity.HotSlotCount());
        const ui64 incomingBytes = limit - fixture.Cache->PayloadUsage() + 1;
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            TCacheTestAccess::EnforceWithOperation(*fixture.Cache, spaceOp, incomingBytes, false);
        });
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache), hotSlots);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) > hotSlots);
    }
    Y_UNIT_TEST(StaleColdEntriesDoNotSuppressHotShrinkForHandlePressure) {
        TFixture fixture;
        // Tiny pages need a matching byte budget so the 60% Hot floor leaves room to shrink.
        UNIT_ASSERT(
            fixture.Cache->UpdateSoftLimitOverride(64 * (1 + NActors::TSharedData::OverheadSize)));
        const TCollectionCacheItem collection = MakeCollectionCacheItem(511, 512);
        TVector<TTestCachePageRef> held;
        TVector<TPageCacheItem> pages;
        for (ui64 offset = 0; offset < 60; ++offset) {
            TPageCacheItem page;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(offset, 1), EStickyState::None,
                    page, hit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, page, MakePageData(page.Index(), 1)));
            held.emplace_back();
            UNIT_ASSERT(
                fixture.Cache->Find(collection, offset, held.back()) == ECacheResultStatus::Hit);
            pages.push_back(page);
        }
        for (ui64 offset = 0; offset < 20; ++offset) {
            TTestCachePageRef hit;
            UNIT_ASSERT(fixture.Cache->Find(collection, offset, hit) == ECacheResultStatus::Hit);
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pages[offset]));
            hit.Drop();
            held[offset].Drop();
            UNIT_ASSERT(
                fixture.Cache->Find(collection, offset, held[offset]) == ECacheResultStatus::Hit);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdReclaimableItems(), 0);
        UNIT_ASSERT(fixture.Cache->ColdRingEntries() >= 20);
        TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
            const ui64 free = spaceOp.View().FreeState->Count();
            UNIT_ASSERT(free < spaceOp.View().ColdMinHandles);
            UNIT_ASSERT(fixture.Cache->ColdRingEntries() + free > spaceOp.View().ColdGrowHandles);
        });
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        fixture.Cache->EnforceCurrentLimit();
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < hotSlots);
        for (const auto& page : held) {
            UNIT_ASSERT_VALUES_EQUAL(page.size(), 1);
        }
    }
    Y_UNIT_TEST(HandleHeadroomShrinksHotBeforeBytePressure) {
        TFixture fixture;
        // Tiny pages need a matching byte budget so the 60% Hot floor leaves room to shrink.
        UNIT_ASSERT(
            fixture.Cache->UpdateSoftLimitOverride(64 * (1 + NActors::TSharedData::OverheadSize)));
        const TLogoBlobID id(93, 94, 96);
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionHit;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, { .Id = id }, collection, collectionHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        for (ui64 offset = 1; offset <= 60; ++offset) {
            TPageCacheItem page;
            TTestCachePageRef hit;
            UNIT_ASSERT(
                FindOrInsertPage(
                    *fixture.Cache, collection, MakePageLocation(offset, 1),
                    offset <= 20 ? EStickyState::Sticky : EStickyState::None, page, hit)
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, page, MakePageData(page.Index(), 1)));
        }

        const ui64 freeHandles = AvailableFreeHandles(*fixture.Cache);
        UNIT_ASSERT(freeHandles < fixture.Capacity.HandleCount() / 5);
        UNIT_ASSERT(
            fixture.Cache->PayloadUsage() + fixture.Capacity.Limit / 5
            < fixture.Cache->CurrentLimit());
        const ui64 hotSlots = TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
        for (ui32 step = 0;
             step < 1000 && TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) == hotSlots;
             ++step)
        {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT(TCacheTestAccess::EffectiveHotSlots(*fixture.Cache) < hotSlots);
    }
    void CheckHotRequeueAdmissionWake(bool releaseForeignRef) {
        TFixture fixture(6, 2);
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(601, 602, 1));
        const auto collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(1));

        TVector<TTestCachePageRef> held;
        TPageCacheItem cold;
        for (ui64 offset = 0; offset < 2; ++offset) {
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
            held.emplace_back();
            UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held.back()));
            if (offset == 0) {
                cold = page;
            }
        }

        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(fixture.Cache->CurrentLimit()));
        const ui64 l1Slots = TCacheTestAccess::WithSpace(*fixture.Cache, [](auto& spaceOp) {
            return spaceOp.MakeHotRing(EHotLevel::L1).Capacity();
        });
        TPageCacheItem hot;
        for (ui64 offset = 2; offset < l1Slots + 2; ++offset) {
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
            if (offset == 2) {
                hot = page;
            } else {
                held.emplace_back();
                UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held.back()));
            }
        }
        TTestCachePageRef foreign;
        UNIT_ASSERT(fixture.Cache->Find(collection, 2, foreign) == ECacheResultStatus::Hit);
        if (!releaseForeignRef) {
            foreign.Drop();
        }
        const ui64 bytes = held.front().size() + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.Cache->PayloadUsage()));
        UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(fixture.Cache->CurrentLimit() - 1));
        UNIT_ASSERT(!fixture.Cache->CanReserve(bytes));

        struct TObservation {
            TCacheGate Gate;
            std::atomic<ui32> Notifications = 0;
        } observation;

        observation.Gate.Slots[0].Arm(ECacheHookPoint::BeforeHotExchange, hot.CacheItem());
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    observation.Notifications.fetch_add(
                        1, std::memory_order_relaxed);
                }
                TCacheGate::Invoke(&observation.Gate, point, item);
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        fixture.Cache->ArmResourceWait();
        if (releaseForeignRef) {
            UNIT_ASSERT(TCacheTestAccess::RegisterShrinkWait(*fixture.Cache, hot.CacheItem()));
        }
        TTestCachePageRef found;
        TGateThread lookup(observation.Gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            Y_ABORT_UNLESS(fixture.Cache->Find(collection, 0, found) == ECacheResultStatus::Hit);
        });
        observation.Gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), 0);
        foreign.Drop();
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), releaseForeignRef ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, hot.Index()).Refs(), 0);
        const auto hotIsQueued = [&] {
            return TCacheTestAccess::WithSpace(*fixture.Cache, [&](auto& spaceOp) {
                for (ui64 slot = 0; slot < spaceOp.EffectiveHotSlots(); ++slot) {
                    if (spaceOp.View().Tiers[ECacheTier::Regular].HotStorage.Slots[slot].load(
                            std::memory_order_acquire)
                        == hot.CacheItem().Raw())
                    {
                        return true;
                    }
                }
                return false;
            });
        };
        UNIT_ASSERT(!hotIsQueued());

        // Exhaust reclamation before re-arming; cooperative aging may also notify
        for (ui32 step = 0;; ++step) {
            UNIT_ASSERT(step < 1000);
            if (!fixture.Cache->ReclaimForAdmission(bytes)) {
                break;
            }
        }
        UNIT_ASSERT(!fixture.Cache->CanReserve(bytes));
        UNIT_ASSERT(!fixture.Cache->EnforceCurrentLimit());
        const ui32 notificationsBeforeRearm = observation.Notifications.load();
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), notificationsBeforeRearm);

        observation.Gate.Slots[0].Release();
        lookup.Join();
        UNIT_ASSERT(found && found.CacheItem() == cold);
        UNIT_ASSERT(hotIsQueued());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + 1);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications.load(), notificationsBeforeRearm + 1);
        UNIT_ASSERT(!fixture.Cache->CanReserve(bytes));

        UNIT_ASSERT(TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
        TCacheTestAccess::ReleaseReservation(*fixture.Cache, bytes);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(found.data()[0], static_cast<char>(cold.Index()));
    }

    Y_UNIT_TEST(HotRequeueNotifiesAfterEarlyLastRefWake) {
        CheckHotRequeueAdmissionWake(false);
    }

    Y_UNIT_TEST(HotRequeueNotifiesAfterForeignLastRefWake) {
        CheckHotRequeueAdmissionWake(true);
    }

    Y_UNIT_TEST(HeldColdBytePressureDoesNotWakeWithoutProgress) {
        TFixture fixture;
        TCacheTestAccess::ShrinkHotToMinimum(*fixture.Cache);
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(603, 604), 1);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        TTestCachePageRef held;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        const ui64 bytes = held.size() + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(bytes));
        UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, bytes));

        ui32 notifications = 0;
        TTestTraits hooks{
            &notifications,
            [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++*static_cast<ui32*>(context);
                }
            },
        };
        TCacheHookGuard guard(*fixture.Cache, hooks);
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            UNIT_ASSERT(!TCacheTestAccess::TryReserve(*fixture.Cache, bytes));
            UNIT_ASSERT(!fixture.Cache->ReclaimForAdmission(bytes));
            UNIT_ASSERT(!fixture.Cache->EnforceCurrentLimit());
            UNIT_ASSERT(!fixture.Cache->RunMaintenance());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(notifications, 0);
        }
    }

    Y_UNIT_TEST(LateHotExchangeAfterLogicalShrinkIsRecovered) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(43, 44);
        for (ui64 offset = 0; offset < 6; ++offset) {
            InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, offset));
        }

        TPageCacheItem cacheItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(6), EStickyState::None, cacheItem, hit)
            == ECacheResultStatus::Inserted);

        TCacheGate gate;
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        gate.Slots[0].Arm(ECacheHookPoint::BeforeHotExchange, cacheItem.CacheItem());

        bool ready = false;
        TGateThread readyThread(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            ready = TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, cacheItem, MakePageData(cacheItem.Index()));
        });
        gate.Slots[0].Wait();

        const ui64 lateSlot = TCacheTestAccess::WithSpace(*fixture.Cache, [](auto& op) {
            const auto& tier = op.View().Tiers[ECacheTier::Regular];
            const auto l1 = tier.MakeHotRing(EHotLevel::L1);
            return static_cast<ui64>(TCacheTestAccess::RingSlots(l1) - tier.HotStorage.Slots)
                + 6 % l1.Capacity();
        });
        const ui32 targetHotSlots = static_cast<ui32>(lateSlot);
        UNIT_ASSERT(TCacheTestAccess::BeginHotResize(*fixture.Cache, targetHotSlots));
        UNIT_ASSERT(TCacheTestAccess::DrainHotResize(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::HotResizePhase(*fixture.Cache) == EHotResizePhase::Idle);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HotSlot(*fixture.Cache, lateSlot), 0);

        gate.Slots[0].Release();
        readyThread.Join();

        UNIT_ASSERT(ready);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HotSlot(*fixture.Cache, lateSlot), 0);
        const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, cacheItem.Index());
        UNIT_ASSERT(state.IsCold());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
    }
    Y_UNIT_TEST(CurrentLimitExposesReferencedOverage) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(32, 33);
        TPageCacheItem insertedItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(0), EStickyState::None, insertedItem,
                hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, insertedItem, MakePageData(insertedItem.Index())));
        TTestCachePageRef page;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, page) == ECacheResultStatus::Hit);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page.CacheItem()));
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(1));

        for (ui32 step = 0; step < 1000 && fixture.Cache->EnforceCurrentLimit(); ++step) {
        }
        UNIT_ASSERT(fixture.Cache->PayloadUsage() > fixture.Cache->CurrentLimit());
        const THandleState referenced =
            TCacheTestAccess::HandleState(*fixture.Cache, page.CacheItem().Index());
        UNIT_ASSERT(referenced.IsCold());
        UNIT_ASSERT_VALUES_EQUAL(referenced.Refs(), 1);

        page.Drop();
        for (ui32 step = 0;
             step < 1000 && fixture.Cache->PayloadUsage() > fixture.Cache->CurrentLimit(); ++step)
        {
            UNIT_ASSERT_C(
                fixture.Cache->EnforceCurrentLimit(),
                TStringBuilder() << "policy stalled at step " << step);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }
    Y_UNIT_TEST(GrowthPinsSplitPredecessorUntilLinkCas) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(fixture.ReservedCapacity.Limit));
        const auto keys = MakeResizeKeys(*fixture.Space, MakeCollectionCacheItem(8, 15), 800);
        const TPageCacheItem high = InsertReadyPage(*fixture.Cache, keys[2]);
        TVector<TTestCachePageRef> held;
        {
            auto found = FindPage(*fixture.Cache, keys[2]);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            held.push_back(std::move(found.Ref));
        }
        const TCollectionCacheItem fillerCollection = MakeCollectionCacheItem(81, 82);
        for (ui64 offset = 0; held.size() < fixture.Capacity.HandleCount() - 3; ++offset) {
            const TCacheKey key = TCacheKey::Page(fillerCollection, offset);
            if ((key.Hash() & (fixture.Capacity.BucketCount() - 1)) == 0) {
                continue;
            }
            InsertReadyPage(*fixture.Cache, key);
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            held.push_back(std::move(found.Ref));
        }
        const TPageCacheItem low = InsertReadyPage(*fixture.Cache, keys[0]);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, low));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, low.Index()).IsCold());

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterGrowthBucketPublished);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool firstActivation = true;
        TGateThread firstActivator(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            firstActivation = TCacheTestAccess::ActivateBucketSplitOrMerge(*cache);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, low));
        const THandleState pinned = TCacheTestAccess::HandleState(*fixture.Cache, low.Index());
        UNIT_ASSERT(pinned.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(pinned.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::WithSpace(
                *fixture.Cache,
                [](TSpaceOperation& spaceOp) {
                    return spaceOp.TryAllocateHandle();
                }),
            0);
        gate.Slots[0].Release();
        firstActivator.Join();
        UNIT_ASSERT(!firstActivation);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, low.Index()).IsFree());

        const TPageCacheItem reused = AllocatePage(*fixture.Cache, keys[1], 4096);
        UNIT_ASSERT(reused);
        UNIT_ASSERT_VALUES_EQUAL(reused.Index(), low.Index());
        UNIT_ASSERT_VALUES_UNEQUAL(reused.Version(), low.Version());
        auto inserted = FindOrInsertPage(*fixture.Cache, keys[1], reused);
        UNIT_ASSERT(inserted.Status == ECacheResultStatus::Inserted);
        inserted.Ref.Drop();
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, reused, MakePageData(reused.Index())));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        AssertPageHit(*fixture.Cache, keys[1], reused);
        AssertPageHit(*fixture.Cache, keys[2], high);
        UNIT_ASSERT(FindPage(*fixture.Cache, keys[0]).Status == ECacheResultStatus::Miss);
        CommitTransition(*fixture.Cache, growth);
    }

    void ReviewMarkerRemovalPredecessor(bool grow, bool reuseBeforeClaim) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(reserved.Limit));
        const ui32 splitBit = static_cast<ui32>(CacheBucketCount(grow ? 6 : 5));
        const auto collection = MakeCollectionCacheItem(117, 50017);
        const auto key = ReviewKeyForBucket(collection, (splitBit << 1) - 1, 0, 100000);
        const auto replacementKey =
            ReviewKeyForBucket(collection, (splitBit << 1) - 1, 0, 200000, &key);
        const auto predecessor = InsertReadyPage(*fixture.Cache, key);
        auto predecessorHold = FindPage(*fixture.Cache, key);
        auto fillers = HoldReviewFillers(fixture, splitBit - 1, 0);
        predecessorHold.Ref.Drop();
        if (TCacheTestAccess::HandleState(*fixture.Cache, predecessor.Index()).IsHot()) {
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, predecessor));
        }
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);

        TTransition growth;
        if (grow) {
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(
                    *fixture.Cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, grow ? 7 : 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        if (!grow) {
            UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
        }

        TCacheGate gate;
        gate.Slots[0].Arm(
            reuseBeforeClaim ? ECacheHookPoint::BeforeBucketSplitLinkClaim
                             : ECacheHookPoint::BeforeTableLinkCas,
            predecessor.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool removed = true;
        TGateThread remover(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            removed = TCacheTestAccess::RemoveBucketSplit(*cache);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, predecessor));
        TPageCacheItem replacement;
        if (reuseBeforeClaim) {
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, predecessor.Index()).IsFree());
            replacement = InsertReadyPage(*fixture.Cache, replacementKey);
        } else {
            const auto pinned = TCacheTestAccess::HandleState(*fixture.Cache, predecessor.Index());
            UNIT_ASSERT(pinned.IsTombstone());
            UNIT_ASSERT_VALUES_EQUAL(pinned.Refs(), 1);
            UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        }
        gate.Slots[0].Release();
        remover.Join();
        UNIT_ASSERT(!removed);
        if (!reuseBeforeClaim) {
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*fixture.Cache, predecessor.Index()).IsFree());
            replacement = InsertReadyPage(*fixture.Cache, replacementKey);
        }
        UNIT_ASSERT_VALUES_EQUAL(replacement.Index(), predecessor.Index());
        UNIT_ASSERT_VALUES_UNEQUAL(replacement.Version(), predecessor.Version());
        UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
        AssertReviewTerminal(*fixture.Cache, replacement.CacheItem(), "R17");
        AssertPageHit(*fixture.Cache, replacementKey, replacement);
        const auto missing =
            ReviewKeyForBucket(collection, splitBit - 1, 0, 300000, &replacementKey);
        UNIT_ASSERT(FindPage(*fixture.Cache, missing).Status == ECacheResultStatus::Miss);
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        AssertPageHit(*fixture.Cache, replacementKey, replacement);
        if (grow) {
            CommitTransition(*fixture.Cache, growth);
        }
    }

    Y_UNIT_TEST(ReviewR17GrowthRemovalRejectsReusedPredecessor) {
        ReviewMarkerRemovalPredecessor(true, true);
    }

    Y_UNIT_TEST(ReviewR17ShrinkRemovalRejectsReusedPredecessor) {
        ReviewMarkerRemovalPredecessor(false, true);
    }

    Y_UNIT_TEST(ReviewR17GrowthRemovalPinsPredecessorThroughCas) {
        ReviewMarkerRemovalPredecessor(true, false);
    }

    Y_UNIT_TEST(ReviewR17ShrinkRemovalPinsPredecessorThroughCas) {
        ReviewMarkerRemovalPredecessor(false, false);
    }

    Y_UNIT_TEST(ReviewR17GrowthRemovalRetiresMarkerBeforeReleasingPredecessor) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(reserved.Limit));
        const auto keys =
            MakeResizeKeys(*fixture.Space, MakeCollectionCacheItem(118, 50018), 400000);
        const auto low = InsertReadyPage(*fixture.Cache, keys[0]);
        const auto high = InsertReadyPage(*fixture.Cache, keys[2]);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, low));

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeLastColdRefRelease, low.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool removed = false;
        TGateThread remover(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            removed = TCacheTestAccess::RemoveBucketSplit(*cache);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex).IsFree());
        const ui32 highBucket = TCacheTestAccess::BucketResizeState(*fixture.Space).SplitBit();
        UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, highBucket) == high.CacheItem());
        AssertReviewTerminal(*fixture.Cache, low.CacheItem(), "R17");
        gate.Slots[0].Release();
        remover.Join();
        UNIT_ASSERT(removed);
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[2], high);
        CommitTransition(*fixture.Cache, growth);
    }

    void CheckResizeInterference(bool remove) {
        TFixture fixture(6, 8, 7);
        const auto collection = MakeCollectionCacheItem(259, 50059);
        const ui32 splitBit = static_cast<ui32>(CurrentBucketCount(*fixture.Space));
        const ui32 mask = (splitBit << 1) - 1;
        const auto firstKey = ReviewKeyForBucket(collection, mask, 0, 900000);
        const auto nextKey =
            ReviewKeyForBucket(collection, mask, 0, firstKey.Word(1) + 1, &firstKey);
        const auto first = InsertReadyPage(*fixture.Cache, firstKey);
        TTestCachePageRef held;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, first, held));
        auto candidates = AllocateAvailableHandleCandidates(*fixture.Cache);
        Y_DEFER {
            for (const auto item : candidates) {
                TCacheTestAccess::DiscardCandidate(*fixture.Cache, item);
            }
        };
        UNIT_ASSERT(!candidates.empty());
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, candidates.back());
        candidates.pop_back();
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 1);
        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        if (remove) {
            UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
            UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        }
        const auto before = TCacheTestAccess::BucketResizeState(*fixture.Space);
        TCacheGate gate;
        gate.Slots[0].Arm(
            remove ? ECacheHookPoint::BeforeTableLinkCas
                   : ECacheHookPoint::AfterGrowthBucketPublished,
            remove ? first.CacheItem() : TCacheItem{});
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        bool moreWork = false;
        TGateThread resizer(gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            moreWork = TCacheTestAccess::AdvanceBucketResize(*fixture.Cache);
        });
        gate.Slots[0].Wait();
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        TPageCacheItem inserted;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(nextKey.Word(1)), EStickyState::None,
                inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, inserted.Index()).IsPending());
        UNIT_ASSERT_VALUES_EQUAL(AvailableFreeHandles(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        gate.Slots[0].Release();
        resizer.Join();
        UNIT_ASSERT(moreWork);
        const auto after = TCacheTestAccess::BucketResizeState(*fixture.Space);
        UNIT_ASSERT(after.Phase() == before.Phase());
        UNIT_ASSERT_VALUES_EQUAL(after.Cursor(), before.Cursor());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
    }

    Y_UNIT_TEST(GrowthSplitInterferenceKeepsMaintenanceRunnable) {
        CheckResizeInterference(false);
    }

    Y_UNIT_TEST(MarkerRemovalInterferenceKeepsMaintenanceRunnable) {
        CheckResizeInterference(true);
    }

    Y_UNIT_TEST(WrongPhaseResizeStepsRemainBlocked) {
        TFixture fixture;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
        UNIT_ASSERT(
            TCacheTestAccess::ActivateBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
        UNIT_ASSERT(
            TCacheTestAccess::RemoveBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
        UNIT_ASSERT(!TCacheTestAccess::AdvanceBucketResize(*fixture.Cache));
    }

    void CheckUnlinkNotification(bool chain, bool armBeforeUnlink) {
        TFixture fixture(6, 8, 7);
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const auto collection = MakeCollectionCacheItem(257, 50057);
        const ui32 splitBit = static_cast<ui32>(CurrentBucketCount(*fixture.Space));
        const ui32 mask = (splitBit << 1) - 1;
        TVector<TCacheKey> keys{ ReviewKeyForBucket(collection, mask, 0, 800000) };
        if (chain) {
            keys.push_back(
                ReviewKeyForBucket(collection, mask, 0, keys.front().Word(1) + 1, &keys.front()));
        }
        TVector<TPageCacheItem> pages;
        TVector<TTestCachePageRef> held;
        for (const auto& key : keys) {
            const auto page = InsertReadyPage(*fixture.Cache, key);
            pages.push_back(page);
            held.emplace_back();
            UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held.back()));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        }
        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));

        struct TObservation {
            TTestCache* Cache = nullptr;
            TArrayRef<const TPageCacheItem> Pages;
            ui64 Bytes = 0;
            ui64 FreeCount = 0;
            ui32 Notifications = 0;
            bool Published = false;
            bool Activated = false;

            void Probe() noexcept {
                Published = Cache->PayloadUsage() == Bytes
                    && TCacheTestAccess::FreeCount(*Cache) == FreeCount;
                for (const auto page : Pages) {
                    const auto state = TCacheTestAccess::HandleState(*Cache, page.Index());
                    Published &=
                        state.IsTombstone() && state.Refs() == 2 && page.CacheItem().Matches(state);
                }
                Activated = TCacheTestAccess::ActivateBucketSplitOrMerge(*Cache);
            }
        } observation;

        observation.Cache = fixture.Cache.Get();
        observation.Pages = TArrayRef<const TPageCacheItem>(pages.data(), pages.size());
        observation.Bytes = fixture.Cache->PayloadUsage();
        observation.FreeCount = TCacheTestAccess::FreeCount(*fixture.Cache);
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            TOperationItemRef<TTestTraits> firstOwner(cacheOp);
            TOperationItemRef<TTestTraits> secondOwner(cacheOp);
            auto expected = TCacheTestAccess::HandleState(*fixture.Cache, pages.front().Index());
            UNIT_ASSERT(
                cacheOp.TryBeginErase(pages.front().CacheItem(), expected, firstOwner.Get()));
            if (chain) {
                expected = TCacheTestAccess::HandleState(*fixture.Cache, pages.back().Index());
                UNIT_ASSERT(
                    cacheOp.TryBeginErase(pages.back().CacheItem(), expected, secondOwner.Get()));
            }
            UNIT_ASSERT(
                TCacheTestAccess::ActivateBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
            TTestTraits hooks{
                &observation,
                [](void* context, ECacheHookPoint point, TCacheItem) noexcept {
                    if (point != ECacheHookPoint::ResourcesAvailable) {
                        return;
                    }
                    auto& observation = *static_cast<TObservation*>(context);
                    ++observation.Notifications;
                    observation.Probe();
                },
            };
            TCacheHookGuard hookGuard(*fixture.Cache, hooks);
            const ui64 generation = fixture.Cache->AdmissionGeneration();
            if (armBeforeUnlink) {
                fixture.Cache->ArmResourceWait();
            }
            cacheOp.FinishErase(pages.back().CacheItem(), keys.back());
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->AdmissionGeneration(), generation + armBeforeUnlink);
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeUnlink ? 1 : 0);
            if (!armBeforeUnlink) {
                fixture.Cache->ArmResourceWait();
                observation.Probe();
            }
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeUnlink ? 1 : 0);
            UNIT_ASSERT(observation.Published && observation.Activated);
            const ui64 unlinkedGeneration = fixture.Cache->AdmissionGeneration();
            fixture.Cache->ArmResourceWait();
            for (ui32 index = 0; index < pages.size(); ++index) {
                cacheOp.FinishErase(pages[index].CacheItem(), keys[index]);
            }
            firstOwner.Drop();
            secondOwner.Drop();
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), unlinkedGeneration);
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeUnlink ? 1 : 0);
            for (ui32 index = 0; index < pages.size(); ++index) {
                UNIT_ASSERT(held[index]);
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::HandleState(*fixture.Cache, pages[index].Index()).Refs(), 1);
            }
            fixture.Cache->DisarmResourceWait();
        }
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
    }

    Y_UNIT_TEST(LogicalUnlinkNotifiesWithHeldPayload) {
        for (bool armed : { false, true }) {
            CheckUnlinkNotification(false, armed);
        }
    }

    Y_UNIT_TEST(TombstoneChainUnlinkNotifiesWithHeldPayloads) {
        for (bool armed : { false, true }) {
            CheckUnlinkNotification(true, armed);
        }
    }

    void CheckReadyPublicationNotification(bool armBeforeReady) {
        TFixture fixture(6, 8, 7);
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const auto collection = MakeCollectionCacheItem(251, 50051);
        const ui32 splitBit = static_cast<ui32>(CurrentBucketCount(*fixture.Space));
        const auto key = ReviewKeyForBucket(collection, (splitBit << 1) - 1, 0, 700000);
        TTestCachePageRef held;
        auto waiter = MakeIntrusive<TAcquiringPageFetchWaiter>(*fixture.Cache, held);
        TTestCachePageRef hit;
        TTestPageFetch fetch;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, collection, MakePageLocation(key.Word(1)), EStickyState::None,
                waiter, hit, fetch)
            == ECacheResultStatus::Inserted);
        const auto page = fetch.CacheItem();
        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));

        struct TObservation {
            TCacheGate Gate;
            TTestCache* Cache = nullptr;
            TTestCachePageRef* Held = nullptr;
            TPageCacheItem Page;
            ui32 Notifications = 0;
            bool Published = false;
            bool Activated = false;

            void Probe() noexcept {
                const auto state = TCacheTestAccess::HandleState(*Cache, Page.Index());
                Published =
                    state.IsReady() && state.Refs() > 0 && *Held && Held->CacheItem() == Page;
                Activated = TCacheTestAccess::ActivateBucketSplitOrMerge(*Cache);
            }
        } observation;

        observation.Cache = fixture.Cache.Get();
        observation.Held = &held;
        observation.Page = page;
        observation.Gate.Slots[0].Arm(
            ECacheHookPoint::BeforeReadyStatePublication, page.CacheItem());
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                TCacheGate::Invoke(&observation.Gate, point, item);
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++observation.Notifications;
                    observation.Probe();
                }
            },
        };
        TCacheHookGuard hookGuard(*fixture.Cache, hooks);
        bool ready = false;
        TGateThread completer(observation.Gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            ready = MakeFetchReady(fetch, MakePageData(page.Index()));
        });
        observation.Gate.Slots[0].Wait();
        const auto blocked = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(blocked.IsCompleting());
        UNIT_ASSERT(
            TCacheTestAccess::ActivateBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforeReady) {
            fixture.Cache->ArmResourceWait();
        }
        observation.Gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(ready && waiter->Ready() && held);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation + armBeforeReady);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeReady ? 1 : 0);
        if (!armBeforeReady) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeReady ? 1 : 0);
        UNIT_ASSERT(observation.Published && observation.Activated);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);
    }

    Y_UNIT_TEST(ReadyPublicationNotifiesBlockedSplitWithHeldResult) {
        for (bool armed : { false, true }) {
            CheckReadyPublicationNotification(armed);
        }
    }

    void CheckStickyPublicationNotification(bool restore, bool armBeforePublication) {
        TFixture fixture;
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(253, 254, 255));
        const auto collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        auto metadata = TCacheTestAccess::AcquireStructural(*fixture.Cache, collection.CacheItem());
        UNIT_ASSERT(metadata);
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        TTestCachePageRef held;
        UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held));
        const auto ordinary = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(ordinary.IsHot() && ordinary.IsStickyNoneField());
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));

        struct TObservation {
            TCacheGate Gate;
            TTestCache* Cache = nullptr;
            TPageCacheItem Page;
            TCollectionCacheItem Collection;
            bool Restore = false;
            ui32 Notifications = 0;
            bool Published = false;

            void Probe() noexcept {
                const auto state = TCacheTestAccess::HandleState(*Cache, Page.Index());
                Published = state.Refs() > 0
                    && TCacheTestAccess::HandleState(*Cache, Collection.Index()).Refs() > 0;
                if (Restore) {
                    Published &= state.IsHot()
                        && state.IsStickyNoneField()
                        && Cache->StickyOwnedBytes() == 0
                        && TCacheTestAccess::NextInOwner(*Cache, Page.Index()) == 0;
                } else {
                    Published &= state.IsSticky()
                        && state.IsStickyField()
                        && TCacheTestAccess::StickyPageListHead(*Cache, Collection) == Page.Index();
                }
            }
        } observation;

        observation.Cache = fixture.Cache.Get();
        observation.Page = page;
        observation.Collection = collection;
        observation.Restore = restore;
        observation.Gate.Slots[0].Arm(
            restore ? ECacheHookPoint::BeforeStickyPageListLink
                    : ECacheHookPoint::AfterStickyPageLinked,
            page.CacheItem());
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                TCacheGate::Invoke(&observation.Gate, point, item);
                if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++observation.Notifications;
                    observation.Probe();
                }
            },
        };
        TCacheHookGuard hookGuard(*fixture.Cache, hooks);
        bool promoted = false;
        TGateThread promoter(observation.Gate, [&] {
            Y_ABORT_UNLESS(!HasCacheThreadIndex());
            TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            promoted = TCacheTestAccess::MakePageSticky(*fixture.Cache, page);
        });
        observation.Gate.Slots[0].Wait();
        if (restore) {
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        }
        const auto blocked = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(blocked.IsHot() && blocked.IsStickyField());
        UNIT_ASSERT(!TCacheTestAccess::RegisterShrinkWait(*fixture.Cache, page.CacheItem()));
        {
            auto cacheOp = fixture.Cache->BeginOperation();
            UNIT_ASSERT(cacheOp.ReclaimShrinkHandle(page.Index()) == EShrinkCutStatus::Blocked);
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()) == blocked);
        UNIT_ASSERT(!blocked.HasShrinkWaiter());
        UNIT_ASSERT(!TCacheTestAccess::RelocatePage(*fixture.Cache, page));
        UNIT_ASSERT(!TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforePublication) {
            fixture.Cache->ArmResourceWait();
        }
        observation.Gate.Slots[0].Release();
        promoter.Join();
        UNIT_ASSERT_VALUES_EQUAL(promoted, !restore);
        UNIT_ASSERT(held && metadata);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforePublication);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        if (!armBeforePublication) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforePublication ? 1 : 0);
        UNIT_ASSERT(observation.Published);
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        if (!restore) {
            UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*fixture.Cache, page, 0));
        }
        UNIT_ASSERT(TCacheTestAccess::RelocatePage(*fixture.Cache, page));
    }

    Y_UNIT_TEST(StickyPromotionPublicationNotifiesWithHeldPageAndMetadata) {
        for (bool armed : { false, true }) {
            CheckStickyPublicationNotification(false, armed);
        }
    }

    Y_UNIT_TEST(StickyPromotionRestorationNotifiesWithHeldPageAndMetadata) {
        for (bool armed : { false, true }) {
            CheckStickyPublicationNotification(true, armed);
        }
    }

    void CheckStickyNoopNotification(bool pending) {
        TFixture fixture;
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(253, 254, 256));
        const auto collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        auto metadata = TCacheTestAccess::AcquireStructural(*fixture.Cache, collection.CacheItem());
        UNIT_ASSERT(metadata);
        const auto key = TCacheKey::Page(collection, 1);
        const auto page = pending ? AllocatePage(*fixture.Cache, key, 4096)
                                  : InsertReadyPage(*fixture.Cache, key);
        TTestCachePageRef held;
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));
        if (!pending) {
            UNIT_ASSERT(TCacheTestAccess::AcquirePage(*fixture.Cache, page, held));
            UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        }
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            UNIT_ASSERT(
                pending ? TCacheTestAccess::MakePendingPageSticky(*fixture.Cache, page)
                        : TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        }
        fixture.Cache->DisarmResourceWait();
        if (pending) {
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        }
    }

    Y_UNIT_TEST(AlreadyStickyHitDoesNotNotify) {
        CheckStickyNoopNotification(false);
    }

    Y_UNIT_TEST(PendingStickyHitDoesNotNotify) {
        CheckStickyNoopNotification(true);
    }

    void CheckMarkerReleaseNotification(bool grow, bool armBeforeRelease, bool finalRelease) {
        TFixture fixture(6, 8, grow ? 7 : 6);
        TTestCacheItemRef firstHelper;
        TTestCacheItemRef secondHelper;

        struct TObservation {
            TTestCache* Cache = nullptr;
            TTestCacheItemRef* LateHelper = nullptr;
            TCacheItem Marker;
            ui32 Notifications = 0;
            bool FinalRelease = false;
            bool CaptureLateHelper = false;
            bool Published = true;
            bool Reused = false;

            void Probe() noexcept {
                const auto state = TCacheTestAccess::HandleState(*Cache, ResizeMarkerIndex);
                if (FinalRelease) {
                    Published &= state.IsFree()
                        && state.Refs() == 0
                        && state.Version() == AdvanceItemVersion(Marker.Version());
                    Reused = TCacheTestAccess::PrepareBucketSplit(*Cache);
                } else {
                    Published &= state.IsTombstone() && state.Refs() == 1 && Marker.Matches(state);
                }
            }
        } observation;

        Y_DEFER {
            TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
            fixture.Cache->DisarmResourceWait();
        };
        TTransition growth;
        if (grow) {
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(
                    *fixture.Cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, grow ? 7 : 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        if (!grow) {
            UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
        }
        const auto markerState = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        observation.Cache = fixture.Cache.Get();
        observation.LateHelper = &firstHelper;
        observation.Marker = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);
        observation.FinalRelease = finalRelease;
        observation.CaptureLateHelper = finalRelease;
        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& observation = *static_cast<TObservation*>(context);
                if (point == ECacheHookPoint::AfterBucketSplitOwnerCheck
                    && observation.CaptureLateHelper)
                {
                    observation.CaptureLateHelper = false;
                    *observation.LateHelper =
                        TCacheTestAccess::AcquireTombstoneHelper(
                            *observation.Cache, item);
                } else if (point == ECacheHookPoint::ResourcesAvailable) {
                    ++observation.Notifications;
                    observation.Probe();
                }
            },
        };
        TCacheTestAccess::InstallHooks(*fixture.Cache, &hooks);
        if (finalRelease) {
            UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
            UNIT_ASSERT(firstHelper);
            AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
            UNIT_ASSERT(
                TCacheTestAccess::BucketResizeState(*fixture.Space).Phase()
                == EBucketResizePhase::Prepared);
            UNIT_ASSERT(
                TCacheTestAccess::PrepareBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
        } else {
            firstHelper = TCacheTestAccess::AcquireStructural(*fixture.Cache, observation.Marker);
            secondHelper = TCacheTestAccess::AcquireStructural(*fixture.Cache, observation.Marker);
            UNIT_ASSERT(firstHelper && secondHelper);
            UNIT_ASSERT(
                TCacheTestAccess::RemoveBucketSplitStep(*fixture.Cache) == EResizeStep::Blocked);
            const auto blocked = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
            UNIT_ASSERT(blocked.IsTombstone());
            UNIT_ASSERT_VALUES_EQUAL(blocked.Refs(), 3);
        }
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        if (armBeforeRelease) {
            fixture.Cache->ArmResourceWait();
        }
        firstHelper.Drop();
        if (!finalRelease) {
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, 0);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex).Refs(), 2);
            secondHelper.Drop();
        }
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->AdmissionGeneration(), generation + armBeforeRelease);
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeRelease ? 1 : 0);
        if (!armBeforeRelease) {
            fixture.Cache->ArmResourceWait();
            observation.Probe();
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Notifications, armBeforeRelease ? 1 : 0);
        UNIT_ASSERT(observation.Published);
        if (finalRelease) {
            UNIT_ASSERT(observation.Reused);
            const auto reused = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
            UNIT_ASSERT(reused.IsBucketSplit());
            UNIT_ASSERT_VALUES_EQUAL(reused.Refs(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                reused.Version(), AdvanceItemVersion(observation.Marker.Version()));
        }
        TCacheTestAccess::InstallHooks(*fixture.Cache, nullptr);
        fixture.Cache->DisarmResourceWait();
        if (!finalRelease) {
            UNIT_ASSERT(TCacheTestAccess::RemoveBucketSplit(*fixture.Cache));
        }
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        if (grow) {
            CommitTransition(*fixture.Cache, growth);
        }
    }

    Y_UNIT_TEST(GrowthMarkerSoleOwnerReleaseNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckMarkerReleaseNotification(true, armed, false);
        }
    }

    Y_UNIT_TEST(ShrinkMarkerSoleOwnerReleaseNotifiesAdmissionWaiter) {
        for (bool armed : { false, true }) {
            CheckMarkerReleaseNotification(false, armed, false);
        }
    }

    Y_UNIT_TEST(GrowthRetiredMarkerReleaseNotifiesBeforeReuse) {
        for (bool armed : { false, true }) {
            CheckMarkerReleaseNotification(true, armed, true);
        }
    }

    Y_UNIT_TEST(ShrinkRetiredMarkerReleaseNotifiesBeforeReuse) {
        for (bool armed : { false, true }) {
            CheckMarkerReleaseNotification(false, armed, true);
        }
    }

    Y_UNIT_TEST(BucketSplitHelperReleaseDoesNotNotify) {
        TFixture fixture;
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        const auto state = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        auto helper = TCacheTestAccess::AcquireStructural(
            *fixture.Cache, TCacheItem::Make(state.Version(), ResizeMarkerIndex));
        UNIT_ASSERT(helper);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        helper.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        AssertResizeMarker(*fixture.Cache, EHandleState::BucketSplit);
        fixture.Cache->DisarmResourceWait();
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
    }

    Y_UNIT_TEST(OrdinaryTombstoneSoleOwnerReleaseDoesNotNotify) {
        TFixture fixture;
        Y_DEFER {
            fixture.Cache->DisarmResourceWait();
        };
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(241, 242), 100);
        const auto page = InsertReadyPage(*fixture.Cache, key);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        auto cacheOp = fixture.Cache->BeginOperation();
        TOperationItemRef<TTestTraits> held(
            cacheOp, cacheOp.TryAcquireStructural(page.CacheItem()));
        UNIT_ASSERT(held);
        TOperationItemRef<TTestTraits> owner(cacheOp);
        auto expected = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(cacheOp.TryBeginErase(page.CacheItem(), expected, owner.Get()));
        cacheOp.FinishErase(owner.CacheItem(), key);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 2);
        const ui64 generation = fixture.Cache->AdmissionGeneration();
        fixture.Cache->ArmResourceWait();
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->AdmissionGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).Refs(), 1);
        fixture.Cache->DisarmResourceWait();
        held.Drop();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
    }

    void ReviewMarkerRetirementWaitsForHelper(bool grow, bool helperFirst) {
        TCacheCapacityConfig reserved;
        UNIT_ASSERT(TryCalculateCacheFootprint(7, 4096, 0, 8, reserved));
        TFixture fixture(6, 8, 7, reserved.Limit);
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(reserved.Limit));
        const ui32 splitBit = static_cast<ui32>(CacheBucketCount(grow ? 6 : 5));
        const auto key = ReviewKeyForBucket(
            MakeCollectionCacheItem(119, 50019), (splitBit << 1) - 1, splitBit, 500000);
        const auto survivingKey =
            ReviewKeyForBucket(PageCollection(key), (splitBit << 1) - 1, splitBit, 600000, &key);
        const auto successor = InsertReadyPage(*fixture.Cache, key);
        const auto survivor = InsertReadyPage(*fixture.Cache, survivingKey);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, successor));

        TTransition growth;
        if (grow) {
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(
                    *fixture.Cache, fixture.ReservedCapacity, growth)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        }
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, grow ? 7 : 5));
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::PublishBucketSplit(*fixture.Cache));
        if (!grow) {
            UNIT_ASSERT(TCacheTestAccess::CloseBucketSplit(*fixture.Cache));
        }
        const auto markerState = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        const auto marker = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterBucketSplitOwnerCheck, marker);
        gate.Slots[1].Arm(ECacheHookPoint::AfterTombstoneHelperClaim, marker);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool removed = false;
        TGateThread remover(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            removed = TCacheTestAccess::RemoveBucketSplit(*cache);
        });
        gate.Slots[0].Wait();
        bool erased = false;
        TGateThread eraser(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            erased = TCacheTestAccess::EraseCold(*cache, MakeColdItem(*cache, successor.Index()));
        });
        gate.Slots[1].Wait();
        const auto heldMarker = TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        UNIT_ASSERT(heldMarker.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(heldMarker.Refs(), 2);
        if (helperFirst) {
            gate.Slots[1].Release();
            eraser.Join();
            UNIT_ASSERT(erased);
            AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, successor.Index()).IsFree());
            gate.Slots[0].Release();
            remover.Join();
            UNIT_ASSERT(removed);
        } else {
            gate.Slots[0].Release();
            remover.Join();
            UNIT_ASSERT(removed);
            AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
            UNIT_ASSERT(
                TCacheTestAccess::BucketResizeState(*fixture.Space).Phase()
                == EBucketResizePhase::Prepared);
            UNIT_ASSERT(!TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
            AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
            gate.Slots[1].Release();
            eraser.Join();
            UNIT_ASSERT(erased);
        }
        if (grow) {
            UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, 0).IsNull());
            UNIT_ASSERT(
                TCacheTestAccess::BucketHead(*fixture.Cache, splitBit) == survivor.CacheItem());
        } else {
            UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, 0) == survivor.CacheItem());
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex).IsFree());
        UNIT_ASSERT(TCacheTestAccess::PrepareBucketSplit(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::ActivateBucketSplitOrMerge(*fixture.Cache));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Miss);
        AssertPageHit(*fixture.Cache, survivingKey, survivor);
        if (grow) {
            CommitTransition(*fixture.Cache, growth);
        }
    }

    Y_UNIT_TEST(ReviewR18GrowthRetirementWaitsForLateMarkerHelper) {
        ReviewMarkerRetirementWaitsForHelper(true, false);
    }

    Y_UNIT_TEST(ReviewR18ShrinkRetirementWaitsForLateMarkerHelper) {
        ReviewMarkerRetirementWaitsForHelper(false, false);
    }

    Y_UNIT_TEST(ReviewR18GrowthRetirementFinishesAfterMarkerHelper) {
        ReviewMarkerRetirementWaitsForHelper(true, true);
    }

    Y_UNIT_TEST(ReviewR18ShrinkRetirementFinishesAfterMarkerHelper) {
        ReviewMarkerRetirementWaitsForHelper(false, true);
    }

    Y_UNIT_TEST(ConcurrentGrowthPublicationPoints) {
        TFixture fixture(6, 8, 7);
        const auto keys = MakeResizeKeys(*fixture.Space, MakeCollectionCacheItem(8, 12), 600);
        const TPageCacheItem low = InsertReadyPage(*fixture.Cache, keys[0]);
        const TPageCacheItem high = InsertReadyPage(*fixture.Cache, keys[2]);
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterGrowthBucketPublished);
        gate.Slots[1].Arm(ECacheHookPoint::AfterBucketSplitActivated);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;

        bool firstActivation = true;
        TGateThread firstActivator(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            firstActivation = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[0].Wait();
        AssertResizeMarker(*fixture.Cache, EHandleState::BucketSplit);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[2], high);

        const TPageCacheItem inserted = InsertReadyPage(*fixture.Cache, keys[1]);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        gate.Slots[0].Release();
        firstActivator.Join();
        UNIT_ASSERT(firstActivation);
        UNIT_ASSERT(
            TCacheTestAccess::BucketResizeState(*fixture.Space).Phase()
            == EBucketResizePhase::Prepared);

        bool activated = false;
        TGateThread activator(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            activated = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[1].Wait();
        UNIT_ASSERT(
            TCacheTestAccess::BucketResizeState(*fixture.Space).Phase()
            == EBucketResizePhase::Prepared);
        AssertResizeMarker(*fixture.Cache, EHandleState::BucketSplit);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertPageHit(*fixture.Cache, keys[2], high);
        gate.Slots[1].Release();
        activator.Join();
        UNIT_ASSERT(activated);

        const ui32 splitBit = TCacheTestAccess::BucketResizeState(*fixture.Space).SplitBit();
        TMaybe<TCacheKey> futureKey;
        for (ui64 offset = 30000; !futureKey && offset < 30000 + (1 << 20); ++offset) {
            const TCacheKey key = TCacheKey::Page(PageCollection(keys[0]), offset);
            const ui32 hash = key.Hash();
            if ((hash & (splitBit - 1)) == 1 && (hash & splitBit) != 0) {
                futureKey = key;
            }
        }
        UNIT_ASSERT(futureKey);
        const TPageCacheItem future = InsertReadyPage(*fixture.Cache, *futureKey);
        UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, 1 | splitBit).IsNull());
        AssertPageHit(*fixture.Cache, *futureKey, future);

        gate.Slots[0].Arm(ECacheHookPoint::AfterBucketResizeCursorPublished);
        bool published = false;
        TGateThread publisher(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            published = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(
            TCacheTestAccess::BucketResizeState(*fixture.Space).Phase()
            == EBucketResizePhase::CursorPublished);
        AssertResizeMarker(*fixture.Cache, EHandleState::BucketSplit);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertPageHit(*fixture.Cache, keys[2], high);
        AssertPageHit(*fixture.Cache, *futureKey, future);
        gate.Slots[0].Release();
        publisher.Join();
        UNIT_ASSERT(published);

        gate.Slots[0].Arm(ECacheHookPoint::AfterBucketSplitRemoved);
        bool removed = false;
        TGateThread remover(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            removed = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[0].Wait();
        AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertPageHit(*fixture.Cache, keys[2], high);
        AssertPageHit(*fixture.Cache, *futureKey, future);
        gate.Slots[0].Release();
        remover.Join();
        UNIT_ASSERT(removed);

        const THandleState markerState =
            TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        UNIT_ASSERT(markerState.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(markerState.Refs(), 0);
        AssertPageUnreferenced(*fixture.Cache, low);
        AssertPageUnreferenced(*fixture.Cache, inserted);
        AssertPageUnreferenced(*fixture.Cache, high);
        AssertPageUnreferenced(*fixture.Cache, future);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 4 * pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 4 * pageBytes));

        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(!TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing());
        AssertPageHit(*fixture.Cache, *futureKey, future);
        CommitTransition(*fixture.Cache, growth);
    }
    Y_UNIT_TEST(ConcurrentShrinkPublicationPoints) {
        TFixture fixture(6, 8, 7);
        const auto keys = MakeResizeKeys(*fixture.Space, MakeCollectionCacheItem(9, 13), 700);
        const TPageCacheItem low = InsertReadyPage(*fixture.Cache, keys[0]);
        const TPageCacheItem high = InsertReadyPage(*fixture.Cache, keys[2]);
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;

        TTransition growth;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.ReservedCapacity, growth)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, growth));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 7));
        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        CommitTransition(*fixture.Cache, growth);

        TTransition shrink;
        UNIT_ASSERT(
            TCacheTestAccess::PrepareTransition(*fixture.Cache, fixture.Capacity, shrink)
            == EPrepareResult::Prepared);
        UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, shrink));
        UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, 6));
        UNIT_ASSERT(TCacheTestAccess::AdvanceBucketResize(*fixture.Cache));
        UNIT_ASSERT(TCacheTestAccess::AdvanceBucketResize(*fixture.Cache));

        const TBucketResizeState resize = TCacheTestAccess::BucketResizeState(*fixture.Space);
        const ui32 highBucket = resize.SplitBit();
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterShrinkBucketClosed);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;

        bool closed = false;
        TGateThread closer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            closed = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, highBucket).IsClosedBucketHead());
        AssertResizeMarker(*fixture.Cache, EHandleState::BucketSplit);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[2], high);

        const TPageCacheItem inserted = InsertReadyPage(*fixture.Cache, keys[1]);
        TPageCacheItem duplicate;
        TTestCachePageRef existing;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, PageCollection(keys[1]), MakePageLocation(keys[1].Word(1)),
                EStickyState::None, duplicate, existing)
            == ECacheResultStatus::Hit);
        UNIT_ASSERT(existing.CacheItem() == inserted);
        existing.Drop();
        UNIT_ASSERT(TCacheTestAccess::BucketHead(*fixture.Cache, highBucket).IsClosedBucketHead());
        gate.Slots[0].Release();
        closer.Join();
        UNIT_ASSERT(closed);

        gate.Slots[0].Arm(ECacheHookPoint::AfterBucketSplitRemoved);
        bool removed = false;
        TGateThread remover(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            removed = TCacheTestAccess::AdvanceBucketResize(*cache);
        });
        gate.Slots[0].Wait();
        AssertResizeMarker(*fixture.Cache, EHandleState::Tombstone);
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertPageHit(*fixture.Cache, keys[2], high);
        gate.Slots[0].Release();
        remover.Join();
        UNIT_ASSERT(removed);

        AssertPageUnreferenced(*fixture.Cache, low);
        AssertPageUnreferenced(*fixture.Cache, inserted);
        AssertPageUnreferenced(*fixture.Cache, high);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 3 * pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 3 * pageBytes));

        CompleteBucketResize(*fixture.Cache, *fixture.Space);
        UNIT_ASSERT(!TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing());
        AssertPageHit(*fixture.Cache, keys[0], low);
        AssertPageHit(*fixture.Cache, keys[1], inserted);
        AssertPageHit(*fixture.Cache, keys[2], high);
        CommitTransition(*fixture.Cache, shrink);
    }
    Y_UNIT_TEST(RandomizedConcurrentBucketResize) {
        constexpr ui32 ReaderCount = 2;
        constexpr ui32 WriterCount = 2;
        constexpr ui32 StableKeyCount = 8;
        constexpr ui32 WriterKeyCount = 12;
        constexpr ui32 WriterLookupCount = 2000;
        constexpr ui32 ResizeCycleCount = 4;

        TFixture fixture(7, 8, 7);
        const TCollectionCacheItem collection = MakeCollectionCacheItem(10, 14);
        TVector<TCacheKey> stableKeys;
        TVector<TPageCacheItem> stablePages;
        stableKeys.reserve(StableKeyCount);
        stablePages.reserve(StableKeyCount);
        for (ui32 index = 0; index < StableKeyCount; ++index) {
            stableKeys.push_back(TCacheKey::Page(collection, 10000 + index));
            stablePages.push_back(InsertReadyPage(*fixture.Cache, stableKeys.back()));
        }

        TVector<TCacheKey> writerKeys;
        writerKeys.reserve(WriterCount * WriterKeyCount);
        for (ui32 index = 0; index < WriterCount * WriterKeyCount; ++index) {
            writerKeys.push_back(TCacheKey::Page(collection, 20000 + index));
        }
        TVector<TPageCacheItem> writerPages(WriterCount * WriterKeyCount);

        std::atomic<ui32> ready = 0;
        std::atomic<ui32> paused = 0;
        std::atomic<ui32> writersDone = 0;
        std::atomic<bool> start = false;
        std::atomic<bool> pause = false;
        std::atomic<bool> stop = false;
        std::atomic<bool> failed = false;
        std::atomic<ui32> failureCode = 0;
        std::array<std::thread, ReaderCount + WriterCount> threads;
        auto cache = fixture.Cache;
        const auto fail = [&](ui32 code) {
            ui32 expected = 0;
            failureCode.compare_exchange_strong(expected, code, std::memory_order_relaxed);
            failed.store(true, std::memory_order_release);
        };

        for (ui32 reader = 0; reader < ReaderCount; ++reader) {
            threads[reader] = std::thread([&, reader] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, reader);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                ui64 random = 0x9E3779B97F4A7C15ULL + reader;
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                while (!stop.load(std::memory_order_acquire)) {
                    if (pause.load(std::memory_order_acquire)) {
                        paused.fetch_add(1, std::memory_order_acq_rel);
                        while (pause.load(std::memory_order_acquire)
                               && !stop.load(std::memory_order_acquire))
                        {
                            std::this_thread::yield();
                        }
                        paused.fetch_sub(1, std::memory_order_acq_rel);
                        continue;
                    }
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    const ui32 index = static_cast<ui32>(random % stableKeys.size());
                    TTestCachePageRef ref;
                    const ECacheResultStatus status = cache->Find(
                        PageCollection(stableKeys[index]), stableKeys[index].Word(1), ref);
                    if (status != ECacheResultStatus::Hit
                        || !ref
                        || ref.CacheItem() != stablePages[index])
                    {
                        fail(100 + static_cast<ui32>(status));
                    }
                    ref.Drop();
                }
            });
        }

        for (ui32 writer = 0; writer < WriterCount; ++writer) {
            threads[ReaderCount + writer] = std::thread([&, writer] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, ReaderCount + writer);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                ui64 random = 0xD1B54A32D192ED03ULL + writer;
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }

                const auto waitForResume = [&] {
                    if (!pause.load(std::memory_order_acquire)) {
                        return !stop.load(std::memory_order_acquire);
                    }
                    paused.fetch_add(1, std::memory_order_acq_rel);
                    while (pause.load(std::memory_order_acquire)
                           && !stop.load(std::memory_order_acquire))
                    {
                        std::this_thread::yield();
                    }
                    paused.fetch_sub(1, std::memory_order_acq_rel);
                    return !stop.load(std::memory_order_acquire);
                };

                const ui32 begin = writer * WriterKeyCount;
                const ui32 end = begin + WriterKeyCount;
                for (ui32 index = begin;
                     index < end && !failed.load(std::memory_order_acquire) && waitForResume();
                     ++index)
                {
                    const TCacheKey& key = writerKeys[index];
                    TPageCacheItem page;
                    TTestCachePageRef hit;
                    const ECacheResultStatus status = FindOrInsertPage(
                        *cache, PageCollection(key), MakePageLocation(key.Word(1)),
                        EStickyState::None, page, hit);
                    if (status != ECacheResultStatus::Inserted || !page) {
                        fail(200 + static_cast<ui32>(status));
                        break;
                    }
                    if (!TCacheTestAccess::MakeReadyPage(
                            *cache, page, MakePageData(page.Index())))
                    {
                        fail(300);
                        break;
                    }
                    writerPages[index] = page;
                }

                for (ui32 attempt = 0; attempt < WriterLookupCount
                     && !failed.load(std::memory_order_acquire)
                     && waitForResume();
                     ++attempt)
                {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    const ui32 index = begin + static_cast<ui32>(random % WriterKeyCount);
                    const TCacheKey& key = writerKeys[index];
                    TPageCacheItem duplicate;
                    TTestCachePageRef hit;
                    const ECacheResultStatus status = FindOrInsertPage(
                        *cache, PageCollection(key), MakePageLocation(key.Word(1)),
                        EStickyState::None, duplicate, hit);
                    if (status != ECacheResultStatus::Hit
                        || !hit
                        || hit.CacheItem() != writerPages[index])
                    {
                        fail(400 + static_cast<ui32>(status));
                    }
                    hit.Drop();
                }
                writersDone.fetch_add(1, std::memory_order_release);
                while (!stop.load(std::memory_order_acquire)) {
                    waitForResume();
                    std::this_thread::yield();
                }
            });
        }

        bool ownerFailed = false;
        TString ownerError;
        const TInstant readyDeadline = TInstant::Now() + TDuration::Seconds(10);
        while (ready.load(std::memory_order_acquire) != threads.size()) {
            if (TInstant::Now() >= readyDeadline) {
                ownerFailed = true;
                ownerError = "workers did not start";
                break;
            }
            std::this_thread::yield();
        }
        start.store(true, std::memory_order_release);

        for (ui32 cycle = 0;
             cycle < ResizeCycleCount && !ownerFailed && !failed.load(std::memory_order_acquire);
             ++cycle)
        {
            if (cycle != 0) {
                pause.store(true, std::memory_order_release);
                const TInstant pauseDeadline = TInstant::Now() + TDuration::Seconds(10);
                while (paused.load(std::memory_order_acquire) != threads.size()) {
                    if (TInstant::Now() >= pauseDeadline) {
                        ownerFailed = true;
                        ownerError =
                            TStringBuilder() << "workers did not quiesce before cycle " << cycle;
                        break;
                    }
                    std::this_thread::yield();
                }
                if (ownerFailed) {
                    break;
                }
            }
            const ui8 targetAddressBits = cycle % 2 == 0 ? 6 : 7;
            if (!TCacheTestAccess::BeginBucketResize(*fixture.Cache, targetAddressBits)) {
                ownerFailed = true;
                ownerError = TStringBuilder()
                    << "cannot begin cycle " << cycle
                    << " target " << static_cast<ui32>(targetAddressBits);
                break;
            }
            pause.store(false, std::memory_order_release);
            constexpr ui32 MaxResizeSteps = 1 << 16;
            ui32 step = 0;
            while (TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing()
                   && step++ < MaxResizeSteps)
            {
                if (!TCacheTestAccess::AdvanceBucketResize(*fixture.Cache)) {
                    std::this_thread::yield();
                }
            }
            if (TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing()
                || CurrentBucketCount(*fixture.Space) != CacheBucketCount(targetAddressBits))
            {
                ownerFailed = true;
                if (TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing()) {
                    const TBucketResizeState resize =
                        TCacheTestAccess::BucketResizeState(*fixture.Space);
                    const THandleState markerState =
                        TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
                    const ui64 markerNext =
                        TCacheTestAccess::HandleNext(*fixture.Cache, ResizeMarkerIndex);
                    const ui32 bucket = resize.Cursor();
                    const ui32 peer = bucket | resize.SplitBit();
                    ownerError = TStringBuilder()
                        << "step bound at cycle " << cycle
                        << " direction " << static_cast<i32>(resize.Direction())
                        << " phase " << static_cast<ui32>(resize.Phase())
                        << " cursor " << resize.Cursor()
                        << " marker-state " << static_cast<ui32>(markerState.State())
                        << " marker-refs " << markerState.Refs()
                        << " marker-next " << markerNext
                        << " bucket-head "
                        << TCacheTestAccess::BucketHead(*fixture.Cache, bucket).Raw()
                        << " peer-head "
                        << TCacheTestAccess::BucketHead(*fixture.Cache, peer).Raw();
                } else {
                    ownerError = TStringBuilder() << "wrong bucket count after cycle " << cycle;
                }
            }
        }
        pause.store(false, std::memory_order_release);

        const TInstant writersDeadline = TInstant::Now() + TDuration::Seconds(10);
        while (!ownerFailed
               && !failed.load(std::memory_order_acquire)
               && writersDone.load(std::memory_order_acquire) != WriterCount)
        {
            if (TInstant::Now() >= writersDeadline) {
                ownerFailed = true;
                ownerError = "writers did not finish";
                break;
            }
            std::this_thread::yield();
        }
        stop.store(true, std::memory_order_release);
        pause.store(false, std::memory_order_release);
        for (std::thread& thread : threads) {
            thread.join();
        }

        for (ui32 step = 0;
             TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing() && step < (1 << 16);
             ++step)
        {
            TCacheTestAccess::AdvanceBucketResize(*fixture.Cache);
        }
        UNIT_ASSERT_C(!ownerFailed, ownerError);
        UNIT_ASSERT_C(
            !failed.load(std::memory_order_acquire),
            TStringBuilder() << "failure code " << failureCode.load());
        UNIT_ASSERT(!TCacheTestAccess::CurrentSpaceState(*fixture.Space).Resizing());
        UNIT_ASSERT_VALUES_EQUAL(CurrentBucketCount(*fixture.Space), CacheBucketCount(7));

        for (ui32 index = 0; index < StableKeyCount; ++index) {
            AssertPageHit(*fixture.Cache, stableKeys[index], stablePages[index]);
            AssertPageUnreferenced(*fixture.Cache, stablePages[index]);
        }
        for (ui32 index = 0; index < writerKeys.size(); ++index) {
            AssertPageHit(*fixture.Cache, writerKeys[index], writerPages[index]);
            AssertPageUnreferenced(*fixture.Cache, writerPages[index]);
        }

        const ui64 itemCount = StableKeyCount + writerKeys.size();
        ui64 hotCount = 0;
        for (ui32 index = 2; index < TCacheTestAccess::HandleCount(*fixture.Cache); ++index) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, index);
            if (state.IsHot()) {
                ++hotCount;
                UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(hotCount, itemCount);
        UNIT_ASSERT_VALUES_EQUAL(
            AvailableFreeHandles(*fixture.Cache),
            TCacheTestAccess::HandleCount(*fixture.Cache) - 2 - itemCount);

        const ui64 expectedBytes = itemCount * (4096 + NActors::TSharedData::OverheadSize);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), expectedBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), expectedBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, expectedBytes));

        const THandleState markerState =
            TCacheTestAccess::HandleState(*fixture.Cache, ResizeMarkerIndex);
        UNIT_ASSERT(markerState.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(markerState.Refs(), 0);
        for (ui32 bucket = 0; bucket < CurrentBucketCount(*fixture.Space); ++bucket) {
            UNIT_ASSERT(!TCacheTestAccess::BucketHead(*fixture.Cache, bucket).IsClosedBucketHead());
        }
    }
    Y_UNIT_TEST(DiscardCandidateDeletesTypedPayload) {
        TFixture fixture;
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;

        const auto pageKey = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 101);
        const auto page = AllocatePage(
            *fixture.Cache, pageKey, 4096, NTable::NPage::EPage::DataPage, 123, EStickyState::None);
        UNIT_ASSERT(page);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::PageType(*fixture.Cache, page.Index()),
            NTable::NPage::EPage::DataPage);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageCrc32(*fixture.Cache, page.Index()), 123);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        TCacheTestAccess::DiscardCandidate(*fixture.Cache, page);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index(), std::memory_order_relaxed)
                .IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));

        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(4, 5, 6));
        constexpr size_t BackingSize = 317;
        const auto collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyUnregistered(
                *fixture.Cache, collection,
                MakeCollection(CollectionId(collectionKey), BackingSize)));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Collections(), 1);

        TCacheTestAccess::DiscardCandidate(*fixture.Cache, collection);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index()), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->Collections(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
    }
    Y_UNIT_TEST(StickyPageListContainsOnlyStickyPages) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(7, 8, 9));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const auto regularKey = TCacheKey::Page(collection, 1);
        const TPageCacheItem regular = AllocatePage(*fixture.Cache, regularKey, 4096);
        UNIT_ASSERT(regular);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, regular, MakePageData(regular.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, regular.Index()), 0);

        const auto firstKey = TCacheKey::Page(collection, 2);
        const TPageCacheItem first = AllocatePage(
            *fixture.Cache, firstKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(first);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, first, MakePageData(first.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), first.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, first.Index()), 0);

        const auto secondKey = TCacheKey::Page(collection, 3);
        const TPageCacheItem second = AllocatePage(
            *fixture.Cache, secondKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(second);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, second, MakePageData(second.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), second.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, second.Index()), first.Index());

        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*fixture.Cache, second, second.Index()));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), first.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, first.Index()), 0);
        const THandleState secondState =
            TCacheTestAccess::HandleState(*fixture.Cache, second.Index());
        UNIT_ASSERT(secondState.IsSticky());
        UNIT_ASSERT(secondState.IsTransitionField());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, second.Index()), 0);

        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*fixture.Cache, first, first.Index()));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        const THandleState firstState =
            TCacheTestAccess::HandleState(*fixture.Cache, first.Index());
        UNIT_ASSERT(firstState.IsSticky());
        UNIT_ASSERT(firstState.IsTransitionField());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, first.Index()), 0);
    }
    Y_UNIT_TEST(DetachedCollectionRejectsStickyReplacementWithoutLeakingOwner) {
        TFixture fixture;
        const TCollectionLocation collectionLocation{ .Id = TLogoBlobID(7, 8, 10) };
        TCollectionCacheItem collection;
        TTestCacheCollectionRef collectionRef;
        UNIT_ASSERT(
            TCacheTestAccess::FindOrInsert(
                *fixture.Cache, fixture.Registry, collectionLocation, collection, collectionRef)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(collectionLocation.Id)));

        TPageCacheItem page;
        TTestCachePageRef pageHit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, collection, MakePageLocation(1), EStickyState::Sticky, page,
                pageHit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*fixture.Cache, page, page.Index()));
        const THandleState sourceState =
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(sourceState.IsSticky() && sourceState.IsTransitionField());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);

        UNIT_ASSERT(
            TCacheTestAccess::DetachCollection(*fixture.Cache, fixture.Registry, collection));
        collectionRef.Drop();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        const ui64 residentBytes = fixture.Cache->ResidentBytes();
        UNIT_ASSERT(!TCacheTestAccess::RelocatePage(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionReferences(*fixture.Cache, collection), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), residentBytes);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
    }
    Y_UNIT_TEST(ReadyPageCanBecomeStickyAndDetach) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(16, 17, 18));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const auto key = TCacheKey::Page(collection, 1);
        const TPageCacheItem page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);

        UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), page.Index());
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsSticky());
        UNIT_ASSERT(TCacheTestAccess::MakePageSticky(*fixture.Cache, page));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), pageBytes);

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
    }
    Y_UNIT_TEST(StickyPromotionLosesToCollectionDisable) {
        constexpr ui32 size = 64;
        constexpr ui64 bytes = size + TSharedData::OverheadSize;
        for (auto sourceTier : { ECacheTier::Regular, ECacheTier::InMemory }) {
            for (auto mode : { ECacheMode::Regular, ECacheMode::TryKeepInMemory }) {
                TFixture fixture;
                auto& cache = *fixture.Cache;
                UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
                const auto collection = CreateModeCollection(
                    cache, fixture.Registry, TLogoBlobID(19, 20, 21),
                    sourceTier == ECacheTier::InMemory ? ECacheMode::TryKeepInMemory
                                                       : ECacheMode::Regular);
                TTestCachePageRef initialOwner;
                const auto page =
                    InsertOwnedSizedPage(cache, collection, 1, size, 's', initialOwner);
                initialOwner.Drop();
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(cache, page.Index()).IsHotInTier(sourceTier));
                if (sourceTier == ECacheTier::InMemory) {
                    UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
                }
                // Leave mode sweeps queued so the promotion starts from the original Hot tier
                UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));

                TCacheGate gate;
                gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageLinked, page.CacheItem());
                TCacheHookGuard hookGuard(cache, gate.Hooks);
                bool promoted = true;
                TGateThread promoter(gate, [&] {
                    Y_ABORT_UNLESS(!HasCacheThreadIndex());
                    TCacheThreadTestAccess::SetTestCache(cache, 0);
                    Y_DEFER {
                        TCacheThreadTestAccess::ClearTestCache();
                    };
                    promoted = TCacheTestAccess::MakePageSticky(cache, page);
                });
                gate.Slots[0].Wait();
                UNIT_ASSERT_VALUES_EQUAL(cache.StickyOwnedBytes(), bytes);
                UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, mode));
                UNIT_ASSERT_VALUES_EQUAL(cache.StickyOwnedBytes(), 0);
                gate.Slots[0].Release();
                promoter.Join();
                UNIT_ASSERT(!promoted);
                UNIT_ASSERT_VALUES_EQUAL(
                    TCacheTestAccess::StickyPageListHead(cache, collection), 0);
                const auto finalTier = mode == ECacheMode::TryKeepInMemory ? ECacheTier::InMemory
                                                                           : ECacheTier::Regular;
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(cache, page.Index()).IsHotInTier(finalTier));
                for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
                    const auto& usage = TCacheTestAccess::TierUsage(cache, tier);
                    UNIT_ASSERT_VALUES_EQUAL(usage.Hot.PagesEstimate(), tier == finalTier ? 1 : 0);
                    UNIT_ASSERT_VALUES_EQUAL(
                        usage.Hot.BytesEstimate(), tier == finalTier ? bytes : 0);
                }
                UNIT_ASSERT_VALUES_EQUAL(cache.StickyBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    cache.InMemoryOwnedPages(), finalTier == ECacheTier::InMemory ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    cache.InMemoryOwnedBytes(), finalTier == ECacheTier::InMemory ? bytes : 0);

                UNIT_ASSERT(cache.SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
                for (ui32 step = 0; step < 1024
                     && TCacheTestAccess::HandleState(cache, page.Index())
                            .IsHotInTier(ECacheTier::InMemory);
                     ++step)
                {
                    cache.BeginOperation().Eviction().ProcessHotAtMinimum(ECacheTier::InMemory);
                }
                UNIT_ASSERT(
                    TCacheTestAccess::HandleState(cache, page.Index())
                        .IsHotInTier(ECacheTier::Regular));
                UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedBytes(), 0);
                UNIT_ASSERT(TCacheTestAccess::EvictFromHot(cache, page));
                UNIT_ASSERT(TCacheTestAccess::EraseCold(cache, MakeColdItem(cache, page.Index())));
                for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
                    const auto& usage = TCacheTestAccess::TierUsage(cache, tier);
                    UNIT_ASSERT_VALUES_EQUAL(usage.Hot.PagesEstimate(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(usage.Hot.BytesEstimate(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(usage.Cold.PagesEstimate(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(usage.Cold.BytesEstimate(), 0);
                }
                UNIT_ASSERT_VALUES_EQUAL(cache.InMemoryOwnedPages(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache.StickyOwnedBytes(), 0);
                UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
            }
        }
    }
    Y_UNIT_TEST(ConcurrentStickyPageInsertionPreservesBothPages) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(10, 11, 12));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        std::array<TPageCacheItem, 2> pages;
        for (ui32 index = 0; index < pages.size(); ++index) {
            const auto key = TCacheKey::Page(collection, index);
            pages[index] = AllocatePage(
                *fixture.Cache, key, 4096, NTable::NPage::EPage::DataPage, 0, EStickyState::None);
            UNIT_ASSERT(pages[index]);
        }

        std::atomic<bool> start = false;
        std::array<bool, 2> ready{};
        std::array<std::thread, 2> workers;
        for (ui32 index = 0; index < workers.size(); ++index) {
            workers[index] = std::thread([&, index] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, index);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                UNIT_ASSERT(TCacheTestAccess::MakePendingPageSticky(*fixture.Cache, pages[index]));
                ready[index] = TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, pages[index], MakePageData(pages[index].Index()));
            });
        }
        start.store(true, std::memory_order_release);
        for (std::thread& worker : workers) {
            worker.join();
        }
        UNIT_ASSERT(ready[0] && ready[1]);

        const ui32 head = TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection);
        UNIT_ASSERT(head == pages[0].Index() || head == pages[1].Index());
        const ui32 tail = TCacheTestAccess::NextInOwner(*fixture.Cache, head);
        UNIT_ASSERT(tail == pages[0].Index() || tail == pages[1].Index());
        UNIT_ASSERT_VALUES_UNEQUAL(head, tail);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*fixture.Cache, tail), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, collection.Index()).Refs(), 0);
    }
    Y_UNIT_TEST(ReviewR13ConcurrentStickyAdmissionTracksAllCharges) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(13, 14, 15));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        std::array<TPageCacheItem, 2> pages;
        std::atomic<bool> start = false;
        std::array<std::thread, 2> workers;
        for (ui32 index = 0; index < workers.size(); ++index) {
            workers[index] = std::thread([&, index] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, index);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                pages[index] = AllocatePage(
                    *fixture.Cache, TCacheKey::Page(collection, index), 4096,
                    NTable::NPage::EPage::DataPage, 0, EStickyState::Sticky);
            });
        }
        start.store(true, std::memory_order_release);
        for (std::thread& worker : workers) {
            worker.join();
        }

        ui32 stickyCount = 0;
        for (TPageCacheItem page : pages) {
            UNIT_ASSERT(page);
            stickyCount +=
                TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsStickyField();
        }
        UNIT_ASSERT_VALUES_EQUAL(stickyCount, pages.size());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), pages.size() * pageBytes);
        for (TPageCacheItem page : pages) {
            TCacheTestAccess::DiscardCandidate(*fixture.Cache, page);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
    }
    Y_UNIT_TEST(StickyWithdrawalAfterReadyAccountingRefundsBudgetOnce) {
        TFixture fixture;
        const TLogoBlobID id(95, 96, 106);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        const auto page = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 0), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeReadyStatePublication, page.CacheItem());
        TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
        bool ready = false;
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            ready =
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index()));
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), bytes);
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(ready);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsHot());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), bytes);
    }
    Y_UNIT_TEST(CollectionStickyDisableCoversReadyAndCompletingPages) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(12, 13, 14));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const TPageCacheItem ready = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 1), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        const TPageCacheItem completing = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 2), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(ready && completing);
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 2 * pageBytes);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, ready, MakePageData(ready.Index())));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforePageReadyState, completing.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool completed = false;
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            completed = TCacheTestAccess::MakeReadyPage(
                *cache, completing, MakePageData(completing.Index()));
        });
        gate.Slots[0].Wait();

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        for (TPageCacheItem page : { ready, completing }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsStickyNoneField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, page.Index()), 0);
        }
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, ready.Index()).IsHot());
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, completing.Index()).IsCompleting());

        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(completed);
        const THandleState completedState =
            TCacheTestAccess::HandleState(*fixture.Cache, completing.Index());
        UNIT_ASSERT(completedState.IsHot());
        UNIT_ASSERT(completedState.IsStickyNoneField());

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Sticky));
        const TPageCacheItem kept = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 3), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(kept);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, kept, MakePageData(kept.Index())));
        const THandleState keptState = TCacheTestAccess::HandleState(*fixture.Cache, kept.Index());
        UNIT_ASSERT(keptState.IsSticky());
        UNIT_ASSERT(keptState.IsStickyField());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), kept.Index());
    }
    Y_UNIT_TEST(StickyPageLinkedAfterSinglePassDrain) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(31, 32, 33));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const TPageCacheItem existing = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 1), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        const TPageCacheItem pending = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 2), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::None);
        UNIT_ASSERT(existing && pending);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, existing, MakePageData(existing.Index())));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeStickyPageListLink, pending.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool ready = false;
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            TCacheTestAccess::MakePendingPageSticky(*cache, pending);
            ready = TCacheTestAccess::MakeReadyPage(*cache, pending, MakePageData(pending.Index()));
        });
        gate.Slots[0].Wait();

        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);

        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(ready);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyOwnedBytes(), 0);
        for (TPageCacheItem page : { existing, pending }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsHot());
            UNIT_ASSERT(state.IsStickyNoneField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, page.Index()), 0);
        }
    }
    Y_UNIT_TEST(StickyListDetachRetainsPendingInsertion) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(13, 14, 15));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const auto existingKey = TCacheKey::Page(collection, 1);
        const TPageCacheItem existing = AllocatePage(
            *fixture.Cache, existingKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(existing);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, existing, MakePageData(existing.Index())));

        const auto pendingKey = TCacheKey::Page(collection, 2);
        const TPageCacheItem pending = AllocatePage(
            *fixture.Cache, pendingKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::None);
        UNIT_ASSERT(pending);

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageLinked, pending.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool ready = false;
        TGateThread completer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            TCacheTestAccess::MakePendingPageSticky(*cache, pending);
            ready = TCacheTestAccess::MakeReadyPage(*cache, pending, MakePageData(pending.Index()));
        });
        gate.Slots[0].Wait();

        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*cache, existing, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), pending.Index());
        const THandleState pendingState =
            TCacheTestAccess::HandleState(*fixture.Cache, pending.Index());
        UNIT_ASSERT(pendingState.IsPending());
        UNIT_ASSERT(pendingState.IsStickyField());
        const THandleState existingState =
            TCacheTestAccess::HandleState(*fixture.Cache, existing.Index());
        UNIT_ASSERT(existingState.IsSticky());
        UNIT_ASSERT(existingState.IsTransitionField());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, existing.Index()), 0);

        gate.Slots[0].Release();
        completer.Join();
        UNIT_ASSERT(ready);
        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*cache, existing, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        for (TPageCacheItem page : { existing, pending }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsSticky());
            UNIT_ASSERT(state.IsTransitionField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, page.Index()), 0);
        }
    }
    Y_UNIT_TEST(StickyListDetachRetainsInFlightPromotion) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(16, 17, 19));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));

        const auto existingKey = TCacheKey::Page(collection, 1);
        const TPageCacheItem existing = AllocatePage(
            *fixture.Cache, existingKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(existing);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, existing, MakePageData(existing.Index())));

        const auto promotingKey = TCacheKey::Page(collection, 2);
        const TPageCacheItem promoting = AllocatePage(*fixture.Cache, promotingKey, 4096);
        UNIT_ASSERT(promoting);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, promoting, MakePageData(promoting.Index())));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, promoting.Index()).IsHot());

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageLinked, promoting.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool promoted = false;
        TGateThread promoter(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            promoted = TCacheTestAccess::MakePageSticky(*cache, promoting);
        });
        gate.Slots[0].Wait();

        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*cache, existing, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), promoting.Index());
        const THandleState promotingState =
            TCacheTestAccess::HandleState(*fixture.Cache, promoting.Index());
        UNIT_ASSERT(promotingState.IsHot());
        UNIT_ASSERT(promotingState.IsStickyField());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, promoting.Index()), 0);
        const THandleState existingState =
            TCacheTestAccess::HandleState(*fixture.Cache, existing.Index());
        UNIT_ASSERT(existingState.IsSticky());
        UNIT_ASSERT(existingState.IsTransitionField());

        gate.Slots[0].Release();
        promoter.Join();
        UNIT_ASSERT(promoted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, promoting.Index()).IsSticky());

        UNIT_ASSERT(TCacheTestAccess::UnstickyCutPages(*cache, existing, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);
        for (TPageCacheItem page : { existing, promoting }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsSticky());
            UNIT_ASSERT(state.IsTransitionField());
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::NextInOwner(*fixture.Cache, page.Index()), 0);
        }
    }
    Y_UNIT_TEST(StickyListMergePreservesConcurrentInsertions) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(16, 17, 18));
        const TCollectionCacheItem collection = AllocateCollection(*fixture.Cache, collectionKey);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));

        const auto existingKey = TCacheKey::Page(collection, 1);
        const TPageCacheItem existing = AllocatePage(
            *fixture.Cache, existingKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(existing);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, existing, MakePageData(existing.Index())));

        const auto beforeExchangeKey = TCacheKey::Page(collection, 2);
        const TPageCacheItem beforeExchange = AllocatePage(
            *fixture.Cache, beforeExchangeKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::None);
        UNIT_ASSERT(beforeExchange);
        const auto afterExchangeKey = TCacheKey::Page(collection, 3);
        const TPageCacheItem afterExchange = AllocatePage(
            *fixture.Cache, afterExchangeKey, 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::None);
        UNIT_ASSERT(afterExchange);

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageListDetached, collection.CacheItem());
        gate.Slots[1].Arm(
            ECacheHookPoint::AfterStickyPageListHeadPublished, collection.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool cut = false;
        TGateThread cutter(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            cut = TCacheTestAccess::UnstickyCutPages(
                *cache, existing, fixture.Capacity.HandleCount());
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), 0);

        UNIT_ASSERT(TCacheTestAccess::MakePendingPageSticky(*cache, beforeExchange));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *cache, beforeExchange, MakePageData(beforeExchange.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection),
            beforeExchange.Index());

        gate.Slots[0].Release();
        gate.Slots[1].Wait();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection), existing.Index());

        UNIT_ASSERT(TCacheTestAccess::MakePendingPageSticky(*cache, afterExchange));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *cache, afterExchange, MakePageData(afterExchange.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection),
            afterExchange.Index());

        gate.Slots[1].Release();
        cutter.Join();
        UNIT_ASSERT(cut);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*fixture.Cache, collection),
            afterExchange.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, afterExchange.Index()), existing.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, existing.Index()),
            beforeExchange.Index());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::NextInOwner(*fixture.Cache, beforeExchange.Index()), 0);
        for (TPageCacheItem page : { existing, beforeExchange, afterExchange }) {
            const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
            UNIT_ASSERT(state.IsSticky());
            UNIT_ASSERT(state.IsStickyField());
        }
    }
    Y_UNIT_TEST(StickyMergeRetainsConcurrentPageWhenFetchFails) {
        TFixture fixture;
        const TLogoBlobID id(16, 17, 19);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));

        std::atomic<ui32> completed = 0;
        std::atomic<ui32> ready = 0;
        std::atomic<ui64> completedItem = 0;
        TVector<TTestCachePageRequest> requests;
        requests.emplace_back(
            MakePageLocation(1), new TTestPageFetchWaiter(completed, ready, completedItem));
        UNIT_ASSERT(fixture.Cache->FindOrInsertBatch(collection, requests));
        UNIT_ASSERT(requests[0].Status() == ECacheResultStatus::Inserted);
        const TPageCacheItem pending = requests[0].Fetch().CacheItem();
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, pending.Index()).IsStickyField());

        const TPageCacheItem cutPage = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 2), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::Sticky);
        UNIT_ASSERT(cutPage);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, cutPage, MakePageData(cutPage.Index())));
        const TPageCacheItem concurrent = AllocatePage(
            *fixture.Cache, TCacheKey::Page(collection, 3), 4096, NTable::NPage::EPage::DataPage, 0,
            EStickyState::None);
        UNIT_ASSERT(concurrent);

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterStickyPageListDetached, collection.CacheItem());
        gate.Slots[1].Arm(
            ECacheHookPoint::AfterStickyPageListHeadPublished, collection.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        bool cut = false;
        TGateThread cutter(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            cut = TCacheTestAccess::UnstickyCutPages(*cache, cutPage, cutPage.Index());
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::StickyPageListHead(*cache, collection), 0);
        UNIT_ASSERT(TCacheTestAccess::MakePendingPageSticky(*cache, concurrent));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*cache, concurrent, MakePageData(concurrent.Index())));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*cache, collection), concurrent.Index());

        gate.Slots[0].Release();
        gate.Slots[1].Wait();
        UNIT_ASSERT(FailFetch(requests[0].Fetch()));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*cache, collection), concurrent.Index());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::NextInOwner(*cache, concurrent.Index()), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, pending.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(completed.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ready.load(), 0);

        gate.Slots[1].Release();
        cutter.Join();
        UNIT_ASSERT(cut);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::StickyPageListHead(*cache, collection), concurrent.Index());
        UNIT_ASSERT(cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::StickyPageListHead(*cache, collection), 0);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, concurrent.Index()).IsStickyNoneField());
    }

    Y_UNIT_TEST(RegularHotAgingReconcilesEligiblePagesWithZeroInMemoryBudget) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        UNIT_ASSERT(ConfigureInMemory(cache, 0));
        const auto page = InsertReadyPage(cache, TCacheKey::Page(fixture.Item, 0));
        TTestCachePageRef held;
        UNIT_ASSERT(cache.Find(fixture.Item, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::TryKeepInMemory));
        UNIT_ASSERT(cache.InMemoryEligibleReadyBytes());
        TCacheTestAccess::ProcessHotToken(cache, page);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(cache, page.Index()).IsColdInTier(ECacheTier::Regular));
        held.Drop();
        UNIT_ASSERT_VALUES_EQUAL(cache.PayloadUsage(), 0);
    }

    Y_UNIT_TEST(HotAgingPreservesHitAfterAcquisition) {
        TPageAttachmentFixture fixture;
        const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(fixture.Item, 0));
        TCacheTestAccess::CheckHitAfterHotAging(*fixture.Cache, fixture.Item, page);
    }

    Y_UNIT_TEST(ReheatBeforeDemotionReleaseReconcilesTheNewCacheMode) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(ConfigureInMemory(cache, 4 * bytes));
        const auto page = InsertReadyPage(cache, TCacheKey::Page(fixture.Item, 0));
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeLastColdModeCheck, page.CacheItem());
        TCacheHookGuard guard(cache, gate.Hooks);
        bool evicted = false;
        TGateThread worker(gate, [&] {
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            evicted = TCacheTestAccess::EvictFromHot(cache, page);
        });
        gate.Slots[0].Wait();
        TTestCachePageRef held;
        UNIT_ASSERT(cache.Find(fixture.Item, 0, held) == ECacheResultStatus::Hit);
        UNIT_ASSERT(held.CacheItem() == page);
        held.Drop();
        UNIT_ASSERT(cache.SetCollectionPagesCacheMode(fixture.Item, ECacheMode::TryKeepInMemory));
        gate.Slots[0].Release();
        worker.Join();
        UNIT_ASSERT(evicted);
        const auto state = TCacheTestAccess::HandleState(cache, page.Index());
        UNIT_ASSERT(state.IsHotInTier(ECacheTier::InMemory));
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.ColdPages(), 0);
    }

    Y_UNIT_TEST(RetirementBeforeDemotionReleaseDropsTheCollectionReference) {
        TPageAttachmentFixture fixture;
        auto& cache = *fixture.Cache;
        const auto page = InsertReadyPage(cache, TCacheKey::Page(fixture.Item, 0));
        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeLastColdModeCheck, page.CacheItem());
        TCacheHookGuard guard(cache, gate.Hooks);
        bool evicted = false;
        TGateThread worker(gate, [&] {
            TCacheThreadTestAccess::SetTestCache(cache, 0);
            Y_DEFER {
                TCacheThreadTestAccess::ClearTestCache();
            };
            evicted = TCacheTestAccess::EvictFromHot(cache, page);
        });
        gate.Slots[0].Wait();
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(cache, page.Index()).IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 1);
        gate.Slots[0].Release();
        worker.Join();
        UNIT_ASSERT(evicted);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::PageReferences(cache, fixture.Item), 0);
    }

    Y_UNIT_TEST(ReheatOvertakesHotEvictionAccounting) {
        for (ECacheMode mode : { ECacheMode::Regular, ECacheMode::TryKeepInMemory }) {
            TFixture fixture;
            const TLogoBlobID id(37, 39, 43);
            const auto collection = AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(collection);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, mode));
            const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
            if (mode == ECacheMode::TryKeepInMemory) {
                UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * pageBytes));
            }
            const auto page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
            AssertPageUnreferenced(*fixture.Cache, page);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotPages(), 1);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->StickyPages(), 0);

            TCacheGate gate;
            gate.Slots[0].Arm(ECacheHookPoint::AfterHotEvictionPublished, page.CacheItem());
            TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
            auto cache = fixture.Cache;
            bool evicted = false;
            TGateThread evictor(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                if (mode == ECacheMode::Regular) {
                    TCacheTestAccess::ProcessHotToken(*cache, page);
                    evicted = true;
                } else {
                    evicted = TCacheTestAccess::EvictFromHot(*cache, page);
                }
            });
            gate.Slots[0].Wait();
            const bool keep = mode == ECacheMode::TryKeepInMemory;
            UNIT_ASSERT(
                TCacheTestAccess::HandleState(*cache, page.Index()).State()
                == (keep ? EHandleState::InMemoryCold : EHandleState::Cold));

            if (!keep) {
                AssertPageUnreferenced(*cache, page);
            }
            TTestCachePageRef held;
            UNIT_ASSERT(cache->Find(collection, 1, held) == ECacheResultStatus::Hit);
            UNIT_ASSERT(held.CacheItem() == page);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, page.Index()).IsHot());
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdPagesEstimate(*cache), keep ? 0 : -1);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::InMemoryColdPagesEstimate(*cache), keep ? -1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->HotPages(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cache->ColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->InMemoryColdPages(), 0);

            gate.Slots[0].Release();
            evictor.Join();
            UNIT_ASSERT(evicted);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdPagesEstimate(*cache), 0);
            UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::InMemoryColdPagesEstimate(*cache), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->HotPages(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cache->ColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->InMemoryColdPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->StickyPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->HotBytes(), pageBytes);
            UNIT_ASSERT_VALUES_EQUAL(cache->ResidentBytes(), pageBytes);
            UNIT_ASSERT_VALUES_EQUAL(held.size(), 4096);
        }
    }
    Y_UNIT_TEST(HotEvictionRetainsOriginalPageThroughAccounting) {
        for (ECacheMode mode : { ECacheMode::Regular, ECacheMode::TryKeepInMemory }) {
            TFixture fixture;
            const TLogoBlobID id(37, 39, mode == ECacheMode::Regular ? 44 : 45);
            const TCollectionCacheItem collection =
                AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
            UNIT_ASSERT(
                TCacheTestAccess::MakeReady(
                    *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(collection, mode));
            const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
            UNIT_ASSERT(fixture.Cache->UpdateSoftLimitOverride(3 * bytes));
            UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(bytes));
            const TPageCacheItem page =
                InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
            TTestCachePageRef held;
            UNIT_ASSERT(fixture.Cache->Find(collection, 1, held) == ECacheResultStatus::Hit);
            TCollection* value =
                TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index());
            UNIT_ASSERT_VALUES_EQUAL(value->InMemoryEligibleReadyBytes(), bytes);

            TCacheGate gate;
            gate.Slots[0].Arm(ECacheHookPoint::AfterHotEvictionPublished, page.CacheItem());
            TCacheHookGuard guard(*fixture.Cache, gate.Hooks);
            auto cache = fixture.Cache;
            bool evicted = false;
            TGateThread evictor(gate, [&] {
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                evicted = TCacheTestAccess::EvictFromHot(*cache, page);
            });
            gate.Slots[0].Wait();
            UNIT_ASSERT(cache->UpdateSoftLimitOverride(0));
            held.Drop();
            const THandleState pinned = TCacheTestAccess::HandleState(*cache, page.Index());
            UNIT_ASSERT_VALUES_EQUAL(pinned.Version(), page.Version());
            UNIT_ASSERT(pinned.IsCold());
            UNIT_ASSERT_VALUES_EQUAL(pinned.Refs(), 1);
            UNIT_ASSERT_VALUES_EQUAL(value->InMemoryEligibleReadyBytes(), bytes);

            gate.Slots[0].Release();
            evictor.Join();
            UNIT_ASSERT(evicted);
            UNIT_ASSERT(TCacheTestAccess::HandleState(*cache, page.Index()).IsFree());
            UNIT_ASSERT_VALUES_EQUAL(value->InMemoryEligibleReadyBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->ResidentBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(cache->RetainedBytes(), 0);
        }
    }
    Y_UNIT_TEST(HotEvictionPinQueuesInitialInMemoryColdEntry) {
        TFixture fixture;
        const TLogoBlobID id(37, 39, 46);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * bytes));
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        const THandleState state = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(state.IsInMemoryCold());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdEntries(*fixture.Cache, ECacheTier::InMemory), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index())
                ->InMemoryEligibleReadyBytes(),
            bytes);
    }
    Y_UNIT_TEST(StaleHotWordDoesNotReclassifyColdPage) {
        TFixture fixture;
        const TLogoBlobID id(37, 39, 47);
        const TCollectionCacheItem collection =
            AllocateCollection(*fixture.Cache, TCacheKey::Collection(id));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection, MakeCollection(id)));
        UNIT_ASSERT(
            fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::TryKeepInMemory));
        const ui64 bytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(bytes));
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 1));
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        const ui64 retained = fixture.Cache->RetainedBytes();
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(2 * bytes));
        TCacheTestAccess::ProcessHotToken(*fixture.Cache, page);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->RetainedBytes(), retained);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->InMemoryOwnedBytes(), bytes);
    }
    Y_UNIT_TEST(ReorderedCategoryTransfersConverge) {
        TFixture fixture;
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 103);
        const auto page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));

        TCacheTestAccess::TransferColdToHot(*fixture.Cache, pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdBytesEstimate(*fixture.Cache), -static_cast<i64>(pageBytes));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), 2 * pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);

        TCacheTestAccess::TransferHotToCold(*fixture.Cache, pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::ColdBytesEstimate(*fixture.Cache), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);

        TCacheTestAccess::DiscardCandidate(*fixture.Cache, page);
    }
    Y_UNIT_TEST(ApplicationOwnerRetainsCacheAndSpace) {
        TFixture fixture;
        TIntrusivePtr<TTestCache> applicationOwner = fixture.Cache;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 102);
        {
            const auto page = AllocatePage(*fixture.Cache, key, 4096);
            UNIT_ASSERT(page);
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        }

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Ref);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache.RefCount(), 2);

        auto hold = std::move(found.Ref);
        fixture.Cache.Reset();
        hold.Drop();
        TCacheThreadTestAccess::ClearTestCache();
        applicationOwner.Reset();
    }
    Y_UNIT_TEST(UnboundDropAbandonsItemForFinalSweep) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 104);
        const TPageCacheItem page = InsertReadyPage(*fixture.Cache, key);
        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);

        TCacheThreadTestAccess::ClearTestCache();
        found.Ref.Drop();

        TCacheThreadTestAccess::SetTestCache(
            *fixture.Cache, TCacheTestAccess::HazardCount(*fixture.Cache) - 1);
        const THandleState abandoned = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT_VALUES_EQUAL(abandoned.Refs(), 1);
    }
    Y_UNIT_TEST(FinalTombstoneHoldStartsOuterOperation) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(1, 2), 103);
        TTestCacheItemRef hold;
        ui32 pageIndex = 0;
        ui32 pageVersion = 0;

        {
            const auto page = AllocatePage(*fixture.Cache, key, 4096);
            UNIT_ASSERT(page);
            pageIndex = page.Index();
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);

            hold = TCacheTestAccess::AcquirePending(*fixture.Cache, key);

            pageVersion =
                TCacheTestAccess::WithHandle(*fixture.Cache, page.Index(), [](THandle& handle) {
                    const THandleState state =
                        THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
                    UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
                    TPageFetchState* fetch = handle.Payload.PendingPage.Fetch.load();
                    UNIT_ASSERT(fetch);
                    fetch->UnRef();
                    handle.Payload.PendingPage.Fetch = nullptr;
                    handle.Payload.InitializePage({});
                    handle.State.store(
                        state.IncrementRefs().WithState(EHandleState::Tombstone).Raw(),
                        std::memory_order_release);
                    return state.Version();
                });
            TCacheTestAccess::FinishErase(
                *fixture.Cache, TCacheItem::Make(pageVersion, page.Index()), key);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(
                    *fixture.Cache, page.Index(), std::memory_order_relaxed)
                    .Refs(),
                1);
        }

        hold.Drop();
        const THandleState state =
            TCacheTestAccess::HandleState(*fixture.Cache, pageIndex, std::memory_order_relaxed);
        UNIT_ASSERT(state.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(state.Version(), AdvanceItemVersion(pageVersion));
    }
    Y_UNIT_TEST(PublicWriterStickysSuccessorPublishedBeforeErase) {
        TFixture fixture;
        const auto keys = MakeAdjacentKeys(*fixture.Space, MakeCollectionCacheItem(4, 5), 400);
        const auto target = AllocatePage(*fixture.Cache, keys[0], 4096);
        UNIT_ASSERT(target);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, keys[0], target).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, target, MakePageData(target.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, target));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterTableLinkCas);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);

        auto cache = fixture.Cache;
        ECacheResultStatus status = ECacheResultStatus::Miss;
        TPageCacheItem inserted;
        TTestCachePageRef hit;
        TGateThread writer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            status = FindOrInsertPage(
                *cache, PageCollection(keys[1]), MakePageLocation(keys[1].Word(1)),
                EStickyState::None, inserted, hit);
        });

        gate.Slots[0].Wait();
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, target));
        const THandleState afterOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, target.Index());
        UNIT_ASSERT(afterOwner.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(afterOwner.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        gate.Slots[0].Release();
        writer.Join();

        UNIT_ASSERT(status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, target.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        UNIT_ASSERT(FindPage(*fixture.Cache, keys[0]).Status == ECacheResultStatus::Miss);
        auto successor = FindPage(*fixture.Cache, keys[1]);
        UNIT_ASSERT(successor.Status == ECacheResultStatus::Hit);
        successor.Ref.Drop();
    }
    Y_UNIT_TEST(PublicWriterRetriesAfterEraseWinsBeforeLinkCas) {
        TFixture fixture;
        const auto keys = MakeAdjacentKeys(*fixture.Space, MakeCollectionCacheItem(4, 5), 410);
        const auto target = AllocatePage(*fixture.Cache, keys[0], 4096);
        UNIT_ASSERT(target);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, keys[0], target).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, target, MakePageData(target.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, target));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeTableLinkCas);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);

        auto cache = fixture.Cache;
        ECacheResultStatus status = ECacheResultStatus::Miss;
        TPageCacheItem inserted;
        TTestCachePageRef hit;
        TGateThread writer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            status = FindOrInsertPage(
                *cache, PageCollection(keys[1]), MakePageLocation(keys[1].Word(1)),
                EStickyState::None, inserted, hit);
        });

        gate.Slots[0].Wait();
        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, target));
        const THandleState afterOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, target.Index());
        UNIT_ASSERT(afterOwner.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(afterOwner.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        gate.Slots[0].Release();
        writer.Join();

        UNIT_ASSERT(status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, target.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        auto successor = FindPage(*fixture.Cache, keys[1]);
        UNIT_ASSERT(successor.Status == ECacheResultStatus::Hit);
        successor.Ref.Drop();
    }
    Y_UNIT_TEST(PublicHelperBecomesFinalRefAfterOwnerRelease) {
        TFixture fixture;
        const auto keys = MakeAdjacentKeys(*fixture.Space, MakeCollectionCacheItem(4, 5), 420);
        const auto target = AllocatePage(*fixture.Cache, keys[0], 4096);
        UNIT_ASSERT(target);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, keys[0], target).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, target, MakePageData(target.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, target));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::AfterTombstoneOwnerClaim);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        std::atomic<bool> reclaimed = false;
        TGateThread owner(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            reclaimed.store(cache->ReclaimCold(), std::memory_order_release);
        });
        gate.Slots[0].Wait();

        gate.Slots[1].Arm(ECacheHookPoint::AfterTombstoneHelperClaim);
        ECacheResultStatus status = ECacheResultStatus::Miss;
        TPageCacheItem inserted;
        TTestCachePageRef hit;
        TGateThread writer(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            status = FindOrInsertPage(
                *cache, PageCollection(keys[1]), MakePageLocation(keys[1].Word(1)),
                EStickyState::None, inserted, hit);
        });
        gate.Slots[1].Wait();
        gate.Slots[0].Release();
        owner.Join();
        UNIT_ASSERT(reclaimed.load(std::memory_order_acquire));
        const THandleState afterOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, target.Index());
        UNIT_ASSERT(afterOwner.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(afterOwner.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        gate.Slots[1].Release();
        writer.Join();

        UNIT_ASSERT(status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(inserted);
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, target.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, inserted, MakePageData(inserted.Index())));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        auto successor = FindPage(*fixture.Cache, keys[1]);
        UNIT_ASSERT(successor.Status == ECacheResultStatus::Hit);
        successor.Ref.Drop();
    }
    Y_UNIT_TEST(PublicHelperWinsBeforeFinalTombstoneCas) {
        TFixture fixture;
        const auto keys = MakeAdjacentKeys(*fixture.Space, MakeCollectionCacheItem(4, 5), 430);
        const auto target = AllocatePage(*fixture.Cache, keys[0], 4096);
        UNIT_ASSERT(target);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, keys[0], target).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, target, MakePageData(target.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, target));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeTombstoneFinalCas, target.CacheItem());
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        std::atomic<bool> reclaimed = false;
        TGateThread owner(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            reclaimed.store(cache->ReclaimCold(), std::memory_order_release);
        });
        gate.Slots[0].Wait();

        gate.Slots[1].Arm(ECacheHookPoint::AfterTombstoneHelperClaim, target.CacheItem());
        TGateThread helper(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 1);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            auto hold = TCacheTestAccess::AcquireTombstoneHelper(*cache, target.CacheItem());
            hold.Drop();
        });
        gate.Slots[1].Wait();
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, target.Index()).Refs(), 2);
        gate.Slots[0].Release();
        owner.Join();
        UNIT_ASSERT(reclaimed.load(std::memory_order_acquire));
        const THandleState afterOwner =
            TCacheTestAccess::HandleState(*fixture.Cache, target.Index());
        UNIT_ASSERT(afterOwner.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(afterOwner.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        gate.Slots[1].Release();
        helper.Join();

        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, target.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
        UNIT_ASSERT(FindPage(*fixture.Cache, keys[0]).Status == ECacheResultStatus::Miss);
    }
    Y_UNIT_TEST(PublicReclaimPausesBeforeFinalTombstoneCas) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(4, 5), 440);
        const auto page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));

        TCacheGate gate;
        gate.Slots[0].Arm(ECacheHookPoint::BeforeTombstoneFinalCas);
        TCacheHookGuard hookGuard(*fixture.Cache, gate.Hooks);
        auto cache = fixture.Cache;
        std::atomic<bool> reclaimed = false;
        TGateThread owner(gate, [&] {
            Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
            NSharedCache::TCacheThreadTestAccess::SetTestCache(*cache, 0);
            Y_DEFER {
                NSharedCache::TCacheThreadTestAccess::ClearTestCache();
            };
            reclaimed.store(cache->ReclaimCold(), std::memory_order_release);
        });

        gate.Slots[0].Wait();
        const THandleState paused = TCacheTestAccess::HandleState(*fixture.Cache, page.Index());
        UNIT_ASSERT(paused.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(paused.Refs(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, pageBytes));
        UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Miss);
        gate.Slots[0].Release();
        owner.Join();

        UNIT_ASSERT(reclaimed.load(std::memory_order_acquire));
        UNIT_ASSERT(TCacheTestAccess::HandleState(*fixture.Cache, page.Index()).IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->OverallUsage(), ExpectedOverallUsage(*fixture.Cache, 0));
    }
    Y_UNIT_TEST(PendingFindAndEqualInsert) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(2, 3), 200);
        const auto candidate = AllocatePage(*fixture.Cache, key, 8192);
        UNIT_ASSERT(candidate);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, candidate).Status
            == ECacheResultStatus::Inserted);

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Pending);
        UNIT_ASSERT(!found.Ref);

        const auto duplicate = AllocatePage(*fixture.Cache, key, 8192);
        UNIT_ASSERT(duplicate);
        auto existing = FindOrInsertPage(*fixture.Cache, key, duplicate);
        UNIT_ASSERT(existing.Status == ECacheResultStatus::Pending);
        UNIT_ASSERT(!existing.Ref);
    }
    Y_UNIT_TEST(TerminalBoundaryReloadsOwnerVersion) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(2, 3), 201);
        const auto page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);

        const auto [state, terminal] =
            TCacheTestAccess::WithHandle(*fixture.Cache, page.Index(), [](THandle& handle) {
                return std::pair{
                    THandleState::FromRaw(handle.State.load(std::memory_order_acquire)),
                    TCacheItem::FromRaw(handle.Next.load(std::memory_order_acquire)),
                };
            });
        const TCacheItem owner = TCacheItem::Make(state.Version(), page.Index());
        UNIT_ASSERT(terminal.IsNull());
        UNIT_ASSERT(TCacheTestAccess::ValidateTerminalOwner(*fixture.Cache, owner, terminal));

        TCacheTestAccess::WithHandle(*fixture.Cache, page.Index(), [&](THandle& handle) {
            handle.State.store(
                state.WithVersion(AdvanceItemVersion(state.Version())).Raw(),
                std::memory_order_release);
        });
        UNIT_ASSERT(!TCacheTestAccess::ValidateTerminalOwner(*fixture.Cache, owner, terminal));
        TCacheTestAccess::WithHandle(*fixture.Cache, page.Index(), [&](THandle& handle) {
            handle.State.store(state.Raw(), std::memory_order_release);
        });
    }
    Y_UNIT_TEST(PendingAcquireSurvivesGenerationChangeAfterTableFind) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(2, 3), 202);
        const auto page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);

        UNIT_ASSERT(TCacheTestAccess::AcquireAfterGenerationChange(*fixture.Cache, key, true));
        UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Pending);
    }
    Y_UNIT_TEST(AcquiredRefSurvivesGenerationChangeAfterTableFind) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(2, 3), 203);
        const auto page = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));

        UNIT_ASSERT(TCacheTestAccess::AcquireAfterGenerationChange(*fixture.Cache, key, false));
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, page.Index(), std::memory_order_relaxed)
                .Refs(),
            0);
        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        found.Ref.Drop();
    }
    Y_UNIT_TEST(HotHitSaturatesFrequencyInAcquireCas) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(3, 4), 300);
        const auto candidate = AllocatePage(*fixture.Cache, key, 4096);
        UNIT_ASSERT(candidate);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, key, candidate).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, candidate, MakePageData(candidate.Index())));

        for (ui8 expectedFrequency : { ui8{ 1 }, ui8{ 2 }, ui8{ 2 } }) {
            auto found = FindPage(*fixture.Cache, key);
            UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
            const auto state = TCacheTestAccess::HandleState(
                *fixture.Cache, candidate.Index(), std::memory_order_relaxed);
            UNIT_ASSERT_VALUES_EQUAL(state.Frequency(), expectedFrequency);
            UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
            found.Ref.Drop();
        }
    }
    Y_UNIT_TEST(ColdHitReheatsAndInvalidatesMembership) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(4, 5), 400);
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        ui32 pageIndex = 0;
        ui32 coldVersion = 0;
        {
            const auto page = AllocatePage(*fixture.Cache, key, 4096);
            UNIT_ASSERT(page);
            pageIndex = page.Index();
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
            coldVersion = TCacheTestAccess::ColdVersion(*fixture.Cache, page.Index());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), pageBytes);
        }

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        const THandleState state =
            TCacheTestAccess::HandleState(*fixture.Cache, pageIndex, std::memory_order_relaxed);
        UNIT_ASSERT(state.IsHot());
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::ColdVersion(*fixture.Cache, pageIndex),
            AdvanceColdVersion(coldVersion));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
        found.Ref.Drop();

        UNIT_ASSERT(!fixture.Cache->ReclaimCold());
        UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Hit);
    }
    Y_UNIT_TEST(LastColdReleasePublishesMembership) {
        TFixture fixture;
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(5, 6), 500);
        const ui64 pageBytes = 4096 + NActors::TSharedData::OverheadSize;
        ui32 pageIndex = 0;
        TPageCacheItem pageItem;
        {
            const auto page = AllocatePage(*fixture.Cache, key, 4096);
            UNIT_ASSERT(page);
            pageIndex = page.Index();
            pageItem = page;
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, key, page).Status == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
        }

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Ref);
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, pageItem));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, pageIndex, std::memory_order_relaxed)
                .IsCold());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->HotBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), pageBytes);

        found.Ref.Drop();
        UNIT_ASSERT(fixture.Cache->ReclaimCold());
        UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Miss);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, pageIndex, std::memory_order_relaxed)
                .IsFree());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ColdBytes(), 0);
    }
    Y_UNIT_TEST(S5FifoRoutesColdCandidates) {
        TFixture fixture(5);
        const auto token = MakeCollectionCacheItem(6, 7);
        TVector<ui32> pages;
        {
            for (ui64 offset = 0; offset <= TCacheTestAccess::EffectiveHotSlots(*fixture.Cache);
                 ++offset)
            {
                const auto key = TCacheKey::Page(token, offset);
                const auto page = AllocatePage(*fixture.Cache, key, 4096);
                UNIT_ASSERT(page);
                pages.push_back(page.Index());
                UNIT_ASSERT(
                    FindOrInsertPage(*fixture.Cache, key, page).Status
                    == ECacheResultStatus::Inserted);
                UNIT_ASSERT(
                    TCacheTestAccess::MakeReadyPage(
                        *fixture.Cache, page, MakePageData(page.Index())));
            }
        }

        ui32 coldPages = 0;
        for (ui32 index : pages) {
            const THandleState state =
                TCacheTestAccess::HandleState(*fixture.Cache, index, std::memory_order_relaxed);
            coldPages += state.IsCold();
        }
        UNIT_ASSERT(coldPages > 0);

        UNIT_ASSERT(fixture.Cache->ReclaimCold());
    }

    Y_UNIT_TEST(MixedSizeAndModeChurnPreservesDataAndAccounting) {
        TFixture fixture(7);
        std::array<TCollectionCacheItem, 2> collections;
        std::array<TTestCacheCollectionRef, 2> owners;
        for (ui32 index = 0; index < collections.size(); ++index) {
            const TLogoBlobID id(96, 108, index + 1);
            UNIT_ASSERT(
                TCacheTestAccess::FindOrInsertUnregistered(
                    *fixture.Cache, { .Id = id }, collections[index], owners[index])
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyUnregistered(
                    *fixture.Cache, collections[index], MakeCollection(id)));
            UNIT_ASSERT(fixture.Cache->Find(id, owners[index]) == ECacheResultStatus::Hit);
        }

        const ui64 initialLimit = fixture.Cache->CurrentLimit();
        UNIT_ASSERT(fixture.Cache->UpdateInMemoryLimit(initialLimit / 4));
        std::array<bool, 256> seen{};
        ui64 random = 0x4c464341434845;
        ui32 hits = 0;
        ui32 reloads = 0;
        for (ui32 step = 0; step < 10000; ++step) {
            if (step % 256 == 0) {
                const ui32 phase = step / 256;
                UNIT_ASSERT(
                    fixture.Cache->UpdateCurrentLimit(phase % 2 ? initialLimit / 2 : initialLimit));
                for (ui32 index = 0; index < collections.size(); ++index) {
                    UNIT_ASSERT(fixture.Cache->SetCollectionPagesCacheMode(
                        collections[index],
                        (phase + index) % 2 ? ECacheMode::TryKeepInMemory : ECacheMode::Regular));
                }
            }

            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            const ui32 pageId = random % seen.size();
            const ui64 size = 1_KB << ((pageId >> 1) & 3);
            TPageCacheItem page;
            TTestCachePageRef ref;
            ECacheResultStatus status = ECacheResultStatus::Miss;
            for (ui32 attempt = 0; attempt < 256; ++attempt) {
                status = FindOrInsertPage(
                    *fixture.Cache, collections[pageId % collections.size()],
                    MakePageLocation(pageId, size), EStickyState::None, page, ref);
                if (status != ECacheResultStatus::NoResource) {
                    break;
                }
                fixture.Cache->EnforceCurrentLimit();
            }
            if (status == ECacheResultStatus::Hit) {
                ++hits;
                UNIT_ASSERT_VALUES_EQUAL(ref.size(), size);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui8>(ref.data()[0]), static_cast<ui8>(pageId));
            } else {
                UNIT_ASSERT(status == ECacheResultStatus::Inserted);
                reloads += seen[pageId];
                UNIT_ASSERT(
                    TCacheTestAccess::MakeReadyPage(
                        *fixture.Cache, page, MakePageData(pageId, size)));
                seen[pageId] = true;
            }
            ref.Drop();

            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), fixture.Cache->ResidentBytes());
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Cache->ResidentBytes(),
                fixture.Cache->HotBytes()
                    + fixture.Cache->ColdBytes()
                    + fixture.Cache->StickyBytes());
        }
        UNIT_ASSERT(hits > 0);
        UNIT_ASSERT(reloads > 0);

        for (auto collection : collections) {
            UNIT_ASSERT(
                fixture.Cache->SetCollectionPagesCacheMode(collection, ECacheMode::Regular));
        }
        UNIT_ASSERT(fixture.Cache->UpdateCurrentLimit(1));
        for (ui32 attempt = 0; attempt < 4096 && fixture.Cache->ResidentBytes() != 0; ++attempt) {
            fixture.Cache->EnforceCurrentLimit();
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ResidentBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->ReservedPages(), 0);
    }

    Y_UNIT_TEST(PageAndCollectionShareTable) {
        TFixture fixture;
        const auto collectionKey = TCacheKey::Collection(TLogoBlobID(1, 2, 3));
        const auto pageKey = TCacheKey::Page(MakeCollectionCacheItem(7, 9), 42);
        const auto collection = AllocateCollection(*fixture.Cache, collectionKey);
        const auto page = AllocatePage(*fixture.Cache, pageKey, 4096);
        UNIT_ASSERT(collection);
        UNIT_ASSERT(page);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReady(
                *fixture.Cache, fixture.Registry, collection,
                MakeCollection(CollectionId(collectionKey))));
        UNIT_ASSERT(
            FindOrInsertCollection(*fixture.Cache, collectionKey, collection).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, pageKey, page).Status == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));

        auto foundCollection = FindCollection(*fixture.Cache, collectionKey);
        auto foundPage = FindPage(*fixture.Cache, pageKey);
        UNIT_ASSERT(foundCollection.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(foundPage.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(foundCollection.Ref.CacheItem() == collection);
        UNIT_ASSERT(foundCollection.Ref.CacheItem() == collection);
        UNIT_ASSERT_VALUES_EQUAL(
            foundCollection.Ref.GetCollection().Id(), CollectionId(collectionKey));
        UNIT_ASSERT_VALUES_EQUAL(
            &foundCollection.Ref.GetCollection(),
            TCacheTestAccess::CollectionValue(*fixture.Cache, collection.Index()));
        UNIT_ASSERT(foundPage.Ref.CacheItem() == page);
        UNIT_ASSERT_VALUES_EQUAL(foundPage.Ref.size(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(foundPage.Ref.data()[0], static_cast<char>(page.Index()));
        UNIT_ASSERT(foundPage.Ref.GetType() == NTable::NPage::EPage::DataPage);
        auto sharedData = foundPage.Ref.BuildSharedData();
        UNIT_ASSERT_VALUES_EQUAL(sharedData.data(), foundPage.Ref.data());
        UNIT_ASSERT_VALUES_EQUAL(sharedData.size(), foundPage.Ref.size());

        const char* pageData = foundPage.Ref.data();
        const TCollection* collectionValue = &foundCollection.Ref.GetCollection();
        auto movedPage = std::move(foundPage.Ref);
        auto movedCollection = std::move(foundCollection.Ref);
        UNIT_ASSERT(!foundPage.Ref);
        UNIT_ASSERT(!foundCollection.Ref);
        UNIT_ASSERT(movedPage.CacheItem() == page);
        UNIT_ASSERT_VALUES_EQUAL(movedPage.data(), pageData);
        UNIT_ASSERT(movedCollection.CacheItem() == collection);
        UNIT_ASSERT_VALUES_EQUAL(&movedCollection.GetCollection(), collectionValue);
        movedPage.Drop();
        movedCollection.Drop();
    }
    Y_UNIT_TEST(ResidentSharedDataUsesExistingOwner) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(311, 313, 1), ECacheMode::Regular);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 17));
        TTestCachePageRef owner;
        UNIT_ASSERT(cache.Find(collection, 17, owner) == ECacheResultStatus::Hit);
        const auto refs = TCacheTestAccess::HandleState(cache, item.Index()).Refs();
        const auto* resident = &owner.GetData();
        UNIT_ASSERT(resident->IsPrivate());
        UNIT_ASSERT_VALUES_EQUAL(resident->data(), owner.data());
        UNIT_ASSERT_VALUES_EQUAL(resident->size(), owner.size());
        const auto* physical =
            TCacheTestAccess::WithHandle(cache, item.Index(), [](const THandle& handle) {
                return &handle.Payload.Page;
            });
        UNIT_ASSERT(resident == physical);
        auto moved = std::move(owner);
        UNIT_ASSERT(&moved.GetData() == resident);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), refs);
        UNIT_ASSERT(resident->IsPrivate());
        {
            const auto copy = *resident;
            UNIT_ASSERT(!resident->IsPrivate());
            UNIT_ASSERT_VALUES_EQUAL(copy.data(), moved.data());
        }
        UNIT_ASSERT(resident->IsPrivate());
    }

    Y_UNIT_TEST(PageConstRefCopiesAndReadsDoNotAcquireOwnership) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const TLogoBlobID id(311, 312, 1);
        const auto collection =
            CreateModeCollection(cache, fixture.Registry, id, ECacheMode::Regular);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 17));
        TTestCachePageRef owner;
        UNIT_ASSERT(cache.Find(collection, 17, owner) == ECacheResultStatus::Hit);
        const auto refs = TCacheTestAccess::HandleState(cache, item.Index()).Refs();
        const auto* data = owner.data();
        {
            const auto view = owner.Borrow();
            auto copy = view;
            TTestCachePageConstRef assigned;
            assigned = copy;
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::HandleState(cache, item.Index()).Refs(), refs);
            auto borrowed = owner.Borrow();
            UNIT_ASSERT(borrowed && assigned);
            UNIT_ASSERT(assigned.CacheItem() == item);
            UNIT_ASSERT_VALUES_EQUAL(assigned.data(), data);
            UNIT_ASSERT_VALUES_EQUAL(borrowed.size(), 4096);
            UNIT_ASSERT(borrowed.GetOffset() == owner.GetOffset());
            UNIT_ASSERT(borrowed.GetLocation() == owner.GetLocation());
            UNIT_ASSERT(borrowed.GetCollectionId() == id);
            UNIT_ASSERT(borrowed.GetType() == NTable::NPage::EPage::DataPage);
            UNIT_ASSERT(!borrowed.IsSticky());
            TTestCachePageConstRef empty;
            UNIT_ASSERT(!empty && empty.size() == 0 && !empty.IsSticky());
        }
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), refs);
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 0);
    }

    Y_UNIT_TEST(SharedBorrowedPageBufferSurvivesRetiredHandleOwner) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(61, 62);
        const TPageCacheItem item = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef owner;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, owner) == ECacheResultStatus::Hit);
        auto view = owner.Borrow();
        const char* data = view.data();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, item));
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, item));
        TTestCachePageRef absent;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, absent) == ECacheResultStatus::Miss);
        const auto refs = TCacheTestAccess::HandleState(*fixture.Cache, item.Index()).Refs();
        auto retained = SharePageBuffer(view);
        UNIT_ASSERT_VALUES_EQUAL(
            TCacheTestAccess::HandleState(*fixture.Cache, item.Index()).Refs(), refs);
        UNIT_ASSERT(retained.data() == data);
        UNIT_ASSERT_VALUES_EQUAL(retained.size(), 4096);
        view = {};
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
        UNIT_ASSERT(retained.data() == data);
        UNIT_ASSERT_VALUES_EQUAL(retained.data()[0], static_cast<char>(item.Index()));
        UNIT_ASSERT(!SharePageBuffer(TTestCachePageConstRef()));
    }

    Y_UNIT_TEST(PageConstRefSurvivesOwnerMovesAndOperationRenewal) {
        TFixture fixture;
        auto& cache = *fixture.Cache;
        const auto collection = CreateModeCollection(
            cache, fixture.Registry, TLogoBlobID(311, 312, 2), ECacheMode::Regular);
        const auto item = InsertReadyPage(cache, TCacheKey::Page(collection, 19));
        TTestCachePageRef owner;
        UNIT_ASSERT(cache.Find(collection, 19, owner) == ECacheResultStatus::Hit);
        auto view = owner.Borrow();
        const auto* data = view.data();
        const auto refs = TCacheTestAccess::HandleState(cache, item.Index()).Refs();
        TVector<TTestCachePageRef> owners;
        owners.emplace_back(std::move(owner));
        owners.reserve(16);
        UNIT_ASSERT(!owner);
        {
            auto batch = cache.BeginOpBatch();
            const auto nextGeneration =
                TCacheTestAccess::CurrentSpaceState(*fixture.Space).Generation() + 1;
            UNIT_ASSERT(TCacheTestAccess::AdvanceSpaceGeneration(cache));
            UNIT_ASSERT(!TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
            for (ui32 visit = 0; visit < CacheOperationBatchSize; ++visit) {
                view = batch.ProcessPage([&](auto&) {
                    return owners.front().Borrow();
                });
                UNIT_ASSERT_VALUES_EQUAL(view.data(), data);
            }
            UNIT_ASSERT(!TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
            batch.Restart();
            UNIT_ASSERT(TCacheTestAccess::TryDrainBefore(cache, nextGeneration));
        }
        UNIT_ASSERT(!SpaceHazardIsActive(CurrentThreadHazard().State.load()));
        UNIT_ASSERT(view.CacheItem() == item);
        UNIT_ASSERT_VALUES_EQUAL(view.data(), data);
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), refs);
        view = {};
        owners.clear();
        UNIT_ASSERT_VALUES_EQUAL(TCacheTestAccess::HandleState(cache, item.Index()).Refs(), 0);
    }

    Y_UNIT_TEST(PageRefSnapshotSurvivesAliasRelease) {
        TFixture fixture(6, 8, 7);
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(51, 52), 0);
        TPageCacheItem insertedItem;
        TTestCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *fixture.Cache, PageCollection(key), MakePageLocation(key.Word(1)),
                EStickyState::None, insertedItem, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, insertedItem, MakePageData(insertedItem.Index())));
        TTestCachePageRef page;
        UNIT_ASSERT(
            fixture.Cache->Find(PageCollection(key), key.Word(1), page) == ECacheResultStatus::Hit);
        const char* data = page.data();
        auto moved = std::move(page);
        UNIT_ASSERT(!page);
        const auto* handles =
            TCacheTestAccess::WithSpace(*fixture.Cache, [](const auto& operation) {
                return operation.Handles();
            });

        for (const auto* target :
             { &fixture.ReservedCapacity, &fixture.Capacity, &fixture.ReservedCapacity })
        {
            TTransition transition;
            UNIT_ASSERT(
                TCacheTestAccess::PrepareTransition(*fixture.Cache, *target, transition)
                == EPrepareResult::Prepared);
            UNIT_ASSERT(TCacheTestAccess::PublishMigrationView(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::TryDrainTransition(*fixture.Cache, transition));
            UNIT_ASSERT(TCacheTestAccess::BeginBucketResize(*fixture.Cache, target->AddressBits));
            CompleteBucketResize(*fixture.Cache, *fixture.Space);
            CommitTransition(*fixture.Cache, transition);
            UNIT_ASSERT_VALUES_EQUAL(
                TCacheTestAccess::WithSpace(
                    *fixture.Cache,
                    [](const auto& operation) {
                        return operation.Handles();
                    }),
                handles);
            UNIT_ASSERT_VALUES_EQUAL(moved.data(), data);
            UNIT_ASSERT_VALUES_EQUAL(moved.size(), 4096);
        }

        UNIT_ASSERT_VALUES_EQUAL(moved.data(), data);
        UNIT_ASSERT_VALUES_EQUAL(moved.size(), 4096);
        UNIT_ASSERT(moved.GetType() == NTable::NPage::EPage::DataPage);
        auto sharedData = moved.BuildSharedData();
        UNIT_ASSERT_VALUES_EQUAL(sharedData.data(), data);
        UNIT_ASSERT_VALUES_EQUAL(sharedData.size(), 4096);
    }
    Y_UNIT_TEST(PageRefAcquireRetainsWithdrawnPhysicalItem) {
        TFixture fixture;
        const TCollectionCacheItem collection = MakeCollectionCacheItem(61, 62);
        const TPageCacheItem item = InsertReadyPage(*fixture.Cache, TCacheKey::Page(collection, 0));
        TTestCachePageRef source;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, source) == ECacheResultStatus::Hit);
        const char* data = source.data();
        UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, item));
        UNIT_ASSERT(TCacheTestAccess::RetirePageResult(*fixture.Cache, item));
        TTestCachePageRef absent;
        UNIT_ASSERT(fixture.Cache->Find(collection, 0, absent) == ECacheResultStatus::Miss);

        auto owner = source.Acquire();
        UNIT_ASSERT(source);
        UNIT_ASSERT(owner.CacheItem() == source.CacheItem());
        source.Drop();
        UNIT_ASSERT_VALUES_EQUAL(owner.data(), data);
        UNIT_ASSERT_VALUES_EQUAL(owner.size(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Cache->PayloadUsage(), 4096 + NActors::TSharedData::OverheadSize);
        owner.Drop();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Cache->PayloadUsage(), 0);
    }

    Y_UNIT_TEST(PageRefMoveRetainsCachePage) {
        TActorSystemStub context;
        TCacheCapacityConfig capacity;
        UNIT_ASSERT(TryCalculateCacheFootprint(11, 4096, 0, 1, capacity));
        TCacheThreadSubSystem threads(1);
        auto cache = TCache::Create(capacity, capacity, threads, capacity.Limit);
        UNIT_ASSERT(cache);
        Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
        NSharedCache::TlsCacheThreadIndex = 0;
        Y_DEFER {
            NSharedCache::TlsCacheThreadIndex = NSharedCache::InvalidCacheThreadIndex;
        };

        const TCollectionCacheItem collection = MakeCollectionCacheItem(61, 62);
        TPageCacheItem inserted;
        TCachePageRef hit;
        UNIT_ASSERT(
            FindOrInsertPage(
                *cache, collection, MakePageLocation(0), EStickyState::None, inserted, hit)
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*cache, inserted, MakePageData(inserted.Index())));

        TCachePageRef page;
        UNIT_ASSERT(cache->Find(collection, 0, page) == ECacheResultStatus::Hit);
        TCachePageRef shared = std::move(page);
        UNIT_ASSERT(!page);
        UNIT_ASSERT(shared);
        UNIT_ASSERT_VALUES_EQUAL(shared.GetType(), NTable::NPage::EPage::DataPage);
        TCachePageRef pinned = std::move(shared);
        {
            const ui32 index = std::exchange(
                NSharedCache::TlsCacheThreadIndex, NSharedCache::InvalidCacheThreadIndex);
            Y_DEFER {
                NSharedCache::TlsCacheThreadIndex = index;
            };
            UNIT_ASSERT_VALUES_EQUAL(pinned.data()[0], static_cast<char>(inserted.Index()));
            UNIT_ASSERT_VALUES_EQUAL(pinned.size(), 4096);
            UNIT_ASSERT(pinned.GetType() == NTable::NPage::EPage::DataPage);
            auto borrowed = pinned.Borrow();
            auto copy = borrowed;
            UNIT_ASSERT(copy.CacheItem() == pinned.CacheItem());
            UNIT_ASSERT_VALUES_EQUAL(copy.data(), pinned.data());
            UNIT_ASSERT_VALUES_EQUAL(copy.size(), pinned.size());
            UNIT_ASSERT(copy.GetLocation() == pinned.GetLocation());
            UNIT_ASSERT(copy.GetType() == pinned.GetType());
            UNIT_ASSERT(copy.IsSticky() == pinned.IsSticky());
            auto buffer = SharePageBuffer(copy);
            UNIT_ASSERT(buffer.data() == pinned.data());
            UNIT_ASSERT_VALUES_EQUAL(buffer.size(), pinned.size());
        }
        UNIT_ASSERT_VALUES_EQUAL(pinned.BuildSharedData().size(), 4096);
        UNIT_ASSERT_VALUES_EQUAL(
            pinned.BuildSharedData().data()[0], static_cast<char>(inserted.Index()));
    }
    Y_UNIT_TEST(ConcurrentEqualInsertionSelectsOneWinner) {
        constexpr ui32 ThreadCount = 8;
        TFixture fixture(6, ThreadCount + 1);
        const auto key = TCacheKey::Page(MakeCollectionCacheItem(5, 6), 700);
        std::array<TPageCacheItem, ThreadCount> candidates;

        std::atomic<bool> start = false;
        std::array<ECacheResultStatus, ThreadCount> statuses;
        TVector<std::thread> threads;
        for (ui32 thread = 0; thread < ThreadCount; ++thread) {
            threads.emplace_back([&, thread] {
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                Y_ABORT_UNLESS(!NSharedCache::HasCacheThreadIndex());
                NSharedCache::TCacheThreadTestAccess::SetTestCache(*fixture.Cache, thread);
                Y_DEFER {
                    NSharedCache::TCacheThreadTestAccess::ClearTestCache();
                };
                const auto candidate = AllocatePage(*fixture.Cache, key, 4096);
                Y_ABORT_UNLESS(candidate);
                candidates[thread] = candidate;
                auto result = FindOrInsertPage(*fixture.Cache, key, candidate);
                statuses[thread] = result.Status;
            });
        }
        start.store(true, std::memory_order_release);
        for (auto& thread : threads) {
            thread.join();
        }

        ui32 winners = 0;
        TPageCacheItem winner;
        for (ui32 thread = 0; thread < ThreadCount; ++thread) {
            if (statuses[thread] == ECacheResultStatus::Inserted) {
                ++winners;
                winner = candidates[thread];
            } else {
                UNIT_ASSERT(statuses[thread] == ECacheResultStatus::Pending);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(winners, 1);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(*fixture.Cache, winner, MakePageData(winner.Index())));

        auto found = FindPage(*fixture.Cache, key);
        UNIT_ASSERT(found.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT(found.Ref.CacheItem() == winner);
    }
    Y_UNIT_TEST(EraseColdHeadInteriorAndTail) {
        TFixture fixture;
        const auto token = MakeCollectionCacheItem(9, 10);
        TVector<TCacheKey> keys;
        ui32 bucket = Max<ui32>();
        for (ui64 offset = 1; keys.size() < 3; ++offset) {
            const auto key = TCacheKey::Page(token, offset);
            const ui32 candidateBucket =
                key.Hash() & TCacheTestAccess::CurrentSpaceState(*fixture.Space).BucketMask();
            if (keys.empty()) {
                bucket = candidateBucket;
            }
            if (candidateBucket == bucket) {
                keys.push_back(key);
            }
        }
        Sort(keys.begin(), keys.end(), [](const auto& left, const auto& right) {
            return CompareCacheKeys(left, right) < 0;
        });

        std::array<ui32, 3> indices;
        for (ui32 index = 0; index < keys.size(); ++index) {
            const auto& key = keys[index];
            const auto candidate = AllocatePage(*fixture.Cache, key, 4096);
            UNIT_ASSERT(candidate);
            indices[index] = candidate.Index();
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, key, candidate).Status
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, candidate, MakePageData(candidate.Index())));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, candidate));
        }
        UNIT_ASSERT_VALUES_EQUAL(
            AvailableFreeHandles(*fixture.Cache), fixture.Capacity.HandleCount() - 5);

        auto erase = [&](ui32 index) {
            return TCacheTestAccess::EraseCold(*fixture.Cache, MakeColdItem(*fixture.Cache, index));
        };

        struct TObservation {
            ui32 Predecessor;
            ui32 Probes = 0;
        } observation{ indices[0] };

        TTestTraits hooks{
            &observation,
            [](void* context, ECacheHookPoint point, TCacheItem item) noexcept {
                auto& state = *static_cast<TObservation*>(context);
                if (point == ECacheHookPoint::BeforeTableItemValidation
                    && item.Index() == state.Predecessor)
                {
                    ++state.Probes;
                }
            },
        };
        {
            TCacheHookGuard guard(*fixture.Cache, hooks);
            UNIT_ASSERT(erase(indices[1]));
        }
        UNIT_ASSERT_VALUES_EQUAL(observation.Probes, 1);
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, indices[1], std::memory_order_relaxed)
                .IsFree());
        UNIT_ASSERT(erase(indices[0]));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, indices[0], std::memory_order_relaxed)
                .IsFree());
        UNIT_ASSERT(erase(indices[2]));
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, indices[2], std::memory_order_relaxed)
                .IsFree());
        UNIT_ASSERT_VALUES_EQUAL(
            AvailableFreeHandles(*fixture.Cache), fixture.Capacity.HandleCount() - 2);

        for (ui32 index = 0; index < keys.size(); ++index) {
            const auto& key = keys[index];
            UNIT_ASSERT(FindPage(*fixture.Cache, key).Status == ECacheResultStatus::Miss);
            UNIT_ASSERT(!erase(indices[index]));
        }
    }
    Y_UNIT_TEST(BridgesConsecutiveTombstonesIteratively) {
        constexpr ui32 TombstoneCount = 8;
        TFixture fixture;
        const auto token = MakeCollectionCacheItem(11, 12);
        TVector<TCacheKey> keys;
        ui32 bucket = Max<ui32>();
        for (ui64 offset = 1; keys.size() < TombstoneCount + 1; ++offset) {
            const auto key = TCacheKey::Page(token, offset);
            const ui32 candidateBucket =
                key.Hash() & TCacheTestAccess::CurrentSpaceState(*fixture.Space).BucketMask();
            if (keys.empty()) {
                bucket = candidateBucket;
            }
            if (candidateBucket == bucket) {
                keys.push_back(key);
            }
        }
        Sort(keys.begin(), keys.end(), [](const auto& left, const auto& right) {
            return CompareCacheKeys(left, right) < 0;
        });

        std::array<ui32, TombstoneCount + 1> indices;
        std::array<TCacheItem, TombstoneCount> tombstones;
        for (ui32 index = 0; index < keys.size(); ++index) {
            const auto page = AllocatePage(*fixture.Cache, keys[index], 4096);
            UNIT_ASSERT(page);
            indices[index] = page.Index();
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, keys[index], page).Status
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(*fixture.Cache, page, MakePageData(page.Index())));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, page));
        }

        for (ui32 index = 0; index < TombstoneCount; ++index) {
            tombstones[index] =
                TCacheTestAccess::WithHandle(*fixture.Cache, indices[index], [&](THandle& handle) {
                    const THandleState cold =
                        THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
                    UNIT_ASSERT(cold.IsCold());
                    handle.State.store(
                        cold.WithState(EHandleState::Tombstone).WithRefs(1).Raw(),
                        std::memory_order_release);
                    return TCacheItem::Make(cold.Version(), indices[index]);
                });
        }

        TCacheTestAccess::FinishErase(
            *fixture.Cache, tombstones[TombstoneCount - 1], keys[TombstoneCount - 1]);

        for (ui32 index = 0; index + 1 < TombstoneCount; ++index) {
            const THandleState state =
                TCacheTestAccess::HandleState(*fixture.Cache, indices[index]);
            UNIT_ASSERT(state.IsTombstone());
            UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1);
        }
        UNIT_ASSERT(
            TCacheTestAccess::HandleState(*fixture.Cache, indices[TombstoneCount - 1]).IsFree());

        for (ui32 index = 0; index < TombstoneCount; ++index) {
            UNIT_ASSERT(FindPage(*fixture.Cache, keys[index]).Status == ECacheResultStatus::Miss);
        }
        auto successor = FindPage(*fixture.Cache, keys[TombstoneCount]);
        UNIT_ASSERT(successor.Status == ECacheResultStatus::Hit);
        successor.Ref.Drop();

        for (ui32 index = 0; index + 1 < TombstoneCount; ++index) {
            TCacheTestAccess::FinishErase(*fixture.Cache, tombstones[index], keys[index]);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            AvailableFreeHandles(*fixture.Cache), fixture.Capacity.HandleCount() - 3);
    }
    Y_UNIT_TEST(ReaderTraversesAndWriterHelpsPausedTombstone) {
        TFixture fixture;
        const auto token = MakeCollectionCacheItem(12, 13);
        TVector<TCacheKey> keys;
        ui32 bucket = Max<ui32>();
        for (ui64 offset = 1; keys.size() < 4; ++offset) {
            const auto key = TCacheKey::Page(token, offset);
            const ui32 candidateBucket =
                key.Hash() & TCacheTestAccess::CurrentSpaceState(*fixture.Space).BucketMask();
            if (keys.empty()) {
                bucket = candidateBucket;
            }
            if (candidateBucket == bucket) {
                keys.push_back(key);
            }
        }
        Sort(keys.begin(), keys.end(), [](const auto& left, const auto& right) {
            return CompareCacheKeys(left, right) < 0;
        });

        std::array<ui32, 3> indices;
        for (ui32 index = 0; index < indices.size(); ++index) {
            const auto candidate = AllocatePage(*fixture.Cache, keys[index], 4096);
            UNIT_ASSERT(candidate);
            indices[index] = candidate.Index();
            UNIT_ASSERT(
                FindOrInsertPage(*fixture.Cache, keys[index], candidate).Status
                == ECacheResultStatus::Inserted);
            UNIT_ASSERT(
                TCacheTestAccess::MakeReadyPage(
                    *fixture.Cache, candidate, MakePageData(candidate.Index())));
            UNIT_ASSERT(TCacheTestAccess::EvictFromHot(*fixture.Cache, candidate));
        }

        const TCacheItem tombstoneItem =
            TCacheTestAccess::WithHandle(*fixture.Cache, indices[1], [&](THandle& tombstone) {
                const THandleState cold =
                    THandleState::FromRaw(tombstone.State.load(std::memory_order_relaxed));
                UNIT_ASSERT(cold.IsCold());
                tombstone.State.store(
                    cold.WithState(EHandleState::Tombstone).WithRefs(1).Raw(),
                    std::memory_order_release); // paused deletion owner
                return TCacheItem::Make(cold.Version(), indices[1]);
            });

        UNIT_ASSERT(FindPage(*fixture.Cache, keys[1]).Status == ECacheResultStatus::Miss);
        auto afterTombstone = FindPage(*fixture.Cache, keys[2]);
        UNIT_ASSERT(afterTombstone.Status == ECacheResultStatus::Hit);
        UNIT_ASSERT_VALUES_EQUAL(afterTombstone.Ref.CacheItem().Index(), indices[2]);
        afterTombstone.Ref.Drop();

        const auto candidate = AllocatePage(*fixture.Cache, keys[3], 4096);
        UNIT_ASSERT(candidate);
        UNIT_ASSERT(
            FindOrInsertPage(*fixture.Cache, keys[3], candidate).Status
            == ECacheResultStatus::Inserted);
        UNIT_ASSERT(
            TCacheTestAccess::MakeReadyPage(
                *fixture.Cache, candidate, MakePageData(candidate.Index())));

        auto state =
            TCacheTestAccess::HandleState(*fixture.Cache, indices[1], std::memory_order_relaxed);
        UNIT_ASSERT(state.IsTombstone());
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 1); // only the paused deletion owner remains
        UNIT_ASSERT(
            TCacheItem::FromRaw(TCacheTestAccess::HandleNext(*fixture.Cache, indices[1]))
                .IsFrozen());

        TCacheTestAccess::FinishErase(*fixture.Cache, tombstoneItem, keys[1]);
        state =
            TCacheTestAccess::HandleState(*fixture.Cache, indices[1], std::memory_order_relaxed);
        UNIT_ASSERT(state.IsFree());
        UNIT_ASSERT_VALUES_EQUAL(state.Version(), AdvanceItemVersion(tombstoneItem.Version()));
        UNIT_ASSERT_VALUES_EQUAL(state.Refs(), 0);
    }
}

} // namespace NKikimr::NSharedCache
