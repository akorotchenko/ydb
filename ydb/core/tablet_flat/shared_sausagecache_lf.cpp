#include "flat_bio_actor.h"
#include "flat_bio_events.h"
#include "cache/cache.h"
#include "shared_cache_btree_walk.h"
#include "shared_cache_collections.h"
#include "shared_cache_events_lf.h"
#include "shared_sausagecache_state_lf.h"
#include "shared_cache_counters.h"
#include "shared_sausagecache.h"
#include "shared_sausagecache_format.h"
#include "flat_page_blobs.h"
#include "util_fmt_abort.h"
#include <util/stream/format.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/protos/bootstrap.pb.h>
#include <ydb/core/protos/memory_controller_config.pb.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/process_stats.h>
#include <util/system/getpid.h>
#include <util/generic/algorithm.h>
#include <util/generic/set.h>
#include <util/generic/scope.h>

namespace NKikimr::NSharedCache {

using namespace NTabletFlatExecutor;
using TPageLocation = NTable::NPage::TPageLocation;

::NFormatPrivate::THumanReadableSize HumanReadableBytes(ui64 bytes) {
    return HumanReadableSize(bytes, SF_BYTES);
}

namespace {

enum class EBlockIOFetchTypeCookie {
    NoQueue = 1,
    AsyncQueue = 2,
    ScanQueue = 3,
    Fetch = 5,
    Pseudo = 6,
};

struct TFetch {
    TLogoBlobID CollectionId;
    ui64 Bytes = 0;
    EBlockIOFetchTypeCookie QueueCookie = EBlockIOFetchTypeCookie::NoQueue;
};

struct TPseudoRequest {
    TActorId Sender;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> Source;
    ui64 EventCookie;
    ui64 Cookie;
    TIntrusivePtr<IPageMetadataWorkingSet> MetadataWorkingSet;
};

struct TPseudoFetch {
    TActorId Actor;
    TPageLocation Location;
    NBlockIO::EPriority Priority;
    NWilson::TTraceId TraceId;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> Candidate;
    TCachePendingBuffers RawBuffers;
    TVector<TPseudoRequest> Requests;
};

struct TRequest {
    TLogoBlobID CollectionId;
    TActorId Sender;
    ui64 EventCookie = 0;
    ui64 Cookie = 0;
    TIntrusivePtr<TPageRequestCompletion> Completion;
    bool Cancelled = false;
    bool CollectionTracked = false;
    NBlockIO::EPriority Priority{};
    bool ReadAhead = false;
    bool HasAdmittedPages = false;
    TVector<bool> Sticky = {};
};

struct TRegisteredCollection {
    TCacheCollectionRef Ref;
    mutable bool ReportedStats =
        false; // Already included in the owner's totals; not part of the set's key.

    struct THash {
        size_t operator()(const TRegisteredCollection& entry) const {
            return operator()(entry.Ref.CacheItem());
        }

        size_t operator()(TCollectionCacheItem item) const {
            return ::THash<ui64>()(item.Raw());
        }
    };

    struct TEqual {
        bool operator()(const TRegisteredCollection& a, const TRegisteredCollection& b) const {
            return a.Ref.CacheItem() == b.Ref.CacheItem();
        }

        bool operator()(const TRegisteredCollection& a, TCollectionCacheItem b) const {
            return a.Ref.CacheItem() == b;
        }

        bool operator()(TCollectionCacheItem a, const TRegisteredCollection& b) const {
            return a == b.Ref.CacheItem();
        }
    };
};

struct TCollectionOwner {
    THashSet<TRegisteredCollection, TRegisteredCollection::THash, TRegisteredCollection::TEqual>
        Collections;
    TIntrusivePtr<TCollectionOwnerStats> Stats;
};

struct TQueuedRequest {
    TActorId Sender;
    TIntrusivePtr<TPageRequestCompletion> Completion;

    const TIntrusiveConstPtr<NPageCollection::IPageCollection>& PageCollection() const noexcept {
        return Completion->PageCollection();
    }

    NBlockIO::EPriority Priority;
    NWilson::TTraceId TraceId;
    TVector<TPageFetch> Pages;
    size_t FirstPage = 0;

    TArrayRef<TPageFetch> ActivePages() noexcept {
        return MakeArrayRef(Pages).Slice(FirstPage);
    }

    TVector<TPageFetch> TakePrefix(size_t count) {
        if (!FirstPage && count == Pages.size()) {
            return std::move(Pages);
        }
        auto first = Pages.begin() + FirstPage;
        FirstPage += count;
        return TVector<TPageFetch>(
            std::make_move_iterator(first), std::make_move_iterator(first + count));
    }

    void CancelUnusedPages() {
        for (auto& page : ActivePages()) {
            page.CancelIfUnused();
        }
        EraseIf(Pages, [](const TPageFetch& page) {
            return !page;
        });
        FirstPage = 0;
    }

    TCollectionCacheItem CollectionItem;
    TVector<ui32> AdmissionIndices;
    bool Retry = false;
    TVector<TIntrusivePtr<TPageRequestCompletion>> HandleRequirements;
    bool WaitingTransaction = false;
    bool ReadAhead = false;
};

struct TRequestQueue {
    explicit TRequestQueue(EBlockIOFetchTypeCookie cookie)
        : Cookie(cookie)
    {}

    EBlockIOFetchTypeCookie Cookie;

    TMap<TActorId, TDeque<THolder<TQueuedRequest>>> Requests;
    TDeque<TLogoBlobID> Pseudo;

    ui64 Limit = 0;
    ui64 InFly = 0;
    ui64 PseudoBytes = 0;

    TActorId NextToRequest;
};

class TSharedPageCache : public TActorBootstrapped<TSharedPageCache>,
                         private ICacheBTreeWalkHost<TCollection>
{
    static constexpr ui8 MinimumAddressBits = 8;
    static constexpr ui64 WalkResultCookie = Max<ui64>();
    static constexpr ui64 InMemoryPreloadResultCookie = Max<ui64>() - 1;

    TActorId Owner;
    TIntrusivePtr<NMemory::IMemoryConsumer> MemoryConsumer;
    TSharedCacheConfig Config;
    TCacheCounters Counters;
    const ui64 ExpectedPageSize_;
    TIntrusivePtr<TCache> Cache;
    THolder<TCacheMetadataFetches> CollectionLoads;
    TCacheBTreeWalkController<TCollection> Walks{ *this };
    TPendingInMemoryPages PendingInMemoryPages;
    THashMap<ui64, TLogoBlobID> WalkRequests;
    ui64 InFlyInMemoryBytes = 0;
    THashSet<TLogoBlobID> InMemoryPreloadRetryBlocked;
    // I/O owners stay here until the matching fetch actor completes.
    THashMap<TActorId, TFetch> Fetches;
    THashMap<TLogoBlobID, TPseudoFetch> PseudoFetches;
    TDeque<TLogoBlobID> PseudoPublishWaits;
    // Each first owner registration holds one metadata reference until detach/unregister.
    THashMap<TActorId, TCollectionOwner> Owners;
    THashMap<ui64, TRequest> Requests;
    ui64 NextRequestId = 1;
    TDeque<THolder<TQueuedRequest>> ResourceWaits;
    TRequestQueue AsyncRequests{ EBlockIOFetchTypeCookie::AsyncQueue };
    TRequestQueue ScanRequests{ EBlockIOFetchTypeCookie::ScanQueue };
    TRequestQueue FastPseudoRequests{ EBlockIOFetchTypeCookie::NoQueue };

    ui64 LastInMemoryEligibleResidentBytes = 0;

    ui64 MemLimitBytes = 0;
    ui64 ControllerMaxBytes = 0;
    ui64 ControllerCurrentBytes = 0;
    bool HasControllerAllocation = false;
    bool LimitReady = false;
    bool LimitMaintenanceScheduled = false;
    bool InMemoryGrowthMaintenanceTurn = false;
    std::pair<ui64, bool> StalledInMemoryGrowth{};
    std::pair<ui64, bool> InMemoryGrowthRequest{};
    TInMemoryReclaimScan InMemoryGrowthScan;
    TInMemoryReclaimScan InMemoryTrimScan;
    TInMemoryReclaimScan RegularTransferScan;
    std::optional<ui64> InMemoryAllocation;
    std::optional<ui64> RegularBytesTarget;
    ui64 InMemoryAllocationTarget = 0;
    bool InMemoryAllocationTargetChanged = false;
    bool RegularTransferThisTurn = false;
    TVector<TAutoPtr<IEventHandle>> DeferredEvents;
    ui64 TargetInMemoryBytes = 0;
    bool WalkContinuationScheduled = false;
    ui64 NextWalkRequestId = 1;
    ui64 NextInMemoryPreloadRequestId = 1;

    TCollection* FindTrackedCollection(const TLogoBlobID& id) {
        if (!Cache) {
            return nullptr;
        }
        auto cacheOp = Cache->BeginOperation();
        NDetail::TFoundItem found;
        if (cacheOp.FindCollection(id, found) != ECacheResultStatus::Hit
            || !found.State.IsSticky()
            || !found.State.IsStickyField())
        {
            return nullptr;
        }
        // This actor serializes registry detachment, so it can borrow an attached collection.
        const auto& handle = cacheOp.SpaceOperation().Handles()[found.Item.Index()];
        auto* collection = handle.Payload.Collection.Value.load();
        Y_DEBUG_ABORT_UNLESS(collection);
        return collection->GetActorState() ? collection : nullptr;
    }

    TCollection* GetTrackedCollection(TCollectionCacheItem item, const TLogoBlobID& expectedId) {
        if (!Cache) {
            return nullptr;
        }
        auto cacheOp = Cache->BeginOperation();
        auto& spaceOp = cacheOp.SpaceOperation();
        if (!spaceOp.Contains(item.CacheItem())) {
            return nullptr;
        }
        const auto& handle = spaceOp.Handles()[item.Index()];
        const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!item.Matches(state) || !state.IsSticky() || !state.IsStickyField()) {
            return nullptr;
        }
        auto* collection = handle.Payload.Collection.Value.load();
        Y_DEBUG_ABORT_UNLESS(collection);
        // A newly mapped handle can reuse a version after shrink and regrow.
        return collection->Id() == expectedId && collection->GetActorState() ? collection : nullptr;
    }

    TCacheCollectionRef AcquireAttachedCollection(TCollectionCacheItem item) {
        auto cacheOp = Cache->BeginOperation();
        TOperationItemRef<TProdTraits> ref(cacheOp, cacheOp.TryAcquireStructural(item.CacheItem()));
        Y_ENSURE(ref);
        return cacheOp.BuildCollectionRef(ref.Take());
    }

    void ForEachCollection(TFunctionRef<void(TCollection&)> callback) {
        if (!Cache) {
            return;
        }
        Cache->ForEachCollection([&](TCollection& collection) {
            if (collection.GetActorState()) {
                callback(collection);
            }
        });
    }

    TCollection* FindWalkCollection(const TLogoBlobID& id) override {
        return FindTrackedCollection(id);
    }

    bool QueueWalkInMemoryPages(TCollection& collection, TArrayRef<const TPageLocation> locations)
        override
    {
        auto& queue = PendingInMemoryPages[collection.Id()];
        bool queued = false;
        for (const auto& location : locations) {
            if (queue.emplace(location).second) {
                queued = true;
            }
        }
        return queued;
    }

    void ScheduleWalkContinuation() override {
        if (!std::exchange(WalkContinuationScheduled, true)) {
            Send(
                SelfId(),
                new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::ContinueBTreeWalk)));
        }
    }

    EWalkIndexPage ReadWalkIndexPage(
        TCollection& collection,
        TArrayRef<const TPageLocation> batch,
        TVector<TPageLocation>& missing,
        bool readChildren,
        TReadIndexPage read) override
    {
        return ReadWalkIndexBatch(
            batch, missing, readChildren, read,
            [&] {
                return Cache->BeginOperation();
            },
            [&](auto& operation, TPageOffset offset) {
                return FindWalkIndexPage(operation, collection, offset);
            });
    }

    NActors::TSharedData FindWalkIndexPage(
        TCacheOperationView<TProdTraits>& cacheOp,
        TCollection& collection,
        TPageOffset offset)
    {
        if (!collection.CacheItem) {
            return {};
        }
        TOperationItemRef<TProdTraits> page(cacheOp.SpaceOperation());
        if (cacheOp.FindPage(collection.CacheItem, static_cast<ui64>(offset), page.Get())
            == ECacheResultStatus::Hit)
        {
            return cacheOp.BuildPageRef(page.Take()).BuildSharedData();
        }
        return {};
    }

    size_t AllowedFetchPageCount(TArrayRef<const TPageLocation> locations, ui64& bytes) const {
        const ui64 byteLimit = Cache->CurrentLimit();
        const ui64 pageLimit = Cache->TargetHandleCount() - TCache::RequestHandleOverhead;
        size_t count = 0;
        bytes = 0;
        // Keep the first page so an insufficient limit uses the normal resource-wait path
        for (const auto& location : locations) {
            const ui64 pageBytes = AccountedPageBytes(location);
            if (count && (count >= pageLimit || pageBytes > byteLimit - Min(byteLimit, bytes))) {
                break;
            }
            bytes += pageBytes;
            ++count;
            if (bytes >= byteLimit) {
                break;
            }
        }
        return count;
    }

    void FetchWalkIndexLevel(
        TCollection& collection,
        TVector<TPageLocation>&& locations,
        const TLogoBlobID& walkCollectionId) override
    {
        Y_DEBUG_ABORT_UNLESS(collection.GetCacheMode() != ECacheMode::TryKeepInMemory);
        ui64 bytes = 0;
        locations.resize(AllowedFetchPageCount(locations, bytes));
        if (locations.size() > 1) {
            const TCacheHandleRequirement requirement{ collection.Id(), locations };
            // Independent residency can leave less room than the configured ceilings
            if (!Cache->CanReserve(bytes) || !Cache->CanAllocateHandles({ &requirement, 1 })) {
                locations.resize(1);
            }
        }
        const ui64 requestId = NextWalkRequestId++;
        Y_ENSURE(WalkRequests.emplace(requestId, walkCollectionId).second);
        Walks.FetchStarted(walkCollectionId);
        NSharedCache::TEvRequest request(
            NBlockIO::EPriority::Bkgr, collection.PageCollection(), std::move(locations),
            requestId);
        RequestPages(SelfId(), WalkResultCookie, request, &collection);
    }

    void SendWalkStickyPages(
        TCollection& collection,
        const TActorId& owner,
        const TVector<TPageLocation>& locations) override
    {
        RequestStickyCollectionPages(collection, owner, locations);
    }

    void CancelQueuedWalkRequestsAndPump(const TLogoBlobID& walkCollectionId) override {
        CancelQueuedWalkRequests(walkCollectionId);
        RequestFromQueue(AsyncRequests);
        RequestFromQueue(ScanRequests);
    }

    ui64 GetTargetCacheHardLimitBytes() const {
        if (ControllerMaxBytes) {
            return Config.HasMemoryLimit() ? Min(ControllerMaxBytes, Config.GetMemoryLimit())
                                           : ControllerMaxBytes;
        }
        if (Config.HasMemoryLimit()) {
            return Config.GetMemoryLimit();
        }
        return Cache ? Cache->HardLimit() : 0;
    }

    ui64 GetTargetCacheCurrentLimitBytes() const {
        const ui64 maximum = GetTargetCacheHardLimitBytes();
        return ControllerCurrentBytes ? Min(ControllerCurrentBytes, maximum) : maximum;
    }

    void UpdateSoftLimitOverride() {
        if (HasControllerAllocation) {
            Y_ENSURE(Cache->UpdateSoftLimitOverride(MemLimitBytes));
        } else {
            Y_ENSURE(Cache->UpdateSoftLimitOverride(Max<ui64>()));
        }
    }

    ui64 GetCacheReservationLimitBytes(ui64 allocationLimit) const {
        ui64 nodeLimit = AppData()->MemoryControllerConfig.GetHardLimitBytes();
        if (!nodeLimit) {
            NActors::TProcStat process;
            if (process.Fill(static_cast<pid_t>(GetPID()))) {
                nodeLimit = process.CGroupMemLim;
                if (process.MemTotal) {
                    nodeLimit = nodeLimit ? Min(nodeLimit, process.MemTotal) : process.MemTotal;
                }
            }
            if (!nodeLimit) {
                nodeLimit = 2_GB;
            }
        }
        return Max(
            Max(allocationLimit, nodeLimit), Max(ControllerMaxBytes, Config.GetMemoryLimit()));
    }

    bool InitializeCache() {
        if (Cache) {
            return true;
        }
        const auto* threads =
            TActivationContext::ActorSystem()->GetSubSystem<TCacheThreadSubSystem>();
        Y_ENSURE(
            threads, "Shared-cache thread indices must be prepared before cache initialization");
        const ui32 hazardCount = threads->ThreadCount();
        // Small metadata pages can exhaust handles while the byte budget still has room.
        ui8 minimumAddressBits = Max<ui8>(MinCacheAddressBits, MinimumAddressBits);
        while (TCacheCapacityConfig{ .AddressBits = minimumAddressBits }.HotSlotCount()
               < CachePolicyFor<TProdTraits>.MinHotSlots)
        {
            ++minimumAddressBits;
        }
        TCacheCapacityConfig minimum;
        if (!TryCalculateCacheFootprint(
                minimumAddressBits, ExpectedPageSize_, 0, hazardCount, minimum))
        {
            return false;
        }
        const ui64 targetLimit = GetTargetCacheHardLimitBytes();
        const ui64 allocationLimit = Max(targetLimit, minimum.TotalBytes);
        TCacheCapacityConfig current;
        if (!TryCalculateCacheCapacity(
                allocationLimit, ExpectedPageSize_, 0, hazardCount, current))
        {
            return false;
        }
        TCacheCapacityConfig reserved;
        if (!TryCalculateCacheCapacity(
                GetCacheReservationLimitBytes(allocationLimit), ExpectedPageSize_, 0, hazardCount,
                reserved))
        {
            return false;
        }
        auto space = TCacheSpace::Create(current, reserved, *threads);
        TProdTraits traits;
        traits.NotificationActorSystem = TActivationContext::ActorSystem();
        traits.NotificationActor = SelfId();
        Cache = TCache::Create(std::move(space), targetLimit, std::move(traits));
        if (Cache) {
            Y_ENSURE(Cache->UpdateCurrentLimit(GetTargetCacheCurrentLimitBytes()));
            UpdateSoftLimitOverride();
        }
        return bool(Cache);
    }

    TCacheMetadataFetches& EnsureCollectionLoads() {
        if (!CollectionLoads) {
            Y_ENSURE(InitializeCache(), "Cannot initialize shared cache");
            CollectionLoads = MakeHolder<TCacheMetadataFetches>(*Cache, SelfId());
        }
        return *CollectionLoads;
    }

    void Handle(TEvCollectionRequest::TPtr& ev, const TActorContext&) {
        EnsureCollectionLoads().Request(ev->Sender, ev->Cookie, *ev->Get());
        RetryResourceWaits();
    }

    void Handle(TEvCollectionRequestUpdate::TPtr& ev, const TActorContext&) {
        if (CollectionLoads) {
            if (const auto& request = ev->Get()->Request) {
                CollectionLoads->Update(*request);
            }
        }
        if (CollectionLoads || !PseudoPublishWaits.empty()) {
            RetryResourceWaits();
        }
    }

    void Handle(TEvCollectionRawReady::TPtr& ev, const TActorContext&) {
        if (CollectionLoads) {
            CollectionLoads->RawReady(ev->Sender, *ev->Get());
            RetryResourceWaits();
        }
    }

    void Handle(TEvCollectionData::TPtr& ev, const TActorContext&) {
        if (CollectionLoads) {
            CollectionLoads->Data(ev->Sender, *ev->Get());
            RetryResourceWaits();
        }
    }

    TCollection* TryEnsureCollection(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& pageCollection,
        TCacheCollectionRef& owner)
    {
        const TLogoBlobID& pageCollectionId = pageCollection->Label();
        Y_ENSURE(pageCollectionId);
        Y_ENSURE(InitializeCache(), "Cannot initialize shared cache");
        auto* admitted = Cache->TryAdmitCollectionForActor(pageCollection, owner);
        if (!admitted) {
            return nullptr;
        }
        TCollection& collection = *admitted;
        if (!collection.GetActorState()) {
            LOG_DEBUG_S(
                *TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
                "Add page collection " << pageCollectionId);
            collection.EnsureActorState().ReportedResidentBytes = collection.ResidentPageBytes();
            Counters.PageCollections->Inc();
            if (collection.GetCacheMode() != ECacheMode::Regular) {
                Y_ENSURE(
                    Cache->SetCollectionPagesCacheMode(collection.CacheItem, ECacheMode::Regular));
            }
        }
        return &collection;
    }

    ui64 GetRatioCacheLimit() const {
        if (!HasControllerAllocation) {
            return GetTargetCacheHardLimitBytes();
        }
        return Config.HasMemoryLimit() ? Min(MemLimitBytes, Config.GetMemoryLimit())
                                       : MemLimitBytes;
    }

    void AdvanceInMemoryAllocation() {
        Y_DEBUG_ABORT_UNLESS(InMemoryAllocation);
        const ui64 step = Config.GetMaxLimitDecreaseStepBytes();
        RegularBytesTarget.reset();
        RegularTransferScan.Reset();
        if (*InMemoryAllocation > InMemoryAllocationTarget) {
            const ui64 owned = Min(*InMemoryAllocation, Cache->InMemoryOwnedBytes());
            *InMemoryAllocation = step ? Max(InMemoryAllocationTarget, owned - Min(owned, step))
                                       : InMemoryAllocationTarget;
        } else if (*InMemoryAllocation < InMemoryAllocationTarget) {
            const ui64 budget = Cache->EvictableByteBudget();
            // Resident pages that can move already occupy the shared payload budget
            const ui64 regular = Cache->RegularBytesAfterInMemoryMoves(InMemoryAllocationTarget);
            const ui64 occupied = Min(budget, regular);
            const ui64 regularLimit = budget - Min(budget, InMemoryAllocationTarget);
            const ui64 excess = occupied - Min(occupied, regularLimit);
            const ui64 transfer = step ? Min(excess, step) : excess;
            const ui64 available = budget - (occupied - transfer);
            *InMemoryAllocation =
                Min(InMemoryAllocationTarget, Max(*InMemoryAllocation, available));
            if (transfer) {
                RegularBytesTarget = regular - transfer;
            }
        }
        Cache->SetInMemoryAllocation(*InMemoryAllocation);
    }

    void UpdateInMemoryLimit() {
        const double ratio = Config.GetTryKeepInMemoryMaxRatio();
        const ui64 requested =
            Min(TargetInMemoryBytes, Cache->HardLimit(),
                GetInMemoryRatioLimit(GetRatioCacheLimit(), ratio));
        const ui64 target = Min(requested, Cache->EvictableByteBudget());
        if (!InMemoryAllocation && ratio != 1.0) {
            InMemoryAllocation = Cache->InMemoryLimit();
            Cache->SetInMemoryAllocation(*InMemoryAllocation);
        }
        if (InMemoryAllocation) {
            Cache->SetPreloadPayloadLimit(GetRatioCacheLimit());
        }
        Y_ENSURE(Cache->UpdateInMemoryLimit(requested));
        if (InMemoryAllocationTarget != target) {
            if (target > InMemoryAllocationTarget) {
                InMemoryPreloadRetryBlocked.clear();
            }
            InMemoryAllocationTarget = target;
            ResetInMemoryScans();
            InMemoryAllocationTargetChanged = InMemoryAllocation.has_value();
        }
    }

    void ActualizeCacheSizeLimit() {
        Counters.ConfigLimitBytes->Set(Config.HasMemoryLimit() ? Config.GetMemoryLimit() : 0);
        if (LimitReady && !Cache) {
            Y_ENSURE(InitializeCache(), "Cannot initialize shared cache");
        }
        if (Cache) {
            const ui64 hardLimit = GetTargetCacheHardLimitBytes();
            const ui64 currentLimit = GetTargetCacheCurrentLimitBytes();
            const bool limitsChanged =
                hardLimit != Cache->HardLimit() || currentLimit != Cache->CurrentLimit();
            if (hardLimit < Cache->CurrentLimit()) {
                Y_ENSURE(Cache->UpdateCurrentLimit(Min(currentLimit, hardLimit)));
            }
            if (hardLimit != Cache->HardLimit()) {
                Y_ENSURE(
                    Cache->UpdateHardLimit(hardLimit),
                    "Shared-cache capacity change exceeds reserved space: requested "
                        << hardLimit
                        << " reserved " << Cache->ReservationLimit());
            }
            if (currentLimit != Cache->CurrentLimit()) {
                Y_ENSURE(Cache->UpdateCurrentLimit(currentLimit));
            }
            UpdateSoftLimitOverride();
            UpdateInMemoryLimit();
            Counters.ActiveLimitBytes->Set(currentLimit);
            if (limitsChanged) {
                InMemoryPreloadRetryBlocked.clear();
                ResetInMemoryScans();
                CancelOversizedWalkRequests();
            }
        } else {
            Counters.ActiveLimitBytes->Set(GetTargetCacheCurrentLimitBytes());
        }
    }

    void ScheduleLimitMaintenance() {
        if (!LimitMaintenanceScheduled) {
            LimitMaintenanceScheduled = true;
            Send(SelfId(), new TKikimrEvents::TEvWakeup(ui64(EWakeupTag::DoLimitMaintenance)));
        }
    }

    void ResetInMemoryScans() {
        StalledInMemoryGrowth = {};
        InMemoryGrowthScan.Reset();
        InMemoryTrimScan.Reset();
        RegularTransferScan.Reset();
    }

    void RetryInMemoryScans() {
        StalledInMemoryGrowth = {};
        for (auto* scan : { &InMemoryGrowthScan, &InMemoryTrimScan, &RegularTransferScan }) {
            if (!scan->HasMore()) {
                scan->Reset();
            }
        }
    }

    void DoGC() {
        RegularTransferThisTurn = false;
        if (Cache) {
            if (InMemoryAllocation) {
                // Sticky and metadata releases can change the budget without a config event
                UpdateInMemoryLimit();
                if (std::exchange(InMemoryAllocationTargetChanged, false)
                    || (InMemoryGrowthMaintenanceTurn
                        && *InMemoryAllocation != InMemoryAllocationTarget
                        && !Cache->NeedsInMemoryTrim()
                        && (!RegularBytesTarget
                            || Cache->RegularBytesAfterInMemoryMoves(InMemoryAllocationTarget)
                                <= *RegularBytesTarget)))
                {
                    // Collection mode changes are published before counting resident moves
                    AdvanceInMemoryAllocation();
                }
            }
            const ui64 staticBytes = Cache->StaticBytes();
            const bool pressure = Cache->RetainedBytes() > Cache->RetentionLimit();
            const ui32 workLimit =
                pressure || Cache->NeedsCapacityMaintenance() ? CacheTransitionWorkBatch : 1;
            bool moreWork = false;
            for (ui32 work = 0; work < workLimit; ++work) {
                const bool reclaimed = Cache->EnforceCurrentLimit();
                moreWork = Cache->RunMaintenance(&InMemoryTrimScan);
                if (InMemoryTrimScan.HasMore() || (!reclaimed && !moreWork)) {
                    break;
                }
                if (!Cache->NeedsCapacityMaintenance()
                    && Cache->RetainedBytes() <= Cache->RetentionLimit())
                {
                    break;
                }
            }
            RegularTransferThisTurn = RegularBytesTarget.has_value();
            const bool transferred = RegularBytesTarget
                && Cache->ReclaimRegularTo(
                    *RegularBytesTarget, Config.GetMaxLimitDecreaseStepBytes(),
                    &RegularTransferScan);
            if (RegularBytesTarget
                && Cache->RegularBytesAfterInMemoryMoves(InMemoryAllocationTarget)
                    <= *RegularBytesTarget)
            {
                RegularBytesTarget.reset();
                RegularTransferScan.Reset();
            }
            if (staticBytes != Cache->StaticBytes()) {
                UpdateInMemoryLimit();
            }
            if (InMemoryAllocation
                && Config.GetTryKeepInMemoryMaxRatio() == 1.0
                && *InMemoryAllocation == InMemoryAllocationTarget
                && !RegularBytesTarget)
            {
                InMemoryAllocation.reset();
                Cache->SetInMemoryAllocation(Max<ui64>());
                Cache->SetPreloadPayloadLimit(Max<ui64>());
            }
            if (InMemoryAllocationTargetChanged
                || InMemoryTrimScan.HasMore()
                || (moreWork && (Cache->NeedsCapacityMaintenance() || Cache->NeedsInMemoryTrim()))
                || (RegularBytesTarget && (transferred || RegularTransferScan.HasMore()))
                || (InMemoryAllocation
                    && *InMemoryAllocation != InMemoryAllocationTarget
                    && !Cache->NeedsInMemoryTrim()
                    && !RegularBytesTarget))
            {
                ScheduleLimitMaintenance();
            }

            Counters.ActivePages->Set(Cache->HotPages() + Cache->StickyPages());
            Counters.ActiveBytes->Set(Cache->HotBytes() + Cache->StickyBytes());
            Counters.ActiveInMemoryBytes->Set(
                InMemoryAllocation ? Cache->InMemoryTierReadyBytes()
                                   : Cache->InMemoryEligibleReadyBytes());
            Counters.PassivePages->Set(Cache->ColdPages());
            Counters.PassiveBytes->Set(Cache->ColdBytes());
            Counters.BufferBytes->Set(Cache->BufferBytes());
            Counters.MetadataBytes->Set(Cache->MetadataBytes());
            Counters.ColdReclaimableMetadataBytes->Set(
                Cache->ColdReclaimableBytes(EItemKind::Collection));
        }
        LastInMemoryEligibleResidentBytes = Cache ? Cache->InMemoryEligibleResidentBytes() : 0;
        if (MemoryConsumer) {
            MemoryConsumer->SetConsumption(Cache ? Cache->OverallUsage() : 0);
        }
    }

    void Handle(NMemory::TEvConsumerRegistered::TPtr& ev, const TActorContext& ctx) {
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Register memory consumer");

        auto* msg = ev->Get();
        MemoryConsumer = std::move(msg->Consumer);
    }

    void ReplayDeferredEvents() {
        if (!LimitReady) {
            return;
        }
        for (auto& pending : DeferredEvents) {
            TActivationContext::Send(pending.Release());
        }
        DeferredEvents.clear();
    }

    void Handle(NMemory::TEvConsumerLimit::TPtr& ev, const TActorContext& ctx) {
        auto* msg = ev->Get();
        if (msg->MaxLimitBytes) {
            ControllerMaxBytes = msg->MaxLimitBytes;
        }
        Y_ENSURE(
            ControllerMaxBytes || Config.HasMemoryLimit() || Cache,
            "Shared-cache controller must supply a maximum allocation");
        HasControllerAllocation = true;
        if (msg->CurrentLimitBytes) {
            ControllerCurrentBytes = msg->CurrentLimitBytes;
        }
        LimitReady = true;

        LOG_INFO_S(
            ctx, NKikimrServices::TABLET_SAUSAGECACHE,
            "Limit memory consumer" << " with " << HumanReadableBytes(msg->LimitBytes));

        MemLimitBytes = msg->LimitBytes;
        Counters.MemLimitBytes->Set(MemLimitBytes);

        ActualizeCacheSizeLimit();
        ReplayDeferredEvents();
    }

    void Registered(TActorSystem* sys, const TActorId& owner) override {
        NActors::TActorBootstrapped<TSharedPageCache>::Registered(sys, owner);
        Owner = owner;
    }

    void DetachCollection(TCollection& collection) {
        CancelRequests(collection.Id());
        Y_ENSURE(Cache->SetCollectionPagesCacheMode(collection.CacheItem, ECacheMode::Regular));
        // The registry keeps the unified object alive until replies and walks drain.
        ActualizeCacheSizeLimit();
    }

    void TakePoison(const TActorContext& ctx) {
        LOG_NOTICE_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Poison shared cache");
        if (CollectionLoads) {
            CollectionLoads->Stop();
            CollectionLoads.Reset();
        }
        for (auto& [_, request] : Requests) {
            request.Completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
        }
        PruneQueues();
        AsyncRequests.Requests.clear();
        ScanRequests.Requests.clear();
        ResourceWaits.clear();
        Fetches.clear();
        CancelPseudoRequests({}, {});
        if (Cache) {
            ForEachCollection([&](TCollection& collection) {
                collection.ResetActorState();
                Y_ENSURE(Cache->DetachCollection(collection.CacheItem));
            });
        }
        InFlyInMemoryBytes = 0;
        Requests.clear();

        if (auto owner = std::exchange(Owner, {})) {
            Send(owner, new TEvents::TEvGone);
        }
        PassAway();
    }

    TCollection* TryAttachCollection(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& pageCollection,
        const TActorId& owner)
    {
        TCacheCollectionRef ref;
        auto* admitted = TryEnsureCollection(pageCollection, ref);
        if (!admitted) {
            return nullptr;
        }
        TCollection& collection = *admitted;

        if (collection.GetActorState()->Owners.insert(owner).second) {
            auto [ownerIt, inserted] = Owners.try_emplace(owner);
            if (inserted) {
                Counters.Owners->Inc();
            }
            if (!ref) {
                ref = AcquireAttachedCollection(collection.CacheItem);
            }
            Y_ENSURE(
                ownerIt->second.Collections.emplace(TRegisteredCollection{ .Ref = std::move(ref) })
                    .second);
            Counters.PageCollectionOwners->Inc();
        }

        return &collection;
    }

    TCollection& AttachCollection(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& pageCollection,
        const TActorId& owner)
    {
        auto* collection = TryAttachCollection(pageCollection, owner);
        Y_ENSURE(collection, "Cannot attach page collection for " << owner);
        return *collection;
    }

    static void UpdateStat(std::atomic<ui64>& total, ui64 previous, ui64 current) {
        if (current > previous) {
            total.fetch_add(current - previous, std::memory_order_relaxed);
        } else if (current < previous) {
            const ui64 old = total.fetch_sub(previous - current, std::memory_order_relaxed);
            Y_ENSURE(old >= previous - current);
        }
    }

    void RegisterOwnerStats(
        TCollection& collection,
        const TActorId& owner,
        const TIntrusivePtr<TCollectionOwnerStats>& stats)
    {
        if (!stats) {
            return;
        }
        auto& entry = Owners.at(owner);
        Y_ENSURE(!entry.Stats || entry.Stats == stats);
        entry.Stats = stats;
        const auto& registration = *entry.Collections.find(collection.CacheItem);
        if (registration.ReportedStats) {
            return;
        }
        registration.ReportedStats = true;
        const auto* state = collection.GetActorState();
        stats->PageCollections.fetch_add(1, std::memory_order_relaxed);
        stats->SharedBodyBytes.fetch_add(state->ReportedResidentBytes, std::memory_order_relaxed);
        if (state->StickyOwners.contains(owner)) {
            stats->StickyBytes.fetch_add(state->ReportedResidentBytes, std::memory_order_relaxed);
        }
        if (state->InMemoryOwners.contains(owner)) {
            stats->TryKeepInMemoryBytes.fetch_add(
                collection.PageCollection()->BackingSize(), std::memory_order_relaxed);
        }
    }

    void RemoveOwnerStats(
        TCollection& collection,
        const TActorId& owner,
        const TCollectionOwner& entry,
        const TRegisteredCollection& registration)
    {
        if (!registration.ReportedStats) {
            return;
        }
        const auto* state = collection.GetActorState();
        UpdateStat(entry.Stats->PageCollections, 1, 0);
        UpdateStat(entry.Stats->SharedBodyBytes, state->ReportedResidentBytes, 0);
        if (state->StickyOwners.contains(owner)) {
            UpdateStat(entry.Stats->StickyBytes, state->ReportedResidentBytes, 0);
        }
        if (state->InMemoryOwners.contains(owner)) {
            UpdateStat(
                entry.Stats->TryKeepInMemoryBytes, collection.PageCollection()->BackingSize(), 0);
        }
    }

    void UpdateCollectionStats(TCollection& collection) {
        auto& state = *collection.GetActorState();
        const ui64 previous = state.ReportedResidentBytes;
        const ui64 current = collection.ResidentPageBytes();
        if (previous == current) {
            return;
        }
        state.ReportedResidentBytes = current;
        for (const auto& owner : state.Owners) {
            auto& entry = Owners.at(owner);
            if (entry.Collections.find(collection.CacheItem)->ReportedStats) {
                UpdateStat(entry.Stats->SharedBodyBytes, previous, current);
                if (state.StickyOwners.contains(owner)) {
                    UpdateStat(entry.Stats->StickyBytes, previous, current);
                }
            }
        }
    }

    bool RestartBlockedWalk(TQueuedRequest& waiting) {
        if (waiting.Completion->Locations().size() <= 1) {
            return false;
        }
        auto request = Requests.find(waiting.Completion->CompletionId());
        if (request == Requests.end()
            || request->second.Cancelled
            || !waiting.Completion->IsActive()
            || request->second.Sender != SelfId()
            || request->second.EventCookie != WalkResultCookie)
        {
            return false;
        }
        request->second.Cancelled = true;
        waiting.Completion->Cancel();
        return true;
    }

    void CancelOversizedWalkRequests() {
        bool cancelled = false;
        for (auto& [_, request] : Requests) {
            if (request.Cancelled
                || request.Sender != SelfId()
                || request.EventCookie != WalkResultCookie)
            {
                continue;
            }
            ui64 bytes = 0;
            if (AllowedFetchPageCount(request.Completion->Locations(), bytes)
                < request.Completion->Locations().size())
            {
                request.Cancelled = true;
                // Drain dispatched callbacks before the existing RACE reply restarts the walk
                request.Completion->Cancel();
                cancelled = true;
            }
        }
        if (cancelled) {
            PruneQueues();
        }
    }

    void CancelQueuedWalkRequests(const TLogoBlobID& walkCollectionId) {
        for (const auto& [requestId, collectionId] : WalkRequests) {
            if (collectionId != walkCollectionId) {
                continue;
            }
            for (auto& [_, request] : Requests) {
                if (request.Sender == SelfId()
                    && request.EventCookie == WalkResultCookie
                    && request.Cookie == requestId)
                {
                    request.Cancelled = true;
                    request.Completion->Cancel();
                }
            }
        }
        PruneQueues();
    }

    void CancelRequests(const TLogoBlobID& collectionId, const TActorId& owner = {}) {
        CancelPseudoRequests(collectionId, owner);
        for (auto& [_, request] : Requests) {
            if ((!collectionId || request.CollectionId == collectionId)
                && (!owner || request.Sender == owner))
            {
                request.Cancelled = true;
                request.Completion->Cancel(
                    request.Sender != SelfId() ? TPageRequestCompletion::EReplyMode::Now
                                               : TPageRequestCompletion::EReplyMode::AfterPages);
            }
        }
        for (auto it = ResourceWaits.begin(); it != ResourceWaits.end();) {
            const auto& waiting = **it;
            const bool requiredCollection = !collectionId
                || waiting.PageCollection()->Label() == collectionId
                || (waiting.WaitingTransaction
                    && (waiting.Completion->WaitPad()->WorkingSetPages.contains(collectionId)
                        || AnyOf(waiting.HandleRequirements, [&](const auto& completion) {
                               return completion->PageCollection()->Label() == collectionId;
                           })));
            if (waiting.WaitingTransaction
                && requiredCollection
                && (!owner || waiting.Sender == owner))
            {
                waiting.Completion->NotifyResourcesReady();
                it = ResourceWaits.erase(it);
            } else {
                ++it;
            }
        }
        PruneQueues();
        RequestFromQueue(AsyncRequests);
        RequestFromQueue(ScanRequests);
        RequestFromQueue(FastPseudoRequests);
    }

    void Handle(NSharedCache::TEvCacheReadyRequest::TPtr& ev, const TActorContext&) {
        // StateFunc defers this request until the configured cache owner is fully initialized.
        Send(ev->Sender, new NSharedCache::TEvCacheReady, 0, ev->Cookie);
    }

    void Handle(NSharedCache::TEvAttach::TPtr& ev, const TActorContext& ctx) {
        auto* msg = ev->Get();
        TCollection& collection = AttachCollection(msg->PageCollection, ev->Sender);
        UpdateCollectionStats(collection);
        RegisterOwnerStats(collection, ev->Sender, msg->OwnerStats);
        const bool wasSticky = collection.GetActorState()->StickyOwners.contains(ev->Sender);
        const bool wasInMemory = collection.GetActorState()->InMemoryOwners.contains(ev->Sender);
        if (msg->CacheMode == ECacheMode::Sticky) {
            collection.GetActorState()->StickyOwners.insert(ev->Sender);
        } else {
            collection.GetActorState()->StickyOwners.erase(ev->Sender);
        }
        if (msg->CacheMode == ECacheMode::TryKeepInMemory) {
            UpdateIndexPreloadSelection(collection, ev->Sender, msg->BtreeSeeds);
            TryMoveToTryKeepInMemoryCache(collection, msg->PageCollection, ev->Sender);
        } else {
            TryMoveToRegularCache(collection, ev->Sender);
            UpdateIndexPreloadSelection(collection, ev->Sender, msg->BtreeSeeds);
        }
        const auto& entry = Owners.at(ev->Sender);
        if (entry.Collections.find(collection.CacheItem)->ReportedStats) {
            const bool sticky = collection.GetActorState()->StickyOwners.contains(ev->Sender);
            const bool inMemory = collection.GetActorState()->InMemoryOwners.contains(ev->Sender);
            UpdateStat(
                entry.Stats->StickyBytes,
                wasSticky ? collection.GetActorState()->ReportedResidentBytes : 0,
                sticky ? collection.GetActorState()->ReportedResidentBytes : 0);
            UpdateStat(
                entry.Stats->TryKeepInMemoryBytes,
                wasInMemory ? collection.PageCollection()->BackingSize() : 0,
                inMemory ? collection.PageCollection()->BackingSize() : 0);
        }
        const bool resumedSticky = ApplyCollectionMode(collection, ctx);
        Walks.UpdateSeeds(
            collection, ev->Sender, std::move(msg->BtreeSeeds),
            msg->ReplayStickyWalk || resumedSticky);
        if (ev->Cookie) {
            Send(
                ev->Sender, new NSharedCache::TEvAttached(collection.Id(), collection.CacheItem), 0,
                ev->Cookie);
        }
    }

    void Handle(NSharedCache::TEvSaveCompactedPages::TPtr& ev, const TActorContext& ctx) {
        NSharedCache::TEvSaveCompactedPages* msg = ev->Get();
        const auto& pageCollection = *msg->PageCollection;
        const TLogoBlobID pageCollectionId = pageCollection.Label();

        LOG_DEBUG_S(
            ctx, NKikimrServices::TABLET_SAUSAGECACHE,
            "Save page collection "
                << pageCollectionId
                << " owner " << ev->Sender
                << " compacted pages " << msg->Pages);

        Y_ENSURE(pageCollectionId);
        Y_ENSURE(
            !FindTrackedCollection(pageCollectionId),
            "Only new collections can save compacted pages");
        TCacheCollectionRef ownership;
        auto* admitted = TryEnsureCollection(msg->PageCollection, ownership);
        Y_ENSURE(admitted, "Cannot admit page collection for " << ev->Sender);
        auto& collection = *admitted;
        const TCollectionCacheItem collectionItem = collection.CacheItem;
        Y_ENSURE(collectionItem, "Cannot create page collection " << pageCollectionId);
        Y_ENSURE(!msg->CacheItem || msg->CacheItem == collectionItem);
        for (const auto& location : msg->Pages) {
            if (location.Type != NTable::NPage::EPage::Globs
                && pageCollection.Total() != pageCollection.MetaPages()
                && collection.IsInMemoryEligiblePage(location.Type))
            {
                PendingInMemoryPages[collection.Id()].emplace(location);
            }
        }

        if (!ownership) {
            ownership = AcquireAttachedCollection(collectionItem);
        }
        if (ownership.IsSoleReference()) {
            // Preserve writer Sticky pages through part handoff, and demote abandoned ones.
            collection.DrainStickyPages();
        }
        // Cached page items protect their metadata. Normal page reclamation schedules its cleanup.
        if (!collection.HasPageItems()) {
            TryDropExpiredCollection(collection);
        }
        ActualizeCacheSizeLimit();
    }

    bool RequestPages(
        TActorId sender,
        ui64 eventCookie,
        NSharedCache::TEvRequest& msg,
        TCollection* attached)
    {
        const TLogoBlobID id = msg.PageCollection->Label();
        const ui64 maxPageHandles = Cache->TargetHandleCount() - TCache::RequestHandleOverhead;
        const auto requestedPages = msg.Locations();
        if (requestedPages.size() > maxPageHandles) {
            THashSet<TPageOffset> distinctOffsets;
            distinctOffsets.reserve(requestedPages.size());
            for (const TPageLocation& page : requestedPages) {
                distinctOffsets.insert(page.Offset);
            }
            if (distinctOffsets.size() > maxPageHandles) {
                Y_TABLET_ERROR(
                    "Cache request for "
                    << id
                    << " needs " << distinctOffsets.size()
                    << " distinct page handles but physical capacity is " << maxPageHandles);
            }
        }
        const bool stickyRequest = eventCookie == ui64(ERequestTypeCookie::StickyPages);
        TCollection* owner = attached;
        TCacheCollectionRef collection;
        TCacheCollectionConstRef borrowed;
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection;
        if (owner) {
            borrowed = owner->Borrow();
        } else if (Cache->Find(id, collection) == ECacheResultStatus::Hit) {
            borrowed = collection.Borrow();
            auto* canonical = collection.Get();
            if (canonical->GetActorState()) {
                owner = canonical;
            }
        } else {
            pageCollection = msg.PageCollection;
        }
        Counters.PendingRequests->Inc();
        const ui64 completionId = NextRequestId++;
        if (owner) {
            ++owner->GetActorState()->PendingRequests;
        }
        auto completion = MakeIntrusive<TPageRequestCompletion>(TPageRequestCompletionParams{
            .ActorSystem = TActivationContext::ActorSystem(),
            .ReplyTo = sender,
            .EventCookie = eventCookie,
            .Collection = borrowed,
            .PageCollection = std::move(pageCollection),
            .Pages = std::move(msg.Pages),
            .PreparedLocations = msg.PreparedLocations,
            .WaitPad = std::move(msg.WaitPad),
            .Cookie = msg.Cookie,
            .Notify = SelfId(),
            .CoreRoute = true,
            .CompletionId = completionId,
        });
        collection.Drop();

        msg.PageCollection = completion->PageCollection();
        auto [requestIt, inserted] = Requests.emplace(
            completionId, TRequest{ id, sender, eventCookie, msg.Cookie, completion });
        Y_ENSURE(inserted);
        requestIt->second.CollectionTracked = bool(owner);
        if (const auto& pad = completion->WaitPad(); pad && pad->PostponedForResources) {
            Requests.at(completionId).Cancelled = true;
            completion->PostponeForResources();
            return true;
        }
        if (!completion->IsActive() || completion->Locations().empty()) {
            return true;
        }
        const auto& locations = completion->Locations();
        Y_ENSURE(msg.Sticky.empty() || msg.Sticky.size() == locations.size());
        auto& request = requestIt->second;
        request.Priority = msg.Priority;
        request.ReadAhead = msg.ReadAhead;
        request.Sticky = std::move(msg.Sticky);
        if (stickyRequest) {
            request.Sticky.assign(locations.size(), true);
        }
        const ui32 fallback = locations.size() - msg.Fetches.size() - msg.Pending.size();
        request.HasAdmittedPages = msg.Fetches || msg.Pending;
        if (msg.Fetches || msg.Pending) {
            if (!owner) {
                // Admitted pages belong to a specific collection generation.
                completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
                return true;
            }
            AdoptAdmittedPages(msg, request, *owner, fallback);
        }
        if (fallback) {
            auto admission = MakeHolder<TQueuedRequest>();
            admission->Sender = sender;
            admission->Completion = completion;
            admission->CollectionItem = owner ? owner->CacheItem : TCollectionCacheItem{};
            admission->Priority = msg.Priority;
            admission->ReadAhead = msg.ReadAhead;
            admission->TraceId = std::move(msg.TraceId);
            admission->AdmissionIndices.reserve(fallback);
            for (ui32 index = 0; index < fallback; ++index) {
                admission->AdmissionIndices.push_back(index);
            }
            if (!TryAdmitPages(*admission, attached)) {
                if (eventCookie == InMemoryPreloadResultCookie) {
                    requestIt->second.Cancelled = true;
                    completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
                    ActualizeCacheSizeLimit();
                    return false;
                } else if (RestartBlockedWalk(*admission)) {
                    TryAdmitPages(*admission);
                } else {
                    ResourceWaits.push_back(std::move(admission));
                }
            }
        }
        RetryResourceWaits();
        ActualizeCacheSizeLimit();
        return true;
    }

    void AdoptAdmittedPages(TEvRequest& msg, TRequest& request, TCollection& owner, ui32 fallback) {
        const auto& locations = request.Completion->Locations();
        ui32 index = fallback;
        ui64 bytes = 0;
        auto bind = [&] {
            bytes += locations[index].Size;
            return index++;
        };
        auto* first = msg.Fetches.size() > 1
                && !msg.Pending
                && !request.ReadAhead
                && request.Priority == NBlockIO::EPriority::Fast
            ? &request.Completion->Slot(fallback)
            : nullptr;
        // A promotion splits the batch and clears first. Split batches and queued retries
        // must size their own pages again before reserving.
        TFetchBatchSize measured;
        TVector<TPageFetch> readAhead;
        for (auto& fetch : msg.Fetches) {
            // A read-ahead waiter can subscribe before the owner reaches the actor's queues.
            bool promoted = false;
            if (first ? fetch.MeasureAndCheckWaiters(*Cache, measured) : fetch.HasActiveWaiters()) {
                fetch.ForEachActiveWaiter([&](const TPageFetchWaiter& waiter) {
                    const auto* subscriber = dynamic_cast<const TRequestPageWaiter*>(&waiter);
                    if (subscriber) {
                        auto it = Requests.find(subscriber->GetCompletion().CompletionId());
                        promoted |= it != Requests.end() && it->second.ReadAhead;
                    }
                });
            }
            if (first && promoted) {
                TPageFetchBatch::AdoptRange({ msg.Fetches.data(), index - fallback }, first);
                first = nullptr;
            }
            const auto pageIndex = bind();
            if (!first) {
                fetch.Adopt(request.Completion->Slot(pageIndex));
            }
            if (promoted) {
                readAhead.push_back(std::move(fetch));
            }
        }
        if (readAhead) {
            EraseIf(msg.Fetches, [](const auto& fetch) {
                return !fetch;
            });
        }
        const bool promote = request.ReadAhead || !QueueForPriority(request.Priority);
        for (auto& pending : msg.Pending) {
            const auto offset = locations[index].Offset;
            Cache->SubscribePending(
                std::move(pending), new TRequestPageWaiter(request.Completion, bind()));
            if (promote) {
                if (auto queued = TakeQueuedPage(request.CollectionId, offset)) {
                    msg.Fetches.push_back(std::move(queued));
                }
            }
        }
        const ui64 pages = index - fallback;
        Cache->RecordPageMisses(pages, bytes);
        if (request.EventCookie != InMemoryPreloadResultCookie
            && request.EventCookie != WalkResultCookie)
        {
            Counters.RequestedPages->Add(pages);
            Counters.RequestedBytes->Add(bytes);
            Counters.CacheMissPages->Add(pages);
            Counters.CacheMissBytes->Add(bytes);
            if (owner.GetCacheMode() == ECacheMode::TryKeepInMemory) {
                Counters.CacheMissInMemoryPages->Add(pages);
                Counters.CacheMissInMemoryBytes->Add(bytes);
            }
        }
        if (readAhead) {
            // Reserve promoted pages independently so unrelated demand misses cannot block them
            QueueFetch(
                std::move(readAhead), request.Priority, request.Sender,
                NWilson::TTraceId(msg.TraceId), request.Completion, true);
        }
        if (msg.Fetches) {
            QueueFetch(
                std::move(msg.Fetches), request.Priority, request.Sender,
                NWilson::TTraceId(msg.TraceId), request.Completion, request.ReadAhead, first,
                first ? &measured : nullptr);
        }
    }

    bool UseDemandAdmission(const TRequest& request, ui64 count) const {
        if (request.EventCookie == InMemoryPreloadResultCookie
            || request.EventCookie == WalkResultCookie)
        {
            return false;
        }
        // Without a restart gate, partial batches could pin each other's last handles
        return count == 1 || request.Completion->WaitPad() || request.HasAdmittedPages;
    }

    bool TryAdmitPages(TQueuedRequest& admission, TCollection* attached = nullptr) {
        if (admission.Completion->IsCancelled() || admission.Completion->HasFailed()) {
            // These indices have no fetch waiter; drain them before retiring the request
            for (const ui32 index : admission.AdmissionIndices) {
                admission.Completion->Complete(index, {}, EPageFetchCompletion::Failed);
            }
            admission.AdmissionIndices.clear();
            return true;
        }
        Y_DEBUG_ABORT_UNLESS(!attached || attached->CacheItem == admission.CollectionItem);
        TCollection* owner = attached ? attached : TryBindRequestCollection(admission);
        if (!owner) {
            return !admission.Completion->IsActive();
        }
        auto& request = Requests.at(admission.Completion->CompletionId());
        const bool preload = request.EventCookie == InMemoryPreloadResultCookie;
        const bool recordStats = !admission.Retry
            && request.EventCookie != InMemoryPreloadResultCookie
            && request.EventCookie != WalkResultCookie;
        const bool inMemoryPages = owner->GetCacheMode() == ECacheMode::TryKeepInMemory;
        const auto& locations = admission.Completion->Locations();
        TVector<TCachePageRequest> requests;
        requests.reserve(admission.AdmissionIndices.size());
        for (const ui32 index : admission.AdmissionIndices) {
            requests.emplace_back(
                locations[index], new TRequestPageWaiter(admission.Completion, index),
                !request.Sticky.empty() && request.Sticky[index]);
        }
        bool admitted;
        if (preload) {
            admitted = Cache->FindOrInsertInMemoryPreloadBatch(admission.CollectionItem, requests);
        } else {
            const bool demand = request.EventCookie != WalkResultCookie;
            const bool claimHandles = !UseDemandAdmission(request, requests.size());
            admitted = demand && Cache->FindOrInsertDemandBatch(
                admission.CollectionItem, requests, recordStats, claimHandles);
            if (!admitted && admission.ReadAhead) {
                admitted = Cache->FindOrInsertReadAheadBatch(
                    admission.CollectionItem, requests, recordStats);
            } else if (!admitted) {
                admitted =
                    Cache->FindOrInsertBatch(admission.CollectionItem, requests, recordStats, true);
            }
        }
        if (!admitted) {
            return false;
        }

        return HandlePageAdmission(admission, requests, request, inMemoryPages);
    }

    // Resolve and bind metadata before publishing any page waiter
    TCollection* TryBindRequestCollection(TQueuedRequest& admission) {
        TCollection* owner;
        if (admission.CollectionItem) {
            owner =
                GetTrackedCollection(admission.CollectionItem, admission.PageCollection()->Label());
            if (!owner) {
                admission.Completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
                return nullptr;
            }
        } else {
            owner = TryAttachCollection(admission.PageCollection(), admission.Sender);
            if (!owner) {
                return nullptr;
            }
            admission.CollectionItem = owner->CacheItem;
            Requests.at(admission.Completion->CompletionId()).CollectionTracked = true;
            ++owner->GetActorState()->PendingRequests;
            RecordPendingInMemoryPages(*owner, admission.Completion->Locations());
        }
        const auto bound = admission.Completion->CollectionItem();
        if (bound && bound != owner->CacheItem) {
            admission.Completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
            return nullptr;
        }
        if (!bound) {
            if (!admission.Completion->BindCollection(owner->Borrow())) {
                admission.Completion->Fail();
                return nullptr;
            }
        }
        return owner;
    }

    bool HandlePageAdmission(
        TQueuedRequest& admission,
        TVector<TCachePageRequest>& requests,
        TRequest& request,
        bool inMemoryPages)
    {
        const bool preload = request.EventCookie == InMemoryPreloadResultCookie;
        const bool recordStats = !admission.Retry
            && request.EventCookie != InMemoryPreloadResultCookie
            && request.EventCookie != WalkResultCookie;
        const auto& locations = admission.Completion->Locations();
        // Optional work must not hold hits while waiting for missing handles or another request's admission
        const bool retryPreload = preload && AnyOf(requests, [](const auto& page) {
                                      return page.Status() == ECacheResultStatus::NoResource
                                          || page.Status() == ECacheResultStatus::Pending;
                                  });
        if (retryPreload) {
            request.Cancelled = true;
            admission.Completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
        }

        TVector<ui32> unresolved;
        TVector<TPageFetch> toFetch;
        for (ui32 localIndex = 0; localIndex < requests.size(); ++localIndex) {
            auto& page = requests[localIndex];
            const ui32 index = admission.AdmissionIndices[localIndex];
            if (page.Status() == ECacheResultStatus::NoResource) {
                // A presence snapshot can become absent before candidate insertion
                unresolved.push_back(index);
                continue;
            }
            const ui64 bytes = locations[index].Size;
            if (recordStats) {
                Counters.RequestedPages->Inc();
                Counters.RequestedBytes->Add(bytes);
            }
            switch (page.Status()) {
                case ECacheResultStatus::Hit:
                    if (recordStats) {
                        Counters.CacheHitPages->Inc();
                        Counters.CacheHitBytes->Add(bytes);
                    }
                    admission.Completion->Complete(
                        index, std::move(page.Page()), EPageFetchCompletion::Ready);
                    break;
                case ECacheResultStatus::Inserted:
                    toFetch.push_back(std::move(page.Fetch()));
                    [[fallthrough]];
                case ECacheResultStatus::Pending:
                    if ((admission.ReadAhead || !QueueForPriority(admission.Priority))
                        && page.Status() == ECacheResultStatus::Pending)
                    {
                        if (TPageFetch promoted = TakeQueuedPage(
                                admission.PageCollection()->Label(), locations[index].Offset))
                        {
                            toFetch.push_back(std::move(promoted));
                        }
                    }
                    if (recordStats) {
                        Counters.CacheMissPages->Inc();
                        Counters.CacheMissBytes->Add(bytes);
                        if (inMemoryPages) {
                            Counters.CacheMissInMemoryPages->Inc();
                            Counters.CacheMissInMemoryBytes->Add(bytes);
                        }
                    }
                    break;
                case ECacheResultStatus::Miss:
                case ECacheResultStatus::NoResource:
                    Y_UNREACHABLE();
            }
        }
        admission.AdmissionIndices = std::move(unresolved);
        if (toFetch) {
            QueueFetch(
                std::move(toFetch), admission.Priority, admission.Sender,
                NWilson::TTraceId(admission.TraceId), admission.Completion, admission.ReadAhead);
        }
        return admission.AdmissionIndices.empty() && !retryPreload;
    }

    void RecordPendingInMemoryPages(
        TCollection& collection,
        TArrayRef<const TPageLocation> locations)
    {
        const auto& pageCollection = *collection.PageCollection();
        for (const auto& location : locations) {
            if (location.Type != NTable::NPage::EPage::Globs
                && pageCollection.Total() != pageCollection.MetaPages()
                && collection.IsInMemoryEligiblePage(location.Type))
            {
                PendingInMemoryPages[collection.Id()].emplace(location);
            }
        }
    }

    void QueueFetch(
        TVector<TPageFetch>&& pages,
        NBlockIO::EPriority priority,
        const TActorId& sender,
        NWilson::TTraceId traceId,
        TIntrusivePtr<TPageRequestCompletion> completion,
        bool readAhead,
        TPageRequestSlot* first = nullptr,
        const TFetchBatchSize* measured = nullptr)
    {
        Y_DEBUG_ABORT_UNLESS(completion->CollectionItem());
        const auto reserved = Cache->TryReserveFetchBatch(pages, readAhead, measured);
        if (!pages) {
            return;
        }

        auto* queue = reserved ? QueueForPriority(priority) : nullptr;
        if (reserved && !queue) {
            StartFetch(
                completion->PageCollection(), TPageFetchBatch(std::move(pages), first), *reserved,
                priority, sender, std::move(traceId));
            return;
        }

        if (first) {
            TPageFetchBatch::AdoptRange(pages, first);
        }
        auto request = MakeHolder<TQueuedRequest>();
        request->Sender = sender;
        request->Completion = completion;
        request->Priority = priority;
        request->TraceId = std::move(traceId);
        request->ReadAhead = readAhead;
        request->Pages = std::move(pages);

        if (queue) {
            queue->Requests[sender].push_back(std::move(request));
            RequestFromQueue(*queue);
            return;
        }

        if (RestartBlockedWalk(*request)) {
            request->CancelUnusedPages();
        }
        if (request->Pages) {
            ResourceWaits.push_back(std::move(request));
        }
    }

    void PostponeTransaction(
        const TIntrusivePtr<NPageCollection::TPagesWaitPad>& pad,
        THolder<TQueuedRequest> gate = {})
    {
        const bool createGate = !std::exchange(pad->PostponedForResources, true);
        for (auto& [_, request] : Requests) {
            if (!request.Cancelled && request.Completion->WaitPad() == pad) {
                if (createGate && !gate) {
                    gate = MakeHolder<TQueuedRequest>();
                    gate->Completion = request.Completion;
                    gate->Sender = request.Sender;
                }
                if (createGate) {
                    gate->HandleRequirements.push_back(request.Completion);
                }
                request.Cancelled = true;
                request.Completion->PostponeForResources();
            }
        }
        PruneQueues();
        if (createGate && gate) {
            gate->WaitingTransaction = true;
            ResourceWaits.push_back(std::move(gate));
        }
    }

    bool PrepareAdmission(const TQueuedRequest& waiting) {
        TVector<TCacheHandleRequirement> requirements;
        TVector<TPageLocation> locations;
        ui64 bytes = 0;
        if (waiting.WaitingTransaction) {
            const auto& pad = waiting.Completion->WaitPad();
            bytes = pad->WorkingSetBytes;
            requirements.reserve(pad->WorkingSetPages.size() + waiting.HandleRequirements.size());
            for (const auto& [collectionId, locations] : pad->WorkingSetPages) {
                requirements.push_back({ collectionId, locations });
            }
            for (const auto& completion : waiting.HandleRequirements) {
                requirements.push_back(
                    { completion->PageCollection()->Label(), completion->Locations() });
            }
        } else {
            locations.reserve(waiting.AdmissionIndices.size());
            for (const ui32 index : waiting.AdmissionIndices) {
                locations.push_back(waiting.Completion->Locations()[index]);
            }
            requirements.push_back({ waiting.PageCollection()->Label(), locations });
        }
        bool progress = true;
        for (ui32 step = 0;; ++step) {
            // Recheck both snapshots: reclamation can evict a required resident page
            const bool handlesReady = Cache->CanAllocateHandles(requirements);
            if (handlesReady && Cache->CanReserve(bytes)) {
                return true;
            }
            if (!progress) {
                return false;
            }
            if (step == CacheTransitionWorkBatch) {
                Send(SelfId(), new TEvResourcesAvailable);
                return false;
            }
            progress =
                (!handlesReady && Cache->ReclaimSpareHandle()) || Cache->ReclaimForAdmission(bytes);
        }
    }

    bool WorkingSetTooLarge(
            const TIntrusivePtr<NPageCollection::TPagesWaitPad>& pad,
            TCacheWorkingSetStats& stats)
    {
        if (!pad) {
            return false;
        }
        TVector<TCacheHandleRequirement> requirements;
        for (const auto& [id, pages] : pad->WorkingSetPages) {
            requirements.push_back({ id, pages });
        }
        return Cache->WorkingSetExceedsCapacity(pad->RetainedCollections, requirements, stats);
    }

    void RejectWorkingSet(const TQueuedRequest& waiting, const TCacheWorkingSetStats& stats) {
        const auto& pad = waiting.Completion->WaitPad();
        const ui64 handles = stats.CollectionHandles + stats.PageHandles;
        LOG_ERROR_S(
            *TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
            "Page working-set snapshot exceeds cache capacity"
                << " requester# " << waiting.Sender
                << " waitPad# " << static_cast<const void*>(pad.Get())
                << " completion# " << waiting.Completion->CompletionId()
                << " retainedCollections# " << stats.RetainedCollections
                << " collectionHandles# " << stats.CollectionHandles
                << " pageHandles# " << stats.PageHandles
                << " handles# " << handles
                << " handleLimit# " << stats.HandleLimit
                << " handlesExceeded# " << (handles > stats.HandleLimit)
                << " pageBytes# " << stats.PageBytes
                << " byteLimit# " << stats.ByteLimit
                << " bytesExceeded# " << (stats.PageBytes > stats.ByteLimit)
                << " limitsUnchanged# " << stats.LimitsUnchanged);
        waiting.Completion->NotifyWorkingSetTooLarge();
    }

    void RetryResourceWaits() {
        if (!Cache) {
            return;
        }
        // Arm before any probe so resource release can wake queued admissions
        Cache->ArmResourceWait();
        const auto pseudoCount = PseudoPublishWaits.size();
        for (size_t index = 0; index < pseudoCount; ++index) {
            const auto label = PseudoPublishWaits.front();
            PseudoPublishWaits.pop_front();
            if (auto it = PseudoFetches.find(label);
                it != PseudoFetches.end() && it->second.Candidate && !PublishPseudo(it))
            {
                PseudoPublishWaits.push_back(label);
            }
        }
        if (CollectionLoads) {
            CollectionLoads->Pump();
        }
        const size_t count = ResourceWaits.size();
        // Demand promotion during admission can remove another waiting entry
        for (size_t index = 0; index < count && !ResourceWaits.empty(); ++index) {
            auto waiting = std::move(ResourceWaits.front());
            ResourceWaits.pop_front();
            TCacheWorkingSetStats workingSetStats;
            if (waiting->WaitingTransaction) {
                if (PrepareAdmission(*waiting)) {
                    waiting->Completion->NotifyResourcesReady();
                } else if (WorkingSetTooLarge(waiting->Completion->WaitPad(), workingSetStats)) {
                    RejectWorkingSet(*waiting, workingSetStats);
                } else {
                    ResourceWaits.push_back(std::move(waiting));
                }
                continue;
            }
            if (!waiting->AdmissionIndices.empty()) {
                if (waiting->Completion->IsCancelled() || waiting->Completion->HasFailed()) {
                    TryAdmitPages(*waiting);
                    continue;
                }
                const bool demand = waiting->CollectionItem
                    && UseDemandAdmission(
                        Requests.at(waiting->Completion->CompletionId()),
                        waiting->AdmissionIndices.size());
                if ((demand || PrepareAdmission(*waiting)) && TryAdmitPages(*waiting)) {
                    continue;
                }
                if (demand && !Cache->AvailableHandleCount() && !Cache->ReclaimSpareHandle()) {
                    Cache->ReclaimForAdmission(0);
                }
                if (RestartBlockedWalk(*waiting)) {
                    TryAdmitPages(*waiting);
                    continue;
                }
                const auto& pad = waiting->Completion->WaitPad();
                if (pad
                    && !pad->PostponedForResources
                    && (pad->HasPinnedPages.load(std::memory_order_acquire)
                        || !pad->RetainedCollections.empty()
                        || WorkingSetTooLarge(pad, workingSetStats)))
                {
                    PostponeTransaction(pad, std::move(waiting));
                } else {
                    ResourceWaits.push_back(std::move(waiting));
                }
                continue;
            }
            waiting->CancelUnusedPages();
            auto pages = std::move(waiting->Pages);
            if (pages) {
                const size_t before = ResourceWaits.size();
                QueueFetch(
                    std::move(pages), waiting->Priority, waiting->Sender,
                    std::move(waiting->TraceId), waiting->Completion, waiting->ReadAhead);
                if (ResourceWaits.size() > before) {
                    auto& blocked = *ResourceWaits.back();
                    THashSet<const NPageCollection::TPagesWaitPad*> checked;
                    for (const auto& page : blocked.ActivePages()) {
                        page.ForEachActiveWaiter([&](const TPageFetchWaiter& waiter) {
                            const auto* requestWaiter =
                                dynamic_cast<const TRequestPageWaiter*>(&waiter);
                            if (!requestWaiter) {
                                return;
                            }
                            const auto& pad = requestWaiter->GetCompletion().WaitPad();
                            if (!pad || pad->PostponedForResources
                                || !checked.insert(pad.Get()).second)
                            {
                                return;
                            }
                            const bool held = pad->HasPinnedPages.load(std::memory_order_acquire)
                                || !pad->RetainedCollections.empty();
                            if (held || WorkingSetTooLarge(pad, workingSetStats)) {
                                PostponeTransaction(pad);
                            }
                        });
                    }
                }
            }
        }
        if (ResourceWaits.empty()
            && PseudoPublishWaits.empty()
            && (!CollectionLoads || !CollectionLoads->HasResourceWaits()))
        {
            Cache->DisarmResourceWait();
        }
    }

    void Handle(TEvResourcesAvailable::TPtr&, const TActorContext&) {
        // A reclaim probe can release a temporary ref without making any new room
        StalledInMemoryGrowth = {};
        RetryResourceWaits();
    }

    static ui64 AccountedPageBytes(const TPageLocation& location) {
        Y_ENSURE(location.Size <= Max<ui64>() - NActors::TSharedData::OverheadSize);
        return location.Size + NActors::TSharedData::OverheadSize;
    }

    ui64 RemainingInMemoryInFlyBytes() const {
        const ui64 limit = Config.GetInMemoryInFlyLimit();
        return limit - Min(limit, InFlyInMemoryBytes);
    }

    bool IsInMemoryPreloadInFlight(const TCollection& collection, TPageOffset offset) const {
        const ui64 generation = collection.InMemoryGeneration();
        for (const auto& [_, request] : collection.GetActorState()->InMemoryPreloadRequests) {
            if (request.Generation != generation) {
                continue;
            }
            const auto found = LowerBound(
                request.Locations.begin(), request.Locations.end(), offset,
                [](const TPageLocation& location, TPageOffset value) {
                    return location.Offset < value;
                });
            if (found != request.Locations.end() && found->Offset == offset) {
                return true;
            }
        }
        return false;
    }

    void RequestInMemoryPages(
        TCollection& collection,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
        TVector<TPageLocation>&& locations,
        NBlockIO::EPriority priority)
    {
        Y_ENSURE(locations);
        Y_DEBUG_ABORT_UNLESS(IsSorted(locations.begin(), locations.end()));
        ui64 chargedBytes = 0;
        for (const auto& location : locations) {
            const ui64 bytes = AccountedPageBytes(location);
            Y_ENSURE(chargedBytes <= Max<ui64>() - bytes);
            chargedBytes += bytes;
        }

        const ui64 requestId = NextInMemoryPreloadRequestId++;
        auto [requestIt, inserted] = collection.GetActorState()->InMemoryPreloadRequests.emplace(
            requestId,
            TInMemoryPreloadRequest{
                .Generation = collection.InMemoryGeneration(),
                .ChargedBytes = chargedBytes,
                .Locations = locations,
            });
        Y_ENSURE(inserted);
        Y_ENSURE(InFlyInMemoryBytes <= Max<ui64>() - chargedBytes);
        InFlyInMemoryBytes += chargedBytes;

        NSharedCache::TEvRequest request(
            priority, std::move(pageCollection), std::move(locations), requestId);
        requestIt->second.Admitted =
            RequestPages(SelfId(), InMemoryPreloadResultCookie, request, &collection);
    }

    void Handle(NSharedCache::TEvRequest::TPtr& ev, const TActorContext&) {
        auto* msg = ev->Get();
        if (msg->Fetches || msg->Pending) {
            Y_ENSURE(!msg->LoadPseudo && !msg->ReadAhead && msg->Sticky.empty());
        }
        if (!msg->PreparedLocations.empty()) {
            Y_ENSURE(msg->WaitPad && msg->Pages.empty());
            Y_ENSURE(msg->PreparedLocations.size() >= msg->Fetches.size() + msg->Pending.size());
        } else if (msg->Fetches || msg->Pending) {
            msg->Pages.reserve(msg->Pages.size() + msg->Fetches.size() + msg->Pending.size());
            for (const auto& fetch : msg->Fetches) {
                msg->Pages.push_back(fetch.Location());
            }
            for (const auto& pending : msg->Pending) {
                msg->Pages.push_back(Cache->PendingLocation(pending));
            }
        }
        if (msg->LoadPseudo) {
            RequestPseudo(ev->Sender, ev->Cookie, *msg);
            return;
        }
        TCollection* collection;
        if (ev->Cookie == ui64(ERequestTypeCookie::StickyPages)) {
            collection = FindTrackedCollection(msg->PageCollection->Label());
            if (!collection || !collection->GetActorState()->Owners.contains(ev->Sender)) {
                // A delayed executor notification must not attach a collection that owner has dropped.
                auto result = MakeHolder<TEvResult>(
                    msg->PageCollection, NKikimrProto::RACE, msg->Cookie,
                    TEvResult::TOptions{ .WaitPad = std::move(msg->WaitPad) });
                Send(ev->Sender, result.Release(), 0, ev->Cookie);
                return;
            }
            EraseIf(msg->Pages, [](const TPageLocation& page) {
                return page.Type == NTable::NPage::EPage::Globs;
            });
        } else {
            collection = TryAttachCollection(msg->PageCollection, ev->Sender);
        }
        if (collection) {
            RecordPendingInMemoryPages(*collection, msg->Locations());
        }
        RequestPages(ev->Sender, ev->Cookie, *msg, collection);
    }

    void Handle(NSharedCache::TEvCollectionBytesChanged::TPtr& ev, const TActorContext&) {
        const auto* msg = ev->Get();

        if (Cache->AcknowledgeCollectionBytes(msg->CacheItem)) {
            if (auto* collection = GetTrackedCollection(msg->CacheItem, msg->CollectionId)) {
                UpdateCollectionStats(*collection);
            }
        }
    }

    void Handle(NSharedCache::TEvCollectionReleased::TPtr& ev, const TActorContext&) {
        const auto* msg = ev->Get();
        TCacheCollectionRef collection;
        const auto status = Cache->Find(msg->CollectionId, collection);
        if (status == ECacheResultStatus::Hit) {
            if (collection.CacheItem() != msg->CacheItem) {
                return;
            }
            if (!collection->GetActorState()) {
                // Metadata-only readers do not register an actor owner
                Cache->TryDetachReleasedCollection(collection);
                return;
            }
            if (collection->GetActorState()->Owners.empty() && collection.IsSoleReference()) {
                collection->DrainStickyPages();
            }

            if (!collection->HasPageItems()) {
                TryDropExpiredCollection(*collection);
            }
        } else if (status == ECacheResultStatus::Miss) {
            // A late release from an older generation must not remove a replacement's offsets.
            PendingInMemoryPages.erase(msg->CollectionId);
            InMemoryPreloadRetryBlocked.erase(msg->CollectionId);
        }
    }

    void Handle(NSharedCache::TEvRetryPage::TPtr& ev, const TActorContext&) {
        const auto& msg = *ev->Get();
        const auto it = Requests.find(msg.Completion->CompletionId());
        if (it == Requests.end() || it->second.Cancelled || !msg.Completion->IsActive()) {
            msg.Completion->Complete(msg.Index, {}, EPageFetchCompletion::Failed);
            return;
        }

        const auto& request = it->second;
        auto admission = MakeHolder<TQueuedRequest>();
        admission->Sender = request.Sender;
        admission->Completion = msg.Completion;
        admission->CollectionItem = msg.Completion->CollectionItem();
        admission->Priority = request.Priority;
        admission->ReadAhead = request.ReadAhead;
        admission->Retry = true;
        admission->AdmissionIndices.push_back(msg.Index);
        if (!TryAdmitPages(*admission)) {
            if (request.EventCookie == InMemoryPreloadResultCookie) {
                it->second.Cancelled = true;
                msg.Completion->Cancel(TPageRequestCompletion::EReplyMode::Now);
            } else if (RestartBlockedWalk(*admission)) {
                TryAdmitPages(*admission);
            } else {
                ResourceWaits.push_back(std::move(admission));
            }
        }
        RetryResourceWaits();
        ActualizeCacheSizeLimit();
    }

    void Handle(NSharedCache::TEvRequestAnswered::TPtr& ev, const TActorContext&) {
        auto requestIt = Requests.find(ev->Get()->CompletionId);
        Y_ENSURE(requestIt != Requests.end());
        const TLogoBlobID collectionId = requestIt->second.CollectionId;
        const bool collectionTracked = requestIt->second.CollectionTracked;
        Requests.erase(requestIt);
        if (auto* collection = collectionTracked ? FindTrackedCollection(collectionId) : nullptr) {
            Y_ENSURE(collection->GetActorState()->PendingRequests != 0);
            --collection->GetActorState()->PendingRequests;
            TryDropExpiredCollection(*collection);
        }
        Counters.PendingRequests->Dec();
        if (ev->Get()->Status == NKikimrProto::ERROR) {
            PruneQueues();
        }
        RetryResourceWaits();
        if (ev->Get()->Status == NKikimrProto::OK) {
            Counters.SucceedRequests->Inc();
        } else {
            Counters.FailedRequests->Inc();
        }
    }

    void Handle(NSharedCache::TEvInMemoryPageEvicted::TPtr& ev, const TActorContext&) {
        const auto* msg = ev->Get();
        if (auto* collection = GetTrackedCollection(msg->CacheItem, msg->CollectionId); collection
            && (collection->GetCacheMode() == ECacheMode::TryKeepInMemory)
            && collection->GetActorState()->InMemoryOwners
            && collection->InMemoryGeneration() == msg->Generation
            && collection->IsInMemoryEligiblePage(msg->Location.Type))
        {
            PendingInMemoryPages[msg->CollectionId].emplace(msg->Location);
        }
    }

    void Handle(NSharedCache::TEvSync::TPtr&, const TActorContext&) {
        //  references carry their own lifetime; private-page sync is obsolete after attach.
    }

    void Handle(NSharedCache::TEvUnregister::TPtr& ev, const TActorContext& ctx) {
        Y_DEFER {
            if (CollectionLoads) {
                RetryResourceWaits();
            }
        };
        if (CollectionLoads) {
            CollectionLoads->CancelRequests(ev->Sender);
        }
        CancelRequests({}, ev->Sender);
        auto ownerIt = Owners.find(ev->Sender);
        if (ownerIt == Owners.end()) {
            return;
        }
        const auto entry = std::move(ownerIt->second);
        Owners.erase(ownerIt);
        Counters.Owners->Dec();
        for (const auto& registration : entry.Collections) {
            auto* collection = registration.Ref.Get();
            RemoveOwnerStats(*collection, ev->Sender, entry, registration);
            Y_ENSURE(collection->GetActorState()->Owners.erase(ev->Sender));
            collection->GetActorState()->StickyOwners.erase(ev->Sender);
            Counters.PageCollectionOwners->Dec();

            TryMoveToRegularCache(*collection, ev->Sender);
            UpdateIndexPreloadSelection(*collection, ev->Sender, {});
            const bool resumedSticky = ApplyCollectionMode(*collection, ctx);
            Walks.UpdateSeeds(*collection, ev->Sender, {}, resumedSticky);
            if (auto* state = collection->GetActorState()) {
                if (state->Owners.empty()) {
                    DetachCollection(*collection);
                }
                TryDropExpiredCollection(*collection);
            }
        }
    }

    void Handle(NSharedCache::TEvDetach::TPtr& ev, const TActorContext& ctx) {
        const TLogoBlobID collectionId = ev->Get()->PageCollectionId;
        Y_DEFER {
            if (CollectionLoads) {
                RetryResourceWaits();
            }
        };
        if (CollectionLoads) {
            CollectionLoads->CancelRequests(ev->Sender, collectionId);
        }
        CancelRequests(collectionId, ev->Sender);
        auto* collection = FindTrackedCollection(collectionId);

        if (!collection || !collection->GetActorState()->Owners.erase(ev->Sender)) {
            return;
        }
        const auto collectionItem = collection->CacheItem;
        auto ownerIt = Owners.find(ev->Sender);
        Y_ENSURE(ownerIt != Owners.end());
        const auto registration = ownerIt->second.Collections.find(collectionItem);
        Y_ENSURE(registration != ownerIt->second.Collections.end());
        RemoveOwnerStats(*collection, ev->Sender, ownerIt->second, *registration);
        collection->GetActorState()->StickyOwners.erase(ev->Sender);
        ownerIt->second.Collections.erase(registration);
        Counters.PageCollectionOwners->Dec();

        TryMoveToRegularCache(*collection, ev->Sender);
        UpdateIndexPreloadSelection(*collection, ev->Sender, {});
        const bool resumedSticky = ApplyCollectionMode(*collection, ctx);
        Walks.UpdateSeeds(*collection, ev->Sender, {}, resumedSticky);
        if (auto* current = GetTrackedCollection(collectionItem, collectionId)) {
            if (current->GetActorState()->Owners.empty()) {
                DetachCollection(*current);
            }
            TryDropExpiredCollection(*current);
        }
    }

    void Handle(NSharedCache::TEvResult::TPtr& ev, const TActorContext&) {
        if (ev->Cookie == InMemoryPreloadResultCookie) {
            const ui64 requestId = ev->Get()->Cookie;
            auto* collection = FindTrackedCollection(ev->Get()->PageCollection->Label());
            Y_ENSURE(collection && collection->GetActorState());
            auto& requests = collection->GetActorState()->InMemoryPreloadRequests;
            auto requestIt = requests.find(requestId);
            Y_ENSURE(requestIt != requests.end());
            TInMemoryPreloadRequest request = std::move(requestIt->second);
            requests.erase(requestIt);
            Y_ENSURE(InFlyInMemoryBytes >= request.ChargedBytes);
            InFlyInMemoryBytes -= request.ChargedBytes;

            if ((collection->GetCacheMode() == ECacheMode::TryKeepInMemory)
                && request.Generation == collection->InMemoryGeneration())
            {
                if (ev->Get()->Status == NKikimrProto::OK) {
                    Walks.IndexPagesChanged(collection->Id());
                } else if (!request.Admitted) {
                    auto& pending = PendingInMemoryPages[collection->Id()];
                    pending.insert(request.Locations.begin(), request.Locations.end());
                    InMemoryPreloadRetryBlocked.insert(collection->Id());
                } else {
                    if (auto pendingIt = PendingInMemoryPages.find(collection->Id());
                        pendingIt != PendingInMemoryPages.end())
                    {
                        for (const auto& location : request.Locations) {
                            pendingIt->second.erase(location);
                        }
                        if (pendingIt->second.empty()) {
                            PendingInMemoryPages.erase(pendingIt);
                        }
                    }
                    Walks.InvalidateDataCollection(collection->Id());
                    Walks.InvalidateIndexCollection(collection->Id());
                    for (const auto& owner : collection->GetActorState()->InMemoryOwners) {
                        NotifyInMemOwnerAboutError(
                            collection->PageCollection(), ev->Get()->Status, owner);
                    }
                }
            }
            TryDropExpiredCollection(*collection);
            return;
        }

        Y_ENSURE(ev->Cookie == WalkResultCookie);
        const ui64 requestId = ev->Get()->Cookie;
        auto requestIt = WalkRequests.find(requestId);
        Y_ENSURE(requestIt != WalkRequests.end());
        const TLogoBlobID walkCollectionId = requestIt->second;
        WalkRequests.erase(requestIt);
        if (ev->Get()->Status != NKikimrProto::OK && ev->Get()->Status != NKikimrProto::RACE) {
            Walks.InvalidateRun(walkCollectionId);
        } else {
            Walks.IndexPagesChanged(ev->Get()->PageCollection->Label());
        }
        Walks.FinishFetch(walkCollectionId);
    }

    void Handle(NBlockIO::TEvData::TPtr& ev, const TActorContext&) {
        if (ev->Cookie == ui64(EBlockIOFetchTypeCookie::Pseudo)) {
            CompletePseudo(ev->Sender, *ev->Get());
            return;
        }
        CompleteFetch(ev->Sender, *ev->Get());
    }

    void TryDropExpiredCollection(TCollection& collection) override {
        auto* state = collection.GetActorState();
        // Retain preload records until their results arrive, even after the request-answered notification.
        if (state
            && state->Owners.empty()
            && !collection.HasPageItems()
            && state->PendingRequests == 0
            && state->InMemoryPreloadRequests.empty()
            && Walks.IsIdle(collection.Id()))
        {
            Y_DEBUG_ABORT_UNLESS(state->InMemoryOwners.empty());
            const TLogoBlobID id = collection.Id();
            Walks.EraseCollection(id);
            InMemoryPreloadRetryBlocked.erase(id);
            // Detach releases the registry hold; no access to collection follows it.
            collection.ResetActorState();
            Y_ENSURE(Cache->DetachCollection(collection.CacheItem));
            Counters.PageCollections->Dec();
        }
    }

    void Wakeup(TKikimrEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        auto tag = static_cast<EWakeupTag>(ev->Get()->Tag);
        if (tag != EWakeupTag::ContinueBTreeWalk) {
            LOG_INFO_S(ctx, NKikimrServices::TABLET_SAUSAGECACHE, "Wakeup " << tag);
        }

        switch (tag) {
            case EWakeupTag::DoGCScheduled:
                // Periodic GC also retries OS mapping release and background capacity work
                InMemoryPreloadRetryBlocked.clear();
                RetryInMemoryScans();
                InMemoryGrowthMaintenanceTurn = true;
                ScheduleGC();
                break;
            case EWakeupTag::DoGCManual:
                break;
            case EWakeupTag::DoLimitMaintenance:
                LimitMaintenanceScheduled = false;
                InMemoryGrowthMaintenanceTurn = true;
                ActualizeCacheSizeLimit();
                break;
            case EWakeupTag::ContinueBTreeWalk:
                WalkContinuationScheduled = false;
                break;
        }

        // DoGC will be called at the end of StateFunc
    }

    void ScheduleGC() {
        TActivationContext::AsActorContext().Schedule(
            TDuration::Seconds(15),
            new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCScheduled)));
    }

    void NotifyInMemOwnerAboutError(
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
        NKikimrProto::EReplyStatus error,
        const TActorId& owner)
    {
        TAutoPtr<NSharedCache::TEvResult> result =
            new NSharedCache::TEvResult(std::move(pageCollection), error, 0);

        LOG_DEBUG_S(
            *TlsActivationContext, NKikimrServices::TABLET_SAUSAGECACHE,
            "Send page collection error "
                << result->PageCollection->Label()
                << " owner " << owner
                << " class " << NBlockIO::EPriority::Bulk
                << " error " << error
                << " cookie " << static_cast<ui64>(ERequestTypeCookie::TryKeepInMemPages)
                << " (in-memory preload)");

        Send(owner, result.Release(), 0, static_cast<ui64>(ERequestTypeCookie::TryKeepInMemPages));
    }

    TRequestQueue* QueueForPriority(NBlockIO::EPriority priority) {
        switch (priority) {
            case NBlockIO::EPriority::Bkgr:
                return &AsyncRequests;
            case NBlockIO::EPriority::Bulk:
            case NBlockIO::EPriority::Low:
                return &ScanRequests;
            case NBlockIO::EPriority::None:
            case NBlockIO::EPriority::Fast:
                return nullptr;
        }
        Y_UNREACHABLE();
    }

    TRequestQueue& PseudoQueueForPriority(NBlockIO::EPriority priority) {
        auto* queue = QueueForPriority(priority);
        return queue ? *queue : FastPseudoRequests;
    }

    TPageFetch TakeQueuedPage(const TLogoBlobID& collectionId, TPageOffset offset) {
        for (TRequestQueue* queue : { &AsyncRequests, &ScanRequests }) {
            for (auto ownerIt = queue->Requests.begin(); ownerIt != queue->Requests.end();
                 ++ownerIt)
            {
                auto& requests = ownerIt->second;
                for (auto requestIt = requests.begin(); requestIt != requests.end(); ++requestIt) {
                    auto& request = **requestIt;
                    if (request.PageCollection()->Label() != collectionId) {
                        continue;
                    }
                    for (auto pageIt = request.Pages.begin() + request.FirstPage;
                         pageIt != request.Pages.end(); ++pageIt)
                    {
                        if (pageIt->Offset() != offset) {
                            continue;
                        }
                        TPageFetch page = std::move(*pageIt);
                        request.Pages.erase(pageIt);
                        if (request.FirstPage == request.Pages.size()) {
                            requests.erase(requestIt);
                            if (requests.empty()) {
                                queue->Requests.erase(ownerIt);
                            }
                        }
                        return page;
                    }
                }
            }
        }
        for (auto requestIt = ResourceWaits.begin(); requestIt != ResourceWaits.end();
             ++requestIt)
        {
            auto& request = **requestIt;
            if (request.PageCollection()->Label() != collectionId) {
                continue;
            }
            for (auto pageIt = request.Pages.begin() + request.FirstPage;
                 pageIt != request.Pages.end(); ++pageIt)
            {
                if (pageIt->Offset() != offset) {
                    continue;
                }
                TPageFetch page = std::move(*pageIt);
                request.Pages.erase(pageIt);
                if (request.FirstPage == request.Pages.size()
                    && request.AdmissionIndices.empty()
                    && !request.WaitingTransaction)
                {
                    ResourceWaits.erase(requestIt);
                }
                return page;
            }
        }
        return {};
    }

    void RequestFromQueue(TRequestQueue& queue) {
        while (!queue.Pseudo.empty()
               && queue.InFly <= queue.Limit
               && queue.PseudoBytes <= queue.Limit)
        {
            const auto label = queue.Pseudo.front();
            queue.Pseudo.pop_front();
            auto it = PseudoFetches.find(label);
            if (it == PseudoFetches.end()
                || it->second.Actor
                || it->second.Candidate
                || &PseudoQueueForPriority(it->second.Priority) != &queue)
            {
                continue;
            }
            queue.InFly += it->second.Location.Size;
            queue.PseudoBytes += it->second.Location.Size;
            StartPseudoRead(it->second);
        }
        if (queue.Requests.empty()) {
            return;
        }
        auto it =
            queue.NextToRequest ? queue.Requests.find(queue.NextToRequest) : queue.Requests.begin();
        if (it == queue.Requests.end()) {
            it = queue.Requests.begin();
        }
        while (!queue.Requests.empty() && queue.InFly <= queue.Limit) {
            if (it == queue.Requests.end()) {
                it = queue.Requests.begin();
            }
            TQueuedRequest& request = *it->second.front();
            ui64 bytes = 0;
            ui32 count = 0;
            for (const TPageFetch& page : request.ActivePages()) {
                const auto size = page.ReservedSize();
                Y_ENSURE(size);
                const ui64 pageBytes = *size;
                Y_ENSURE(
                    bytes <= Max<ui64>() - pageBytes
                    && queue.InFly <= Max<ui64>() - bytes - pageBytes);
                bytes += pageBytes;
                ++count;
                if (queue.InFly + bytes > queue.Limit) {
                    break;
                }
            }
            Y_ENSURE(count != 0);
            auto batch = request.TakePrefix(count);
            Y_ENSURE(queue.InFly <= Max<ui64>() - bytes);
            queue.InFly += bytes;
            StartFetch(
                request.Completion->PageCollection(), std::move(batch), bytes, request.Priority,
                request.Sender, NWilson::TTraceId(request.TraceId), queue.Cookie);
            if (request.FirstPage == request.Pages.size()) {
                it->second.pop_front();
                if (it->second.empty()) {
                    it = queue.Requests.erase(it);
                    continue;
                }
            }
            ++it;
        }
        queue.NextToRequest = it == queue.Requests.end() ? TActorId() : it->first;
    }

    void PruneQueues() {
        for (const auto& waiting : ResourceWaits) {
            if (!waiting->WaitingTransaction
                && !waiting->AdmissionIndices.empty()
                && (waiting->Completion->IsCancelled() || waiting->Completion->HasFailed()))
            {
                TryAdmitPages(*waiting);
            }
        }
        for (TRequestQueue* queue : { &AsyncRequests, &ScanRequests }) {
            for (auto it = queue->Requests.begin(); it != queue->Requests.end();) {
                auto& requests = it->second;
                for (auto requestIt = requests.begin(); requestIt != requests.end();) {
                    auto& queued = **requestIt;
                    queued.CancelUnusedPages();
                    if (queued.Pages.empty()) {
                        requestIt = requests.erase(requestIt);
                    } else {
                        ++requestIt;
                    }
                }
                it = requests.empty() ? queue->Requests.erase(it) : ++it;
            }
        }
    }

    void ReplyPseudo(
        const TPseudoRequest& request,
        NKikimrProto::EReplyStatus status,
        const TCacheCollectionRef& pseudo = {})
    {
        auto reply = MakeHolder<TEvResult>(
            request.Source, status, request.Cookie,
            TEvResult::TOptions{ .Pseudo = pseudo ? pseudo.Acquire() : TCacheCollectionRef{} });
        Send(request.Sender, reply.Release(), 0, request.EventCookie);
    }

    void CancelPseudoRequests(const TLogoBlobID& collectionId, const TActorId& owner) {
        for (auto it = PseudoFetches.begin(); it != PseudoFetches.end();) {
            auto& fetch = it->second;
            EraseIf(fetch.Requests, [&](const TPseudoRequest& request) {
                if ((collectionId && request.Source->Label() != collectionId)
                    || (owner && request.Sender != owner))
                {
                    return false;
                }
                ReplyPseudo(request, NKikimrProto::RACE);
                return true;
            });
            if (fetch.Requests.empty()) {
                if (fetch.Actor || fetch.Candidate) {
                    PseudoQueueForPriority(fetch.Priority).PseudoBytes -= fetch.Location.Size;
                }
                if (fetch.Actor) {
                    Send(fetch.Actor, new TEvents::TEvPoison);
                    EndPseudoRead(fetch);
                }
                fetch.RawBuffers.Reset(Cache->Accounting());
                PseudoFetches.erase(it++);
            } else {
                ++it;
            }
        }
    }

    void RequestPseudo(const TActorId& sender, ui64 cookie, NSharedCache::TEvRequest& request) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        TPseudoRequest waiter{
            sender,
            request.PageCollection,
            cookie,
            request.Cookie,
            std::move(request.MetadataWorkingSet),
        };
        if (request.Pages.size() != 1
            || request.Pages.front().Type != NTable::NPage::EPage::Globs)
        {
            ReplyPseudo(waiter, NKikimrProto::ERROR);
            return;
        }
        const auto location = request.Pages.front();
        const auto label = TExtBlobs::CollectionLabel(waiter.Source->Label());
        TCacheCollectionRef pseudo;
        if (Cache->Find(label, pseudo) == ECacheResultStatus::Hit) {
            ReplyPseudo(waiter, NKikimrProto::OK, pseudo);
            return;
        }
        auto [it, inserted] = PseudoFetches.try_emplace(label);
        auto& fetch = it->second;
        if (!inserted) {
            if (fetch.Location.Offset != location.Offset
                || fetch.Location.Size != location.Size
                || fetch.Location.Crc32 != location.Crc32
                || fetch.Requests.front().Source->Label() != waiter.Source->Label())
            {
                ReplyPseudo(waiter, NKikimrProto::ERROR);
                return;
            }
            fetch.Requests.push_back(std::move(waiter));
            return;
        }

        fetch.Location = location;
        fetch.Priority = request.Priority;
        fetch.TraceId = std::move(request.TraceId);
        fetch.Requests.push_back(std::move(waiter));
        auto& queue = PseudoQueueForPriority(fetch.Priority);
        queue.Pseudo.push_back(label);
        RequestFromQueue(queue);
    }

    void StartPseudoRead(TPseudoFetch& fetch) {
        const auto& request = fetch.Requests.front();
        auto* io = new NBlockIO::TEvFetch(
            fetch.Priority, request.Source, TVector<TPageLocation>{ fetch.Location },
            fetch.Location.Size, std::move(fetch.TraceId), true);
        Counters.LoadInFlyPages->Inc();
        Counters.LoadInFlyBytes->Add(fetch.Location.Size);
        fetch.Actor =
            NBlockIO::Start(this, request.Sender, ui64(EBlockIOFetchTypeCookie::Pseudo), io);
    }

    TRequestQueue& EndPseudoRead(TPseudoFetch& fetch) {
        fetch.Actor = {};
        Counters.LoadInFlyPages->Dec();
        Counters.LoadInFlyBytes->Sub(fetch.Location.Size);
        auto& queue = PseudoQueueForPriority(fetch.Priority);
        queue.InFly -= fetch.Location.Size;
        return queue;
    }

    using TPseudoIterator = decltype(PseudoFetches)::iterator;

    void FinishPseudo(
        TPseudoIterator it,
        NKikimrProto::EReplyStatus status,
        const TCacheCollectionRef& pseudo = {})
    {
        auto fetch = std::move(it->second);
        PseudoFetches.erase(it);
        fetch.RawBuffers.Reset(Cache->Accounting());
        for (const auto& request : fetch.Requests) {
            ReplyPseudo(request, status, pseudo);
        }
        auto& queue = PseudoQueueForPriority(fetch.Priority);
        queue.PseudoBytes -= fetch.Location.Size;
        RequestFromQueue(queue);
    }

    bool PublishPseudo(TPseudoIterator it) {
        TCacheCollectionRef pseudo;
        ECacheResultStatus status;
        {
            auto cacheOp = Cache->BeginOperation();
            status = cacheOp.AdmitCollection(it->second.Candidate, pseudo);
        }
        if (status == ECacheResultStatus::NoResource) {
            const ui64 capacity = Cache->TargetHandleCount() - 2;
            EraseIf(it->second.Requests, [&](const TPseudoRequest& request) {
                if (!request.MetadataWorkingSet
                    || request.MetadataWorkingSet->CollectionCount() <= capacity
                    || capacity != Cache->TargetHandleCount() - 2)
                {
                    return false;
                }
                ReplyPseudo(request, NKikimrProto::ERROR);
                return true;
            });
            if (!it->second.Requests.empty()) {
                return false;
            }
            FinishPseudo(it, NKikimrProto::ERROR);
            return true;
        }
        FinishPseudo(it, NKikimrProto::OK, pseudo);
        return true;
    }

    void CompletePseudo(const TActorId& sender, NBlockIO::TEvData& data) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        const auto label = TExtBlobs::CollectionLabel(data.PageCollection->Label());
        auto it = PseudoFetches.find(label);
        if (it == PseudoFetches.end() || it->second.Actor != sender) {
            return;
        }
        auto& fetch = it->second;
        auto& queue = EndPseudoRead(fetch);

        TCacheCollectionRef pseudo;
        auto status = data.Status;
        if (Cache->Find(label, pseudo) == ECacheResultStatus::Hit) {
            FinishPseudo(it, NKikimrProto::OK, pseudo);
        } else if (status == NKikimrProto::OK) {
            if (data.Pages.size() == 1
                && data.Pages.front().Offset == fetch.Location.Offset
                && data.Pages.front().Data.size() == fetch.Location.Size
                && fetch.Requests.front().Source->Label() == data.PageCollection->Label())
            {
                try {
                    fetch.Candidate =
                        MakeIntrusiveConst<TExtBlobs>(std::move(data.Pages.front().Data), label);
                } catch (const yexception&) {
                    // Invalid Globs data uses the same error path as a failed page read
                }
            }
            if (fetch.Candidate) {
                fetch.RawBuffers = std::move(data.PendingBuffers);
                PseudoPublishWaits.push_back(label);
                RetryResourceWaits();
            } else {
                FinishPseudo(it, NKikimrProto::ERROR);
            }
        } else {
            FinishPseudo(it, status);
        }
        data.PendingBuffers.Reset(Cache->Accounting());
        RequestFromQueue(queue);
        ActualizeCacheSizeLimit();
    }

    void StartFetch(
        const TIntrusiveConstPtr<NPageCollection::IPageCollection>& pageCollection,
        TPageFetchBatch&& pages,
        ui64 bytes,
        NBlockIO::EPriority priority,
        const TActorId& statActor,
        NWilson::TTraceId traceId,
        EBlockIOFetchTypeCookie queueCookie = EBlockIOFetchTypeCookie::NoQueue)
    {
        Y_ENSURE(pages);
        Y_DEBUG_ABORT_UNLESS(pageCollection);
        const TLogoBlobID collectionId = pageCollection->Label();
        const ui32 pageCount = pages.size();
        auto* request = new NBlockIO::TEvFetch(
            priority, pageCollection, std::move(pages), bytes, std::move(traceId));
        Counters.LoadInFlyPages->Add(pageCount);
        Counters.LoadInFlyBytes->Add(bytes);
        const TActorId fetchActor = NBlockIO::Start(
            this, statActor, static_cast<ui64>(EBlockIOFetchTypeCookie::Fetch), request);
        Y_ENSURE(Fetches
                     .emplace(
                         fetchActor,
                         TFetch{ .CollectionId = collectionId,
                                 .Bytes = bytes,
                                 .QueueCookie = queueCookie })
                     .second);
    }

    void CompleteFetch(const TActorId& fetchActor, NBlockIO::TEvData& data) {
        auto fetchIt = Fetches.find(fetchActor);
        if (fetchIt == Fetches.end() || data.PendingPages.empty()) {
            return;
        }
        const TFetch fetch = fetchIt->second;
        Fetches.erase(fetchIt);
        auto pages = std::move(data.PendingPages);
        Counters.LoadInFlyPages->Sub(pages.size());
        Counters.LoadInFlyBytes->Sub(fetch.Bytes);

        const bool valid = data.Status == NKikimrProto::OK
            && data.PageCollection->Label() == fetch.CollectionId
            && data.Pages.size() == pages.size();
        bool failed = false;
        ui32 published = 0;
        {
            auto cacheOp = Cache->BeginOperation();
            for (ui32 index = 0; index < pages.size(); ++index) {
                const auto& page = pages[index];
                if (valid) {
                    const auto location = page.Location(*Cache);
                    if (data.Pages[index].Offset == location.Offset
                        && data.Pages[index].Data.size() == location.Size)
                    {
                        if (!pages.MakeReady(
                                cacheOp, index, std::move(data.Pages[index].Data),
                                &data.PendingBuffers, &published))
                        {
                            failed = true;
                        }
                        continue;
                    }
                }
                failed = true;
                pages.FailReady(cacheOp, index);
            }
            // Publish all ready pages to future probes and wake waiters armed during the loop
            if (published) {
                cacheOp.Fetches().NotifyResourcesAvailable();
            }
        }

        pages.FinishBatch(published);
        if (failed) {
            PruneQueues();
        }
        if (fetch.QueueCookie == EBlockIOFetchTypeCookie::AsyncQueue) {
            Y_ENSURE(AsyncRequests.InFly >= fetch.Bytes);
            AsyncRequests.InFly -= fetch.Bytes;
            RequestFromQueue(AsyncRequests);
        } else if (fetch.QueueCookie == EBlockIOFetchTypeCookie::ScanQueue) {
            Y_ENSURE(ScanRequests.InFly >= fetch.Bytes);
            ScanRequests.InFly -= fetch.Bytes;
            RequestFromQueue(ScanRequests);
        }

        ActualizeCacheSizeLimit();
    }

    bool ApplyCollectionMode(TCollection& collection, const TActorContext& ctx) {
        const bool inMemoryPages = bool(collection.GetActorState()->InMemoryOwners);
        const bool stickyPages = !inMemoryPages && bool(collection.GetActorState()->StickyOwners);
        const ECacheMode mode = inMemoryPages ? ECacheMode::TryKeepInMemory
            : stickyPages                     ? ECacheMode::Sticky
                                              : ECacheMode::Regular;
        const ECacheMode previous = collection.GetCacheMode();
        if (mode == previous) {
            return false;
        }
        if (!Cache->SetCollectionPagesCacheMode(collection.CacheItem, mode)) {
            LOG_WARN_S(
                ctx, NKikimrServices::TABLET_SAUSAGECACHE,
                "Cannot apply cache mode " << mode << " to page collection " << collection.Id());
            return false;
        }
        LOG_NOTICE_S(
            ctx, NKikimrServices::TABLET_SAUSAGECACHE,
            "Set page collection " << collection.Id() << " mode to " << mode);
        if (inMemoryPages != (previous == ECacheMode::TryKeepInMemory)) {
            InMemoryPreloadRetryBlocked.erase(collection.Id());
        }
        return stickyPages && previous != ECacheMode::Sticky;
    }

    void TryMoveToRegularCache(TCollection& collection, const TActorId& owner) {
        if (!collection.GetActorState()->InMemoryOwners.erase(owner)
            || collection.GetActorState()->InMemoryOwners)
        {
            return;
        }
        Y_ENSURE(TargetInMemoryBytes >= collection.TotalSize());
        TargetInMemoryBytes -= collection.TotalSize();
        Counters.TargetInMemoryBytes->Set(TargetInMemoryBytes);
        for (auto& [_, request] : Requests) {
            if (request.CollectionId == collection.Id()
                && request.EventCookie == InMemoryPreloadResultCookie)
            {
                request.Cancelled = true;
                request.Completion->Cancel();
            }
        }
        PruneQueues();
        ActualizeCacheSizeLimit();
        Walks.DropIndexOnlyWalks(collection.Id());
    }

    void UpdateIndexPreloadSelection(
        TCollection& collection,
        const TActorId& owner,
        TConstArrayRef<NPageCollection::TBtreeSeed> seeds) {
        auto& state = *collection.GetActorState();
        using EVersion = NPageCollection::TBtreeSeed::EVersion;
        bool hasV1 = false;
        bool hasV2 = false;
        for (const auto& seed : seeds) {
            if (seed.IndexCollectionId == collection.Id()) {
                hasV1 |= seed.Version == EVersion::V1;
                hasV2 |= seed.Version == EVersion::V2;
            }
        }
        if (hasV1) {
            state.V1IndexOwners.insert(owner);
        } else {
            state.V1IndexOwners.erase(owner);
        }
        if (hasV2) {
            state.V2IndexOwners.insert(owner);
        } else {
            state.V2IndexOwners.erase(owner);
        }

        const bool skip = state.V2IndexOwners && !state.V1IndexOwners;
        if (skip == collection.SkipBTreeIndexV1Shadow()) {
            return;
        }
        collection.SetSkipBTreeIndexV1Shadow(skip);
        if (!skip && state.InMemoryOwners) {
            // The first Keep owner may have skipped these pages when it queued preloads.
            const auto& descriptor = *collection.PageCollection();
            for (const auto pageId : xrange(descriptor.MetaPages())) {
                if (descriptor.Page(pageId).Type == ui32(EPage::BTreeIndex)) {
                    PendingInMemoryPages[collection.Id()].emplace(descriptor.GetLocation(pageId));
                }
            }
        }
    }

    void TryMoveToTryKeepInMemoryCache(
        TCollection& collection,
        TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
        const TActorId& owner)
    {
        if (!collection.GetActorState()->InMemoryOwners.insert(owner).second
            || collection.GetActorState()->InMemoryOwners.size() != 1)
        {
            return;
        }
        Walks.RestartForIndexCollection(collection.Id());
        TargetInMemoryBytes += collection.TotalSize();
        Counters.TargetInMemoryBytes->Set(TargetInMemoryBytes);
        auto& pagesToLoad = PendingInMemoryPages[collection.Id()];
        for (const auto pageId : xrange(pageCollection->MetaPages())) {
            const auto type = static_cast<EPage>(pageCollection->Page(pageId).Type);
            if (type != EPage::Globs && collection.IsInMemoryEligiblePage(type)) {
                pagesToLoad.emplace(pageCollection->GetLocation(pageId));
            }
        }
        ActualizeCacheSizeLimit();
    }

    // The walk submits Sticky preloads directly; results/errors retain their original owner.
    void RequestStickyCollectionPages(
        TCollection& collection,
        const TActorId& owner,
        const TVector<TPageLocation>& locations)
    {
        if (!collection.GetActorState()->Owners.contains(owner)) {
            return;
        }

        auto send = [&](auto first, auto last) {
            if (first == last) {
                return;
            }

            TVector<TPageLocation> batch(first, last);
            TEvRequest request(
                NBlockIO::EPriority::Bkgr, collection.PageCollection(), std::move(batch));
            RequestPages(owner, ui64(ERequestTypeCookie::StickyPages), request, &collection);
        };

        for (auto it = locations.begin(); it != locations.end();) {
            auto last = it + Min<size_t>(MaxPreloadBatchLocations, locations.end() - it);
            send(it, last);
            it = last;
        }
    }

    ui64 TryLoadInMemoryCollections(bool& needsInMemoryCredit) {
        if (PendingInMemoryPages.empty()) {
            return 0;
        }

        const ui64 committedInMemoryBytes = LastInMemoryEligibleResidentBytes + InFlyInMemoryBytes;
        const ui64 targetRoom = TargetInMemoryBytes > committedInMemoryBytes
            ? TargetInMemoryBytes - committedInMemoryBytes
            : 0;
        const ui64 currentLimit = Cache->PreloadPayloadLimit();
        ui64 payloadRoom = currentLimit - Min(currentLimit, Cache->PayloadUsage());
        ui64 remainingBytes = Min(RemainingInMemoryInFlyBytes(), targetRoom);
        ui64 growthBytes = 0;
        ui64 remainingHandles = Cache->AvailableHandleCount();
        THashSet<TLogoBlobID> waitingForInFlight;

        while (PendingInMemoryPages) {
            auto it = PendingInMemoryPages.begin();
            TCollection* collection = nullptr;
            for (; it != PendingInMemoryPages.end(); ++it) {
                if (InMemoryPreloadRetryBlocked.contains(it->first)
                    || waitingForInFlight.contains(it->first))
                {
                    continue;
                }
                // Routed Regular collections retain known hidden offsets until a Keep owner appears.
                if (auto* candidate = FindTrackedCollection(it->first);
                    candidate && candidate->GetActorState()->InMemoryOwners)
                {
                    collection = candidate;
                    break;
                }
            }
            if (!collection) {
                break;
            }

            const TLogoBlobID collectionId = it->first;
            auto& pagesToLoad = it->second;

            if (!(collection->GetCacheMode() == ECacheMode::TryKeepInMemory)) {
                PendingInMemoryPages.erase(it);
                continue;
            }

            const ui64 pageLimit = Min<ui64>(
                MaxPreloadBatchLocations,
                Cache->TargetHandleCount() - TCache::RequestHandleOverhead);
            TVector<TPageLocation> pagesToRequest;
            ui64 requestBytes = 0;
            bool budgetBlocked = false;
            auto locationIt = pagesToLoad.begin();
            while (locationIt != pagesToLoad.end()
                   && pagesToRequest.size() < pageLimit
                   && !budgetBlocked)
            {
                auto cacheOp = Cache->BeginOperation();
                // Bound the guard by visits too, including hits and pages already in flight
                for (size_t visited = 0; visited < CacheOperationBatchSize
                     && locationIt != pagesToLoad.end()
                     && pagesToRequest.size() < pageLimit;
                     ++visited)
                {
                    const TPageLocation location = *locationIt;
                    if (!collection->IsInMemoryEligiblePage(location.Type)) {
                        locationIt = pagesToLoad.erase(locationIt);
                        continue;
                    }
                    ECacheResultStatus status;
                    {
                        TOperationItemRef<TProdTraits> page(cacheOp.SpaceOperation());
                        status = cacheOp.FindForPreload(
                            collection->CacheItem, static_cast<ui64>(location.Offset), page.Get());
                    }
                    if (status == ECacheResultStatus::Hit) {
                        locationIt = pagesToLoad.erase(locationIt);
                        Walks.IndexPagesChanged(collectionId);
                        ScheduleWalkContinuation();
                        continue;
                    }
                    if (status == ECacheResultStatus::Pending
                        || IsInMemoryPreloadInFlight(*collection, location.Offset))
                    {
                        ++locationIt;
                        continue;
                    }
                    const ui64 pageBytes = AccountedPageBytes(location);
                    // Existing hits may acquire Keep credits; exclude this batch's unsubmitted promises
                    const auto room = cacheOp.InMemoryTierRoom();
                    if (pageBytes > remainingBytes) {
                        budgetBlocked = true;
                        break;
                    }
                    if (pageBytes > room.Bytes - Min(room.Bytes, requestBytes)
                        || pagesToRequest.size() >= room.Pages)
                    {
                        if (pagesToRequest.empty()
                            && pageBytes <= Cache->InMemoryLimit()
                            && pageBytes <= currentLimit)
                        {
                            growthBytes = pageBytes;
                            needsInMemoryCredit = true;
                        }
                        budgetBlocked = true;
                        break;
                    }
                    if (pageBytes > payloadRoom) {
                        // Submit the pages that already fit before asking to make room for more
                        if (pagesToRequest.empty() && pageBytes <= currentLimit) {
                            growthBytes = pageBytes;
                        }
                        budgetBlocked = true;
                        break;
                    }
                    if (remainingHandles == 0) {
                        const ui64 available = cacheOp.AvailableHandleCount();
                        remainingHandles = available - Min<ui64>(available, pagesToRequest.size());
                    }
                    if (remainingHandles == 0 && cacheOp.ReclaimSpareHandle()) {
                        const ui64 available = cacheOp.AvailableHandleCount();
                        remainingHandles = available - Min<ui64>(available, pagesToRequest.size());
                    }
                    if (remainingHandles == 0) {
                        budgetBlocked = true;
                        break;
                    }
                    remainingBytes -= pageBytes;
                    payloadRoom -= pageBytes;
                    --remainingHandles;
                    requestBytes += pageBytes;
                    pagesToRequest.push_back(location);
                    locationIt = pagesToLoad.erase(locationIt);
                }
            }

            // A trailing hit may have adopted an in-memory page after the last missing-page probe
            const auto room = Cache->BeginOperation().InMemoryTierRoom();
            while (pagesToRequest.size() > room.Pages || requestBytes > room.Bytes) {
                const auto location = pagesToRequest.back();
                pagesToRequest.pop_back();
                requestBytes -= AccountedPageBytes(location);
                pagesToLoad.emplace(location);
                budgetBlocked = true;
            }

            const bool submitted = bool(pagesToRequest);

            if (submitted) {
                RequestInMemoryPages(
                    *collection, collection->PageCollection(), std::move(pagesToRequest),
                    NBlockIO::EPriority::Bulk);
            }

            if (pagesToLoad) {
                if (!submitted && !budgetBlocked) {
                    waitingForInFlight.insert(collectionId);
                    continue;
                }
                break;
            }

            PendingInMemoryPages.erase(it);
            continue;
        }
        return growthBytes;
    }

    void Handle(
        NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& record = ev->Get()->Record;

        {
            auto config = ResolveSharedCacheConfig(record.GetConfig(), AppData(ctx));
            Y_ENSURE(
                !config.HasMemoryLimit() || config.GetMemoryLimit() > 0,
                "Shared-cache MemoryLimit must be positive");
            SanitizeInMemoryRatio(config, Config.GetTryKeepInMemoryMaxRatio(), ctx);
            LOG_NOTICE_S(
                ctx, NKikimrServices::TABLET_SAUSAGECACHE,
                "Update config " << config.ShortDebugString());
            Config.Swap(&config);
        }

        LimitReady = ControllerMaxBytes || Config.HasMemoryLimit() || bool(Cache);
        ActualizeCacheSizeLimit();
        ReplayDeferredEvents();

        AsyncRequests.Limit = Config.GetAsyncQueueInFlyLimit();
        ScanRequests.Limit = Config.GetScanQueueInFlyLimit();
        FastPseudoRequests.Limit = Config.GetInMemoryInFlyLimit();
        RequestFromQueue(AsyncRequests);
        RequestFromQueue(ScanRequests);
        RequestFromQueue(FastPseudoRequests);
    }

public:
    TSharedPageCache(
            const TSharedCacheConfig& config,
            const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
            ui64 expectedPageSize)
        : Config(config)
        , Counters(counters)
        , ExpectedPageSize_(expectedPageSize)
    {
        Y_ENSURE(
            !Config.HasMemoryLimit() || Config.GetMemoryLimit() > 0,
            "Shared-cache MemoryLimit must be positive");
        AsyncRequests.Limit = Config.GetAsyncQueueInFlyLimit();
        ScanRequests.Limit = Config.GetScanQueueInFlyLimit();
        FastPseudoRequests.Limit = Config.GetInMemoryInFlyLimit();
    }

    ~TSharedPageCache() override {
        for (auto& [_, fetch] : PseudoFetches) {
            fetch.RawBuffers.Reset(Cache->Accounting());
        }
    }

    void Bootstrap(const TActorContext& ctx) {
        SanitizeInMemoryRatio(
            Config, TSharedCacheConfig::default_instance().GetTryKeepInMemoryMaxRatio(), ctx);
        LOG_NOTICE_S(
            ctx, NKikimrServices::TABLET_SAUSAGECACHE,
            "Bootstrap with config " << Config.ShortDebugString());

        LimitReady = Config.HasMemoryLimit();
        MemLimitBytes = Config.GetMemoryLimit();
        if (LimitReady) {
            ActualizeCacheSizeLimit();
        }

        Send(
            NMemory::MakeMemoryControllerId(),
            new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::SharedCache));

        Send(
            NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(
                { NKikimrConsole::TConfigItem::BootstrapConfigItem,
                  NKikimrConsole::TConfigItem::SharedCacheConfigItem }));

        Become(&TThis::StateFunc);

        ScheduleGC();
    }

    STFUNC(StateFunc) {
        if (!LimitReady
            && ev->GetTypeRewrite() != NMemory::EvConsumerRegistered
            && ev->GetTypeRewrite() != NMemory::EvConsumerLimit
            && ev->GetTypeRewrite() != NConsole::TEvConsole::EvConfigNotificationRequest
            && ev->GetTypeRewrite() != TEvents::TSystem::PoisonPill)
        {
            DeferredEvents.emplace_back(ev.Release());
            return;
        }
        switch (ev->GetTypeRewrite()) {
            HFunc(NSharedCache::TEvCacheReadyRequest, Handle);
            HFunc(NSharedCache::TEvCollectionRequest, Handle);
            HFunc(NSharedCache::TEvCollectionRequestUpdate, Handle);
            HFunc(NSharedCache::TEvCollectionRawReady, Handle);
            HFunc(NSharedCache::TEvCollectionData, Handle);
            HFunc(NSharedCache::TEvAttach, Handle);
            HFunc(NSharedCache::TEvSaveCompactedPages, Handle);
            HFunc(NSharedCache::TEvRequest, Handle);
            HFunc(NSharedCache::TEvRequestAnswered, Handle);
            HFunc(NSharedCache::TEvRetryPage, Handle);
            HFunc(NSharedCache::TEvCollectionReleased, Handle);
            HFunc(NSharedCache::TEvCollectionBytesChanged, Handle);
            HFunc(NSharedCache::TEvInMemoryPageEvicted, Handle);
            HFunc(NSharedCache::TEvResourcesAvailable, Handle);
            HFunc(NSharedCache::TEvResult, Handle);
            HFunc(NSharedCache::TEvSync, Handle);
            HFunc(NSharedCache::TEvUnregister, Handle);
            HFunc(NSharedCache::TEvDetach, Handle);

            HFunc(NBlockIO::TEvData, Handle);
            HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            HFunc(TKikimrEvents::TEvWakeup, Wakeup);
            CFunc(TEvents::TSystem::PoisonPill, TakePoison);

            HFunc(NMemory::TEvConsumerRegistered, Handle);
            HFunc(NMemory::TEvConsumerLimit, Handle);
            case NSharedCache::TEvCollectionReady::EventType:
                if (!CollectionLoads) {
                    return;
                }
                CollectionLoads->Ready(ev->Get<TEvCollectionReady>()->CollectionId);
                RetryResourceWaits();
                break;
        }

        // Advance is a no-op without new work; FinishReady only checks runs whose state changed.
        // This ordering is load-bearing: walks parse arrivals before GC and may become Draining
        // after queueing data pages; the loader must submit those pages before completion is checked.
        if (Walks.HasActiveWalks()) {
            Walks.Advance();
        }
        DoGC();
        bool needsInMemoryCredit = false;
        const ui64 inMemoryGrowthBytes = TryLoadInMemoryCollections(needsInMemoryCredit);
        const auto inMemoryGrowth = std::pair{ inMemoryGrowthBytes, needsInMemoryCredit };
        if (InMemoryGrowthRequest != inMemoryGrowth) {
            InMemoryGrowthRequest = inMemoryGrowth;
            InMemoryGrowthScan.Reset();
        }
        const bool maintenance = std::exchange(InMemoryGrowthMaintenanceTurn, false);
        if (RegularTransferThisTurn && !needsInMemoryCredit) {
            StalledInMemoryGrowth = {};
        } else if (maintenance && inMemoryGrowthBytes) {
            const bool reclaimed = needsInMemoryCredit
                ? Cache->ReclaimStaleInMemory(inMemoryGrowthBytes, &InMemoryGrowthScan)
                : Cache->CanReserve(inMemoryGrowthBytes, true)
                    || Cache->ReclaimRegularForInMemory(
                        inMemoryGrowthBytes, Config.GetMaxLimitDecreaseStepBytes(),
                        &InMemoryGrowthScan);
            const bool retry = reclaimed || InMemoryGrowthScan.HasMore();
            StalledInMemoryGrowth = retry ? std::pair<ui64, bool>{} : inMemoryGrowth;
            if (retry) {
                ScheduleLimitMaintenance();
            }
        } else if (!inMemoryGrowthBytes) {
            StalledInMemoryGrowth = {};
        } else if (inMemoryGrowth != StalledInMemoryGrowth) {
            ScheduleLimitMaintenance();
        }
        if (Walks.HasActiveWalks()) {
            Walks.FinishReady();
        }
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SAUSAGE_CACHE;
    }
};

} // namespace

IActor* CreateSharedPageCache(
    const TSharedCacheConfig& config,
    const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
    ui64 expectedPageSize)
{
    return new TSharedPageCache(
        config, GetServiceCounters(counters, "tablets")->GetSubgroup("type", "S_CACHE"),
        expectedPageSize ? expectedPageSize : TCache::ExpectedPageSize);
}

} // namespace NKikimr::NSharedCache

template <>
inline void Out<TVector<ui32>>(IOutputStream& o, const TVector<ui32>& vec) {
    o << "[ ";
    for (const auto& x : vec) {
        o << x << ' ';
    }
    o << "]";
}

template <>
inline void Out<TDeque<ui32>>(IOutputStream& o, const TDeque<ui32>& vec) {
    o << "[ ";
    for (const auto& x : vec) {
        o << x << ' ';
    }
    o << "]";
}

template <>
inline void Out<THashSet<ui32>>(IOutputStream& o, const THashSet<ui32>& vec) {
    o << "[ ";
    for (const auto& x : vec) {
        o << x << ' ';
    }
    o << "]";
}

template <>
inline void Out<TVector<NKikimr::NSharedCache::TEvResult::TLoaded>>(
    IOutputStream& o,
    const TVector<NKikimr::NSharedCache::TEvResult::TLoaded>& vec)
{
    o << "[ ";
    for (const auto& x : vec) {
        o << x.Offset << ' ';
    }
    o << "]";
}

template <>
inline void Out<TVector<NKikimr::NPageCollection::TPageData>>(
    IOutputStream& o,
    const TVector<NKikimr::NPageCollection::TPageData>& vec)
{
    o << "[ ";
    for (const auto& x : vec) {
        o << x.Location << ' ';
    }
    o << "]";
}
