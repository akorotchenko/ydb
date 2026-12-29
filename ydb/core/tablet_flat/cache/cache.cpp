#include "cache.h"
#include <ydb/core/tablet_flat/shared_cache_events_lf.h>
#include "cache_traits.h"

#include <ydb/core/base/appdata_fwd.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actorsystem.h>

#include <util/generic/cast.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>
#include <util/system/spinlock.h>

#include <algorithm>
#include <type_traits>
#include <thread>
#include <utility>

namespace NKikimr::NSharedCache {
namespace {

// usage + bytes exceeds limit
inline bool ExceedsLimit(ui64 usage, ui64 limit, ui64 bytes) noexcept {
    return usage + bytes > limit;
}

} // anonymous namespace

class TCompactedPageWaiter final : public TPageFetchWaiter {
public:
    void Complete(
        TSpaceOperation* spaceOp,
        TPageCacheItem item,
        EPageFetchCompletion completion) noexcept override
    {
        Y_ABORT_UNLESS(completion == EPageFetchCompletion::Ready);
        Y_DEBUG_ABORT_UNLESS(spaceOp);
        auto cacheOp = TCache::Get().BindOperation(*spaceOp);
        // Acquire before the fetch releases its owner, so admission cannot race eviction.
        Y_ABORT_UNLESS(cacheOp.AcquirePage(item, Page));
    }

    TCachePageRef Page;
};

bool TProdTraits::InstallCache(void* cache) noexcept {
    if (!HasAppData()) {
        return false;
    }
    auto& owner = AppData()->SharedCache;
    auto* core = static_cast<TCache*>(cache);
    if (owner && owner.Get() != core) {
        return false;
    }
    owner = core;
    return true;
}

TCacheAccounting GetCacheAccounting() noexcept {
    TCache* cache = nullptr;
    if (auto* data = NActors::TAppDataCleanupScope::GetAppData()) {
        auto* appData = static_cast<TAppData*>(data);
        Y_ABORT_UNLESS(CheckAppData(appData));
        cache = appData->SharedCache.Get();
    } else {
        cache = TCache::TryGet();
    }
    Y_ABORT_UNLESS(cache, "Discarding a pending charge requires its owning cache");
    return cache->Accounting();
}

TProdTraits::TLocalNotifications* TProdTraits::GetLocalNotifications(
        NActors::TActorSystem* actorSystem,
        const TActorId& actor) noexcept
{
    auto* sink = LocalNotifications;
    return sink
            && sink->Activation == NActors::TlsActivationContext
            && sink->ActorSystem == actorSystem
            && sink->Actor == actor
        ? sink
        : nullptr;
}

void TProdTraits::NotifyInMemoryPageEviction(
    TCollection& owner,
    ui64 generation,
    NTable::NPage::TPageLocation location) const noexcept
{
    if (auto* sink = GetLocalNotifications(NotificationActorSystem, NotificationActor)) {
        sink->Queue(owner, generation, location);
        return;
    }
    if (NotificationActorSystem && NotificationActor) {
        NotificationActorSystem->Send(
            NotificationActor,
            new TEvInMemoryPageEvicted(
                owner.Id(), owner.CacheItem, generation, std::move(location)),
            0, 0);
    }
}

void TProdTraits::NotifyCollectionReleased(
    const TLogoBlobID& collectionId,
    TCollectionCacheItem cacheItem) const noexcept
{
    if (NotificationActorSystem && NotificationActor) {
        NotificationActorSystem->Send(
            NotificationActor, new TEvCollectionReleased(collectionId, cacheItem), 0, 0);
    }
}

void TProdTraits::NotifyCollectionReady(
    const TLogoBlobID& collectionId,
    TCollectionCacheItem cacheItem) const noexcept
{
    if (NotificationActorSystem && NotificationActor) {
        NotificationActorSystem->Send(
            NotificationActor, new TEvCollectionReady(collectionId, cacheItem), 0, 0);
    }
}

void TProdTraits::NotifyResourcesAvailable() const noexcept {
    if (NotificationActorSystem && NotificationActor) {
        NotificationActorSystem->Send(NotificationActor, new TEvResourcesAvailable, 0, 0);
    }
}

#define CACHE_TEMPLATE template <class TTraits>
#define TCache TCacheImpl<TTraits>
#define TCacheItemRef TCacheItemRefImpl<TTraits>
#define TCacheCollectionRef TCacheCollectionRefImpl<TTraits>
#define TOperationItemRef TOperationItemRef<TTraits>

CACHE_TEMPLATE
TCache::TCacheImpl(THolder<TCacheSpace> space, ui64 hardLimit, TTraits traits)
    : TTraits(std::move(traits))
    , Space_(std::move(space))
    , Table_(*this)
    , Memory_(
          Space_->CurrentConfiguration().StaticBytes,
          hardLimit,
          Space_->ReservedConfiguration().Limit)
    , Items_(*this)
    , Collections_(*this)
    , Eviction_(*this)
    , Capacity_(*this)
    , Fetches_(*this)
    , HotResize_(
          {
              .Context = this,
              .Function =
                  [](void* context) noexcept {
                      static_cast<TCache*>(context)->NotifyResourcesAvailable();
                  },
          })
{
    Space_->HazardDrainNotify_ = {
        .Context = this,
        .Function =
            [](void* context) noexcept {
                static_cast<TCache*>(context)->NotifyResourcesAvailable();
            },
    };
    RefreshSoftLimit();
}

CACHE_TEMPLATE
TIntrusivePtr<TCache> TCache::Create(THolder<TCacheSpace> space, ui64 hardLimit, TTraits traits) {
    if (!space || hardLimit == 0 || hardLimit > space->ReservedConfiguration().Limit) {
        return {};
    }
    for (const auto& tier : space->CurrentConfiguration().Tiers) {
        if (!THotRingLayout{ tier.HotSlots }.IsValid() || tier.ColdSlots == 0) {
            return {};
        }
    }
    Y_DEBUG_ABORT_UNLESS(
        Policy_.CurrentLimitGap >= 0.0
        && Policy_.CurrentLimitGap < 1.0
        && Policy_.ColdMin >= 0.0
        && Policy_.ColdMin < Policy_.Grow
        && Policy_.Grow <= 1.0
        && Policy_.ResizeStep > 0.0
        && Policy_.ResizeStep <= 1.0
        && Policy_.MinHotSlots > 0
        && Policy_.MinResizeStep > 0
        && Policy_.MinHotSlots <= space->CurrentConfiguration().HotSlotCount()
        && CacheHotLayoutIsValid(Policy_.MinHotSlots));
    TIntrusivePtr<TCache> cache(new TCache(std::move(space), hardLimit, std::move(traits)));
    if (!TTraits::InstallCache(cache.Get())) {
        return {};
    }
    return cache;
}

CACHE_TEMPLATE
TCache::~TCacheImpl()
{
    // The actor system may already be destroyed when terminal sweeping releases payloads
    Memory_.DisarmResourceWait();
    const TSpaceView& space = Space_->SpaceView(Space_->CurrentSpaceState());
    // Release every page payload and pending fetch before destroying collection metadata.
    for (ui64 index = 2; index < space.HandleCount; ++index) {
        THandle& handle = space.Handles[index];
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
        if (!state.IsPageKind()) {
            continue;
        }
        if (state.IsReplacing() || state.IsReplaced()) {
            DeleteReplacedPage(handle);
        } else if (state.IsPending() || state.IsCompleting()) {
            // The actor system may already be gone; final cleanup cannot deliver completions.
            if (TPageFetchState* fetch = handle.Payload.PendingPage.Fetch) {
                fetch->AbandonWaiters();
                Fetches_.DeletePendingFetch(handle, *fetch);
            }
        } else if (state.IsReady() || state.IsTombstone()) {
            Items_.DeletePayload(handle, state.Kind(), state.State());
        }
    }
    for (ui64 index = 2; index < space.HandleCount; ++index) {
        THandle& handle = space.Handles[index];
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
        if (state.IsCollectionKind() && (state.IsReady() || state.IsTombstone())) {
            Items_.DeletePayload(handle, state.Kind(), state.State());
        }
    }
}

CACHE_TEMPLATE
bool TCache::MatchesCandidateMetadata(
    const TSpaceOperation& spaceOp,
    TCacheItem candidate,
    TCacheItem existing) const noexcept
{
    const THandle& candidateHandle = spaceOp.Handles()[candidate.Index()];
    const THandle& existingHandle = spaceOp.Handles()[existing.Index()];
    const THandleState candidateState =
        THandleState::FromRaw(candidateHandle.State.load(std::memory_order_relaxed));
    const THandleState existingState =
        THandleState::FromRaw(existingHandle.State.load(std::memory_order_relaxed));
    Y_DEBUG_ABORT_UNLESS(candidate.Matches(candidateState));
    Y_DEBUG_ABORT_UNLESS(existing.Matches(existingState));
    Y_DEBUG_ABORT_UNLESS(candidateState.Kind() == existingState.Kind());

    if (!candidateState.IsPageKind()) {
        return true;
    }
    const ui64 candidateSize = candidateHandle.Payload.LoadPageSize();
    const ui64 existingSize = existingHandle.Payload.LoadPageSize();
    return (
        candidateSize == existingSize
        && candidateHandle.Metadata.Type == existingHandle.Metadata.Type
        && candidateHandle.Metadata.Crc32 == existingHandle.Metadata.Crc32);
}

CACHE_TEMPLATE
ui32 TCache::AdvanceColdMembership(THandle& handle) noexcept {
    ui32 expected = handle.ColdVersion.load(std::memory_order_relaxed);
    for (;;) {
        const ui32 desired = AdvanceColdVersion(expected & MaxItemVersion);
        if (handle.ColdVersion.compare_exchange_weak(
                expected, desired, std::memory_order_release, std::memory_order_relaxed))
        {
            return desired;
        }
    }
}

CACHE_TEMPLATE
TPageCacheItem TCache::AllocatePage(
    TCollectionCacheItem collection,
    ui64 offset,
    ui64 size,
    NTable::NPage::EPage type,
    ui32 crc32,
    EStickyState sticky) noexcept
{
    Y_DEBUG_ABORT_UNLESS(type != NTable::NPage::EPage::Undef);
    Y_DEBUG_ABORT_UNLESS(sticky == EStickyState::None || sticky == EStickyState::Sticky);
    const ui64 bytes = TCacheItems<TTraits>::AccountedPageBytes(size);
    auto cacheOp = BeginOperation();
    const TCacheItem cacheItem = cacheOp.TryAllocateReservedItem(bytes, 1);
    if (!cacheItem.IsNull()) {
        TCollection* owner = cacheOp.Collections().PageCollection(collection);
        const ECacheMode admissionMode =
            owner ? owner->CacheMode_.load(std::memory_order_acquire) : ECacheMode::Regular;
        const EStickyState pageSticky =
            admissionMode == ECacheMode::TryKeepInMemory ? EStickyState::None : sticky;
        const auto hashHigh16 = static_cast<ui16>(HashPageKey(collection, offset) >> 16);
        cacheOp.InitializePage(
            cacheItem, collection, offset, hashHigh16, size, type, crc32, pageSticky);
    }
    return TPageCacheItem::FromValidated(cacheItem);
}

CACHE_TEMPLATE
bool TCache::SetCollectionPagesCacheMode(
    TCollectionCacheItem collection,
    ECacheMode mode) noexcept
{
    auto cacheOp = BeginOperation();
    TOperationItemRef collectionRef(cacheOp, cacheOp.TryAcquireStructural(collection.CacheItem()));
    if (!collectionRef) {
        return false;
    }
    THandle& handle = cacheOp.Handles()[collection.Index()];
    const THandleState state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (!collection.Matches(state) || !handle.Payload.Collection.Value) {
        return false;
    }
    return cacheOp.Collections().SetPagesCacheMode(*handle.Payload.Collection.Value, mode);
}

CACHE_TEMPLATE
bool TCache::SetCollectionSkipBTreeIndexV1Shadow(
    TCollectionCacheItem collection,
    bool skip) noexcept
{
    auto cacheOp = BeginOperation();
    TOperationItemRef ref(cacheOp, cacheOp.TryAcquireStructural(collection.CacheItem()));
    if (!ref) {
        return false;
    }
    TCollection* owner = cacheOp.Collections().PageCollection(collection);
    if (!owner) {
        return false;
    }
    Collections_.SetSkipBTreeIndexV1Shadow(*owner, skip);
    return true;
}

CACHE_TEMPLATE
bool TCache::CanAllocateHandles(TArrayRef<const TCacheHandleRequirement> requirements) noexcept {
    auto cacheOp = BeginOperation();
    ui64 missing = 0;
    THashMap<TLogoBlobID, THashSet<ui64>> seen;
    for (const auto& requirement : requirements) {
        NDetail::TFoundItem found;
        TCollectionCacheItem collection;
        if (cacheOp.FindCollection(requirement.CollectionId, found) != ECacheResultStatus::Miss) {
            if (!found.State.IsReady()) {
                return false;
            }
            collection = TCollectionCacheItem::FromValidated(found.Item);
        }
        auto [it, first] = seen.try_emplace(requirement.CollectionId);
        missing += first && !collection;
        for (const auto& location : requirement.Pages) {
            const ui64 offset = static_cast<ui64>(location.Offset);
            if (!it->second.insert(offset).second) {
                continue;
            }
            NDetail::TFoundItem present;
            missing += !collection
                || cacheOp.FindPage(collection, offset, present) == ECacheResultStatus::Miss;
        }
    }
    return missing <= cacheOp.SpaceOperation().AvailableHandleCount();
}

CACHE_TEMPLATE
bool TCache::WorkingSetExceedsCapacity(
    TArrayRef<const TCollectionCacheItem> retainedCollections,
    TArrayRef<const TCacheHandleRequirement> requirements,
    TCacheWorkingSetStats& stats) noexcept
{
    auto cacheOp = BeginOperation();
    const ui64 handleLimit = TargetHandleCount() - 2;
    const ui64 byteLimit = CurrentLimit();
    stats = { .HandleLimit = handleLimit, .ByteLimit = byteLimit };
    THashSet<ui64> collections;
    for (const auto collection : retainedCollections) {
        if (!cacheOp.Contains(collection.CacheItem())) {
            continue;
        }
        const auto state = THandleState::FromRaw(
            cacheOp.Handles()[collection.Index()].State.load(std::memory_order_acquire));
        if (collection.Matches(state)
            && state.IsCollectionKind()
            && !state.IsFree()
            && state.Refs() > 0)
        {
            collections.insert(collection.Raw());
        }
    }
    stats.RetainedCollections = collections.size();
    stats.CollectionHandles = collections.size();
    ui64 handles = collections.size();
    ui64 bytes = 0;
    bool exceeds = handles > handleLimit;
    THashMap<TLogoBlobID, THashSet<ui64>> pages;
    for (const auto& requirement : requirements) {
        auto [it, first] = pages.try_emplace(requirement.CollectionId);
        if (first) {
            NDetail::TFoundItem current;
            if (cacheOp.FindCollection(requirement.CollectionId, current)
                    == ECacheResultStatus::Miss
                || !collections.contains(current.Item.Raw()))
            {
                ++stats.CollectionHandles;
                exceeds |= ++handles > handleLimit;
            }
        }
        for (const auto& location : requirement.Pages) {
            if (!it->second.insert(static_cast<ui64>(location.Offset)).second) {
                continue;
            }
            ++stats.PageHandles;
            exceeds |= ++handles > handleLimit;
            const ui64 charge = TCacheItems<TTraits>::AccountedPageBytes(location.Size);
            stats.PageBytes += charge;
            if (charge > byteLimit - bytes) {
                exceeds = true;
            } else {
                bytes += charge;
            }
        }
    }
    stats.LimitsUnchanged = handleLimit == TargetHandleCount() - 2 && byteLimit == CurrentLimit();
    return exceeds && stats.LimitsUnchanged;
}

CACHE_TEMPLATE
THolder<TCollection> TCache::PrepareCollection(
    TIntrusiveConstPtr<NPageCollection::IPageCollection> collection,
    ECacheMode mode)
{
    Y_ENSURE(collection);
    const ui64 metadataBytes = TCacheAccounting::MetadataFootprint(*collection);
    return THolder<TCollection>(new TCollection(std::move(collection), mode, metadataBytes));
}

CACHE_TEMPLATE
bool TCache::MakeReady(
    TCollectionCacheItem collection,
    THolder<TCollection>&& value,
    TCacheCollectionRef& ready) noexcept
{
    auto cacheOp = BeginOperation();
    TOperationItemRef publisher(cacheOp, cacheOp.TryAcquireStructural(collection.CacheItem()));
    Y_DEBUG_ABORT_UNLESS(publisher);
    if (!cacheOp.MakeReady(&Collections_.Registry(), collection.CacheItem(), std::move(value))) {
        return false;
    }
    ready = cacheOp.BuildCollectionRef(publisher.Take());
    return true;
}

CACHE_TEMPLATE
bool TCache::TryDetachReleasedCollection(const TCacheCollectionRef& collection) noexcept {
    if (!collection) {
        return false;
    }
    auto cacheOp = BeginOperation();
    return cacheOp.Collections().DetachReleased(
        Collections_.Registry(), collection.CacheItem().CacheItem());
}

CACHE_TEMPLATE
bool TCache::MakeReady(
    TSpaceOperation& spaceOp,
    TCollectionRegistry* registry,
    TCacheItem cacheItem,
    THolder<TCollection>&& value) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    Y_DEBUG_ABORT_UNLESS(value);
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Index() >= 2 && cacheItem.Index() < spaceOp.AccessibleHandleCount());
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const THandleState state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    Y_DEBUG_ABORT_UNLESS(cacheItem.Matches(state) && state.IsCollectionKind() && state.IsBegin());
    Y_DEBUG_ABORT_UNLESS(
        LoadCacheKey(handle, EItemKind::Collection) == TCacheKey::Collection(value->Id()));
    Y_DEBUG_ABORT_UNLESS(value->AccountedBytes() == 0);

    const TLogoBlobID id = value->Id();
    Accounting().AddCollection(value->MetadataBytes_);
    handle.Payload.Collection.Value = value.Get();
    value->CacheItem = TCollectionCacheItem::FromValidated(cacheItem);
    if (registry) {
        Y_ABORT_UNLESS(cacheOp.Collections().Link(*registry, cacheItem));
    } else {
        Y_DEBUG_ABORT_UNLESS(
            handle.NextInOwner.load(std::memory_order_relaxed) == 0
            && !handle.Payload.Collection.Value->Registry_.load(std::memory_order_relaxed));
    }
    cacheOp.MakeReadyState(cacheItem);
    Y_UNUSED(value.Release());
    // Pair with ArmResourceWait before the loader's first lookup. Either that lookup sees
    // this publication or the acquire RMW here observes the preceding hint enablement
    const bool wake = ClaimResourceWake();
    if (std::is_same_v<TTraits, TTestTraits> || CollectionReadyHints_.load(std::memory_order_relaxed)) {
        TTraits::NotifyCollectionReady(id, TCollectionCacheItem::FromValidated(cacheItem));
    }
    if (wake) {
        TTraits::NotifyResourcesAvailable();
    }
    return true;
}

CACHE_TEMPLATE
void TCache::MakeReadyState(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    EHandleState readyState,
    TCollection* pageOwner,
    TInMemoryReservation* inMemoryReservation,
    TCachePendingBuffers* pendingBuffers) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[item.Index()];
    ui64 raw = handle.State.load(std::memory_order_relaxed);
    const auto initial = THandleState::FromRaw(raw);
    Y_DEBUG_ABORT_UNLESS(item.Matches(initial) && (initial.IsPending() || initial.IsCompleting()));
    const ui64 bytes = TCacheItems<TTraits>::PayloadBytes(handle, initial.Kind());
    const bool page = initial.IsPageKind();
    TInMemoryReservation localInMemory;
    TInMemoryReservation& inMemory = inMemoryReservation ? *inMemoryReservation : localInMemory;
    bool resident = false;
    bool retained = false;
    bool retentionGuaranteed = false;
    EHandleState accounted = EHandleState::Cold;
    // Count the installed payload before budget checks so its prepaid bytes are not treated as extra storage
    Memory_.AddResident(bytes);
    if (pendingBuffers) {
        pendingBuffers->Publish(Accounting());
    }
    for (;;) {
        const auto before = THandleState::FromRaw(raw);
        Y_DEBUG_ABORT_UNLESS(item.Matches(before) && (before.IsPending() || before.IsCompleting()));
        const bool sticky = before.IsStickyField();
        const auto mode = pageOwner ? pageOwner->GetCacheMode() : ECacheMode::Regular;
        const bool wantsInMemory = page
            && pageOwner
            && mode == ECacheMode::TryKeepInMemory
            && pageOwner->IsInMemoryEligiblePage(handle.Metadata.Type);
        if (!sticky && wantsInMemory && !inMemory) {
            inMemory = Memory_.TryReserveInMemory(bytes, Eviction_.InMemoryLimit());
        }
        const bool useInMemory = !sticky
            && wantsInMemory
            && inMemory
            && !Memory_.InMemoryOverLimit(Eviction_.InMemoryLimit());
        const ECacheTier tier = useInMemory ? ECacheTier::InMemory : ECacheTier::Regular;
        bool hot = readyState != EHandleState::Cold && readyState != EHandleState::InMemoryCold;
        if (wantsInMemory && !useInMemory && !sticky) {
            hot = false;
        }
        const bool guaranteed =
            sticky || !page || !pageOwner || mode == ECacheMode::Sticky;
        if (retained && retentionGuaranteed && !guaranteed) {
            // Withdrawing Sticky protection requires ordinary admission before publishing Hot
            Memory_.ReleaseRetainedBytes(bytes);
            retained = false;
        }
        if ((sticky || hot) && !retained) {
            if (guaranteed) {
                Memory_.AddRetainedBytes(bytes);
                retained = true;
            } else {
                retained = Memory_.TryAddRetainedBytes(bytes, RetentionLimit());
            }
            retentionGuaranteed = guaranteed;
            if (!retained) {
                hot = false;
            }
        }
        if (!sticky && !hot && retained) {
            Memory_.ReleaseRetainedBytes(bytes);
            retained = false;
        }
        const EHandleState destination = sticky
            ? EHandleState::Sticky
            : (hot ? THandleState::HotState(tier) : THandleState::ColdState(tier));
        if (!resident) {
            auto& usage = Memory_.Residency.ResidentCategory(destination);
            usage.AddBytes(static_cast<i64>(bytes));
            usage.AddPage(initial.Kind());
            if (pageOwner) {
                Collections_.AccountReadyPageAdmission(
                    *pageOwner, handle.Metadata.Type, static_cast<i64>(bytes));
            }
            Memory_.CompleteReservedBytes(bytes);
            accounted = destination;
            resident = true;
            InvokeHook(ECacheHookPoint::BeforeReadyStatePublication, item);
        } else if (accounted != destination) {
            auto& source = Memory_.Residency.ResidentCategory(accounted);
            auto& target = Memory_.Residency.ResidentCategory(destination);
            source.TransferBytesTo(target, bytes);
            source.TransferPageTo(target, initial.Kind());
            accounted = destination;
        }
        const auto after = before.WithState(destination).WithFrequency(0);
        if (!handle.State.compare_exchange_weak(
                raw, after.Raw(), std::memory_order_release, std::memory_order_relaxed))
        {
            continue;
        }
        if (useInMemory) {
            inMemory.Commit();
            Capacity_.RequestTierRebalance();
        } else {
            inMemory.Reset();
        }
        if (after.IsHot()) {
            if (initial.IsCompleting()) {
                cacheOp.Eviction().RoutePublishedHot(item, after.Tier(), EHotLevel::L1);
            } else {
                cacheOp.Eviction().RouteHot(after.Tier(), EHotLevel::L1, item);
            }
        }
        return;
    }
}

CACHE_TEMPLATE
TCollectionCacheItem TCache::AllocateCollection(const TLogoBlobID& id) noexcept {
    auto cacheOp = BeginOperation();
    const TCacheItem cacheItem = cacheOp.TryAllocateReservedItem(0);
    if (!cacheItem.IsNull()) {
        cacheOp.Items().InitializeCollection(
            cacheItem, id, static_cast<ui16>(HashCollectionKey(id) >> 16));
    }
    return TCollectionCacheItem::FromValidated(cacheItem);
}

CACHE_TEMPLATE
bool TCache::IsPageSticky(TPageCacheItem page) const noexcept {
    // The caller's owner protects the handle and its retained replacement chain
    TCacheItem item = page.CacheItem();
    for (;;) {
        const THandle& handle = Space_->OwnedHandle(item);
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!item.Matches(state) || !state.IsPageKind()) {
            return false;
        }
        if (state.IsReplacing() || state.IsReplaced()) {
            const TCacheItem next =
                TCacheItem::FromRaw(handle.Next.load(std::memory_order_acquire));
            if (!next.IsFrozen()) {
                InvokeHook(ECacheHookPoint::BeforePageReplacementRetry, item);
                SpinLockPause();
                continue;
            }
            if (next.WithoutFrozen().IsNull()) {
                return false;
            }
            // The held predecessor ref keeps its replacement chain alive.
            item = next.WithoutFrozen();
            continue;
        }
        return state.IsSticky();
    }
}

CACHE_TEMPLATE
TCacheItemRef TCache::AcquirePageItem(TSpaceOperation& spaceOp, TPageCacheItem page) noexcept {
    TCacheItem cacheItem = page.CacheItem();
    auto cacheOp = BindOperation(spaceOp);
    for (;;) {
        if (!spaceOp.Contains(cacheItem)) {
            return {};
        }

        THandle& handle = spaceOp.Handles()[cacheItem.Index()];
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!cacheItem.Matches(state) || !state.IsPageKind()) {
            return {};
        }
        if (state.IsReplacing() || state.IsReplaced()) {
            const TCacheItem replacement =
                TCacheItem::FromRaw(handle.Next.load(std::memory_order_acquire));
            if (!replacement.IsFrozen()) {
                InvokeHook(ECacheHookPoint::BeforePageReplacementRetry, cacheItem);
                SpinLockPause();
                continue;
            }
            if (replacement.WithoutFrozen().IsNull()) {
                return {};
            }
            cacheItem = replacement.WithoutFrozen();
            continue;
        }
        if (!state.IsReady() && !state.IsTombstone()) {
            return {};
        }

        // The completion finalizer or replacement hold keeps this generation alive until the new ref is acquired.
        TOperationItemRef ref(
            spaceOp,
            state.IsTombstone() ? cacheOp.Items().TryAcquireRetiredItemRef(cacheItem)
                                : cacheOp.TryAcquireStructural(cacheItem));
        if (!ref) {
            continue;
        }
        // Failed fetch tombstones own an empty buffer; a Ready completion owns actual data
        if (!handle.Payload.Page.data()) {
            return {};
        }
        return ref.Take();
    }
}

CACHE_TEMPLATE
ECacheCollectionLookupStatus TCache::FindCollection(
    TCollectionRegistry& registry,
    const TLogoBlobID& id,
    TCacheCollectionRef& collection) noexcept
{
    collection.Drop();
    auto cacheOp = BeginOperation();
    for (;;) {
        NDetail::TFoundItem found;
        if (cacheOp.FindCollection(id, found) == ECacheResultStatus::Miss) {
            return ECacheCollectionLookupStatus::Miss;
        }
        InvokeHook(ECacheHookPoint::BeforeCollectionRefAcquired, found.Item);
        TOperationItemRef ref(cacheOp);
        switch (cacheOp.TryAcquire(found, false, ref.Get())) {
            case EAcquireStatus::Stale:
                continue;
            case EAcquireStatus::Pending:
                return ECacheCollectionLookupStatus::Pending;
            case EAcquireStatus::Ready:
                if (!cacheOp.AttachCollection(registry, ref.Get())) {
                    const auto state = THandleState::FromRaw(
                        cacheOp.SpaceOperation().Handles()[found.Item.Index()].State.load(
                            std::memory_order_acquire));
                    if (found.Item.Matches(state)
                        && state.IsCollectionKind()
                        && state.IsReady()
                        && state.IsTransitionField())
                    {
                        return ECacheCollectionLookupStatus::Pending;
                    }
                    continue;
                }
                collection = cacheOp.BuildCollectionRef(ref.Take());
                return ECacheCollectionLookupStatus::Hit;
        }
        Y_UNREACHABLE();
    }
}

CACHE_TEMPLATE
bool TCache::AttachCollection(
    TSpaceOperation& spaceOp,
    TCollectionRegistry& registry,
    const TCacheItemRef& ref) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    const TCacheItem item = ref.CacheItem();
    THandle& handle = spaceOp.Handles()[item.Index()];
    TCollectionRegistry* owner =
        handle.Payload.Collection.Value->Registry_.load(std::memory_order_acquire);
    if (owner
        && owner != &registry
        && !cacheOp.Collections().MoveRegistry(*owner, registry, item))
    {
        return false;
    }
    return cacheOp.Collections().Attach(registry, item);
}

CACHE_TEMPLATE
bool TCache::PrepareCandidate(TSpaceOperation& spaceOp, TPageInsertCandidate& candidate) {
    auto cacheOp = BindOperation(spaceOp);
    const TCollectionCacheItem collection =
        TCollectionCacheItem::FromValidated(TCacheItem::FromRaw(candidate.Key.Word(0)));
    if (candidate.Admission == EPageAdmission::Demand) {
        // The caller pins the collection, but it may already be detached
        if (!spaceOp.Contains(collection.CacheItem())) {
            return false;
        }
        const auto state = THandleState::FromRaw(
            spaceOp.Handles()[collection.Index()].State.load(std::memory_order_acquire));
        if (!collection.Matches(state) || !state.IsSticky() || !state.IsStickyField()) {
            return false;
        }
    }
    if (candidate.ResolveLocation) {
        const auto location = (*candidate.ResolveLocation)();
        Y_DEBUG_ABORT_UNLESS(
            location && static_cast<ui64>(location.Offset) == candidate.Key.Word(1));
        candidate.Size = location.Size;
        candidate.Type = location.Type;
        candidate.Crc32 = location.Crc32;
    }
    const ui64 reservedBytes = TCacheItems<TTraits>::AccountedPageBytes(candidate.Size);
    bool reserved = true;
    TCacheItem cacheItem;
    if (candidate.Admission == EPageAdmission::Written
        || candidate.Admission == EPageAdmission::ReadAhead)
    {
        Memory_.AccountPageReservation(reservedBytes, 1);
        cacheItem = cacheOp.Allocate();
        if (cacheItem.IsNull()) {
            ReleaseReservation(reservedBytes, 1);
        }
    } else if (candidate.Admission == EPageAdmission::Preload) {
        if (!cacheOp.TryReservePreload(reservedBytes, 1)) {
            return false;
        }
        cacheItem = cacheOp.Items().AllocateForPreload();
        if (cacheItem.IsNull()) {
            ReleaseReservation(reservedBytes, 1);
        }
    } else if (candidate.WaitForMemory) {
        // The actor reserves demand fetches together to avoid partial reservations
        reserved =
            candidate.Admission != EPageAdmission::Demand && cacheOp.TryReserve(reservedBytes, 1);
        cacheItem = candidate.SpareHandle
            ? std::exchange(*candidate.SpareHandle, TCacheItem{})
            : cacheOp.Allocate();
        if (cacheItem.IsNull() && reserved) {
            ReleaseReservation(reservedBytes, 1);
        }
    } else {
        cacheItem = cacheOp.TryAllocateReservedItem(reservedBytes, 1);
    }
    if (cacheItem.IsNull()) {
        return false;
    }
    TCollection* owner = cacheOp.Collections().PageCollection(collection);
    const ECacheMode admissionMode =
        owner ? owner->CacheMode_.load(std::memory_order_acquire) : ECacheMode::Regular;
    const bool stickyCollection = (candidate.WaitForMemory || candidate.CollectionOwnerHeld)
        && admissionMode == ECacheMode::Sticky;
    const EStickyState sticky = stickyCollection       ? EStickyState::Sticky
        : admissionMode == ECacheMode::TryKeepInMemory ? EStickyState::None
                                                       : candidate.Sticky;
    const bool lazyFetch = candidate.ResolveLocation && admissionMode == ECacheMode::Regular
        && !candidate.InMemoryReservation;
    cacheOp.InitializePage(
        cacheItem, collection, candidate.Key.Word(1), static_cast<ui16>(candidate.Hash >> 16),
        candidate.Size, candidate.Type, candidate.Crc32, sticky, reserved,
        candidate.CollectionOwnerHeld, candidate.CollectionOwnerHeld ? owner : nullptr, lazyFetch,
        candidate.ResolveLocation != nullptr);
    THandle& initialized = spaceOp.Handles()[cacheItem.Index()];
    const bool wantsInMemory =
        !THandleState::FromRaw(initialized.State.load(std::memory_order_relaxed)).IsStickyField()
        && owner
        && owner->GetCacheMode() == ECacheMode::TryKeepInMemory
        && owner->IsInMemoryEligiblePage(candidate.Type);
    if (wantsInMemory && !candidate.InMemoryReservation) {
        candidate.InMemoryReservation = candidate.Admission == EPageAdmission::Preload
            ? Memory_.TryReserveInMemory(reservedBytes, Eviction_.InMemoryLimit())
            : cacheOp.Eviction().ReserveInMemoryForDemand(reservedBytes);
        if (!candidate.InMemoryReservation && candidate.Admission == EPageAdmission::Preload) {
            cacheOp.Items().DiscardCandidate(
                cacheItem, EItemKind::Page, reserved ? reservedBytes : 0);
            return false;
        }
    }
    if (candidate.InMemoryReservation) {
        Fetches_.EnsureState(initialized, cacheItem)->InMemoryReservation_ =
            std::move(candidate.InMemoryReservation);
    }
    candidate.CacheItem = cacheItem;
    return true;
}

CACHE_TEMPLATE
bool TCache::PrepareCandidate(
    TSpaceOperation& spaceOp,
    TCollectionInsertCandidate& candidate) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    Y_DEBUG_ABORT_UNLESS(candidate.Bytes == 0);
    const TCacheItem cacheItem = cacheOp.TryAllocateReservedItem(candidate.Bytes);
    if (cacheItem.IsNull()) {
        return false;
    }
    cacheOp.Items().InitializeCollection(
        cacheItem, TLogoBlobID(candidate.Key.Word(0), candidate.Key.Word(1), candidate.Key.Word(2)),
        static_cast<ui16>(candidate.Hash >> 16));
    candidate.CacheItem = cacheItem;
    return true;
}

CACHE_TEMPLATE
bool TCache::PrepareCandidate(TSpaceOperation& spaceOp, TCollectionValueCandidate& candidate) {
    if (!candidate.Value) {
        candidate.Value = PrepareCollection(candidate.PageCollection, ECacheMode::Regular);
    }
    return PrepareCandidate(spaceOp, static_cast<TCollectionInsertCandidate&>(candidate));
}

CACHE_TEMPLATE
ECacheResultStatus TCache::FindOrInsert(
    TCollectionCacheItem collection,
    const NTable::NPage::TPageLocation& page,
    EStickyState sticky,
    TPageCacheItem& inserted,
    TCachePageRefImpl<TTraits>& hit) noexcept
{
    Y_DEBUG_ABORT_UNLESS(page && page.Type != NTable::NPage::EPage::Undef);
    Y_DEBUG_ABORT_UNLESS(sticky == EStickyState::None || sticky == EStickyState::Sticky);
    inserted = {};
    hit.Drop();
    auto cacheOp = BeginOperation();
    TPageInsertCandidate candidate(collection, page, sticky);
    TOperationItemRef ref(cacheOp);
    const ECacheResultStatus status = cacheOp.FindOrInsert(candidate, ref.Get());
    switch (status) {
        case ECacheResultStatus::Miss:
        case ECacheResultStatus::NoResource:
        case ECacheResultStatus::Pending:
            return status;
        case ECacheResultStatus::Inserted:
            inserted = TPageCacheItem::FromValidated(ref.CacheItem());
            return status;
        case ECacheResultStatus::Hit:
            hit = cacheOp.BuildPageRef(ref.Take());
            return status;
    }
    Y_UNREACHABLE();
}

CACHE_TEMPLATE
ECacheResultStatus TCache::FindOrInsertPage(
        TSpaceOperation& spaceOp,
        TPageInsertCandidate& candidate,
        TIntrusivePtr<TPageFetchWaiter> waiter,
        TCachePageRefImpl<TTraits>& hit,
        TPageFetchImpl<TTraits>& fetch,
        TCacheItemRefImpl<TTraits>* pending)
{
    auto cacheOp = BindOperation(spaceOp);
    hit.Drop();
    fetch = {};
    if (pending) {
        pending->Drop(spaceOp);
    }
    TOperationItemRef ref(spaceOp);
    const ECacheResultStatus status = cacheOp.FindOrInsert(candidate, ref.Get());
    switch (status) {
        case ECacheResultStatus::Miss:
        case ECacheResultStatus::NoResource:
            return status;
        case ECacheResultStatus::Inserted:
        case ECacheResultStatus::Pending: {
            const TCacheItem cacheItem = ref.CacheItem();
            THandle& handle = spaceOp.Handles()[cacheItem.Index()];
            const THandleState state =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            Y_DEBUG_ABORT_UNLESS(
                cacheItem.Matches(state)
                && state.IsPageKind()
                && state.IsPending());
            if (status == ECacheResultStatus::Pending) {
                TCollection* collection = cacheOp.Collections().PageCollection(handle);
                if (candidate.Sticky == EStickyState::Sticky
                    || (collection && Collections_.WantsStickyPage(*collection)))
                {
                    cacheOp.Collections().MakePageSticky(cacheItem);
                }
            }
            if (pending && status == ECacheResultStatus::Pending) {
                *pending = ref.Take();
                return status;
            }
            auto* pageFetch = handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire);
            if (!pageFetch && status == ECacheResultStatus::Inserted && candidate.ResolveLocation) {
                Y_DEBUG_ABORT_UNLESS(pending);
                fetch = TPageFetchImpl<TTraits>(TPageCacheItem::FromValidated(cacheItem));
                ref.Disarm();
                return status;
            }
            if (!pageFetch) {
                pageFetch = Fetches_.EnsureState(handle, cacheItem);
            }
            if (pending) {
                pageFetch->RetryOnDrop_ = true;
            } else {
                // The acquired pending ref prevents waiter-list closure until this operation releases it.
                Y_ABORT_UNLESS(pageFetch->Subscribe(waiter));
                InvokeHook(ECacheHookPoint::AfterFetchWaiterSubscribed, cacheItem);
            }
            if (status == ECacheResultStatus::Inserted) {
                if (!state.IsWaitingForMemory()) {
                    pageFetch->InMemoryReservation_.MarkPending();
                }
                fetch = TPageFetchImpl<TTraits>(pageFetch);
                // The fetch owns this structural count; FetchState_->Page() supplies its exact identity.
                ref.Disarm();
            }
            return status;
        }
        case ECacheResultStatus::Hit:
            hit = cacheOp.BuildPageRef(ref.Take());
            return status;
    }
    Y_UNREACHABLE();
}

CACHE_TEMPLATE
void TCache::PreparePageBatch(
    TSpaceOperation& spaceOp,
    TCollection& collection,
    TArrayRef<TCachePageRequestImpl<TTraits>> requests,
    TVector<TPageInsertCandidate>& candidates) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    candidates.reserve(requests.size());
    std::optional<ui64> previousMiss;
    bool ordered = true;
    for (const TCachePageRequestImpl<TTraits>& request : requests) {
        auto& candidate = candidates.emplace_back(collection.CacheItem, request);
        // Only pages that are absent from the table need admission budget: a page that is already resident is
        // a hit or a pending subscription and must be admitted even when the cache is at its limit.
        NDetail::TFoundItem resident;
        candidate.Prepare =
            cacheOp.FindPage(collection.CacheItem, candidate.Key.Word(1), candidate.Hash, resident)
                == ECacheResultStatus::Miss;
        if (candidate.Prepare) {
            const ui64 offset = candidate.Key.Word(1);
            if (previousMiss) {
                ordered &= offset >= *previousMiss;
                candidate.Prepare = offset != *previousMiss;
            }
            previousMiss = offset;
        }
    }

    // Sort only miss indices, preserving request order and the first miss for each offset
    if (!ordered) {
        TVector<ui32> misses;
        for (ui32 i = 0; i < candidates.size(); ++i) {
            if (candidates[i].Prepare) {
                misses.push_back(i);
            }
        }
        std::sort(misses.begin(), misses.end(), [&](ui32 a, ui32 b) {
            const ui64 left = candidates[a].Key.Word(1);
            const ui64 right = candidates[b].Key.Word(1);
            return left == right ? a < b : left < right;
        });
        for (size_t i = 1; i < misses.size(); ++i) {
            auto& candidate = candidates[misses[i]];
            candidate.Prepare = candidate.Key.Word(1) != candidates[misses[i - 1]].Key.Word(1);
        }
    }
}

CACHE_TEMPLATE
bool TCache::AllocatePageBatch(
    TSpaceOperation& spaceOp,
    TCollection& collection,
    TVector<TPageInsertCandidate>& candidates,
    bool waitForMemory,
    EPageAdmission admission) noexcept
{
    auto cacheOp = BindOperation(spaceOp);
    ui64 reservedBytes = 0;
    ui64 preparedPages = 0;
    for (const TPageInsertCandidate& candidate : candidates) {
        if (!candidate.Prepare) {
            continue;
        }
        const ui64 pageBytes = TCacheItems<TTraits>::AccountedPageBytes(candidate.Size);
        if (reservedBytes > Max<ui64>() - pageBytes) {
            return false;
        }
        reservedBytes += pageBytes;
        ++preparedPages;
    }
    const bool wantsInMemory = collection.GetCacheMode() == ECacheMode::TryKeepInMemory;
    if (wantsInMemory) {
        for (auto& candidate : candidates) {
            if (candidate.Prepare && collection.IsInMemoryEligiblePage(candidate.Type)) {
                const ui64 bytes = TCacheItems<TTraits>::AccountedPageBytes(candidate.Size);
                candidate.InMemoryReservation = admission == EPageAdmission::Preload
                    ? Memory_.TryReserveInMemory(bytes, Eviction_.InMemoryLimit())
                    : cacheOp.Eviction().ReserveInMemoryForDemand(bytes);
                if (!candidate.InMemoryReservation && admission == EPageAdmission::Preload) {
                    return false;
                }
            }
        }
    }
    bool reserved = true;
    if (admission == EPageAdmission::Written || admission == EPageAdmission::ReadAhead) {
        Memory_.AccountPageReservation(reservedBytes, preparedPages);
    } else {
        reserved = admission == EPageAdmission::Preload
            ? cacheOp.TryReservePreload(reservedBytes, preparedPages)
            : cacheOp.TryReserve(reservedBytes, preparedPages);
    }
    if (!reserved && !waitForMemory) {
        return false;
    }

    ui64 initializedBytes = 0;
    ui64 initializedPages = 0;
    for (TPageInsertCandidate& candidate : candidates) {
        candidate.WaitForMemory = waitForMemory;
        if (!candidate.Prepare) {
            continue;
        }
        const TCacheItem cacheItem = admission == EPageAdmission::Preload
            ? cacheOp.Items().AllocateForPreload()
            : cacheOp.Allocate();
        if (cacheItem.IsNull()) {
            for (TPageInsertCandidate& initialized : candidates) {
                if (!initialized.CacheItem.IsNull()) {
                    cacheOp.RecycleCandidate(initialized.CacheItem);
                    initialized.CacheItem = {};
                }
            }
            if (reserved) {
                ReleaseReservation(
                    reservedBytes - initializedBytes, preparedPages - initializedPages);
            }
            return false;
        }
        const ECacheMode admissionMode = collection.CacheMode_.load(std::memory_order_acquire);
        const EStickyState sticky = admissionMode == ECacheMode::Sticky
                || (admissionMode == ECacheMode::Regular
                    && candidate.Sticky == EStickyState::Sticky)
            ? EStickyState::Sticky
            : EStickyState::None;
        cacheOp.InitializePage(
            cacheItem, collection.CacheItem, candidate.Key.Word(1),
            static_cast<ui16>(candidate.Hash >> 16), candidate.Size, candidate.Type,
            candidate.Crc32, sticky, reserved, true, &collection);
        spaceOp.Handles()[cacheItem.Index()].Payload.PendingPage.Fetch->InMemoryReservation_ =
            std::move(candidate.InMemoryReservation);
        candidate.CacheItem = cacheItem;
        initializedBytes += TCacheItems<TTraits>::AccountedPageBytes(candidate.Size);
        ++initializedPages;
    }
    return true;
}

CACHE_TEMPLATE
bool TCache::FindOrInsertBatch(
    TCollectionCacheItem collection,
    TArrayRef<TCachePageRequestImpl<TTraits>> requests,
    bool recordStats,
    bool waitForMemory,
    EPageAdmission admission,
    bool claimHandles) noexcept
{
    if (requests.empty()) {
        return true;
    }

    auto cacheOp = BeginOperation();
    return FindOrInsertBatch(
        cacheOp.SpaceOperation(), collection, requests, recordStats, waitForMemory, admission,
        claimHandles);
}

CACHE_TEMPLATE
bool TCache::FindOrInsertBatch(
    TSpaceOperation& spaceOp,
    TCollectionCacheItem collection,
    TArrayRef<TCachePageRequestImpl<TTraits>> requests,
    bool recordStats,
    bool waitForMemory,
    EPageAdmission admission,
    bool claimHandles) noexcept
{
    if (requests.empty()) {
        return true;
    }

    TVector<TPageInsertCandidate> candidates;

    auto cacheOp = BindOperation(spaceOp);
    TOperationItemRef collectionRef(spaceOp, cacheOp.TryAcquireStructural(collection.CacheItem()));
    if (!collectionRef) {
        return false;
    }
    THandle& collectionHandle = spaceOp.Handles()[collection.Index()];
    const THandleState collectionState =
        THandleState::FromRaw(collectionHandle.State.load(std::memory_order_acquire));
    if (!collection.Matches(collectionState)
        || !collectionState.IsSticky()
        || !collectionState.IsStickyField()
        || !collectionHandle.Payload.Collection.Value)
    {
        return false;
    }
    TCollection& owner = *collectionHandle.Payload.Collection.Value;
    // In-flight admissions share the page set's virtual attachment
    cacheOp.Collections().AddPageReference(owner);
    Y_DEFER {
        cacheOp.Collections().DropPageReference(owner);
    };
    const THandleState admittedState =
        THandleState::FromRaw(collectionHandle.State.load(std::memory_order_acquire));
    if (!collection.Matches(admittedState)
        || !admittedState.IsSticky()
        || !admittedState.IsStickyField())
    {
        return false;
    }
    const bool demand = admission == EPageAdmission::Demand;
    if (requests.size() > Max<ui32>()) {
        return false;
    }
    // A caller without a restart gate must own enough handles before subscribing to any page
    TVector<TCacheItem> spares;
    Y_DEFER {
        for (const auto item : spares) {
            if (!item.IsNull()) {
                const auto state = THandleState::FromRaw(
                    spaceOp.Handles()[item.Index()].State.load(std::memory_order_relaxed));
                cacheOp.Items().DiscardCandidate(item, state.Kind(), 0);
            }
        }
    };
    if (claimHandles) {
        Y_DEBUG_ABORT_UNLESS(demand);
        if (spaceOp.AvailableHandleCount() < requests.size()) {
            return false;
        }
        spares.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto spare = cacheOp.Items().AllocateForPreload();
            if (spare.IsNull()) {
                return false;
            }
            spares.push_back(spare);
        }
    }
    if (!demand) {
        PreparePageBatch(spaceOp, owner, requests, candidates);
        for (auto& candidate : candidates) {
            candidate.Admission = admission;
        }
        InvokeHook(ECacheHookPoint::AfterPageBatchPrepared, collection.CacheItem());
        if (!AllocatePageBatch(spaceOp, owner, candidates, waitForMemory, admission)) {
            return false;
        }
    }

    // A rejected batch returns before this point, so every requested page reports exactly one admission outcome.
    TStats stats;
    for (ui32 index = 0; index < requests.size(); ++index) {
        TCachePageRequestImpl<TTraits>& request = requests[index];
        request.Reset();
        TCachePageRefImpl<TTraits> page;
        TPageFetchImpl<TTraits> fetch;
        const auto insert = [&](TPageInsertCandidate& candidate) {
            return cacheOp.FindOrInsertPage(candidate, std::move(request.Waiter), page, fetch);
        };
        ECacheResultStatus status;
        if (demand) {
            TPageInsertCandidate candidate(collection, request);
            candidate.WaitForMemory = true;
            candidate.SpareHandle = claimHandles ? &spares[index] : nullptr;
            candidate.Admission = admission;
            status = insert(candidate);
        } else {
            status = insert(candidates[index]);
        }
        if (status == ECacheResultStatus::Hit) {
            if (request.Sticky || Collections_.WantsStickyPage(owner)) {
                cacheOp.Collections().MakePageSticky(page.CacheItem().CacheItem());
            }
            request.SetHit(std::move(page));
        } else if (status == ECacheResultStatus::Inserted) {
            request.SetInserted(std::move(fetch));
        } else if (status == ECacheResultStatus::Pending) {
            request.SetPending();
        } else if (status == ECacheResultStatus::NoResource) {
            request.SetNoResource();
        }
        if (status != ECacheResultStatus::NoResource || !waitForMemory) {
            stats.AddAdmission(status, request.Location.Size);
        }
    }
    if (recordStats) {
        RequestCounters_.Add(stats);
    }
    return true;
}

CACHE_TEMPLATE
ECacheResultStatus TCache::FindOrInsert(
    TIntrusiveConstPtr<NPageCollection::IPageCollection> collection,
    THolder<TCollection>& value,
    TCollectionCacheItem& inserted,
    TCacheCollectionRef& hit)
{
    Y_DEBUG_ABORT_UNLESS(!value || value->PageCollection() == collection);
    inserted = {};
    hit.Drop();
    TCollectionValueCandidate candidate(collection, value);
    auto cacheOp = BeginOperation();
    return FindOrInsertCollection(
        cacheOp.SpaceOperation(), &Collections_.Registry(), candidate, inserted, hit);
}

CACHE_TEMPLATE
TCollection* TCache::TryAdmitCollectionForActor(
    const TIntrusiveConstPtr<NPageCollection::IPageCollection>& collection,
    TCacheCollectionRef& owner)
{
    // The descriptor may be borrowed from the previous owner.
    auto previousOwner = std::move(owner);
    auto cacheOp = BeginOperation();
    auto& registry = Collections_.Registry();
    THolder<TCollection> value;
    TActorCollectionCandidate candidate(collection, value);
    TOperationItemRef ref(cacheOp);
    switch (cacheOp.FindOrInsert(candidate, ref.Get())) {
        case ECacheResultStatus::Hit:
            if (candidate.Borrowed) {
                return candidate.Borrowed;
            }
            if (!cacheOp.AttachCollection(registry, ref.Get())) {
                return nullptr;
            }
            break;
        case ECacheResultStatus::Inserted:
            Y_ENSURE(cacheOp.MakeReady(&registry, ref.CacheItem(), std::move(value)));
            break;
        case ECacheResultStatus::Pending:
        case ECacheResultStatus::NoResource:
            return nullptr;
        default:
            Y_UNREACHABLE();
    }
    owner = cacheOp.BuildCollectionRef(ref.Take());
    return owner.Get();
}

CACHE_TEMPLATE
ECacheResultStatus TCache::AdmitCollection(
    TSpaceOperation& spaceOp,
    TIntrusiveConstPtr<NPageCollection::IPageCollection> collection,
    TCacheCollectionRef& result)
{
    TCacheCollectionRef ready;
    THolder<TCollection> value;
    TCollectionValueCandidate candidate(collection, value);
    for (;;) {
        TCollectionCacheItem inserted;
        const auto status =
            FindOrInsertCollection(spaceOp, &Collections_.Registry(), candidate, inserted, ready);
        if (status == ECacheResultStatus::NoResource) {
            return status;
        }
        if (status == ECacheResultStatus::Pending) {
            // Retry concurrent in-memory publication or attachment; there is no I/O to wait for
            InvokeHook(ECacheHookPoint::BeforeCollectionAdmissionRetry, TCacheItem{});
            std::this_thread::yield();
            continue;
        }
        if (status == ECacheResultStatus::Inserted) {
            auto cacheOp = BindOperation(spaceOp);
            TOperationItemRef publisher(
                spaceOp, cacheOp.TryAcquireStructural(inserted.CacheItem()));
            Y_DEBUG_ABORT_UNLESS(publisher);
            Y_ENSURE(cacheOp.MakeReady(
                &Collections_.Registry(), inserted.CacheItem(), std::move(value)));
            ready = cacheOp.BuildCollectionRef(publisher.Take());
        } else {
            Y_ENSURE(status == ECacheResultStatus::Hit);
        }
        result = std::move(ready);
        return status;
    }
}

CACHE_TEMPLATE
TCachePageRefImpl<TTraits> TCache::AdmitPage(
    TSpaceOperation& spaceOp,
    TCollectionCacheItem collection,
    NTable::NPage::TPageLocation location,
    NActors::TSharedData&& data,
    bool sticky,
    EPageAdmission admission)
    requires std::is_same_v<TTraits, TProdTraits>
{
    auto cacheOp = BindOperation(spaceOp);
    auto waiter = MakeIntrusive<TCompactedPageWaiter>();
    TCachePageRequestImpl<TTraits> request(location, waiter, sticky);
    const bool admitted = admission == EPageAdmission::Written
        ? cacheOp.FindOrInsertWrittenBatch(collection, { &request, 1 })
        : cacheOp.FindOrInsertBatch(collection, { &request, 1 }, false);
    if (!admitted || request.Status() == ECacheResultStatus::NoResource) {
        Y_ENSURE(
            !sticky,
            (admitted ? "NoResource admitting Sticky page " : "Cannot admit Sticky page ")
                << location.Offset
                << ", handle capacity " << TargetHandleCount()
                << ", byte limit " << CurrentLimit());
        return {};
    }
    if (request.Status() == ECacheResultStatus::Hit) {
        return std::move(request.Page());
    }
    Y_ENSURE(request.Status() == ECacheResultStatus::Inserted);
    Y_ENSURE(request.Fetch().MakeReady(cacheOp, std::move(data)));
    return std::move(waiter->Page);
}

CACHE_TEMPLATE
ECacheResultStatus TCache::FindOrInsertCollection(
    TSpaceOperation& spaceOp,
    TCollectionRegistry* registry,
    const TCollectionLocation& collection,
    TCollectionCacheItem& inserted,
    TCacheCollectionRef& hit) noexcept
{
    TCollectionInsertCandidate candidate{
        .Key = TCacheKey::Collection(collection.Id),
        .Bytes = collection.AccountedBytes(),
    };
    return FindOrInsertCollection(spaceOp, registry, candidate, inserted, hit);
}

CACHE_TEMPLATE
template <class TCandidate>
ECacheResultStatus TCache::FindOrInsertCollection(
    TSpaceOperation& spaceOp,
    TCollectionRegistry* registry,
    TCandidate& candidate,
    TCollectionCacheItem& inserted,
    TCacheCollectionRef& hit) noexcept(noexcept(PrepareCandidate(spaceOp, candidate)))
{
    auto cacheOp = BindOperation(spaceOp);
    TOperationItemRef ref(spaceOp);
    const ECacheResultStatus status = cacheOp.FindOrInsert(candidate, ref.Get());
    if (status == ECacheResultStatus::Inserted) {
        inserted = TCollectionCacheItem::FromValidated(ref.CacheItem());
    } else if (status == ECacheResultStatus::Hit) {
        if (registry && !cacheOp.AttachCollection(*registry, ref.Get())) {
            return ECacheResultStatus::Pending;
        }
        hit = cacheOp.BuildCollectionRef(ref.Take());
    }
    return status;
}

CACHE_TEMPLATE
Y_FORCE_INLINE bool TCache::TryBorrowAttachedCollection(
    TSpaceOperation& spaceOp,
    TActorCollectionCandidate& candidate,
    const NDetail::TFoundItem& found) noexcept
{
    if (!candidate.CacheItem.IsNull() || !found.State.IsSticky() || !found.State.IsStickyField()) {
        return false;
    }

    // The collection is already attached to this actor's registry.
    const auto& handle = spaceOp.Handles()[found.Item.Index()];
    auto* collection = handle.Payload.Collection.Value.load();
    Y_DEBUG_ABORT_UNLESS(collection);
    Y_DEBUG_ABORT_UNLESS(
        collection->Registry_.load(std::memory_order_acquire) == &Collections_.Registry());
    candidate.Borrowed = collection;
    return true;
}

CACHE_TEMPLATE
template <class TKeyedCandidate>
ECacheResultStatus TCache::FindOrInsert(
    TSpaceOperation& spaceOp,
    TKeyedCandidate& candidate,
    TCacheItemRef& ref) noexcept(noexcept(PrepareCandidate(spaceOp, candidate)))
{
    auto cacheOp = BindOperation(spaceOp);
    for (;;) {
        typename TOperation::TInsertPosition found;
        const ECacheResultStatus status = cacheOp.FindForInsert(candidate, found);
        bool inserted = false;
        if (status == ECacheResultStatus::Miss) {
            Y_DEFER {
                cacheOp.DropInsertOwner(found);
            };
            if (candidate.CacheItem.IsNull()) {
                bool reusePosition = false;
                if constexpr (std::is_same_v<TKeyedCandidate, TPageInsertCandidate>) {
                    reusePosition = candidate.Admission == EPageAdmission::Demand;
                }
                if (!reusePosition) {
                    cacheOp.DropInsertOwner(found);
                }
                if (!PrepareCandidate(spaceOp, candidate)) {
                    return ECacheResultStatus::NoResource;
                }
                if (!reusePosition) {
                    continue;
                }
                // InsertAt revalidates the bucket route and releases the predecessor on every path
            }
            if (!cacheOp.InsertAt(found, candidate.CacheItem)) {
                continue;
            }
            if constexpr (std::is_same_v<TKeyedCandidate, TPageInsertCandidate>) {
                if (candidate.ResolveLocation) {
                    // The link CAS published the producer ref together with the pending page
                    ref = TCacheItemRef(candidate.CacheItem);
                    return ECacheResultStatus::Inserted;
                }
            }
            inserted = true;
        } else {
            Y_DEBUG_ABORT_UNLESS(status == ECacheResultStatus::Hit);
            if constexpr (std::is_same_v<TKeyedCandidate, TActorCollectionCandidate>) {
                if (TryBorrowAttachedCollection(spaceOp, candidate, found)) {
                    return ECacheResultStatus::Hit;
                }
            }
        }

        TOperationItemRef acquired(spaceOp);
        bool preload = false;
        if constexpr (std::is_same_v<TKeyedCandidate, TPageInsertCandidate>) {
            preload = candidate.Admission == EPageAdmission::Preload;
        }
        const EAcquireStatus acquireStatus =
            cacheOp.TryAcquire(found, true, acquired.Get(), preload);
        if (acquireStatus == EAcquireStatus::Stale) {
            Y_DEBUG_ABORT_UNLESS(!inserted);
            continue;
        }
        Y_DEBUG_ABORT_UNLESS(
            acquireStatus == EAcquireStatus::Pending || acquireStatus == EAcquireStatus::Ready);

        if (inserted) {
            ref = acquired.Take();
            return ECacheResultStatus::Inserted;
        }

        Y_DEBUG_ABORT_UNLESS(MatchesCandidateMetadata(spaceOp, candidate, found.Item));
        if (!candidate.CacheItem.IsNull()) {
            bool producerRef = false;
            if constexpr (std::is_same_v<TKeyedCandidate, TPageInsertCandidate>) {
                producerRef = candidate.ResolveLocation != nullptr;
            }
            cacheOp.RecycleCandidate(candidate.CacheItem, producerRef);
            candidate.CacheItem = {};
        }
        ref = acquired.Take();
        return acquireStatus == EAcquireStatus::Pending ? ECacheResultStatus::Pending
                                                        : ECacheResultStatus::Hit;
    }
}

CACHE_TEMPLATE
bool TCache::TryReserve(TSpaceOperation& spaceOp, ui64 bytes, ui64 pages, bool preload) noexcept {
    auto cacheOp = BindOperation(spaceOp);
    if (bytes == 0 && pages == 0) {
        return true;
    }

    ui64 usage = Memory_.PayloadUsage();
    for (;;) {
        const ui64 currentLimit = preload ? PreloadPayloadLimit() : CurrentLimit();
        // Reclamation cannot make a reservation larger than the whole budget fit
        if (bytes > currentLimit) {
            return false;
        }
        if (ExceedsLimit(usage, currentLimit, bytes)) {
            if (preload) {
                return false;
            }
            Eviction_.MarkSoftLimitPressure();
            const bool reclaimed = cacheOp.Eviction().Reclaim(bytes);
            if (reclaimed) {
                InvokeHook(ECacheHookPoint::AfterAdmissionReclaimStep, TCacheItem{});
            }
            // Another requester may have freed enough space while we looked for a victim
            usage = Memory_.PayloadUsage();
            if (!reclaimed && ExceedsLimit(usage, CurrentLimit(), bytes)) {
                return false;
            }
            continue;
        }
        if (Memory_.TryReserve(usage, bytes, pages)) {
            return true;
        }
    }
}

CACHE_TEMPLATE
bool TCache::UpdateHardLimit(ui64 limit) noexcept {
    if (limit == 0 || limit < CurrentLimit() || limit > ReservationLimit()) {
        return false;
    }

    const TCacheCapacityConfig& current = Space_->CurrentConfiguration();
    TCacheCapacityConfig target;
    ui8 minimumAddressBits = MinCacheAddressBits;
    while (TCacheCapacityConfig{ .AddressBits = minimumAddressBits }.HotSlotCount()
           < Policy_.MinHotSlots)
    {
        ++minimumAddressBits;
    }
    if (!TryCalculateCacheCapacity(
            limit, current.ExpectedPageSize, current.FixedBytes, Space_->HazardCount(), target)
        || target.AddressBits < minimumAddressBits)
    {
        if (!TryCalculateCacheFootprint(
                minimumAddressBits, current.ExpectedPageSize, current.FixedBytes,
                Space_->HazardCount(), target))
        {
            return false;
        }
    }
    if (target.AddressBits > Space_->ReservedConfiguration().AddressBits) {
        return false;
    }
    target.Limit = limit;

    Capacity_.SetTarget(target);
    Memory_.SetHardLimit(limit);
    Capacity_.StartTransition();
    return true;
}

CACHE_TEMPLATE
bool TCache::DrainHotResize() noexcept {
    if (auto hotResize = HotResize_.TryLock()) {
        auto cacheOp = BeginOperation();
        return cacheOp.Eviction().DrainHotResize();
    }
    return false;
}

CACHE_TEMPLATE
bool TCache::ReclaimSpareHandle() noexcept {
    auto cacheOp = BeginOperation();
    return cacheOp.ReclaimSpareHandle();
}

CACHE_TEMPLATE
bool TCache::ReclaimSpareHandle(TSpaceOperation& spaceOp) noexcept {
    if (!spaceOp.ReclaimSpareHandle()) {
        return false;
    }
    NotifyResourcesAvailable();
    return true;
}

CACHE_TEMPLATE
typename TCache::TInMemoryTierRoom TCache::InMemoryTierRoom(TSpaceOperation& spaceOp) noexcept {
    const auto& inMemory = spaceOp.View().Tiers[ECacheTier::InMemory];
    const THotRingLayout layout{ inMemory.EffectiveHotSlotCount() };
    // Fresh preload pages initially use L1/L0; empty upper levels are not admission room
    const ui64 slots = inMemory.ColdStorage.SlotCount
        + layout.Ring(EHotLevel::L0).Size
        + layout.Ring(EHotLevel::L1).Size;
    const ui64 pageLimit = Min(slots, Memory_.InMemoryPageLimit());
    const ui64 byteLimit = Eviction_.InMemoryLimit();
    return {
        byteLimit - Min(byteLimit, Memory_.InMemoryOwnedBytes()),
        pageLimit - Min(pageLimit, Memory_.InMemoryOwnedPages()),
    };
}

CACHE_TEMPLATE
bool TCache::ReclaimForAdmission(ui64 bytes) noexcept {
    auto cacheOp = BeginOperation();
    bool progress =
        cacheOp.Eviction().ReclaimCold() || cacheOp.Eviction().ReclaimCold(ECacheTier::InMemory);
    if (!progress) {
        progress = cacheOp.Eviction().EnforceCurrentLimit(bytes, true);
        progress = DrainHotResize() || progress;
        progress = cacheOp.Eviction().ReclaimCold()
            || cacheOp.Eviction().ReclaimCold(ECacheTier::InMemory)
            || progress;
    }
    return progress;
}

CACHE_TEMPLATE
bool TCache::RunMaintenance(TInMemoryReclaimScan* inMemoryTrim) noexcept {
    Y_DEBUG_ABORT_UNLESS(CurrentLimit() <= HardLimit());
    if (Eviction_.NeedsInMemoryTrim()) {
        auto cacheOp = BeginOperation();
        if (cacheOp.Eviction().TrimInMemory(inMemoryTrim)) {
            return true;
        }
    } else if (inMemoryTrim) {
        inMemoryTrim->Reset();
    }
    // Give a growing tier its assigned storage before migrating its existing resident pages
    if (Capacity_.NeedsMaintenance() && Capacity_.RunMaintenance()) {
        return true;
    }
    return false;
}

CACHE_TEMPLATE
void TCache::ReleaseReplacing(TSpaceOperation& spaceOp, TCacheItem cacheItem) noexcept {
    auto cacheOp = BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_ABORT_UNLESS(cacheItem.Matches(expected) && expected.IsPageKind() && expected.Refs() > 0);
        if (expected.IsReplaced()) {
            cacheOp.ReleaseReplaced(cacheItem);
            return;
        }
        // The relocation owner remains held until Replaced is published, so Replacing cannot lose its last ref.
        Y_ABORT_UNLESS(expected.IsReplacing() && expected.Refs() > 1);
        const THandleState desired = expected.DecrementRefs();
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_release, std::memory_order_relaxed))
        {
            return;
        }
    }
}

CACHE_TEMPLATE
void TCache::ReleaseReplaced(TSpaceOperation& spaceOp, TCacheItem cacheItem) noexcept {
    auto cacheOp = BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_ABORT_UNLESS(
            cacheItem.Matches(expected)
            && expected.IsPageKind()
            && expected.IsReplaced()
            && expected.Refs() > 0);
        if (expected.Refs() > 1) {
            const THandleState desired = expected.DecrementRefs();
            if (handle.State.compare_exchange_weak(
                    expectedRaw, desired.Raw(), std::memory_order_release,
                    std::memory_order_relaxed))
            {
                return; // existing reference defer cleanup
            }
            continue;
        }

        // final cleanup
        const ui32 nextVersion = AdvanceItemVersion(expected.Version());
        const THandleState desired = expected.WithVersion(nextVersion)
                                         .WithState(EHandleState::Free)
                                         .WithShrinkWaiter(false)
                                         .WithFrequency(0)
                                         .WithSticky(EStickyState::None)
                                         .WithRefs(0);
        TCollection* owner = cacheOp.Collections().PageCollection(handle);
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acq_rel, std::memory_order_relaxed))
        {
            TOperationItemRef replacementRef(
                spaceOp,
                TCacheItem::FromRaw(handle.Next.load(std::memory_order_acquire)).WithoutFrozen());
            Y_DEBUG_ABORT_UNLESS(
                !replacementRef.CacheItem().IsNull() && replacementRef.CacheItem() != cacheItem);
            Y_ABORT_UNLESS(handle.NextInOwner.load(std::memory_order_acquire) == 0);
            DeleteReplacedPage(handle);
            if (owner) {
                cacheOp.Collections().DropPageReference(*owner);
            }
            Y_ABORT_UNLESS(spaceOp.ReturnFreeHandle(cacheItem.Index(), nextVersion));
            NotifyResourcesAvailable();
            return;
        }
    }
}

#undef TCacheCollectionRef
#undef TCacheItemRef
#undef TOperationItemRef
#undef TCache
#undef CACHE_TEMPLATE

template class TCacheImpl<TProdTraits>;
template class TCacheImpl<TTestTraits>;

template ECacheResultStatus TCacheImpl<TProdTraits>::FindOrInsert(
    TSpaceOperation&,
    TCacheImpl<TProdTraits>::TCacheKeyedItem<true>&,
    TCacheItemRefImpl<TProdTraits>&) noexcept;
template ECacheResultStatus TCacheImpl<TProdTraits>::FindOrInsert(
    TSpaceOperation&,
    TCacheImpl<TProdTraits>::TCacheKeyedItem<false>&,
    TCacheItemRefImpl<TProdTraits>&) noexcept;
template ECacheResultStatus TCacheImpl<TTestTraits>::FindOrInsert(
    TSpaceOperation&,
    TCacheImpl<TTestTraits>::TCacheKeyedItem<true>&,
    TCacheItemRefImpl<TTestTraits>&) noexcept;
template ECacheResultStatus TCacheImpl<TTestTraits>::FindOrInsert(
    TSpaceOperation&,
    TCacheImpl<TTestTraits>::TCacheKeyedItem<false>&,
    TCacheItemRefImpl<TTestTraits>&) noexcept;

} // namespace NKikimr::NSharedCache
