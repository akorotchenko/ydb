#include "cache_eviction.h"
#include "cache_items.h"
#include "cache.h"

namespace NKikimr::NSharedCache {

template <class TTraits>
bool TCacheEviction<TTraits>::WantsInMemoryPage(
    TSpaceOperation& spaceOp,
    const THandle& page) noexcept
{
    if (TCollection* owner = Cache().CollectionOps().BindOperation(spaceOp).PageCollection(page)) {
        return owner->GetCacheMode() == ECacheMode::TryKeepInMemory
            && owner->IsInMemoryEligiblePage(page.Metadata.Type);
    }
    return false;
}

template <class TTraits>
TInMemoryReservation TCacheEviction<TTraits>::ReserveInMemoryForDemand(
    TSpaceOperation& spaceOp,
    ui64 bytes) noexcept
{
    if (bytes > InMemoryLimit() || Cache().Memory_.InMemoryPageLimit() == 0) {
        return {};
    }
    if (InMemoryAllocatedBytes_.load(std::memory_order_relaxed) != Max<ui64>()
        && Cache().Memory_.InMemoryOwnedBytes() > InMemoryLimit())
    {
        return {};
    }
    for (ui32 attempt = 0; attempt < CacheTransitionWorkBatch; ++attempt) {
        auto reservation = Cache().Memory_.TryReserveInMemory(bytes, InMemoryLimit());
        if (reservation) {
            return reservation;
        }
        if (!ReclaimCold(spaceOp, ECacheTier::InMemory)
            && !Cache().HotPolicy().ProcessBatch(
                spaceOp, spaceOp.View().Tiers[ECacheTier::InMemory])) {
            break;
        }
    }
    return {};
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReconcilePage(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner) noexcept
{
    return ApplyPageCacheMode<false>(spaceOp, owner);
}

template <class TTraits>
bool TCacheEviction<TTraits>::TouchPage(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner) noexcept
{
    return ApplyPageCacheMode<true>(spaceOp, owner);
}

template <class TTraits>
template <bool Demand, bool Reclaim>
bool TCacheEviction<TTraits>::ApplyPageCacheMode(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner,
    bool demoteHot) noexcept
{
    TInMemoryReservation incoming;
    for (;;) {
        const TCacheItem item = owner.CacheItem();
        THandle& handle = spaceOp.Handles()[item.Index()];
        ui64 raw = handle.State.load(std::memory_order_acquire);
        for (;;) {
            const auto before = THandleState::FromRaw(raw);
            if (item.Matches(before) && (before.IsReplacing() || before.IsReplaced())) {
                auto current =
                    Cache().AcquirePageItem(spaceOp, TPageCacheItem::FromValidated(item));
                if (!current) {
                    return false;
                }
                owner = std::move(current);
                break;
            }
            if (!item.Matches(before)
                || !before.IsPageKind()
                || (!before.IsHot() && !before.IsCold())
                || !before.IsStickyNoneField())
            {
                return false;
            }
            const ECacheTier desiredTier =
                WantsInMemoryPage(spaceOp, handle) ? ECacheTier::InMemory : ECacheTier::Regular;
            if (before.Tier() == desiredTier) {
                return false;
            }
            const ui64 bytes = TCacheItems<TTraits>::PageBytes(handle);
            if (desiredTier == ECacheTier::InMemory && !incoming) {
                if constexpr (Demand) {
                    incoming = ReserveInMemoryForDemand(spaceOp, bytes);
                } else {
                    incoming = Cache().Memory_.TryReserveInMemory(bytes, InMemoryLimit());
                }
                if (!incoming) {
                    // The caller owns this indexed page; only its last-release path may retire it
                    if (before.IsCold() || !demoteHot) {
                        return false;
                    }
                    if (TryEvictHot(handle, before, owner)) {
                        return true;
                    }
                    raw = handle.State.load(std::memory_order_acquire);
                    continue;
                }
            }
            const auto after = before.WithState(
                before.IsHot() ? THandleState::HotState(desiredTier)
                               : THandleState::ColdState(desiredTier));
            const bool placeInMemory = Reclaim && desiredTier == ECacheTier::InMemory;
            const ui32 coldEpoch = placeInMemory
                ? handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion
                : 0;
            if (!handle.State.compare_exchange_weak(
                    raw, after.Raw(), std::memory_order_acq_rel, std::memory_order_relaxed))
            {
                continue;
            }
            Cache().InvokeHook(ECacheHookPoint::AfterPageRetierClaim, item);
            if (before.IsCold() && !placeInMemory) {
                Cache().AdvanceColdMembership(handle);
            }
            auto& source = Cache().Memory_.Residency.ResidentCategory(before.State());
            auto& destination = Cache().Memory_.Residency.ResidentCategory(after.State());
            source.TransferBytesTo(destination, bytes);
            source.TransferPageTo(destination, EItemKind::Page);
            if (desiredTier == ECacheTier::InMemory) {
                incoming.Commit();
                Cache().Capacity().RequestTierRebalance();
            } else {
                Cache().Memory_.ReleaseInMemory(bytes);
                Cache().NotifyResourcesAvailable();
            }
            if (placeInMemory) {
                PutInInMemory(spaceOp, owner, after, coldEpoch);
            }
            return true;
        }
    }
}

template <class TTraits>
void TCacheEviction<TTraits>::RouteOwnedHot(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner,
    EHotLevel level) noexcept
{
    ReconcilePage(spaceOp, owner);
    RoutePublishedHot(spaceOp, owner.CacheItem(), {}, level);
}

template <class TTraits>
void TCacheEviction<TTraits>::ReconcileAfterReady(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner,
    bool preload) noexcept
{
    if (preload ? ReconcilePage(spaceOp, owner) : TouchPage(spaceOp, owner)) {
        RoutePublishedHot(spaceOp, owner.CacheItem(), {}, EHotLevel::L1);
    }
}

template <class TTraits>
void TCacheEviction<TTraits>::RoutePublishedHot(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    std::optional<ECacheTier> tier,
    EHotLevel level) noexcept
{
    const auto state = THandleState::FromRaw(
        spaceOp.Handles()[item.Index()].State.load(std::memory_order_acquire));
    if (item.Matches(state)
        && state.IsHot()
        && state.IsStickyNoneField()
        && (!tier || state.Tier() == *tier))
    {
        Cache().HotPolicy().RouteHot(spaceOp, spaceOp.View().Tiers[state.Tier()], level, item);
    }
}

template <class TTraits>
bool TCacheEviction<TTraits>::TryReTier(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    THandleState source) noexcept
{
    auto op = Cache().BindOperation(spaceOp);
    TOperationItemRef<TTraits> owner(spaceOp, op.TryAcquireStructural(item));
    if (!owner) {
        return false;
    }
    auto& handle = spaceOp.Handles()[item.Index()];
    const auto before = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (!item.Matches(before)
        || before.State() != source.State()
        || !ApplyPageCacheMode<false, true>(spaceOp, owner.Get(), false))
    {
        return false;
    }
    const auto after = THandleState::FromRaw(
        spaceOp.Handles()[owner.CacheItem().Index()].State.load(std::memory_order_acquire));
    if (after.IsHotInTier(ECacheTier::Regular) && after.IsStickyNoneField()) {
        Cache().HotPolicy().RouteHot(
            spaceOp, spaceOp.View().Tiers[ECacheTier::Regular], EHotLevel::L1, owner.CacheItem());
    }
    return true;
}

template <class TTraits>
void TCacheEviction<TTraits>::PutInInMemory(
    TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>& owner,
    THandleState moved,
    ui32 coldEpoch) noexcept
{
    const auto item = owner.CacheItem();
    auto& handle = spaceOp.Handles()[item.Index()];
    const auto& inMemory = spaceOp.View().Tiers[ECacheTier::InMemory];
    Cache().InvokeHook(ECacheHookPoint::BeforeInMemoryRingPut, item);
    if (moved.IsCold()) {
        ui32 membership = handle.ColdVersion.load(std::memory_order_acquire);
        const ui32 next = AdvanceColdVersion(coldEpoch);
        do {
            if ((membership & MaxItemVersion) != coldEpoch) {
                return;
            }
        } while (!handle.ColdVersion.compare_exchange_weak(
            membership, next | ColdTicketOwnedMask, std::memory_order_acq_rel,
            std::memory_order_acquire));
        coldEpoch = next;
    }
    auto current = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    const auto stillMoved = [&] {
        return item.Matches(current)
            && current.State() == moved.State()
            && current.IsStickyNoneField()
            && (handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion) == coldEpoch;
    };
    if (stillMoved()) {
        if (moved.IsCold()) {
            const ui64 token = TColdCacheItem::Make(coldEpoch, item.Index()).Raw();
            inMemory.Rings->AddColdEntry();
            if (inMemory.ColdStorage.SlotCount && inMemory.MakeColdRing().TryPutCold(token)) {
                return;
            }
            inMemory.Rings->RemoveColdEntry();
        } else if (auto* slot = inMemory.MakeHotRing(EHotLevel::L1).TryPut(item.Raw())) {
            ui64 raw = item.Raw();
            if (inMemory.IsAllowedHotSlot(slot)
                || !slot->compare_exchange_strong(
                    raw, 0, std::memory_order_relaxed, std::memory_order_relaxed))
            {
                return;
            }
        }

        // A full destination makes the moving page the eviction candidate
        while (stillMoved()) {
            if (Cache().Table().TryBeginErase(spaceOp, owner, current)) {
                BindOperation(spaceOp).FinishPageErase(item);
                return;
            }
        }
    }
    if (moved.IsCold()) {
        ui32 owned = coldEpoch | ColdTicketOwnedMask;
        handle.ColdVersion.compare_exchange_strong(
            owned, coldEpoch, std::memory_order_release, std::memory_order_relaxed);
    }
}

template <class TTraits>
void TCacheEviction<TTraits>::RouteHot(
    TSpaceOperation& spaceOp,
    ECacheTier tier,
    EHotLevel level,
    TCacheItem item) noexcept
{
    TOperationItemRef<TTraits> ref(
        spaceOp, Cache().Items().BindOperation(spaceOp).TryAcquireHotItemRef(item, tier));
    if (ref) {
        RouteOwnedHot(spaceOp, ref.Get(), level);
    }
}

template <class TTraits>
void TCacheEviction<TTraits>::RouteHot(
    TSpaceOperation& spaceOp,
    EHotLevel level,
    TCacheItem item) noexcept
{
    const auto state = THandleState::FromRaw(
        spaceOp.Handles()[item.Index()].State.load(std::memory_order_acquire));
    if (item.Matches(state) && state.IsHot()) {
        RouteHot(spaceOp, state.Tier(), level, item);
    }
}

template <class TTraits>
bool TCacheEviction<TTraits>::TryEvictHot(
    THandle& handle,
    THandleState before,
    const TCacheItemRefImpl<TTraits>& owner) noexcept
{
    ui64 raw = before.Raw();
    const auto after = before.WithState(THandleState::ColdState(before.Tier())).WithFrequency(0);
    if (!handle.State.compare_exchange_strong(
            raw, after.Raw(), std::memory_order_relaxed, std::memory_order_relaxed))
    {
        return false;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterHotEvictionPublished, owner.CacheItem());
    const ui64 bytes = TCacheItems<TTraits>::PayloadBytes(handle, before.Kind());
    Cache().AdvanceColdMembership(handle);
    AccountHotDemotion(before, bytes);
    return true;
}

template <class TTraits>
void TCacheEviction<TTraits>::AccountHotDemotion(THandleState before, ui64 bytes) noexcept {
    Cache().Memory_.Residency.Hot(before.Tier())
        .TransferBytesTo(Cache().Memory_.Residency.Cold(before.Tier()), bytes);
    Cache().Memory_.Residency.Hot(before.Tier())
        .TransferPageTo(Cache().Memory_.Residency.Cold(before.Tier()), before.Kind());
    Cache().Memory_.ReleaseRetainedBytes(bytes);
}

template <class TTraits>
bool TCacheEviction<TTraits>::TryEvictHot(
    THandle& handle,
    THandleState before,
    TOperationItemRef<TTraits>& owner) noexcept
{
    if (!TryEvictHot(handle, before, owner.Get())) {
        return false;
    }
    const auto cold = before.WithState(THandleState::ColdState(before.Tier())).WithFrequency(0);
    Cache().Items().ReleaseDemotedPage(owner, cold);
    return true;
}

template <class TTraits>
bool TCacheEviction<TTraits>::EvictFromHot(TSpaceOperation& spaceOp, ui32 index) noexcept {
    const auto state =
        THandleState::FromRaw(spaceOp.Handles()[index].State.load(std::memory_order_acquire));
    return state.IsHot()
        && EvictFromHot(spaceOp, TCacheItem::Make(state.Version(), index), state.Tier());
}

template <class TTraits>
bool TCacheEviction<TTraits>::EvictFromHot(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    ECacheTier expectedTier) noexcept
{
    TOperationItemRef<TTraits> ref(
        spaceOp, Cache().Items().BindOperation(spaceOp).TryAcquireHotItemRef(item, expectedTier));
    if (!ref) {
        return false;
    }
    THandle& handle = spaceOp.Handles()[item.Index()];
    for (;;) {
        const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!item.Matches(state)
            || !state.IsHotInTier(expectedTier)
            || !state.IsStickyNoneField())
        {
            return false;
        }
        if (TryEvictHot(handle, state, ref)) {
            return true;
        }
    }
}

template <class TTraits>
bool TCacheEviction<TTraits>::PromoteCold(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    bool force) noexcept
{
    THandle& handle = spaceOp.Handles()[item.Index()];
    TInMemoryReservation incoming;
    ui64 raw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const auto before = THandleState::FromRaw(raw);
        if (!item.Matches(before) || !before.IsCold() || !before.IsStickyNoneField()) {
            return false;
        }
        const ECacheTier tier = !force && WantsInMemoryPage(spaceOp, handle) ? ECacheTier::InMemory
                                                                             : ECacheTier::Regular;
        const ui64 bytes = TCacheItems<TTraits>::PageBytes(handle);
        if (tier == ECacheTier::InMemory && Cache().Memory_.InMemoryOverLimit(InMemoryLimit())) {
            return false;
        }
        if (tier == ECacheTier::InMemory && before.Tier() != tier && !incoming) {
            incoming = Cache().Memory_.TryReserveInMemory(bytes, InMemoryLimit());
            if (!incoming) {
                return false;
            }
        }
        TCollection* owner = Cache().CollectionOps().BindOperation(spaceOp).PageCollection(handle);
        const bool guaranteed = force || !owner || owner->GetCacheMode() == ECacheMode::Sticky;
        if (guaranteed) {
            Cache().Memory_.AddRetainedBytes(bytes);
        } else if (!Cache().Memory_.TryAddRetainedBytes(bytes, Cache().RetentionLimit())) {
            return false;
        }
        const auto after = before.WithState(THandleState::HotState(tier)).WithFrequency(0);
        if (handle.State.compare_exchange_weak(
                raw, after.Raw(), std::memory_order_acq_rel, std::memory_order_relaxed))
        {
            Cache().AdvanceColdMembership(handle);
            Cache().Memory_.Residency.Cold(before.Tier())
                .TransferBytesTo(Cache().Memory_.Residency.Hot(tier), bytes);
            Cache().Memory_.Residency.Cold(before.Tier())
                .TransferPageTo(Cache().Memory_.Residency.Hot(tier), EItemKind::Page);
            if (before.Tier() != tier) {
                if (tier == ECacheTier::InMemory) {
                    incoming.Commit();
                    Cache().Capacity().RequestTierRebalance();
                } else {
                    Cache().Memory_.ReleaseInMemory(bytes);
                    Cache().NotifyResourcesAvailable();
                }
            }
            return true;
        }
        Cache().Memory_.ReleaseRetainedBytes(bytes);
    }
}

template <class TTraits>
void TCacheEviction<TTraits>::FinishErase(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    EItemKind kind,
    TCollection* owner) noexcept
{
    auto cacheOp = Cache().BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const auto key = LoadCacheKey(handle, kind);
    if (owner
        && owner->GetCacheMode() == ECacheMode::TryKeepInMemory
        && owner->IsInMemoryEligiblePage(handle.Metadata.Type))
    {
        Cache().NotifyInMemoryPageEviction(
            *owner, owner->InMemoryGeneration(),
            NTable::NPage::TPageLocation(
                NTable::NPage::TPageOffset::FromRaw(key.Word(1)), handle.Payload.Page.size(),
                handle.Metadata.Type, handle.Metadata.Crc32));
    }
    Cache().AdvanceColdMembership(handle);
    cacheOp.FinishErase(cacheItem, key);
}

template <class TTraits>
bool TCacheEviction<TTraits>::EraseCold(
    TSpaceOperation& spaceOp,
    TColdCacheItem coldItem,
    ECacheTier expectedTier) noexcept
{
    if (!spaceOp.Contains(coldItem) || coldItem.IsFrozen()) {
        return false;
    }

    THandle& handle = spaceOp.Handles()[coldItem.Index()];
    if ((handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion)
        != coldItem.ColdVersion())
    {
        return false;
    }
    TCollection* pageCollection = nullptr;
    auto cacheOp = Cache().BindOperation(spaceOp);

    TOperationItemRef<TTraits> ownerRef(spaceOp);
    THandleState expected = THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
    if (expected.IsColdInTier(expectedTier)
        && expected.IsStickyNoneField()
        && CanReTier(expected)
        && (handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion)
            == coldItem.ColdVersion())
    {
        const auto item = TCacheItem::Make(expected.Version(), coldItem.Index());
        const bool moved = TryReTier(spaceOp, item, expected);
        expected = THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
        if (!item.Matches(expected) || expected.IsTombstone()) {
            // The last reference released by the tier check can retire an uncredited page
            return true;
        }
        if (moved) {
            return expectedTier == ECacheTier::InMemory;
        }
    }
    for (;;) {
        // Acquire the State observation, including failed-CAS retries, before validating its separate Cold epoch
        std::atomic_thread_fence(std::memory_order_acquire);
        if (!expected.IsColdInTier(expectedTier)
            || !expected.IsStickyNoneField()
            || (handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion)
                != coldItem.ColdVersion())
        {
            return false;
        }
        const TCacheItem cacheItem = TCacheItem::Make(expected.Version(), coldItem.Index());
        if (expected.Refs() != 0) {
            TOperationItemRef<TTraits> held(spaceOp, cacheOp.TryAcquireStructural(cacheItem));
            if (held) {
                // Repair the consumed ticket before the last owner can release and republish it
                Cache().InvokeHook(ECacheHookPoint::BeforeReferencedColdTicketReset, cacheItem);
                const auto current =
                    THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
                if (cacheItem.Matches(current)
                    && current.IsColdInTier(expectedTier)
                    && current.IsStickyNoneField())
                {
                    ui32 membership = coldItem.ColdVersion() | ColdTicketOwnedMask;
                    handle.ColdVersion.compare_exchange_strong(
                        membership, AdvanceColdVersion(coldItem.ColdVersion()),
                        std::memory_order_release, std::memory_order_relaxed);
                }
            }
            return false;
        }
        Cache().InvokeHook(
            ECacheHookPoint::BeforeColdEraseClaim, TCacheItem::FromRaw(coldItem.Raw()));
        if (Cache().Table().TryBeginErase(
                spaceOp, cacheItem, expected, ownerRef.Get(), &pageCollection))
        {
            Cache().InvokeHook(
                ECacheHookPoint::AfterTombstoneOwnerClaim, TCacheItem::FromRaw(coldItem.Raw()));
            break;
        }
    }

    const THandleState coldState = expected;
    // Stale ring entries may name reattached collections; check only after claiming an eviction owner.
    if (coldState.IsCollectionKind()) {
        Y_DEBUG_ABORT_UNLESS(
            !handle.Payload.Collection.Value
            || Cache().CollectionOps().IsUnregisteredAndUnreferenced(
                *handle.Payload.Collection.Value));
    }
    const auto item = ownerRef.CacheItem();
    FinishErase(spaceOp, item, coldState.Kind(), pageCollection);
    ownerRef.Disarm();
    if (auto* owner = Cache().Items().ReleaseTombstone(spaceOp, item, pageCollection)) {
        cacheOp.Collections().DropPageReference(*owner);
    }
    return true;
}

template class TCacheEviction<TProdTraits>;
template class TCacheEviction<TTestTraits>;

} // namespace NKikimr::NSharedCache
