#include "cache_hot_policy.h"
#include "cache.h"

namespace NKikimr::NSharedCache {

template <class TTraits>
TCacheItem TCacheHotPolicy<TTraits>::PutHot(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier,
    EHotLevel level,
    TCacheItem cacheItem) noexcept
{
    const auto exchange =
        tier.MakeHotRing(level).PutAndPopWithHook(cacheItem.Raw(), [&]() noexcept {
            Cache_.InvokeHook(ECacheHookPoint::BeforeHotExchange, cacheItem);
        });
    // The operation protects the mapping; a concurrent cut may still exclude this slot.
    if (!tier.IsAllowedHotSlot(exchange.Slot)) {
        ui64 expected = cacheItem.Raw();
        if (exchange.Slot->compare_exchange_strong(
                expected, 0, std::memory_order_relaxed, std::memory_order_relaxed))
        {
            Cache_.Eviction_.EvictFromHot(spaceOp, cacheItem, tier.Id);
        }
    }
    return TCacheItem::FromRaw(exchange.Previous);
}

template <class TTraits>
Y_FORCE_INLINE bool TCacheHotPolicy<TTraits>::TakeHotFrequency(
    THandle& handle,
    TCacheItem cacheItem,
    ECacheTier expectedTier,
    THandleState& state,
    ui8& frequency) noexcept
{
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (!cacheItem.Matches(expected)
            || !expected.IsHot()
            || expected.Tier() != expectedTier
            || !expected.IsStickyNoneField())
        {
            return false;
        }
        const THandleState desired = expected.WithFrequency(0);
        if (!expected.Frequency()
            || handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acquire, std::memory_order_relaxed)) {
            state = desired;
            frequency = expected.Frequency();
            return true;
        }
    }
}

template <class TTraits>
void TCacheHotPolicy<TTraits>::ProcessHot(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier,
    EHotLevel level,
    TCacheItem cacheItem) noexcept
{
    for (;;) {
        if (!spaceOp.Contains(cacheItem) || cacheItem.IsFrozen()) {
            return;
        }
        THandle& handle = spaceOp.Handles()[cacheItem.Index()];
        THandleState state;
        ui8 frequency;
        const bool regular = tier.Id == ECacheTier::Regular
            && !Cache_.Eviction_.HasInMemoryWork()
            && !Cache_.InMemoryEligibleReadyBytes();
        if (regular && !TakeHotFrequency(handle, cacheItem, tier.Id, state, frequency)) {
            return;
        }
        TOperationItemRef<TTraits> evictionRef(spaceOp);
        if (!regular || (!frequency && level == EHotLevel::L0)) {
            evictionRef.Get() =
                Cache_.Items_.BindOperation(spaceOp).TryAcquireHotItemRef(cacheItem, tier.Id);
            if (!evictionRef) {
                return;
            }
            const bool changed = Cache_.Eviction_.ReconcilePage(spaceOp, evictionRef.Get());
            if (evictionRef.CacheItem() != cacheItem) {
                const auto current = THandleState::FromRaw(
                    spaceOp.Handles()[evictionRef.CacheItem().Index()].State.load(
                        std::memory_order_acquire));
                if (changed && current.IsHot()) {
                    Cache_.Eviction_.RouteOwnedHot(spaceOp, evictionRef.Get(), level);
                }
                return;
            }
            const auto reconciled =
                THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
            if (reconciled.IsHot() && reconciled.Tier() != tier.Id) {
                Cache_.Eviction_.RouteOwnedHot(spaceOp, evictionRef.Get(), level);
                return;
            }

            if (regular) {
                if (!cacheItem.Matches(reconciled)
                    || !reconciled.IsHot()
                    || !reconciled.IsStickyNoneField())
                {
                    return;
                }
                // A later hit invalidates the demotion CAS and keeps its frequency
                state = state.IncrementRefs();
            } else if (!TakeHotFrequency(handle, cacheItem, tier.Id, state, frequency)) {
                return;
            }
        }

        if (frequency == 0) {
            if (level != EHotLevel::L0) {
                level = EHotLevel::L0;
            } else {
                if (Cache_.Eviction_.TryEvictHot(handle, state, evictionRef)) {
                    return;
                }

                level = EHotLevel::L0;
            }
        } else {
            level = level >= EHotLevel::L2 && frequency > 1 ? EHotLevel::L3 : EHotLevel::L2;
        }

        evictionRef.Drop();
        const auto displaced = PutHot(spaceOp, tier, level, cacheItem);
        // The last ref may have notified while this token was still outside the ring
        Cache_.NotifyResourcesAvailable();
        if (displaced.IsNull()) {
            return;
        }
        cacheItem = displaced;
    }
}

template <class TTraits>
bool TCacheHotPolicy<TTraits>::ProcessBatch(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier) noexcept
{
    bool progress = false;
    // Give every level a share of the bounded work even when the lower rings are large or empty.
    for (ui32 index = 0; index < HotLevelCount; ++index) {
        const auto level = static_cast<EHotLevel>(index);
        const TRingState::TRing hot = tier.MakeHotRing(level);
        const ui64 attempts = Min<ui64>(hot.Capacity(), CacheTransitionWorkBatch / HotLevelCount);
        for (ui64 attempt = 0; attempt < attempts; ++attempt) {
            if (const ui64 raw = hot.Pop()) {
                ProcessHot(spaceOp, tier, level, TCacheItem::FromRaw(raw));
                progress = true;
            }
        }
    }
    return progress;
}

template class TCacheHotPolicy<TProdTraits>;
template class TCacheHotPolicy<TTestTraits>;

} // namespace NKikimr::NSharedCache
