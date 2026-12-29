#include "cache_cold_policy.h"
#include "cache.h"

namespace NKikimr::NSharedCache {

template <class TTraits>
void TCacheColdPolicy<TTraits>::PublishCold(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier,
    TCacheItem cacheItem) noexcept
{
    if (!spaceOp.Contains(cacheItem) || cacheItem.IsFrozen()) {
        return;
    }
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui32 membership = handle.ColdVersion.load(std::memory_order_acquire);
    for (;;) {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!cacheItem.Matches(state)
            || !state.IsCold()
            || state.Tier() != tier.Id
            || !state.IsStickyNoneField()
            || state.Refs() != 0
            || (membership & ColdTicketOwnedMask))
        {
            return;
        }
        if (handle.ColdVersion.compare_exchange_weak(
                membership, membership | ColdTicketOwnedMask, std::memory_order_acq_rel,
                std::memory_order_acquire))
        {
            Cache().InvokeHook(ECacheHookPoint::AfterColdTicketClaim, cacheItem);
            // A structural ref may appear after the claim; the ticket must still be delivered
            RouteCold(
                spaceOp, tier,
                TColdCacheItem::Make(membership & MaxItemVersion, cacheItem.Index()));
            return;
        }
    }
}

template <class TTraits>
void TCacheColdPolicy<TTraits>::RouteCold(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier,
    TColdCacheItem coldItem) noexcept
{
    if (!spaceOp.Contains(coldItem) || coldItem.IsFrozen()) {
        return;
    }

    THandle& handle = spaceOp.Handles()[coldItem.Index()];
    if ((handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion)
        != coldItem.ColdVersion())
    {
        return;
    }
    const THandleState state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (!state.IsCold() || state.Tier() != tier.Id || !state.IsStickyNoneField()) {
        return;
    }

    Enqueue(spaceOp, tier, coldItem);
}

template <class TTraits>
void TCacheColdPolicy<TTraits>::Enqueue(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier,
    TColdCacheItem coldItem) noexcept
{
    tier.Rings->AddColdEntry();
    Cache().InvokeHook(ECacheHookPoint::BeforeColdExchange, TCacheItem::FromRaw(coldItem.Raw()));
    const auto displaced = TColdCacheItem::FromRaw(tier.MakeColdRing().PutCold(coldItem.Raw()));
    if (displaced.IsNull()) {
        return;
    }
    tier.Rings->RemoveColdEntry();
    if (displaced != coldItem) {
        Cache().Eviction().EraseCold(spaceOp, displaced, tier.Id);
    }
}

template <class TTraits>
bool TCacheColdPolicy<TTraits>::Reclaim(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier) noexcept
{
    if (!tier.ColdStorage.SlotCount) {
        return false;
    }
    const auto cold = tier.MakeColdRing();
    for (ui64 step = 0; step < cold.Capacity(); ++step) {
        if (!tier.Rings->ColdEntries()) {
            return false;
        }
        Cache().InvokeHook(ECacheHookPoint::BeforeColdRingPop, TCacheItem{});
        if (const ui64 raw = cold.Pop()) {
            tier.Rings->RemoveColdEntry();
            if (Cache().Eviction().EraseCold(spaceOp, TColdCacheItem::FromRaw(raw), tier.Id)) {
                return true;
            }
        }
    }
    return false;
}

template class TCacheColdPolicy<TProdTraits>;
template class TCacheColdPolicy<TTestTraits>;

} // namespace NKikimr::NSharedCache
