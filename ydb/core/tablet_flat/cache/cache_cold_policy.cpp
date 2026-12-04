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
            Cache_.InvokeHook(ECacheHookPoint::AfterColdTicketClaim, cacheItem);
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
    const ui32 segments = tier.ColdSegments();
    const auto incoming = coldItem;
    tier.Rings->AddColdEntry();
    Cache_.InvokeHook(ECacheHookPoint::BeforeColdExchange, TCacheItem::FromRaw(coldItem.Raw()));
    for (ui32 segment = 0; segment < segments; ++segment) {
        const auto displaced =
            TColdCacheItem::FromRaw(tier.MakeColdRing(segment).PutAndPop(coldItem.Raw()));
        if (displaced.IsNull()) {
            return;
        }
        if (displaced == coldItem || displaced == incoming) {
            tier.Rings->RemoveColdEntry();
            return;
        }
        coldItem = displaced;
    }
    tier.Rings->RemoveColdEntry();
    Cache_.Eviction_.EraseCold(spaceOp, coldItem, tier.Id);
}

template <class TTraits>
bool TCacheColdPolicy<TTraits>::Reclaim(
    TSpaceOperation& spaceOp,
    const TCacheTierView& tier) noexcept
{
    const ui32 segments = tier.ColdSegments();
    if (segments == 0) {
        return false;
    }
    const ui64 rounds = tier.MakeColdRing().Capacity();
    for (ui64 round = 0; round < rounds; ++round) {
        for (ui32 segment = segments; segment > 0; --segment) {
            if (tier.Rings->ColdEntries() == 0) {
                return false;
            }
            const auto cold = tier.MakeColdRing(segment - 1);
            if (round >= cold.Capacity()) {
                continue;
            }
            Cache_.InvokeHook(ECacheHookPoint::BeforeColdRingPop, TCacheItem{});
            if (const ui64 raw = cold.Pop()) {
                tier.Rings->RemoveColdEntry();
                if (Cache_.Eviction_.EraseCold(spaceOp, TColdCacheItem::FromRaw(raw), tier.Id)) {
                    return true;
                }
            }
        }
    }
    return false;
}

template class TCacheColdPolicy<TProdTraits>;
template class TCacheColdPolicy<TTestTraits>;

} // namespace NKikimr::NSharedCache
