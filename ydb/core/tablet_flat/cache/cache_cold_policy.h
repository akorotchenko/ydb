#pragma once

#include "cache_item.h"
#include "cache_tier.h"

namespace NKikimr::NSharedCache {

class TSpaceOperation;

// One tier's Cold FIFO; the coordinator owns eligibility and payload erasure
template <class TTraits>
class TCacheColdPolicy {
public:
    // Claims one ticket per membership after the final reference decrement
    void PublishCold(
        TSpaceOperation& spaceOp,
        const TCacheTierView& tier,
        TCacheItem cacheItem) noexcept;

    // Transfers an owned ticket, including held Cold pages, without refreshing its membership
    void
    RouteCold(TSpaceOperation& spaceOp, const TCacheTierView& tier, TColdCacheItem item) noexcept;

    bool Reclaim(TSpaceOperation& spaceOp, const TCacheTierView& tier) noexcept;

private:
    void
    Enqueue(TSpaceOperation& spaceOp, const TCacheTierView& tier, TColdCacheItem item) noexcept;

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }
};

} // namespace NKikimr::NSharedCache
