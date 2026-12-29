#pragma once

#include "cache_item.h"
#include "cache_tier.h"

namespace NKikimr::NSharedCache {

class TSpaceOperation;

// One tier's Hot algorithm; the eviction coordinator owns Cold routing and retention policy
template <class TTraits>
class TCacheHotPolicy {
public:
    TCacheItem PutHot(
        TSpaceOperation& spaceOp,
        const TCacheTierView& tier,
        EHotLevel level,
        TCacheItem item) noexcept;

    Y_FORCE_INLINE void RouteHot(
        TSpaceOperation& spaceOp,
        const TCacheTierView& tier,
        EHotLevel level,
        TCacheItem item) noexcept
    {
        const TCacheItem displaced = PutHot(spaceOp, tier, level, item);
        if (!displaced.IsNull()) {
            ProcessHot(spaceOp, tier, level, displaced);
        }
    }

    void ProcessHot(
        TSpaceOperation& spaceOp,
        const TCacheTierView& tier,
        EHotLevel level,
        TCacheItem item) noexcept;

    bool ProcessBatch(TSpaceOperation& spaceOp, const TCacheTierView& tier) noexcept;

private:
    static Y_FORCE_INLINE bool TakeHotFrequency(
        THandle& handle,
        TCacheItem item,
        ECacheTier expectedTier,
        THandleState& state,
        ui8& frequency) noexcept;

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }
};

} // namespace NKikimr::NSharedCache
