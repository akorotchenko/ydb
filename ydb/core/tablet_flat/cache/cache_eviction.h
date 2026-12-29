#pragma once

#include "cache_hot_policy.h"
#include "cache_cold_policy.h"
#include "cache_memory.h"
#include "cache_space.h"
#include "cache_traits.h"

#include <array>
#include <atomic>
#include <optional>

namespace NKikimr::NSharedCache {

class TCollection;

template <class TTraits>
class TCacheItemRefImpl;
template <class TTraits>
class TOperationItemRef;

class TInMemoryReclaimScan {
public:
    bool HasMore() const noexcept {
        return ChunksRemaining_ != 0;
    }

    void Reset() noexcept {
        Generation_ = Max<ui64>();
        ChunksRemaining_ = 0;
    }

private:
    template <class TTraits>
    friend class TCacheEviction;

    ui64 Generation_ = Max<ui64>();
    ui64 HotSlots_ = 0;
    ui64 ChunksRemaining_ = 0;
    ui64 ColdPosition_ = 0;
    ui64 HotPosition_ = 0;
};

template <class TTraits>
class TCacheEviction {
public:
    using TOperation = TCacheEvictionOperation<TTraits>;

    Y_FORCE_INLINE TOperation BindOperation(TSpaceOperation& spaceOp) noexcept {
        return { spaceOp };
    }

    // Policy resizing and maintenance
    bool UpdateInMemoryLimit(ui64 limit) noexcept;
    ui64 InMemoryLimit() const noexcept;
    ui64 InMemoryAllocation() const noexcept;
    void SetInMemoryAllocation(ui64 bytes) noexcept;
    bool ReclaimRegularTo(
        TSpaceOperation& spaceOp,
        ui64 regularTarget,
        ui64 stepBytes,
        TInMemoryReclaimScan* scan) noexcept;
    bool ReclaimRegularForInMemory(
        TSpaceOperation& spaceOp,
        ui64 bytes,
        ui64 stepBytes,
        TInMemoryReclaimScan* scan) noexcept;
    bool
    ReclaimStaleInMemory(TSpaceOperation& spaceOp, ui64 bytes, TInMemoryReclaimScan* scan) noexcept;
    void RefreshInMemoryLimits() noexcept;

    void MarkSoftLimitPressure() noexcept {
        SoftLimitPressure_.store(true, std::memory_order_relaxed);
    }

    bool NeedsInMemoryTrim() const noexcept {
        return Cache().Memory_.InMemoryOverLimit(InMemoryAllocation());
    }

    bool HasInMemoryWork() const noexcept {
        return InMemoryRequestedBytes_.load(std::memory_order_relaxed) != 0
            || Cache().Memory_.InMemoryOwnedPages() != 0;
    }

    ui64 EvictableByteBudget() const noexcept {
        const ui64 softLimit = Cache().RetentionLimit();
        return softLimit - Min(softLimit, Cache().Memory_.Residency.Sticky().Bytes());
    }

private:
    friend class TCacheEvictionOperation<TTraits>;
    friend class TCacheHotPolicy<TTraits>;
    friend class TCacheColdPolicy<TTraits>;
    friend class TCacheTestAccess;

    // Placement reconciliation
    bool WantsInMemoryPage(TSpaceOperation& spaceOp, const THandle& page) noexcept;
    bool ReconcilePage(TSpaceOperation& spaceOp, TCacheItemRefImpl<TTraits>& owner) noexcept;
    bool TouchPage(TSpaceOperation& spaceOp, TCacheItemRefImpl<TTraits>& owner) noexcept;
    TInMemoryReservation ReserveInMemoryForDemand(TSpaceOperation& spaceOp, ui64 bytes) noexcept;

    template <bool Demand, bool Reclaim = false>
    bool ApplyPageCacheMode(
        TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>& owner,
        bool demoteHot = true) noexcept;

    Y_FORCE_INLINE bool CanReTier(THandleState source) const noexcept {
        return source.IsPageKind()
            && (source.Tier() != ECacheTier::Regular
                || (HasInMemoryWork()
                    && Cache().Memory_.CanReserveInMemory(1, 1, InMemoryLimit())));
    }

    bool TryReTier(TSpaceOperation& spaceOp, TCacheItem item, THandleState source) noexcept;
    void PutInInMemory(
        TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>& owner,
        THandleState moved,
        ui32 coldEpoch) noexcept;

    // Hot routing and eviction
    void
    RouteHot(TSpaceOperation& spaceOp, ECacheTier tier, EHotLevel level, TCacheItem item) noexcept;
    void RouteHot(TSpaceOperation& spaceOp, EHotLevel level, TCacheItem item) noexcept;
    void RouteOwnedHot(
        TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>& owner,
        EHotLevel level) noexcept;
    void RoutePublishedHot(
        TSpaceOperation& spaceOp,
        TCacheItem item,
        std::optional<ECacheTier> tier,
        EHotLevel level) noexcept;
    void ReconcileAfterReady(
        TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>& owner,
        bool preload) noexcept;
    void AccountHotDemotion(THandleState before, ui64 bytes) noexcept;

    // The caller keeps its owner while Hot retention is removed
    bool TryEvictHot(
        THandle& handle,
        THandleState state,
        const TCacheItemRefImpl<TTraits>& owner) noexcept;
    bool TryEvictHot(
        THandle& handle,
        THandleState state,
        TOperationItemRef<TTraits>& owner) noexcept;

    Y_FORCE_INLINE void ProcessHot(
        TSpaceOperation& spaceOp,
        ECacheTier tier,
        EHotLevel level,
        TCacheItem item) noexcept
    {
        Cache().HotPolicy().ProcessHot(spaceOp, spaceOp.View().Tiers[tier], level, item);
    }

    bool EvictFromHot(TSpaceOperation& spaceOp, ui32 index) noexcept;
    bool EvictFromHot(TSpaceOperation& spaceOp, TCacheItem item, ECacheTier expectedTier) noexcept;
    bool PromoteCold(TSpaceOperation& spaceOp, TCacheItem item, bool force = false) noexcept;

    Y_FORCE_INLINE bool ProcessHotAtMinimum(
        TSpaceOperation& spaceOp,
        ECacheTier tier = ECacheTier::Regular) noexcept
    {
        return Cache().HotPolicy().ProcessBatch(spaceOp, spaceOp.View().Tiers[tier]);
    }

    // Cold routing and reclamation
    void FinishErase(
        TSpaceOperation& spaceOp,
        TCacheItem item,
        EItemKind kind,
        TCollection* owner) noexcept;
    bool EraseCold(TSpaceOperation& spaceOp, TColdCacheItem item, ECacheTier expectedTier) noexcept;

    Y_FORCE_INLINE void
    PublishCold(TSpaceOperation& spaceOp, TCacheItem item, ECacheTier tier) noexcept
    {
        Cache().ColdPolicy().PublishCold(spaceOp, spaceOp.View().Tiers[tier], item);
    }

    Y_FORCE_INLINE void
    RouteCold(TSpaceOperation& spaceOp, ECacheTier tier, TColdCacheItem item) noexcept
    {
        Cache().ColdPolicy().RouteCold(spaceOp, spaceOp.View().Tiers[tier], item);
    }

    Y_FORCE_INLINE bool ReclaimCold(
        TSpaceOperation& spaceOp,
        ECacheTier tier = ECacheTier::Regular) noexcept
    {
        return Cache().ColdPolicy().Reclaim(spaceOp, spaceOp.View().Tiers[tier]);
    }

    // Policy resizing and maintenance
    bool TrimInMemory(TSpaceOperation& spaceOp, TInMemoryReclaimScan* scan) noexcept;
    bool ReclaimForInMemoryPreload(
        TSpaceOperation& spaceOp,
        ECacheTier source,
        TInMemoryReclaimScan* scan,
        ui64 bytes,
        ui64 stepBytes,
        ui64 regularTarget = Max<ui64>(),
        bool trimInMemory = false) noexcept;
    bool TryReclaimPage(
        TSpaceOperation& spaceOp,
        ECacheTier source,
        ui64 raw,
        bool cold,
        ui64* aged = nullptr,
        bool trimInMemory = false) noexcept;
    static ui64 FractionCeil(ui64 value, double fraction) noexcept;

    static Y_FORCE_INLINE bool ExceedsLimit(ui64 usage, ui64 limit, ui64 bytes) noexcept {
        return usage + bytes > limit;
    }

    // Cooperative reclamation: takes a cold entry and, when cold is empty, lets EnforceCurrentLimit move the
    // hot/cold boundary so that the coldest hot entries become reclaimable.
    bool Reclaim(TSpaceOperation& spaceOp, ui64 bytes = 0) noexcept;
    bool
    ReclaimToLimits(TSpaceOperation& spaceOp, ui64 softLimit, ui32 step, ui64 bytes = 0) noexcept;

    Y_FORCE_INLINE ui32 MinimumHotSlots(ECacheTier tier) const noexcept {
        return Cache().Policy_.HotMinimums(HasInMemoryWork())[tier];
    }

    ui32 ShrinkHotTarget(ui32 effectiveHotSlots, ui32 step, ui32 minimum) const noexcept;
    ui32 GrowHotTarget(
        const TSpaceOperation& spaceOp,
        ECacheTier tier,
        ui32 effectiveHotSlots,
        ui32 step) const noexcept;
    ui32 HotResizeStep(ui32 effectiveHotSlots) const noexcept;
    bool DrainHotResize(TSpaceOperation& spaceOp) noexcept;
    bool EnforceCurrentLimit(
        TSpaceOperation& spaceOp,
        ui64 bytes = 0,
        bool forceShrinkHot = false) noexcept;

private:
    // Dependencies
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }

    // Controller state
    std::atomic<ui64> InMemoryRequestedBytes_{ 0 };
    std::atomic<ui64> InMemoryAllocatedBytes_{ Max<ui64>() };
    std::array<std::atomic<ui64>, CacheTierCount> ColdGrowthCursor_{};
    std::array<std::atomic<ui64>, CacheTierCount> HotGrowthCursor_{};
    std::atomic<bool> SoftLimitPressure_{ false };
    std::atomic<ui64> ObservedInMemoryLimit_{ 0 };
};

// Leave operation constructors implicitly instantiated
template <class TTraits>
class TCacheEvictionOperation {
public:
    // Placement reconciliation
    Y_FORCE_INLINE bool WantsInMemoryPage(const THandle& page) noexcept {
        return Cache().Eviction().WantsInMemoryPage(SpaceOp_, page);
    }

    Y_FORCE_INLINE bool ReconcilePage(TCacheItemRefImpl<TTraits>& owner) noexcept {
        return Cache().Eviction().ReconcilePage(SpaceOp_, owner);
    }

    Y_FORCE_INLINE bool TouchPage(TCacheItemRefImpl<TTraits>& owner) noexcept {
        return Cache().Eviction().TouchPage(SpaceOp_, owner);
    }

    Y_FORCE_INLINE TInMemoryReservation ReserveInMemoryForDemand(ui64 bytes) noexcept {
        return Cache().Eviction().ReserveInMemoryForDemand(SpaceOp_, bytes);
    }

    // Hot routing and eviction
    Y_FORCE_INLINE void RouteHot(EHotLevel level, TCacheItem item) noexcept {
        Cache().Eviction().RouteHot(SpaceOp_, level, item);
    }

    Y_FORCE_INLINE void RouteHot(ECacheTier tier, EHotLevel level, TCacheItem item) noexcept {
        Cache().Eviction().RouteHot(SpaceOp_, tier, level, item);
    }

    Y_FORCE_INLINE void
    RoutePublishedHot(TCacheItem item, ECacheTier tier, EHotLevel level) noexcept {
        Cache().Eviction().RoutePublishedHot(SpaceOp_, item, tier, level);
    }

    Y_FORCE_INLINE void ReconcileAfterReady(
        TCacheItemRefImpl<TTraits>& owner,
        bool preload) noexcept
    {
        Cache().Eviction().ReconcileAfterReady(SpaceOp_, owner, preload);
    }

    Y_FORCE_INLINE void RouteOwnedHot(TCacheItemRefImpl<TTraits>& owner, EHotLevel level) noexcept {
        Cache().Eviction().RouteOwnedHot(SpaceOp_, owner, level);
    }

    Y_FORCE_INLINE void ProcessHot(EHotLevel level, TCacheItem item) noexcept {
        Cache().Eviction().ProcessHot(SpaceOp_, ECacheTier::Regular, level, item);
    }

    Y_FORCE_INLINE bool EvictFromHot(ui32 index) noexcept {
        return Cache().Eviction().EvictFromHot(SpaceOp_, index);
    }

    Y_FORCE_INLINE bool EvictFromHot(TCacheItem item) noexcept {
        return Cache().Eviction().EvictFromHot(SpaceOp_, item, ECacheTier::Regular);
    }

    Y_FORCE_INLINE bool PromoteCold(TCacheItem item, bool force = false) noexcept {
        return Cache().Eviction().PromoteCold(SpaceOp_, item, force);
    }

    Y_FORCE_INLINE bool ProcessHotAtMinimum(ECacheTier tier = ECacheTier::Regular) noexcept {
        return Cache().Eviction().ProcessHotAtMinimum(SpaceOp_, tier);
    }

    // Cold routing and reclamation
    Y_FORCE_INLINE void FinishPageErase(TCacheItem item) noexcept {
        Cache().InvokeHook(ECacheHookPoint::AfterTombstoneOwnerClaim, item);
        auto& handle = SpaceOp_.Handles()[item.Index()];
        auto* owner = Cache().CollectionOps().BindOperation(SpaceOp_).PageCollection(handle);
        Cache().Eviction().FinishErase(SpaceOp_, item, EItemKind::Page, owner);
    }

    Y_FORCE_INLINE bool EraseCold(TColdCacheItem item, ECacheTier expectedTier) noexcept {
        return Cache().Eviction().EraseCold(SpaceOp_, item, expectedTier);
    }

    Y_FORCE_INLINE void RouteCold(ECacheTier tier, TColdCacheItem item) noexcept {
        Cache().Eviction().RouteCold(SpaceOp_, tier, item);
    }

    Y_FORCE_INLINE void PublishCold(TCacheItem cacheItem, ECacheTier tier) noexcept {
        Cache().Eviction().PublishCold(SpaceOp_, cacheItem, tier);
    }

    Y_FORCE_INLINE bool ReclaimCold(ECacheTier tier = ECacheTier::Regular) noexcept {
        return Cache().Eviction().ReclaimCold(SpaceOp_, tier);
    }

    // Policy resizing and maintenance
    Y_FORCE_INLINE bool TrimInMemory(TInMemoryReclaimScan* scan = nullptr) noexcept {
        return Cache().Eviction().TrimInMemory(SpaceOp_, scan);
    }

    Y_FORCE_INLINE bool Reclaim(ui64 bytes = 0) noexcept {
        return Cache().Eviction().Reclaim(SpaceOp_, bytes);
    }

    Y_FORCE_INLINE bool ReclaimToLimits(ui64 softLimit, ui32 step, ui64 bytes = 0) noexcept {
        return Cache().Eviction().ReclaimToLimits(SpaceOp_, softLimit, step, bytes);
    }

    Y_FORCE_INLINE bool EnforceCurrentLimit(ui64 bytes = 0, bool forceShrinkHot = false) noexcept {
        return Cache().Eviction().EnforceCurrentLimit(SpaceOp_, bytes, forceShrinkHot);
    }

    Y_FORCE_INLINE bool DrainHotResize() noexcept {
        return Cache().Eviction().DrainHotResize(SpaceOp_);
    }

private:
    friend class TCacheEviction<TTraits>;
    friend class TCacheImpl<TTraits>;
    friend class TCacheOperationView<TTraits>;

    Y_FORCE_INLINE TCacheEvictionOperation(TSpaceOperation& spaceOp) noexcept
        : SpaceOp_(spaceOp)
    {}

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() const noexcept {
        return TCacheImpl<TTraits>::FromSpace(*SpaceOp_.View().Space);
    }

    TSpaceOperation& SpaceOp_;
};

} // namespace NKikimr::NSharedCache
