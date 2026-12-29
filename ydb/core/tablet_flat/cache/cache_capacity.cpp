#include "cache_capacity.h"
#include "cache.h"

#include <algorithm>

namespace NKikimr::NSharedCache {

template <class TTraits>
EPrepareResult TCacheCapacity<TTraits>::PrepareTransition(
    const TCacheCapacityConfig& target,
    TTransition& transition) noexcept
{
    Y_ABORT_UNLESS(transition.Phase() == ETransitionPhase::Idle);
    auto hotResizeGuard = Cache().HotResize_.TryLock();
    if (!hotResizeGuard || !Cache().HotResize_.ClaimCapacityTransition(transition)) {
        return EPrepareResult::Rejected;
    }
    const ui64 currentStaticBytes = Cache().Space().CurrentConfiguration().StaticBytes;
    const ui64 staticDeltaBytes =
        target.StaticBytes > currentStaticBytes ? target.StaticBytes - currentStaticBytes : 0;
    if (staticDeltaBytes != 0) {
        Cache().Memory_.PrepareStaticResize(staticDeltaBytes);
    }
    const EPrepareResult result = Cache().Space().PrepareTransition(target, transition);
    if (result != EPrepareResult::Rejected) {
        return result;
    }
    if (staticDeltaBytes != 0) {
        Cache().Memory_.CancelStaticResize(staticDeltaBytes);
    }
    Cache().HotResize_.ReleaseCapacityTransition(transition);
    return EPrepareResult::Rejected;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::PrepareReceiver(TTransition& transition) noexcept {
    if (auto guard = Cache().HotResize_.TryLock()) {
        if (Cache().HotResize_.OwnsCapacityTransition(transition)) {
            return Cache().Space().PrepareReceiver(transition);
        }
    }
    return false;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::PublishMigrationView(TTransition& transition) noexcept {
    if (auto hotResizeGuard = Cache().HotResize_.TryLock()) {
        if (Cache().HotResize_.OwnsCapacityTransition(transition)) {
            return Cache().Space().PublishMigrationView(transition);
        }
    }
    return false;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::PublishFinalView(TTransition& transition) noexcept {
    bool published = false;
    if (auto hotResizeGuard = Cache().HotResize_.TryLock()) {
        if (!Cache().HotResize_.OwnsCapacityTransition(transition)) {
            return false;
        }
        if (Cache().HotResize_.Phase() == EHotResizePhase::Cut) {
            auto spaceOp = Cache().Space().BeginOperation();
            Cache().Eviction().BindOperation(spaceOp).DrainHotResize();
        }
        if (Cache().HotResize_.Phase() != EHotResizePhase::Idle) {
            return false;
        }
        published = Cache().Space().PublishFinalView(transition);
    }
    if (published
        && transition.TargetConfiguration().HandleCount()
            > transition.OldConfiguration().HandleCount())
    {
        Cache().NotifyResourcesAvailable();
    }
    return published;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::AppendFreeHandles(TTransition& transition) noexcept {
    if (!Cache().Space().AppendFreeHandles(transition)) {
        return false;
    }
    Cache().NotifyResourcesAvailable();
    return true;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::StartTransition() noexcept {
    if (Transition_.Phase() != ETransitionPhase::Idle) {
        return false;
    }
    TierRebalanceRequested_.exchange(false, std::memory_order_acq_rel);
    const bool inMemoryActive = Cache().Eviction().HasInMemoryWork();
    TargetInMemoryActive_.store(inMemoryActive, std::memory_order_relaxed);
    const auto minimums = Cache().Policy_.HotMinimums(inMemoryActive);
    const auto& current = Cache().Space().CurrentConfiguration();
    const ui64 budget = Cache().Eviction().EvictableByteBudget();
    const double share = budget
        ? static_cast<double>(Min(budget, Cache().Eviction().InMemoryAllocation()))
            / static_cast<double>(budget)
        : 0.0;
    const ui64 hot = Target_.HotSlotCount();
    const ui64 cold = Target_.HandleCount();
    const ui64 inMemoryHot = std::clamp<ui64>(
        static_cast<ui64>(hot * share), minimums[ECacheTier::InMemory],
        hot - minimums[ECacheTier::Regular]);
    // Cold must also accommodate Hot demotion from the admitted Keep working set
    const ui64 inMemoryPages =
        Min(Cache().Memory_.InMemoryOwnedPages(),
            Cache().Memory_.Residency.Hot(ECacheTier::InMemory).Pages()
                + Cache().Memory_.Residency.Cold(ECacheTier::InMemory).Pages()
                + Cache().Memory_.Residency.Tier(ECacheTier::InMemory).Pending.Pages());
    const ui64 inMemoryCold =
        std::clamp<ui64>(Max(static_cast<ui64>(cold * share), inMemoryPages), 1, cold - 1);
    Target_.Tiers = {
        TCacheTierCapacity{ hot - inMemoryHot, cold - inMemoryCold },
        TCacheTierCapacity{ inMemoryHot, inMemoryCold },
    };
    if (current.AddressBits == Target_.AddressBits) {
        return current.Tiers != Target_.Tiers
            && PrepareTransition(Target_, Transition_) == EPrepareResult::Prepared;
    }
    const bool growing = current.AddressBits < Target_.AddressBits;
    const ui8 nextBits = growing ? current.AddressBits + 1 : current.AddressBits - 1;
    TCacheCapacityConfig next;
    if (!TryCalculateCacheFootprint(
            nextBits, current.ExpectedPageSize, current.FixedBytes, Cache().Space().HazardCount(),
            next))
    {
        return false;
    }
    // Capacity changes stay monotone; the following same-address transfer adjusts the share
    const ui64 scaledHot = growing ? current.Tiers[ECacheTier::InMemory].HotSlots * 2
                                   : current.Tiers[ECacheTier::InMemory].HotSlots / 2;
    const ui64 scaledCold = growing ? current.Tiers[ECacheTier::InMemory].ColdSlots * 2
                                    : current.Tiers[ECacheTier::InMemory].ColdSlots / 2;
    const ui64 nextInMemoryHot =
        std::clamp<ui64>(scaledHot, HotLevelCount, next.HotSlotCount() - HotLevelCount);
    const ui64 nextInMemoryCold = std::clamp<ui64>(scaledCold, 1, next.HandleCount() - 1);
    next.Tiers = {
        TCacheTierCapacity{
            next.HotSlotCount() - nextInMemoryHot,
            next.HandleCount() - nextInMemoryCold,
        },
        TCacheTierCapacity{ nextInMemoryHot, nextInMemoryCold },
    };
    next.Limit = Cache().Memory_.HardLimit();
    return PrepareTransition(next, Transition_) == EPrepareResult::Prepared;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::FinalDrain(TTransition& transition) noexcept {
    auto spaceOp = Cache().Space().BeginOperation();
    auto evictionOp = Cache().Eviction().BindOperation(spaceOp);
    return Cache().Space().FinalDrain(
        transition,
        [&](ECacheTier tier, EHotLevel level, ui64 raw) noexcept {
            evictionOp.RouteHot(tier, level, TCacheItem::FromRaw(raw));
        },
        [&](ECacheTier tier, ui64 raw) noexcept {
            spaceOp.View().Tiers[tier].Rings->RemoveColdEntry();
            evictionOp.RouteCold(tier, TColdCacheItem::FromRaw(raw));
        });
}

template <class TTraits>
bool TCacheCapacity<TTraits>::CommitTransition(TTransition& transition) noexcept {
    auto hotResizeGuard = Cache().HotResize_.TryLock();
    if (!hotResizeGuard || !Cache().HotResize_.OwnsCapacityTransition(transition)) {
        return false;
    }
    const ui64 oldStaticBytes = transition.OldConfiguration().StaticBytes;
    const ui64 targetStaticBytes = transition.TargetConfiguration().StaticBytes;
    const ui64 targetLimit = transition.TargetConfiguration().Limit;
    const ui64 targetHandleCount = transition.TargetConfiguration().HandleCount();
    const bool commitTargetLimit = &transition != &Transition_;
    if (!Cache().Space().CommitTransition(transition)) {
        return false;
    }

    Cache().Memory_.CommitStaticResize(oldStaticBytes, targetStaticBytes);
    if (commitTargetLimit) {
        TargetHandleCount_.store(targetHandleCount, std::memory_order_relaxed);
        Cache().Memory_.SetHardLimit(targetLimit);
    }
    Cache().HotResize_.ReleaseCapacityTransition(transition);
    hotResizeGuard = {};
    Cache().RefreshSoftLimit();
    Cache().NotifyResourcesAvailable();
    return true;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::AbandonTransition(TTransition& transition) noexcept {
    auto hotResizeGuard = Cache().HotResize_.TryLock();
    if (!hotResizeGuard || !Cache().HotResize_.OwnsCapacityTransition(transition)) {
        return false;
    }
    const bool canCancel = transition.CanCancel();
    const ui64 oldStaticBytes = transition.OldConfiguration().StaticBytes;
    const ui64 targetStaticBytes = transition.TargetConfiguration().StaticBytes;
    if (!Cache().Space().AbandonTransition(transition)) {
        return false;
    }
    if (canCancel) {
        if (targetStaticBytes > oldStaticBytes) {
            const ui64 delta = targetStaticBytes - oldStaticBytes;
            Cache().Memory_.CancelStaticResize(delta);
        }
        Cache().HotResize_.ReleaseCapacityTransition(transition);
        hotResizeGuard = {};
        Cache().NotifyResourcesAvailable();
    } else {
        Cache().HotResize_.CloseCapacityTransition(transition);
    }
    return true;
}

template <class TTraits>
EShrinkCutStatus TCacheCapacity<TTraits>::ReclaimShrinkCut() noexcept {
    TTransition& transition = Transition_;
    const ui64 allocationLimit = transition.TargetConfiguration().HandleCount();
    const TCacheItem spare = Cache().Space().TakeSpareForShrink(allocationLimit);
    if (!spare.IsNull()) {
        auto spaceOp = Cache().Space().BeginOperation();
        Y_DEBUG_ABORT_UNLESS(spaceOp.Contains(spare) && spare.Index() >= allocationLimit);
        THandle& handle = spaceOp.Handles()[spare.Index()];
        const THandleState expected =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        Y_DEBUG_ABORT_UNLESS(spare.Matches(expected) && expected.IsBegin() && expected.Refs() == 0);
        handle.State.store(
            expected.WithState(EHandleState::Free).WithShrinkWaiter(false).Raw(),
            std::memory_order_release);
        return EShrinkCutStatus::Progress;
    }

    auto spaceOp = Cache().Space().BeginOperation();
    const ui64 handleCount = spaceOp.HandleCount();
    ui64& index = transition.NextWorkIndex_;
    if (index < allocationLimit || index > handleCount) {
        index = allocationLimit;
        transition.CutBlocked_ = false;
    }
    const ui64 end = Min(handleCount, index + CacheTransitionWorkBatch);
    while (index < end) {
        switch (Cache().ReclaimShrinkHandle(spaceOp, static_cast<ui32>(index))) {
            case EShrinkCutStatus::Progress:
                return EShrinkCutStatus::Progress;
            case EShrinkCutStatus::Blocked:
                transition.CutBlocked_ = true;
                break;
            case EShrinkCutStatus::Complete:
                break;
        }
        ++index;
    }
    if (index < handleCount) {
        return EShrinkCutStatus::Progress;
    }
    const bool blocked = transition.CutBlocked_;
    index = 0;
    transition.CutBlocked_ = false;
    return blocked ? EShrinkCutStatus::Blocked : EShrinkCutStatus::Complete;
}

template <class TTraits>
bool TCacheCapacity<TTraits>::AdvanceBucketResize() noexcept {
    using EResizeStep = typename TCacheTableImpl<TTraits>::EResizeStep;
    const TSpaceState spaceState = Cache().Space().CurrentSpaceState();
    if (!spaceState.Resizing()) {
        return false;
    }

    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    auto spaceOp = Cache().Space().BeginOperation();
    switch (resize.Phase()) {
        case EBucketResizePhase::Prepared: {
            const auto step = Cache().Table().PrepareBucketSplit(spaceOp);
            return step == EResizeStep::Complete
                ? Cache().Table().ActivateBucketSplitOrMerge(spaceOp) != EResizeStep::Blocked
                : step == EResizeStep::Retry;
        }

        case EBucketResizePhase::Activated:
            return Cache().Table().PublishBucketSplit(spaceOp) != EResizeStep::Blocked;

        case EBucketResizePhase::CursorPublished:
            if (resize.Direction() == EBucketResize::Shrinking) {
                return Cache().Table().CloseBucketSplit(spaceOp) != EResizeStep::Blocked;
            }
            break;

        case EBucketResizePhase::Closed:
            break;

        case EBucketResizePhase::Stable:
            return false;
    }

    const auto step = Cache().Table().RemoveBucketSplit(spaceOp);
    if (step != EResizeStep::Complete) {
        return step == EResizeStep::Retry;
    }
    return resize.Cursor() != resize.PairCount() || Cache().Space().FinishBucketResize();
}

template <class TTraits>
bool TCacheCapacity<TTraits>::RunMaintenance() noexcept {
    switch (Transition_.Phase()) {
        case ETransitionPhase::Idle:
            return StartTransition();

        case ETransitionPhase::CancelRetry:
            // OS cleanup retries yield to periodic GC instead of scheduling themselves
            AbandonTransition(Transition_);
            return false;

        case ETransitionPhase::PrepareReceiver:
        case ETransitionPhase::CancelReceiver:
            return PrepareReceiver(Transition_);

        case ETransitionPhase::Prepare:
        case ETransitionPhase::InitializeGrowth:
            return PublishMigrationView(Transition_);

        case ETransitionPhase::MigrationDrain:
            return TryDrainTransition(Transition_);

        case ETransitionPhase::Migrate: {
            const TSpaceState state = Cache().Space().CurrentSpaceState();
            if (state.Resizing()) {
                return AdvanceBucketResize();
            }
            const ui8 targetAddressBits = Transition_.TargetConfiguration().AddressBits;
            if (state.AddressBits() != targetAddressBits) {
                return Cache().Space().BeginBucketResize(targetAddressBits);
            }
            if (Transition_.OldConfiguration().AddressBits > targetAddressBits) {
                switch (ReclaimShrinkCut()) {
                    case EShrinkCutStatus::Blocked:
                        return false;
                    case EShrinkCutStatus::Progress:
                        return true;
                    case EShrinkCutStatus::Complete:
                        break;
                }
            }
            return PublishFinalView(Transition_);
        }

        case ETransitionPhase::AppendGrowth:
            return AppendFreeHandles(Transition_);

        case ETransitionPhase::FinalDrain:
            return TryDrainTransition(Transition_) && FinalDrain(Transition_);

        case ETransitionPhase::Release:
        case ETransitionPhase::ReleaseRetry:
            return TryReleaseTransition(Transition_);

        case ETransitionPhase::Commit:
            return CommitTransition(Transition_);

        case ETransitionPhase::PublishMigration:
        case ETransitionPhase::AbandonedForShutdown:
            return false;
    }
    Y_UNREACHABLE();
}

// Capacity component is instantiated here for both trait variants
template class TCacheCapacity<TProdTraits>;
template class TCacheCapacity<TTestTraits>;

} // namespace NKikimr::NSharedCache
