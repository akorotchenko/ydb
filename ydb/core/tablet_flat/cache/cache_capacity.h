#pragma once

#include "cache_space.h"

#include <atomic>

namespace NKikimr::NSharedCache {

enum class EShrinkCutStatus {
    Blocked,
    Progress,
    Complete,
};

template <class TTraits>
class TCacheCapacity {
public:
    explicit TCacheCapacity(const TCacheCapacityConfig& config) noexcept
        : TargetHandleCount_(config.HandleCount())
        , Target_(config)
    {}

    Y_FORCE_INLINE void SetTarget(const TCacheCapacityConfig& target) noexcept {
        Target_ = target;
        TargetHandleCount_.store(target.HandleCount(), std::memory_order_relaxed);
    }

    void RequestTierRebalance() noexcept {
        TierRebalanceRequested_.store(true, std::memory_order_release);
    }

    bool StartTransition() noexcept;
    bool RunMaintenance() noexcept;

    bool NeedsMaintenance() const noexcept {
        return Transition_.Phase() != ETransitionPhase::Idle
            || Cache().Space().CurrentConfiguration().HandleCount() != TargetHandleCount()
            || Cache().Space().CurrentConfiguration().Tiers != Target_.Tiers
            || TierRebalanceRequested_.load(std::memory_order_acquire)
            || TargetInMemoryActive_.load(std::memory_order_relaxed)
            != Cache().Eviction().HasInMemoryWork();
    }

    ui64 TargetHandleCount() const noexcept {
        return TargetHandleCount_.load(std::memory_order_relaxed);
    }

private:
    friend class TCacheTestAccess;

    // Capacity transitions
    EPrepareResult PrepareTransition(
        const TCacheCapacityConfig& target,
        TTransition& transition) noexcept;

    bool PrepareReceiver(TTransition& transition) noexcept;
    bool PublishMigrationView(TTransition& transition) noexcept;

    Y_FORCE_INLINE bool TryDrainTransition(TTransition& transition) noexcept {
        return Cache().Space().TryDrainTransition(transition);
    }

    bool PublishFinalView(TTransition& transition) noexcept;
    bool AppendFreeHandles(TTransition& transition) noexcept;
    bool FinalDrain(TTransition& transition) noexcept;

    Y_FORCE_INLINE bool TryReleaseTransition(TTransition& transition) noexcept {
        return Cache().Space().TryReleaseTransition(transition);
    }

    bool CommitTransition(TTransition& transition) noexcept;
    bool AbandonTransition(TTransition& transition) noexcept;

    // Bucket transitions
    bool AdvanceBucketResize() noexcept;

    // Shrink work
    EShrinkCutStatus ReclaimShrinkCut() noexcept;

private:
    // Dependencies
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }

    // Capacity state
    std::atomic<ui64> TargetHandleCount_;
    TCacheCapacityConfig Target_;
    TTransition Transition_;
    std::atomic<bool> TierRebalanceRequested_{ true };
    std::atomic<bool> TargetInMemoryActive_{ false };
};

} // namespace NKikimr::NSharedCache
