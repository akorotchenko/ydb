#include "cache_space.h"

#include <new>

namespace NKikimr::NSharedCache {

bool TTransition::CanCancel() const noexcept {
    return Step_ != EStep::Receiver
        && (Phase_ == ETransitionPhase::Prepare
            || Phase_ == ETransitionPhase::InitializeGrowth
            || Phase_ == ETransitionPhase::CancelRetry);
}

bool TTransition::IsGrowingStep() const noexcept {
    return Step_ == EStep::Receiver
        || TargetConfiguration_.HandleCount() > OldConfiguration_.HandleCount();
}

bool THotResize::ClaimCapacityTransition(const TTransition& transition) noexcept {
    Y_DEBUG_ABORT_UNLESS(State_.load(std::memory_order_relaxed) & Locked);
    if (CapacityAbandoned_
        || CapacityTransition_
        || (Phase_ != EHotResizePhase::Idle && Phase_ != EHotResizePhase::Cut))
    {
        return false;
    }
    CapacityTransition_ = &transition;
    return true;
}

bool THotResize::OwnsCapacityTransition(const TTransition& transition) const noexcept {
    Y_DEBUG_ABORT_UNLESS(State_.load(std::memory_order_relaxed) & Locked);
    return !CapacityAbandoned_ && CapacityTransition_ == &transition;
}

void THotResize::ReleaseCapacityTransition(const TTransition& transition) noexcept {
    Y_DEBUG_ABORT_UNLESS(State_.load(std::memory_order_relaxed) & Locked);
    Y_DEBUG_ABORT_UNLESS(OwnsCapacityTransition(transition));
    CapacityTransition_ = nullptr;
}

void THotResize::CloseCapacityTransition(const TTransition& transition) noexcept {
    Y_DEBUG_ABORT_UNLESS(State_.load(std::memory_order_relaxed) & Locked);
    Y_DEBUG_ABORT_UNLESS(OwnsCapacityTransition(transition));
    CapacityAbandoned_ = true;
}

bool THotResize::CanChangeTiers() const noexcept {
    Y_DEBUG_ABORT_UNLESS(State_.load(std::memory_order_relaxed) & Locked);
    return !CapacityAbandoned_ && !CapacityTransition_ && Phase_ == EHotResizePhase::Idle;
}

bool TCacheSpace::BeginBucketResize(ui8 newAddressBits) noexcept {
    const TSpaceState spaceState = CurrentSpaceState();
    if (spaceState.Resizing()) {
        return false;
    }

    const ui8 oldAddressBits = spaceState.AddressBits();
    EBucketResize direction;
    if (newAddressBits == oldAddressBits + 1
        && newAddressBits <= ReservedCapacity_.AddressBits
        && CacheBucketCount(newAddressBits)
            <= NewestView().BucketsBytes / sizeof(std::atomic<ui64>))
    {
        direction = EBucketResize::Growing;
    } else if (newAddressBits + 1 == oldAddressBits) {
        direction = EBucketResize::Shrinking;
    } else {
        return false;
    }

    if (direction == EBucketResize::Growing) {
        std::atomic<ui64>* buckets = NewestView().Buckets;
        const ui64 oldBucketCount = CacheBucketCount(oldAddressBits);
        const ui64 newBucketCount = CacheBucketCount(newAddressBits);
        for (ui64 index = oldBucketCount; index < newBucketCount; ++index) {
            new (&buckets[index]) std::atomic<ui64>(0);
        }
    }

    BucketResizeState_.store(
        TBucketResizeState::Make(direction, EBucketResizePhase::Prepared, oldAddressBits).Raw(),
        std::memory_order_relaxed);
    SpaceState_.store(spaceState.BeginResize().Raw(), std::memory_order_release);
    return true;
}

bool TCacheSpace::AdvanceBucketResizePhase(EBucketResizePhase phase) noexcept {
    Y_ABORT_UNLESS(phase != EBucketResizePhase::Stable);
    if (!CurrentSpaceState().Resizing()) {
        return false;
    }
    const TBucketResizeState state =
        TBucketResizeState::FromRaw(BucketResizeState_.load(std::memory_order_acquire));
    if (!state || static_cast<ui8>(phase) < static_cast<ui8>(state.Phase())) {
        return false;
    }
    BucketResizeState_.store(state.WithPhase(phase).Raw(), std::memory_order_release);
    return true;
}

bool TCacheSpace::PublishBucketResizeCursor(ui32 cursor) noexcept {
    if (!CurrentSpaceState().Resizing()) {
        return false;
    }
    const TBucketResizeState state =
        TBucketResizeState::FromRaw(BucketResizeState_.load(std::memory_order_acquire));
    if (!state
        || state.Phase() != EBucketResizePhase::Activated
        || cursor > state.PairCount()
        || cursor < state.Cursor())
    {
        return false;
    }
    BucketResizeState_.store(
        state.WithCursorAndPhase(cursor, EBucketResizePhase::CursorPublished).Raw(),
        std::memory_order_release);
    return true;
}

bool TCacheSpace::PrepareNextBucketResizePair() noexcept {
    if (!CurrentSpaceState().Resizing()) {
        return false;
    }
    const TBucketResizeState state =
        TBucketResizeState::FromRaw(BucketResizeState_.load(std::memory_order_acquire));
    if (!state
        || state.Cursor() >= state.PairCount()
        || (state.Phase() != EBucketResizePhase::CursorPublished
            && state.Phase() != EBucketResizePhase::Closed))
    {
        return false;
    }
    BucketResizeState_.store(
        state.WithPhase(EBucketResizePhase::Prepared).Raw(), std::memory_order_release);
    return true;
}

bool TCacheSpace::FinishBucketResize() noexcept {
    const TSpaceState spaceState = CurrentSpaceState();
    if (!spaceState.Resizing()) {
        return false;
    }
    const TBucketResizeState state =
        TBucketResizeState::FromRaw(BucketResizeState_.load(std::memory_order_acquire));
    const ui32 pairCount = state.PairCount();
    if (!state
        || state.Cursor() != pairCount
        || (state.Direction() == EBucketResize::Shrinking
            && state.Phase() != EBucketResizePhase::Closed)
        || (state.Direction() == EBucketResize::Growing
            && state.Phase() != EBucketResizePhase::CursorPublished))
    {
        return false;
    }

    SpaceState_.store(
        spaceState.WithAddressBits(state.NewAddressBits()).Raw(), std::memory_order_release);
    return true;
}

bool TCacheSpace::AdvanceSpaceGeneration() noexcept {
    const TSpaceState current = CurrentSpaceState();
    Y_ABORT_UNLESS(current.Generation() < MaxSpaceGeneration);
    ui32 cursor = 0;
    if (!TryDrainBefore(current.Generation(), cursor)) {
        return false;
    }
    const TSpaceState next = current.WithGeneration(current.Generation() + 1);
    PrepareView(next, SpaceView(current));
    SpaceState_.store(next.Raw(), std::memory_order_release);
    return true;
}

bool TCacheSpace::BeginHotResize(
    ECacheTier tier,
    ui32 targetEffectiveHotSlots,
    THotResize& resize) noexcept
{
    const ui64 currentEffectiveHotSlots = EffectiveHotSlots(tier);
    const ui64 maximumHotSlots = SpaceView(CurrentSpaceState()).Tiers[tier].HotStorage.SlotCount;
    if (resize.Phase_ != EHotResizePhase::Idle
        || !THotRingLayout{ targetEffectiveHotSlots }.IsValid()
        || targetEffectiveHotSlots > maximumHotSlots
        || targetEffectiveHotSlots == currentEffectiveHotSlots)
    {
        return false;
    }

    resize.Tier_ = tier;
    resize.OldEffectiveHotSlots_ = currentEffectiveHotSlots;
    resize.NextCutSlot_ = targetEffectiveHotSlots;
    EffectiveHotSlots_[tier].store(targetEffectiveHotSlots, std::memory_order_release);
    if (targetEffectiveHotSlots < currentEffectiveHotSlots) {
        resize.Phase_ = EHotResizePhase::Cut;
    } else {
        resize.Reset();
    }
    return true;
}

bool TCacheSpace::DrainHotResize(THotResize& resize, ui32& level, ui64& raw) noexcept {
    if (resize.Phase_ != EHotResizePhase::Cut
        || resize.NextCutSlot_ >= resize.OldEffectiveHotSlots_)
    {
        return false;
    }

    const ui64 slot = resize.NextCutSlot_++;
    level = HotLevelForSlot(slot, resize.OldEffectiveHotSlots_);
    raw = NewestView().Tiers[resize.Tier_].HotStorage.Slots[slot].exchange(
        0, std::memory_order_acq_rel);
    if (resize.NextCutSlot_ == resize.OldEffectiveHotSlots_) {
        resize.Reset();
    }
    return true;
}

EPrepareResult TCacheSpace::PrepareTransition(
    const TCacheCapacityConfig& target,
    TTransition& transition) noexcept
{
    return PrepareTransitionImpl<false>(target, transition, {});
}

EPrepareResult TCacheSpace::PrepareTransitionWithHook(
    const TCacheCapacityConfig& target,
    TTransition& transition,
    TPrepareHook hook) noexcept
{
    return PrepareTransitionImpl<true>(target, transition, hook);
}

template <bool WithHook>
EPrepareResult TCacheSpace::PrepareTransitionImpl(
    const TCacheCapacityConfig& target,
    TTransition& transition,
    TPrepareHook hook) noexcept
{
    Y_ABORT_UNLESS(transition.Phase_ == ETransitionPhase::Idle);
    const TSpaceState spaceState = CurrentSpaceState();
    const TSpaceView& current = SpaceView(spaceState);
    if (target.AddressBits < MinCacheAddressBits
        || target.AddressBits > MaxCacheAddressBits
        || target.AddressBits > ReservedCapacity_.AddressBits
        || target.ExpectedPageSize != ReservedCapacity_.ExpectedPageSize
        || target.StaticBytes > ReservedCapacity_.StaticBytes
        || current.HandleCount != Capacity_.HandleCount()
        || current.AllocationLimit != Capacity_.HandleCount()
        || spaceState.Resizing()
        || spaceState.AddressBits() != Capacity_.AddressBits
        || !target.HasValidTierCapacity())
    {
        return EPrepareResult::Rejected;
    }

    const bool transfer = target.AddressBits == Capacity_.AddressBits;
    const ui32 generations = transfer ? 4 : 2;
    if ((transfer
         && (target.Tiers == Capacity_.Tiers || target.StaticBytes != Capacity_.StaticBytes))
        || spaceState.Generation() > MaxSpaceGeneration - generations)
    {
        return EPrepareResult::Rejected;
    }

    const bool growing = target.HandleCount() > Capacity_.HandleCount();
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        const auto& old = Capacity_.Tiers[tier];
        const auto& next = target.Tiers[tier];
        // Share transfers cut donors first; ordinary capacity changes remain monotone
        if ((old.HotSlots == 0) != (next.HotSlots == 0)
            || (!transfer
                && (growing ? next.HotSlots < old.HotSlots || next.ColdSlots < old.ColdSlots
                            : next.HotSlots > old.HotSlots || next.ColdSlots > old.ColdSlots)))
        {
            return EPrepareResult::Rejected;
        }
    }

    // Save ownership and intended extents before any mapping can leave partial work
    transition.PreparedView_ = MakeHolder<TSpaceView>();
    auto& view = *transition.PreparedView_;
    SetTierSlotCounts(view, target);
    transition.Step_ = transfer ? TTransition::EStep::Donor : TTransition::EStep::Capacity;
    if (transfer) {
        for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
            view.Tiers[tier].HotStorage.SlotCount =
                Min(Capacity_.Tiers[tier].HotSlots, target.Tiers[tier].HotSlots);
            view.Tiers[tier].ColdStorage.SlotCount =
                Min(Capacity_.Tiers[tier].ColdSlots, target.Tiers[tier].ColdSlots);
        }
    }
    transition.Phase_ = ETransitionPhase::Prepare;
    transition.Generation_ = spaceState.Generation();
    transition.OldConfiguration_ = Capacity_;
    transition.TargetConfiguration_ = target;
    transition.ResizeDeltaBits_ = Capacity_.AddressBits < target.AddressBits
        ? target.AddressBits - Capacity_.AddressBits
        : Capacity_.AddressBits - target.AddressBits;
    transition.ReleaseStage_ = ESpaceMap::Handles;
    if (!PrepareMappings<WithHook>(transition, hook)) {
        transition.Phase_ = ETransitionPhase::CancelRetry;
        if (CancelPreparedView(transition)) {
            transition.Reset();
            return EPrepareResult::Rejected;
        }
        return EPrepareResult::CleanupPending;
    }
    transition.ReleaseStage_ = ESpaceMap::Done;
    return EPrepareResult::Prepared;
}

template <bool WithHook>
bool TCacheSpace::PrepareMappings(TTransition& transition, TPrepareHook hook) noexcept {
    const auto& target = transition.TargetConfiguration_;
    auto& view = *transition.PreparedView_;
    std::array<size_t, static_cast<size_t>(ESpaceMap::Done)> sizes;
    if (!TryMappingSize(
            target.HandleCount(), sizeof(THandle), sizes[static_cast<size_t>(ESpaceMap::Handles)])
        || !TryMappingSize(
            target.BucketCount(), sizeof(std::atomic<ui64>),
            sizes[static_cast<size_t>(ESpaceMap::Buckets)])
        || !TryMappingSize(
            target.HandleCount(), sizeof(std::atomic<ui64>),
            sizes[static_cast<size_t>(ESpaceMap::Free)]))
    {
        return false;
    }

    for (auto mapping : {
        ESpaceMap::RegularHot,
        ESpaceMap::RegularCold,
        ESpaceMap::InMemoryHot,
        ESpaceMap::InMemoryCold,
    })
    {
        const auto& ring = RingStorage(view, mapping);
        if (!TryMappingSize(
                ring.SlotCount, sizeof(std::atomic<ui64>), sizes[static_cast<size_t>(mapping)]))
        {
            return false;
        }
    }

    const auto prepare = [&](ESpaceMap mapping, TSpaceMapping& owner, size_t& bytes,
                             auto*& slots) noexcept
    {
        if constexpr (WithHook) {
            if (!hook.Run(mapping)) {
                return false;
            }
        }
        bytes = sizes[static_cast<size_t>(mapping)];
        return owner && owner.PrepareResize(bytes, slots);
    };
    bool prepared = prepare(ESpaceMap::Handles, HandlesMapping_, view.HandlesBytes, view.Handles)
        && prepare(ESpaceMap::Buckets, BucketsMapping_, view.BucketsBytes, view.Buckets);
    for (auto mapping : {
        ESpaceMap::RegularHot,
        ESpaceMap::RegularCold,
        ESpaceMap::InMemoryHot,
        ESpaceMap::InMemoryCold,
    })
    {
        auto& ring = RingStorage(view, mapping);
        if (!prepared) {
            break;
        }
        if (ring.SlotCount != 0) {
            prepared = prepare(mapping, RingMapping(mapping), ring.Bytes, ring.Slots);
        }
    }
    if (!prepared || !prepare(ESpaceMap::Free, FreeMapping_, view.FreeSlotBytes, view.FreeSlots)) {
        return false;
    }
    AdviseHugePages(view.Buckets, view.BucketsBytes);
    return true;
}

bool TCacheSpace::PrepareReceiver(TTransition& transition) noexcept {
    return PrepareReceiverImpl<false>(transition, {});
}

bool TCacheSpace::PrepareReceiverWithHook(TTransition& transition, TPrepareHook hook) noexcept {
    return PrepareReceiverImpl<true>(transition, hook);
}

template <bool WithHook>
bool TCacheSpace::PrepareReceiverImpl(TTransition& transition, TPrepareHook hook) noexcept {
    if (transition.Step_ != TTransition::EStep::Receiver) {
        return false;
    }
    if (transition.Phase_ == ETransitionPhase::CancelReceiver) {
        if (CancelPreparedView(transition)) {
            transition.Phase_ = ETransitionPhase::PrepareReceiver;
        }
        // Completed cleanup still yields before another private attempt
        return false;
    }
    if (transition.Phase_ != ETransitionPhase::PrepareReceiver) {
        return false;
    }
    Y_DEBUG_ABORT_UNLESS(!transition.OldView_ && !transition.PreparedView_);
    transition.PreparedView_ = MakeHolder<TSpaceView>();
    SetTierSlotCounts(*transition.PreparedView_, transition.TargetConfiguration_);
    transition.ReleaseStage_ = ESpaceMap::Handles;
    if (!PrepareMappings<WithHook>(transition, hook)) {
        transition.Phase_ = ETransitionPhase::CancelReceiver;
        if (CancelPreparedView(transition)) {
            transition.Phase_ = ETransitionPhase::PrepareReceiver;
        }
        return false;
    }
    transition.ReleaseStage_ = ESpaceMap::Done;
    transition.NextWorkIndex_ = 0;
    transition.Phase_ = ETransitionPhase::Prepare;
    return true;
}

bool TCacheSpace::CancelPreparedView(TTransition& transition) noexcept {
    auto& view = *transition.PreparedView_;
    const auto cancel = [](TSpaceMapping& owner, auto*& pointer, size_t bytes) noexcept {
        return bytes == 0 || !owner || owner.Cancel(pointer, bytes);
    };
    while (transition.ReleaseStage_ != ESpaceMap::Done) {
        bool complete = false;
        switch (transition.ReleaseStage_) {
            case ESpaceMap::Handles:
                complete = cancel(HandlesMapping_, view.Handles, view.HandlesBytes);
                break;
            case ESpaceMap::Buckets:
                complete = cancel(BucketsMapping_, view.Buckets, view.BucketsBytes);
                break;
            case ESpaceMap::RegularHot:
            case ESpaceMap::RegularCold:
            case ESpaceMap::InMemoryHot:
            case ESpaceMap::InMemoryCold: {
                auto& ring = RingStorage(view, transition.ReleaseStage_);
                complete = cancel(RingMapping(transition.ReleaseStage_), ring.Slots, ring.Bytes);
                break;
            }
            case ESpaceMap::Free:
                complete = cancel(FreeMapping_, view.FreeSlots, view.FreeSlotBytes);
                break;
            case ESpaceMap::Done:
                Y_UNREACHABLE();
        }
        if (!complete) {
            return false;
        }
        transition.ReleaseStage_ =
            static_cast<ESpaceMap>(static_cast<ui8>(transition.ReleaseStage_) + 1);
    }
    transition.PreparedView_.Reset();
    return true;
}

void TCacheSpace::PublishPreparedView(
    THolder<TSpaceView> view,
    THolder<TSpaceView>& oldView) noexcept
{
    Y_DEBUG_ABORT_UNLESS(view);
    Y_DEBUG_ABORT_UNLESS(view->Handles == Handles_);
    oldView = std::move(NewestViewOwner_);
    HandlesMapping_.PublishResize(view->Handles, view->HandlesBytes);
    BucketsMapping_.PublishResize(view->Buckets, view->BucketsBytes);
    for (ui32 index = 0; index < CacheTierCount; ++index) {
        const auto& tier = view->Tiers[index];
        if (tier.HotStorage.Slots) {
            TierStorage_[index].Hot.PublishResize(tier.HotStorage.Slots, tier.HotStorage.Bytes);
        }
        if (tier.ColdStorage.Slots) {
            TierStorage_[index].Cold.PublishResize(tier.ColdStorage.Slots, tier.ColdStorage.Bytes);
        }
    }
    FreeMapping_.PublishResize(view->FreeSlots, view->FreeSlotBytes);
    NewestViewOwner_ = std::move(view);
    NewestView_.store(NewestViewOwner_.Get(), std::memory_order_release);
}

bool TCacheSpace::InitializeGrowth(TTransition& transition) noexcept {
    Y_DEBUG_ABORT_UNLESS(transition.PreparedView_);
    TSpaceView& view = *transition.PreparedView_;
    const TCacheCapacityConfig& old = transition.OldConfiguration_;
    const TCacheCapacityConfig& target = transition.TargetConfiguration_;
    const TSpaceView& source = NewestView();
    const ui64 handleDelta = target.HandleCount() - old.HandleCount();
    ui64 work = handleDelta;
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        work = Max(
            work, view.Tiers[tier].HotStorage.SlotCount - source.Tiers[tier].HotStorage.SlotCount);
        work =
            Max(work,
                view.Tiers[tier].ColdStorage.SlotCount - source.Tiers[tier].ColdStorage.SlotCount);
    }
    const ui64 end = Min(work, transition.NextWorkIndex_ + CacheTransitionWorkBatch);
    while (transition.NextWorkIndex_ < end) {
        const ui64 offset = transition.NextWorkIndex_++;
        if (offset < handleDelta) {
            const ui64 handleIndex = old.HandleCount() + offset;
            new (&view.Handles[handleIndex]) THandle();
            new (&view.Buckets[handleIndex]) std::atomic<ui64>(0);
            new (&view.FreeSlots[handleIndex]) std::atomic<ui64>(0);
        }
        for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
            const auto& before = source.Tiers[tier];
            const auto& after = view.Tiers[tier];
            if (offset < after.HotStorage.SlotCount - before.HotStorage.SlotCount) {
                new (&view.Tiers[tier].HotStorage.Slots[before.HotStorage.SlotCount + offset])
                    std::atomic<ui64>(0);
            }
            if (offset < after.ColdStorage.SlotCount - before.ColdStorage.SlotCount) {
                new (&view.Tiers[tier].ColdStorage.Slots[before.ColdStorage.SlotCount + offset])
                    std::atomic<ui64>(0);
            }
        }
    }
    const bool complete = transition.NextWorkIndex_ == work;
    if (complete) {
        transition.NextWorkIndex_ = 0;
    }
    return complete;
}

bool TCacheSpace::AppendFreeHandles(TTransition& transition) noexcept {
    if (transition.Phase_ != ETransitionPhase::AppendGrowth
        || transition.Generation_ != CurrentSpaceState().Generation())
    {
        return false;
    }

    const TSpaceView& view = SpaceView(CurrentSpaceState());
    const ui64 oldCount = transition.OldConfiguration_.HandleCount();
    const ui64 targetCount = transition.TargetConfiguration_.HandleCount();
    Y_DEBUG_ABORT_UNLESS(oldCount < targetCount && view.HandleCount == targetCount);
    const ui64 end = Min(targetCount, transition.NextWorkIndex_ + CacheTransitionWorkBatch);
    while (transition.NextWorkIndex_ < end) {
        const ui64 index = transition.NextWorkIndex_++;
        RouteFreeWord(view, TCacheItem::Make(0, static_cast<ui32>(index)).Raw());
    }
    if (transition.NextWorkIndex_ == targetCount) {
        transition.NextWorkIndex_ = 0;
        transition.FinalDrainStage_ = ESpaceMap::Done;
        transition.Phase_ = ETransitionPhase::FinalDrain;
    }
    return true;
}

void TCacheSpace::ResetHazardScan(TTransition& transition) noexcept {
    transition.NextHazardIndex_ = 0;
}

bool TCacheSpace::PublishMigrationView(TTransition& transition) noexcept {
    return PublishMigrationViewImpl<false>(transition, {});
}

template <bool WithHook>
bool TCacheSpace::PublishMigrationViewImpl(
    TTransition& transition,
    TPublishMigrationViewHook hook) noexcept
{
    const TSpaceState expectedState = CurrentSpaceState();
    if ((transition.Phase_ != ETransitionPhase::Prepare
         && transition.Phase_ != ETransitionPhase::InitializeGrowth)
        || expectedState.Resizing()
        || expectedState.AddressBits() != transition.OldConfiguration_.AddressBits
        || expectedState.Generation() == MaxSpaceGeneration)
    {
        return false;
    }

    const bool growing = transition.IsGrowingStep();
    if (transition.Phase_ == ETransitionPhase::Prepare) {
        transition.Phase_ =
            growing ? ETransitionPhase::InitializeGrowth : ETransitionPhase::PublishMigration;
    }
    if (transition.Phase_ == ETransitionPhase::InitializeGrowth) {
        if (!InitializeGrowth(transition)) {
            return true;
        }
        transition.Phase_ = ETransitionPhase::PublishMigration;
    }
    if (growing) {
        PublishPreparedView(std::move(transition.PreparedView_), transition.OldView_);
    }

    const TSpaceState nextState = expectedState.WithGeneration(expectedState.Generation() + 1);
    const TSpaceView& current = SpaceView(expectedState);
    TSpaceView nextView = current;
    nextView.CopyMappings(NewestView());
    nextView.AllocationLimit =
        growing ? current.AllocationLimit : transition.TargetConfiguration_.HandleCount();
    PrepareView(nextState, nextView);
    if constexpr (WithHook) {
        hook.Run();
    }

    SpaceState_.store(nextState.Raw(), std::memory_order_release);
    transition.Generation_ = nextState.Generation();
    ResetHazardScan(transition);
    transition.Phase_ = ETransitionPhase::MigrationDrain;
    return true;
}

bool TCacheSpace::PublishMigrationViewWithHook(
    TTransition& transition,
    TPublishMigrationViewHook hook) noexcept
{
    return PublishMigrationViewImpl<true>(transition, hook);
}

bool TCacheSpace::TryDrainTransition(TTransition& transition) noexcept {
    if ((transition.Phase_ != ETransitionPhase::MigrationDrain
         && transition.Phase_ != ETransitionPhase::FinalDrain)
        || transition.Generation_ != CurrentSpaceState().Generation())
    {
        return false;
    }

    if (!TryDrainBefore(transition.Generation_, transition.NextHazardIndex_)) {
        return false;
    }
    if (transition.Phase_ == ETransitionPhase::MigrationDrain) {
        transition.Phase_ = ETransitionPhase::Migrate;
    }
    return true;
}

bool TCacheSpace::TryDrainBefore(ui32 publishedGeneration, ui32& nextHazardIndex) noexcept {
    while (nextHazardIndex < HazardCount_) {
        auto& state = Hazards_[nextHazardIndex].State;
        ui64 hazardState = state.load(std::memory_order_acquire);
        if (SpaceHazardGeneration(hazardState) >= publishedGeneration) {
            ++nextHazardIndex;
            continue;
        }
        // Close cached entry in one RMW, including while the owner repeatedly enters and leaves
        hazardState = state.fetch_or(SpaceHazardDrainWaiter, std::memory_order_acq_rel);
        if (SpaceHazardGeneration(hazardState) >= publishedGeneration) {
            ++nextHazardIndex;
            continue;
        }
        if (SpaceHazardIsActive(hazardState)) {
            return false;
        }
        // Retag the idle gate before retirement so a delayed entry CAS cannot reopen the old view
        hazardState |= SpaceHazardDrainWaiter;
        if (!state.compare_exchange_strong(
                hazardState, ui64{ publishedGeneration } << 32, std::memory_order_acq_rel,
                std::memory_order_relaxed))
        {
            continue;
        }
        ++nextHazardIndex;
    }
    return true;
}

bool TCacheSpace::PublishFinalView(TTransition& transition) noexcept {
    const TSpaceState expectedState = CurrentSpaceState();
    if (transition.Phase_ != ETransitionPhase::Migrate
        || transition.NextHazardIndex_ != HazardCount_
        || expectedState.Resizing()
        || expectedState.AddressBits() != transition.TargetConfiguration_.AddressBits
        || expectedState.Generation() == MaxSpaceGeneration)
    {
        return false;
    }

    const bool growing = transition.IsGrowingStep();
    if (!growing) {
        PublishPreparedView(std::move(transition.PreparedView_), transition.OldView_);
    }

    const TSpaceState retired = expectedState.WithGeneration(expectedState.Generation() + 1);
    TSpaceView retiredView = SpaceView(expectedState);
    retiredView.CopyMappings(NewestView());
    retiredView.HandleCount = transition.TargetConfiguration_.HandleCount();
    retiredView.AllocationLimit = transition.TargetConfiguration_.HandleCount();
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        retiredView.Tiers[tier].HotStorage.SlotCount =
            NewestView().Tiers[tier].HotStorage.SlotCount;
        retiredView.Tiers[tier].ColdStorage.SlotCount =
            NewestView().Tiers[tier].ColdStorage.SlotCount;
    }
    PrepareView(retired, retiredView);

    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        const ui64 current = EffectiveHotSlots_[tier].load(std::memory_order_acquire);
        const ui64 assigned = retiredView.Tiers[tier].HotStorage.SlotCount;
        const ui64 growth = transition.Step_ == TTransition::EStep::Receiver
            ? assigned - transition.OldView_->Tiers[tier].HotStorage.SlotCount
            : 0;
        const ui64 effective = Min(current + growth, assigned);
        if (effective != current) {
            EffectiveHotSlots_[tier].store(effective, std::memory_order_release);
        }
    }
    SpaceState_.store(retired.Raw(), std::memory_order_release);
    transition.Generation_ = retired.Generation();
    transition.ReleaseStage_ = ESpaceMap::Handles;
    ResetHazardScan(transition);
    if (growing && transition.Step_ == TTransition::EStep::Capacity) {
        transition.NextWorkIndex_ = transition.OldConfiguration_.HandleCount();
        transition.FinalDrainStage_ = ESpaceMap::Done;
        transition.Phase_ = ETransitionPhase::AppendGrowth;
        return AppendFreeHandles(transition);
    }

    const bool shrinkHandles =
        transition.TargetConfiguration_.HandleCount() < transition.OldConfiguration_.HandleCount();
    transition.NextWorkIndex_ =
        shrinkHandles ? 0 : retiredView.Tiers[ECacheTier::Regular].HotStorage.SlotCount;
    transition.FinalDrainStage_ = growing ? ESpaceMap::Done : ESpaceMap::RegularHot;
    transition.Phase_ = ETransitionPhase::FinalDrain;
    return true;
}

template <bool WithHook>
bool TCacheSpace::TryReleaseOldMapping(
    ESpaceMap mapping,
    TTransition& transition,
    TReleaseHook hook) noexcept
{
    Y_DEBUG_ABORT_UNLESS(transition.OldView_);
    TSpaceView& old = *transition.OldView_;
    const TSpaceView& newest = *NewestViewOwner_;
    TSpaceMapping* owner;
    void* oldPointer;
    size_t oldSize;
    void* currentPointer;
    size_t currentSize;
    switch (mapping) {
        case ESpaceMap::Handles:
            owner = &HandlesMapping_;
            oldPointer = old.Handles;
            oldSize = old.HandlesBytes;
            currentPointer = newest.Handles;
            currentSize = newest.HandlesBytes;
            break;
        case ESpaceMap::Buckets:
            owner = &BucketsMapping_;
            oldPointer = old.Buckets;
            oldSize = old.BucketsBytes;
            currentPointer = newest.Buckets;
            currentSize = newest.BucketsBytes;
            break;
        case ESpaceMap::RegularHot:
        case ESpaceMap::RegularCold:
        case ESpaceMap::InMemoryHot:
        case ESpaceMap::InMemoryCold: {
            auto& oldRing = RingStorage(old, mapping);
            const auto& currentRing = RingStorage(*NewestViewOwner_, mapping);
            if (oldRing.Bytes == 0 && currentRing.Bytes == 0) {
                return true;
            }
            owner = &RingMapping(mapping);
            oldPointer = oldRing.Slots;
            oldSize = oldRing.Bytes;
            currentPointer = currentRing.Slots;
            currentSize = currentRing.Bytes;
            break;
        }
        case ESpaceMap::Free:
            owner = &FreeMapping_;
            oldPointer = old.FreeSlots;
            oldSize = old.FreeSlotBytes;
            currentPointer = newest.FreeSlots;
            currentSize = newest.FreeSlotBytes;
            break;
        case ESpaceMap::Done:
            Y_ABORT("Invalid shared-cache release stage");
    }

    if (!owner->NeedsRelease(oldPointer, oldSize, currentPointer, currentSize)) {
        return true;
    }
    if constexpr (WithHook) {
        const void* begin;
        size_t size;
        owner->ReleaseRange(oldPointer, oldSize, currentPointer, currentSize, begin, size);
        if (!hook.Run(mapping, begin, size)) {
            return false;
        }
    }
    const bool released = owner->ReleaseRetired(oldPointer, oldSize, currentPointer, currentSize);

    // ReleaseRetired may unmap the view before failing to shrink its backing; preserve that for retry.
    switch (mapping) {
        case ESpaceMap::Handles:
            old.Handles = static_cast<THandle*>(oldPointer);
            break;
        case ESpaceMap::Buckets:
            old.Buckets = static_cast<std::atomic<ui64>*>(oldPointer);
            break;
        case ESpaceMap::RegularHot:
        case ESpaceMap::RegularCold:
        case ESpaceMap::InMemoryHot:
        case ESpaceMap::InMemoryCold:
            RingStorage(old, mapping).Slots = static_cast<std::atomic<ui64>*>(oldPointer);
            break;
        case ESpaceMap::Free:
            old.FreeSlots = static_cast<std::atomic<ui64>*>(oldPointer);
            break;
        case ESpaceMap::Done:
            Y_ABORT("Invalid shared-cache release stage");
    }
    return released;
}

bool TCacheSpace::TryReleaseTransition(TTransition& transition) noexcept {
    return TryReleaseTransitionImpl<false>(transition, {});
}

template <bool WithHook>
bool TCacheSpace::TryReleaseTransitionImpl(TTransition& transition, TReleaseHook hook) noexcept {
    if ((transition.Phase_ != ETransitionPhase::Release
         && transition.Phase_ != ETransitionPhase::ReleaseRetry)
        || transition.NextHazardIndex_ != HazardCount_)
    {
        return false;
    }

    while (transition.ReleaseStage_ != ESpaceMap::Done) {
        if (!TryReleaseOldMapping<WithHook>(transition.ReleaseStage_, transition, hook)) {
            transition.Phase_ = ETransitionPhase::ReleaseRetry;
            return false;
        }
        transition.ReleaseStage_ =
            static_cast<ESpaceMap>(static_cast<ui8>(transition.ReleaseStage_) + 1);
    }

    transition.OldView_.Reset();
    if (transition.Step_ == TTransition::EStep::Donor) {
        transition.Step_ = TTransition::EStep::Receiver;
        transition.Phase_ = ETransitionPhase::PrepareReceiver;
    } else {
        transition.Phase_ = ETransitionPhase::Commit;
    }
    return true;
}

bool TCacheSpace::TryReleaseTransitionWithHook(
    TTransition& transition,
    TReleaseHook hook) noexcept
{
    return TryReleaseTransitionImpl<true>(transition, hook);
}

bool TCacheSpace::CommitTransition(TTransition& transition) noexcept {
    if (transition.Phase_ != ETransitionPhase::Commit
        || transition.ReleaseStage_ != ESpaceMap::Done)
    {
        return false;
    }
    Capacity_ = transition.TargetConfiguration_;
    transition.Reset();
    return true;
}

bool TCacheSpace::AbandonTransition(TTransition& transition) noexcept {
    if (transition.Phase_ == ETransitionPhase::Idle
        || transition.Phase_ == ETransitionPhase::AbandonedForShutdown)
    {
        return false;
    }
    if (transition.CanCancel()) {
        if (transition.Phase_ != ETransitionPhase::CancelRetry) {
            transition.ReleaseStage_ = ESpaceMap::Handles;
            transition.Phase_ = ETransitionPhase::CancelRetry;
        }
        if (!CancelPreparedView(transition)) {
            return false;
        }
        transition.Reset();
        return true;
    }
    transition.Phase_ = ETransitionPhase::AbandonedForShutdown;
    return true;
}

} // namespace NKikimr::NSharedCache
