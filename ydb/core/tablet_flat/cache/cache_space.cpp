#include "cache_space.h"

#include <array>
#include <new>

namespace NKikimr::NSharedCache {
namespace {

bool TryAdd(ui64 left, ui64 right, ui64& result) noexcept {
    if (left > Max<ui64>() - right) {
        return false;
    }
    result = left + right;
    return true;
}

bool TryMultiply(ui64 left, ui64 right, ui64& result) noexcept {
    if (left != 0 && right > Max<ui64>() / left) {
        return false;
    }
    result = left * right;
    return true;
}

bool TryAccumulateProduct(ui64 count, ui64 size, ui64& total) noexcept {
    ui64 product;
    return TryMultiply(count, size, product) && TryAdd(total, product, total);
}

} // anonymous namespace

TCacheSpace::~TCacheSpace() = default;

bool TCacheSpace::TryMappingSize(ui64 count, ui64 itemSize, size_t& result) noexcept {
    ui64 bytes;
    if (!TryMultiply(count, itemSize, bytes) || bytes > Max<size_t>()) {
        return false;
    }
    result = bytes;
    return true;
}

void TCacheSpace::PrepareView(TSpaceState state, TSpaceView view) noexcept {
    Y_DEBUG_ABORT_UNLESS(S5FifoRings_ && FreeRingState_);
    view.Space = this;
    view.Generation = state.Generation();
    view.BucketMask = state.BucketMask();
    const ui64 usableHandles = view.AllocationLimit - 2;
    view.ColdMinHandles = (usableHandles + 4) / 5;
    view.ColdGrowHandles = (usableHandles * 3 + 9) / 10;
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        view.Tiers[tier].Rings = &S5FifoRings_->Tier(tier);
        view.Tiers[tier].EffectiveHotSlots = &EffectiveHotSlots_[tier];
    }
    view.FreeState = FreeRingState_.Get();
    SpaceViews_[state.Generation() % SpaceViewBankCount] = view;
}

void TCacheSpace::SetTierSlotCounts(
    TSpaceView& view,
    const TCacheCapacityConfig& capacity) noexcept
{
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        view.Tiers[tier].HotStorage.SlotCount = capacity.Tiers[tier].HotSlots;
        view.Tiers[tier].ColdStorage.SlotCount = capacity.Tiers[tier].ColdSlots;
    }
}

TSpaceMapping& TCacheSpace::RingMapping(ESpaceMap mapping) noexcept {
    auto& tier = TierStorage_[MappingTier(mapping)];
    return IsHotMapping(mapping) ? tier.Hot : tier.Cold;
}

bool TCacheCapacityConfig::HasValidTierCapacity() const noexcept {
    if (AddressBits < MinCacheAddressBits || AddressBits > MaxCacheAddressBits) {
        return false;
    }
    ui64 hot = 0;
    ui64 cold = 0;
    for (const auto& tier : Tiers) {
        if ((tier.HotSlots != 0 && !THotRingLayout{ tier.HotSlots }.IsValid())
            || tier.HotSlots > HotSlotCount()
            || tier.ColdSlots == 0
            || tier.ColdSlots > HandleCount())
        {
            return false;
        }
        hot += tier.HotSlots;
        cold += tier.ColdSlots;
    }
    return hot == HotSlotCount() && cold == HandleCount();
}

EHotLevel TCacheSpace::HotLevelForSlot(ui64 slot, ui64 hotSlotCount) noexcept {
    const THotRingLayout layout{ hotSlotCount };
    Y_DEBUG_ABORT_UNLESS(layout.IsValid() && slot < hotSlotCount);
    for (auto level : { EHotLevel::L3, EHotLevel::L2, EHotLevel::L1 }) {
        if (slot < layout.Ring(level).End()) {
            return level;
        }
    }
    return EHotLevel::L0;
}

bool TCacheSpace::IsCurrentFreeWord(const TSpaceView& view, ui64 raw) const noexcept {
    const TCacheItem cacheItem = TCacheItem::FromRaw(raw);
    if (cacheItem.IsNull()
        || cacheItem.IsFrozen()
        || cacheItem.Index() < 2
        || cacheItem.Index() >= view.AllocationLimit
        || cacheItem.Index() >= view.HandleCount)
    {
        return false;
    }
    const THandleState state = THandleState::FromRaw(
        view.Handles[cacheItem.Index()].State.load(std::memory_order_acquire));
    return cacheItem.Matches(state) && state.IsFree() && state.Refs() == 0;
}

void TCacheSpace::RouteFreeWord(const TSpaceView& view, ui64 raw) noexcept {
    const TFreeRingState::TRing free = view.MakeFreeRing();
    while (raw != 0 && IsCurrentFreeWord(view, raw)) {
        raw = free.Return(raw).Previous;
    }
}

TCacheItem TCacheSpace::TakeSpareForShrink(ui64 allocationLimit) noexcept {
    const auto take = [allocationLimit](TSpaceHazard& hazard) noexcept {
        ui64 raw = hazard.SpareItem.load(std::memory_order_acquire);
        while (raw != 0) {
            const TCacheItem cacheItem = TCacheItem::FromRaw(raw);
            if (cacheItem.Index() < allocationLimit) {
                return TCacheItem{};
            }
            if (hazard.SpareItem.compare_exchange_weak(
                    raw, 0, std::memory_order_acquire, std::memory_order_relaxed))
            {
                return cacheItem;
            }
        }
        return TCacheItem{};
    };

    for (ui32 index = 0; index < HazardCount_; ++index) {
        TCacheItem cacheItem = take(Hazards_[index]);
        if (!cacheItem.IsNull()) {
            return cacheItem;
        }
    }
    return {};
}

bool TryCalculateCacheFootprint(
    ui8 addressBits,
    ui64 expectedPageSize,
    ui64 fixedBytes,
    ui32 hazardCount,
    TCacheCapacityConfig& result) noexcept
{
    if (addressBits < MinCacheAddressBits
        || addressBits > MaxCacheAddressBits
        || expectedPageSize == 0)
    {
        return false;
    }

    const ui64 handleCount = ui64{ 1 } << addressBits;
    const ui64 bucketCount = handleCount;
    const ui64 hotSlotCount = (handleCount * 3) / 4;
    ui64 accountedPageBytes;
    if (!TryAdd(expectedPageSize, NActors::TSharedData::OverheadSize, accountedPageBytes)) {
        return false;
    }

    ui64 staticBytes;
    // Reserve metadata for both banks and the peak Newest plus Prepared/Old owners
    if (!TryAdd(
            fixedBytes,
            sizeof(TS5FifoRings)
                + sizeof(TFreeRingState)
                + sizeof(THotResize)
                + sizeof(TSpaceViews)
                + MaxOwnedSpaceViews * sizeof(TSpaceView),
            staticBytes)
        || !TryAccumulateProduct(handleCount, sizeof(THandle), staticBytes)
        || !TryAccumulateProduct(bucketCount, sizeof(std::atomic<ui64>), staticBytes)
        || !TryAccumulateProduct(hotSlotCount, sizeof(std::atomic<ui64>), staticBytes)
        || !TryAccumulateProduct(handleCount / 2, sizeof(std::atomic<ui64>), staticBytes)
        || !TryAccumulateProduct(handleCount / 2, sizeof(std::atomic<ui64>), staticBytes)
        || !TryAccumulateProduct(handleCount, sizeof(std::atomic<ui64>), staticBytes)
        || !TryAccumulateProduct(Max<ui64>(hazardCount, 1), sizeof(TSpaceHazard), staticBytes))
    {
        return false;
    }

    ui64 minimumPayloadBytes;
    if (!TryMultiply(handleCount - 2, accountedPageBytes, minimumPayloadBytes)) {
        return false;
    }

    ui64 totalBytes;
    if (!TryAdd(staticBytes, minimumPayloadBytes, totalBytes)) {
        return false;
    }

    result = {
        .AddressBits = addressBits,
        .Limit = totalBytes,
        .ExpectedPageSize = expectedPageSize,
        .FixedBytes = fixedBytes,
        .StaticBytes = staticBytes,
        .MinimumPayloadBytes = minimumPayloadBytes,
        .TotalBytes = totalBytes,
        .Tiers = {
            TCacheTierCapacity{ hotSlotCount - HotLevelCount, handleCount - 1 },
            TCacheTierCapacity{ HotLevelCount, 1 },
        },
    };
    return true;
}

bool TryCalculateCacheCapacity(
    ui64 limit,
    ui64 expectedPageSize,
    ui64 fixedBytes,
    ui32 hazardCount,
    TCacheCapacityConfig& result) noexcept
{
    bool found = false;
    TCacheCapacityConfig best;
    for (ui32 addressBits = MinCacheAddressBits; addressBits <= MaxCacheAddressBits;
         ++addressBits)
    {
        TCacheCapacityConfig footprint;
        if (!TryCalculateCacheFootprint(
                static_cast<ui8>(addressBits), expectedPageSize, fixedBytes, hazardCount, footprint)
            || footprint.TotalBytes > limit)
        {
            break;
        }
        best = footprint;
        found = true;
    }
    if (!found) {
        return false;
    }
    best.Limit = limit;
    result = best;
    return true;
}

THolder<TCacheSpace> TCacheSpace::Create(
    const TCacheCapacityConfig& current,
    const TCacheCapacityConfig& reserved,
    const TCacheThreadSubSystem& threads)
{
    THolder<TCacheSpace> result(new TCacheSpace());
    if (!result->Initialize(current, reserved, threads)) {
        return nullptr;
    }
    return result;
}

bool TCacheSpace::Initialize(
    const TCacheCapacityConfig& current,
    const TCacheCapacityConfig& reserved,
    const TCacheThreadSubSystem& threads)
{
    if (current.AddressBits < MinCacheAddressBits
        || current.AddressBits > MaxCacheAddressBits
        || reserved.AddressBits < current.AddressBits
        || reserved.AddressBits > MaxCacheAddressBits
        || current.ExpectedPageSize == 0
        || current.ExpectedPageSize != reserved.ExpectedPageSize
        || current.FixedBytes != reserved.FixedBytes
        || current.Limit < current.TotalBytes
        || reserved.Limit < reserved.TotalBytes
        || reserved.Limit < current.Limit
        || !current.HasValidTierCapacity()
        || !reserved.HasValidTierCapacity())
    {
        return false;
    }

    THolder<TSpaceView> view = MakeHolder<TSpaceView>();
    SetTierSlotCounts(*view, current);
    size_t reservedHandlesBytes;
    size_t reservedBucketsBytes;
    size_t reservedHotBytes;
    size_t reservedSlotsBytes;
    if (!TryMappingSize(current.HandleCount(), sizeof(THandle), view->HandlesBytes)
        || !TryMappingSize(current.BucketCount(), sizeof(std::atomic<ui64>), view->BucketsBytes)
        || !TryMappingSize(current.HandleCount(), sizeof(std::atomic<ui64>), view->FreeSlotBytes)
        || !TryMappingSize(reserved.HandleCount(), sizeof(THandle), reservedHandlesBytes)
        || !TryMappingSize(reserved.BucketCount(), sizeof(std::atomic<ui64>), reservedBucketsBytes)
        || !TryMappingSize(reserved.HotSlotCount(), sizeof(std::atomic<ui64>), reservedHotBytes)
        || !TryMappingSize(reserved.HandleCount(), sizeof(std::atomic<ui64>), reservedSlotsBytes))
    {
        return false;
    }

    HandlesMapping_ = TSpaceMapping::Create(
        view->HandlesBytes, reservedHandlesBytes, view->Handles,
        TSpaceMapping::EAddressMode::Stable);
    if (!HandlesMapping_) {
        return false;
    }
    BucketsMapping_ =
        TSpaceMapping::Create(view->BucketsBytes, reservedBucketsBytes, view->Buckets);
    if (!BucketsMapping_) {
        return false;
    }
    AdviseHugePages(view->Buckets, view->BucketsBytes);
    FreeMapping_ = TSpaceMapping::Create(view->FreeSlotBytes, reservedSlotsBytes, view->FreeSlots);
    if (!FreeMapping_) {
        return false;
    }

    for (auto mapping : {
        ESpaceMap::RegularHot,
        ESpaceMap::RegularCold,
        ESpaceMap::InMemoryHot,
        ESpaceMap::InMemoryCold,
    })
    {
        auto& ring = RingStorage(*view, mapping);
        if (ring.SlotCount == 0) {
            continue;
        }
        const size_t reservedBytes = IsHotMapping(mapping) ? reservedHotBytes : reservedSlotsBytes;
        if (!TryMappingSize(ring.SlotCount, sizeof(std::atomic<ui64>), ring.Bytes)) {
            return false;
        }
        auto& storage = RingMapping(mapping);
        storage = TSpaceMapping::Create(ring.Bytes, reservedBytes, ring.Slots);
        if (!storage) {
            return false;
        }
        for (ui64 index = 0; index < ring.SlotCount; ++index) {
            new (&ring.Slots[index]) std::atomic<ui64>(0);
        }
    }

    Handles_ = view->Handles;
    for (ui64 index = 0; index < current.HandleCount(); ++index) {
        new (&view->Handles[index]) THandle();
        new (&view->FreeSlots[index]) std::atomic<ui64>(0);
    }
    for (ui64 index = 0; index < current.BucketCount(); ++index) {
        new (&view->Buckets[index]) std::atomic<ui64>(0);
    }

    for (ui64 index = 2; index < current.HandleCount(); ++index) {
        view->FreeSlots[index - 2].store(
            TCacheItem::Make(0, static_cast<ui32>(index)).Raw(), std::memory_order_relaxed);
    }

    HazardCount_ = threads.ThreadCount();
    Hazards_ = std::make_unique<TSpaceHazard[]>(HazardCount_);
    for (ui32 index = 0; index < HazardCount_; ++index) {
        Hazards_[index].Space = this;
    }
    Capacity_ = current;
    ReservedCapacity_ = reserved;
    NewestViewOwner_ = std::move(view);
    S5FifoRings_ = MakeHolder<TS5FifoRings>();
    FreeRingState_ =
        MakeHolder<TFreeRingState>(0, current.HandleCount() - 2, current.HandleCount() - 2);
    NewestView_.store(NewestViewOwner_.Get(), std::memory_order_release);
    TSpaceView initialView;
    initialView.CopyMappings(*NewestViewOwner_);
    initialView.HandleCount = current.HandleCount();
    initialView.AllocationLimit = current.HandleCount();
    SetTierSlotCounts(initialView, current);
    const TSpaceState initialState = TSpaceState::Make(0, current.AddressBits);
    PrepareView(initialState, initialView);
    SpaceState_.store(initialState.Raw(), std::memory_order_release);
    for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
        EffectiveHotSlots_[tier].store(current.Tiers[tier].HotSlots, std::memory_order_release);
    }
    return true;
}

ui32 TSpaceOperation::TryAllocateHandle() noexcept {
    return View().Space->TryAllocateHandleImpl<false>(*this, {});
}

TSpaceOperation TSpaceOperation::BeginSlow(
    std::atomic<ui64>& spaceState,
    TSpaceHazard& hazard,
    const TSpaceViews& views,
    ui64 previousState) noexcept
{
    if (SpaceHazardIsActive(previousState)) {
        // The existing outer scope pins the minimum generation; the increment is already registered
        const auto entryState = TSpaceState::FromRaw(spaceState.load(std::memory_order_acquire));
        return TSpaceOperation(
            hazard, entryState, views[entryState.Generation() % SpaceViewBankCount]);
    }
    // Roll back entry through a closed idle gate, waking a drainer that observed this provisional count
    LeaveHazard(hazard);
    // Acquire the gate before reading the current view so a closed idle generation cannot reopen
    for (;;) {
        ui64 hazardState = hazard.State.load(std::memory_order_acquire);
        const ui32 activeCount = SpaceHazardActiveCount(hazardState);
        Y_DEBUG_ABORT_UNLESS(activeCount != MaxSpaceHazardActiveCount);
        const TSpaceState entryState =
            TSpaceState::FromRaw(spaceState.load(std::memory_order_acquire));
        const ui64 registeredState =
            activeCount ? hazardState + 1 : PackHazardState(entryState.Generation(), 1);
        if (!hazard.State.compare_exchange_weak(
                hazardState, registeredState, std::memory_order_acq_rel,
                std::memory_order_relaxed))
        {
            continue;
        }
        const TSpaceView& view = views[entryState.Generation() % SpaceViewBankCount];
        return TSpaceOperation(hazard, entryState, view);
    }
}

void TSpaceOperation::NotifyHazardDrained(TSpaceHazard& hazard, ui64 idleState) noexcept {
    Y_DEBUG_ABORT_UNLESS(hazard.Space);
    // Acquire the drainer's publication before selecting the generation for this idle gate
    std::atomic_thread_fence(std::memory_order_acquire);
    const auto current =
        TSpaceState::FromRaw(hazard.Space->SpaceState_.load(std::memory_order_acquire));
    // Close the stale idle gate before a later arm-before-probe can create a provisional wakeup
    hazard.State.compare_exchange_strong(
        idleState, PackHazardState(current.Generation(), 0), std::memory_order_acq_rel,
        std::memory_order_relaxed);
    const auto& notify = hazard.Space->HazardDrainNotify_;
    if (notify.Function) {
        notify.Function(notify.Context);
    }
}

bool TSpaceOperation::ReclaimSpareHandle() noexcept {
    return View().Space->ReclaimSpareHandle(*this);
}

bool TCacheSpace::ReclaimSpareHandle(TSpaceOperation& spaceOp) noexcept {
    for (ui32 index = 0; index < HazardCount_; ++index) {
        auto& spare = Hazards_[index].SpareItem;
        ui64 raw = spare.load(std::memory_order_acquire);
        const TCacheItem cacheItem = TCacheItem::FromRaw(raw);
        if (cacheItem.IsNull() || cacheItem.Index() >= spaceOp.AccessibleHandleCount()) {
            continue;
        }
        if (!spare.compare_exchange_strong(
                raw, 0, std::memory_order_acquire, std::memory_order_relaxed))
        {
            continue;
        }
        THandle& handle = spaceOp.Handles()[cacheItem.Index()];
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        Y_DEBUG_ABORT_UNLESS(
            !cacheItem.IsFrozen()
            && cacheItem.Index() >= 2
            && cacheItem.Matches(state)
            && state.IsBegin()
            && state.Refs() == 0);
        handle.State.store(
            state.WithState(EHandleState::Free).WithShrinkWaiter(false).Raw(),
            std::memory_order_release);
        Y_ABORT_UNLESS(spaceOp.ReturnFreeHandle(cacheItem.Index(), cacheItem.Version()));
        return true;
    }
    return false;
}

template <bool WithHook>
Y_FORCE_INLINE ui32
TCacheSpace::TryAllocateHandleImpl(TSpaceOperation& spaceOp, TFreeExchangeHook hook) noexcept
{
    for (;;) {
        const TSpaceState attemptState = CurrentSpaceState();
        const TSpaceView& attemptView = SpaceView(attemptState);
        const TFreeRingState::TRing free = attemptView.MakeFreeRing();
        const TRingExchangeResult exchange = free.Pop([&] {
            if constexpr (WithHook) {
                hook.Run();
            }
        });
        if (!exchange.Slot) {
            return 0;
        }
        const ui64 rawItem = exchange.Previous;
        if (rawItem == 0) {
            continue;
        }

        const TCacheItem cacheItem = TCacheItem::FromRaw(rawItem);
        if (CurrentSpaceState().Generation() != attemptState.Generation()) {
            if (!cacheItem.IsNull() && !cacheItem.IsFrozen()) {
                spaceOp.ReturnFreeHandle(cacheItem.Index(), cacheItem.Version());
            }
            continue;
        }
        if (cacheItem.IsNull()
            || cacheItem.IsFrozen()
            || cacheItem.Index() >= attemptView.AllocationLimit)
        {
            continue;
        }

        THandle& handle = attemptView.Handles[cacheItem.Index()];
        ui64 expectedRaw = handle.State.load(std::memory_order_acquire);
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (!cacheItem.Matches(expected) || !expected.IsFree() || expected.Refs() != 0) {
            continue;
        }

        const THandleState desired = expected.WithState(EHandleState::Begin)
                                         .WithShrinkWaiter(false)
                                         .WithFrequency(0)
                                         .WithSticky(EStickyState::None);
        if (handle.State.compare_exchange_strong(
                expectedRaw, desired.Raw(), std::memory_order_acquire, std::memory_order_relaxed))
        {
            Y_DEBUG_ABORT_UNLESS(cacheItem.Index() < spaceOp.AccessibleHandleCount());
            return cacheItem.Index();
        }
    }
}

ui32 TCacheSpace::TryAllocateHandleWithHook(
    TSpaceOperation& spaceOp,
    TFreeExchangeHook hook) noexcept
{
    return TryAllocateHandleImpl<true>(spaceOp, hook);
}

bool TSpaceOperation::ReturnFreeHandle(ui32 index, ui32 version) noexcept {
    return View().Space->ReturnFreeHandleImpl<false>(*this, index, version, {});
}

template <bool WithHook>
Y_FORCE_INLINE bool TCacheSpace::ReturnFreeHandleImpl(
    TSpaceOperation& spaceOp,
    ui32 index,
    ui32 version,
    TFreeExchangeHook hook) noexcept
{
    TSpaceState currentState = CurrentSpaceState();
    const TSpaceView* currentView = &SpaceView(currentState);
    const TSpaceView& operationView = spaceOp.View();
    if (index < 2 || index >= spaceOp.AccessibleHandleCount()) {
        return false;
    }

    const THandleState state =
        THandleState::FromRaw(operationView.Handles[index].State.load(std::memory_order_acquire));
    if (state.Version() != version || !state.IsFree() || state.Refs() != 0) {
        return false;
    }
    if (index >= currentView->AllocationLimit) {
        return true;
    }

    std::array<ui64, 2> pending = {
        TCacheItem::Make(version, index).Raw(),
        0,
    };
    ui32 pendingCount = 1;
    while (pendingCount) {
        ui64 carried = pending[--pendingCount];
        for (;;) {
            const TCacheItem cacheItem = TCacheItem::FromRaw(carried);
            currentState = CurrentSpaceState();
            currentView = &SpaceView(currentState);
            if (cacheItem.IsNull()
                || cacheItem.IsFrozen()
                || cacheItem.Index() >= currentView->AllocationLimit)
            {
                break;
            }
            const THandleState handleState = THandleState::FromRaw(
                currentView->Handles[cacheItem.Index()].State.load(std::memory_order_acquire));
            if (!cacheItem.Matches(handleState)
                || !handleState.IsFree()
                || handleState.Refs() != 0)
            {
                break;
            }

            const TSpaceState attemptState = currentState;
            const TSpaceView* attemptView = currentView;
            const TRingExchangeResult exchange = attemptView->MakeFreeRing().Return(carried, [&] {
                if constexpr (WithHook) {
                    hook.Run();
                }
            });
            const ui64 displaced = exchange.Previous;

            if (CurrentSpaceState().Generation() == attemptState.Generation()) {
                if (Y_LIKELY(displaced == 0)) {
                    break;
                }
                carried = displaced;
                continue;
            }

            const ui64 late = FreeRingState_->Clear(exchange.Slot);
            if (late != 0) {
                Y_ABORT_UNLESS(pendingCount < pending.size());
                pending[pendingCount++] = late;
            }
            if (displaced == 0) {
                break;
            }
            carried = displaced;
        }
    }
    return true;
}

bool TCacheSpace::ReturnFreeHandleWithHook(
    TSpaceOperation& spaceOp,
    ui32 index,
    ui32 version,
    TFreeExchangeHook hook) noexcept
{
    return ReturnFreeHandleImpl<true>(spaceOp, index, version, hook);
}

} // namespace NKikimr::NSharedCache
