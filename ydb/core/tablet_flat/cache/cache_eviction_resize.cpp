#include "cache_eviction.h"
#include "cache.h"

#include <cmath>

namespace NKikimr::NSharedCache {

template <class TTraits>
ui64 TCacheEviction<TTraits>::FractionCeil(ui64 value, double fraction) noexcept {
    return fraction == 1.0 ? value
                           : static_cast<ui64>(std::ceil(static_cast<double>(value) * fraction));
}

template <class TTraits>
ui64 TCacheEviction<TTraits>::InMemoryLimit() const noexcept {
    return Min(InMemoryRequestedBytes_.load(std::memory_order_relaxed), InMemoryAllocation());
}

template <class TTraits>
ui64 TCacheEviction<TTraits>::InMemoryAllocation() const noexcept {
    const ui64 allocated = InMemoryAllocatedBytes_.load(std::memory_order_relaxed);
    return Min(
        allocated == Max<ui64>() ? InMemoryRequestedBytes_.load(std::memory_order_relaxed)
                                 : allocated,
        EvictableByteBudget());
}

template <class TTraits>
void TCacheEviction<TTraits>::SetInMemoryAllocation(ui64 bytes) noexcept {
    if (InMemoryAllocatedBytes_.exchange(bytes, std::memory_order_relaxed) != bytes) {
        Cache().Capacity().RequestTierRebalance();
    }
}

template <class TTraits>
bool TCacheEviction<TTraits>::UpdateInMemoryLimit(ui64 limit) noexcept {
    if (limit > Cache().Memory_.HardLimit()) {
        return false;
    }
    if (InMemoryRequestedBytes_.exchange(limit, std::memory_order_relaxed) != limit) {
        RefreshInMemoryLimits();
        Cache().Capacity().RequestTierRebalance();
    }
    return true;
}

template <class TTraits>
void TCacheEviction<TTraits>::RefreshInMemoryLimits() noexcept {
    const auto& inMemory = Cache().Space().CurrentConfiguration().Tiers[ECacheTier::InMemory];
    const ui64 bytes = InMemoryLimit();
    const ui64 pages = inMemory.HotSlots + inMemory.ColdSlots;
    const ui64 observed = ObservedInMemoryLimit_.exchange(bytes, std::memory_order_acq_rel);
    const ui64 oldPages = Cache().Memory_.InMemoryPageLimit();
    const bool changed = observed != bytes || oldPages != pages;
    Cache().Memory_.SetInMemoryPageLimit(pages);
    if (!changed || (oldPages == 0 && observed == bytes)) {
        return;
    }
    Cache().Capacity().RequestTierRebalance();
}

template <class TTraits>
bool TCacheEviction<TTraits>::TrimInMemory(
    TSpaceOperation& spaceOp,
    TInMemoryReclaimScan* scan) noexcept
{
    if (!NeedsInMemoryTrim()) {
        return false;
    }
    if (InMemoryAllocatedBytes_.load(std::memory_order_relaxed) != Max<ui64>()) {
        return ReclaimForInMemoryPreload(
            spaceOp, ECacheTier::InMemory, scan, 0, 0, Max<ui64>(), true);
    }
    if (scan) {
        scan->Reset();
    }
    if (ReclaimCold(spaceOp, ECacheTier::InMemory)) {
        return true;
    }
    return Cache().HotPolicy().ProcessBatch(spaceOp, spaceOp.View().Tiers[ECacheTier::InMemory]);
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReclaimRegularForInMemory(
    TSpaceOperation& spaceOp,
    ui64 bytes,
    ui64 stepBytes,
    TInMemoryReclaimScan* scan) noexcept
{
    return ReclaimForInMemoryPreload(spaceOp, ECacheTier::Regular, scan, bytes, stepBytes);
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReclaimStaleInMemory(
    TSpaceOperation& spaceOp,
    ui64 bytes,
    TInMemoryReclaimScan* scan) noexcept
{
    return ReclaimForInMemoryPreload(spaceOp, ECacheTier::InMemory, scan, bytes, 0);
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReclaimRegularTo(
    TSpaceOperation& spaceOp,
    ui64 regularTarget,
    ui64 stepBytes,
    TInMemoryReclaimScan* scan) noexcept
{
    return ReclaimForInMemoryPreload(
        spaceOp, ECacheTier::Regular, scan, 0, stepBytes, regularTarget);
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReclaimForInMemoryPreload(
    TSpaceOperation& spaceOp,
    ECacheTier source,
    TInMemoryReclaimScan* scan,
    ui64 bytes,
    ui64 stepBytes,
    ui64 regularTarget,
    bool trimInMemory) noexcept
{
    const ui64 limit = Cache().PreloadPayloadLimit();
    const ui64 before = Cache().Memory_.PayloadUsage();
    const ui64 inMemoryBefore = Cache().Memory_.InMemoryOwnedPages();
    if (bytes > limit
        || (source == ECacheTier::InMemory
            && !trimInMemory
            && (bytes > InMemoryLimit() || NeedsInMemoryTrim())))
    {
        if (scan) {
            scan->Reset();
        }
        return false;
    }
    const ui64 target =
        stepBytes ? Max(limit - bytes, before - Min(before, stepBytes)) : limit - bytes;
    const ui64 inMemoryTarget =
        Min(InMemoryRequestedBytes_.load(std::memory_order_relaxed), EvictableByteBudget());
    const auto regularBytes = [&] {
        return Cache().RegularBytesAfterInMemoryMoves(inMemoryTarget);
    };
    const bool transfer = regularTarget != Max<ui64>();
    const ui64 regularBefore = transfer ? regularBytes() : 0;
    if (transfer && stepBytes) {
        regularTarget = Max(regularTarget, regularBefore - Min(regularBefore, stepBytes));
    }
    const auto needsWork = [&] {
        if (trimInMemory) {
            return NeedsInMemoryTrim();
        }
        if (transfer) {
            return regularBytes() > regularTarget;
        }
        const auto room = Cache().InMemoryTierRoom(spaceOp);
        const bool hasCredit = room.Bytes >= bytes && room.Pages != 0;
        return source == ECacheTier::Regular ? hasCredit && Cache().Memory_.PayloadUsage() > target
                                             : !hasCredit && !NeedsInMemoryTrim();
    };
    const auto& tier = spaceOp.View().Tiers[source];
    const ui64 coldSlots = tier.ColdStorage.SlotCount;
    const THotRingLayout hot{ tier.EffectiveHotSlotCount() };
    if (scan) {
        if (!needsWork()) {
            scan->Reset();
            return false;
        }
        const ui64 generation = spaceOp.EntryGeneration();
        if (scan->Generation_ != generation || scan->HotSlots_ != hot.SlotCount) {
            ui64 largest = 0;
            for (ui32 level = 0; level < HotLevelCount; ++level) {
                largest = Max(largest, hot.Ring(static_cast<EHotLevel>(level)).Size);
            }
            scan->Generation_ = generation;
            scan->HotSlots_ = hot.SlotCount;
            // Each chunk covers 256 Cold positions and 64 positions in each Hot level
            scan->ChunksRemaining_ =
                1 + (Max(coldSlots, largest * HotLevelCount) - 1) / CacheTransitionWorkBatch;
        }
        if (!scan->HasMore()) {
            return false;
        }
    }
    for (ui64 attempt = 0; attempt < Min<ui64>(coldSlots, CacheTransitionWorkBatch) && needsWork();
         ++attempt)
    {
        const ui64 position = scan
            ? scan->ColdPosition_++
            : ColdGrowthCursor_[source].fetch_add(1, std::memory_order_relaxed);
        auto& slot = tier.ColdStorage.Slots[position % coldSlots];
        ui64 raw = slot.load(std::memory_order_acquire);
        if (TryReclaimPage(spaceOp, source, raw, true, nullptr, trimInMemory)
            && slot.compare_exchange_strong(
                raw, 0, std::memory_order_relaxed, std::memory_order_relaxed))
        {
            tier.Rings->RemoveColdEntry();
        }
    }
    ui64 aged = 0;
    for (ui32 attempt = 0; attempt < CacheTransitionWorkBatch && needsWork(); ++attempt) {
        const ui64 position = scan
            ? scan->HotPosition_++
            : HotGrowthCursor_[source].fetch_add(1, std::memory_order_relaxed);
        const auto level = static_cast<EHotLevel>(position % HotLevelCount);
        const auto range = hot.Ring(level);
        if (attempt / HotLevelCount >= range.Size) {
            continue;
        }
        const ui64 raw =
            tier.HotStorage.Slots[range.Offset + position / HotLevelCount % range.Size].load(
                std::memory_order_acquire);
        TryReclaimPage(spaceOp, source, raw, false, &aged, trimInMemory);
    }
    if (aged != 0 && needsWork()) {
        // Prefer pages that already had no recorded hits before revisiting an aged page
        TryReclaimPage(spaceOp, source, aged, false, nullptr, trimInMemory);
    }
    const bool reclaimed = transfer     ? regularBytes() < regularBefore
        : source == ECacheTier::Regular ? Cache().Memory_.PayloadUsage() < before
                                        : Cache().Memory_.InMemoryOwnedPages() < inMemoryBefore;
    if (scan) {
        if (reclaimed || !needsWork()) {
            scan->Reset();
        } else {
            --scan->ChunksRemaining_;
        }
    }
    return reclaimed;
}

template <class TTraits>
bool TCacheEviction<TTraits>::TryReclaimPage(
    TSpaceOperation& spaceOp,
    ECacheTier source,
    ui64 raw,
    bool cold,
    ui64* aged,
    bool trimInMemory) noexcept
{
    const auto token = TCacheItem::FromRaw(raw);
    if (!spaceOp.Contains(token) || token.IsFrozen()) {
        return false;
    }
    auto& handle = spaceOp.Handles()[token.Index()];
    ui64 expected = handle.State.load(std::memory_order_acquire);
    auto state = THandleState::FromRaw(expected);
    if (!state.IsPageKind() || !state.IsStickyNoneField() || state.Refs() != 0) {
        return false;
    }
    if (cold) {
        if (!state.IsColdInTier(source)
            || (handle.ColdVersion.load(std::memory_order_acquire) & MaxItemVersion)
                != TColdCacheItem::FromRaw(raw).ColdVersion())
        {
            return false;
        }
    } else {
        if (!token.Matches(state) || !state.IsHotInTier(source)) {
            return false;
        }
        // A Hot page with recorded hits gets another chance
        if ((source == ECacheTier::Regular || trimInMemory) && state.Frequency() != 0) {
            if (handle.State.compare_exchange_strong(
                    expected, state.WithFrequency(0).Raw(), std::memory_order_relaxed,
                    std::memory_order_relaxed)
                && aged
                && *aged == 0)
            {
                *aged = raw;
            }
            return false;
        }
    }
    const auto page = TCacheItem::Make(state.Version(), token.Index());
    if (CanReTier(state) && TryReTier(spaceOp, page, state)) {
        return true;
    }
    if (source == ECacheTier::InMemory && (!trimInMemory || !NeedsInMemoryTrim())) {
        return false;
    }
    TOperationItemRef<TTraits> owner(spaceOp);
    TCollection* pageCollection = nullptr;
    if (!Cache().Table().TryBeginErase(spaceOp, page, state, owner.Get(), &pageCollection)) {
        return false;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterTombstoneOwnerClaim, page);
    FinishErase(spaceOp, page, EItemKind::Page, pageCollection);
    return true;
}

template <class TTraits>
bool TCacheEviction<TTraits>::Reclaim(TSpaceOperation& spaceOp, ui64 bytes) noexcept {
    return ReclaimCold(spaceOp, ECacheTier::Regular)
        || ReclaimCold(spaceOp, ECacheTier::InMemory)
        || EnforceCurrentLimit(spaceOp, bytes);
}

template <class TTraits>
bool TCacheEviction<TTraits>::ReclaimToLimits(
    TSpaceOperation& spaceOp,
    ui64 softLimit,
    ui32 step,
    ui64 bytes) noexcept
{
    bool progress = false;
    for (ui32 attempt = 0; attempt < step; ++attempt) {
        if (ExceedsLimit(Cache().Memory_.PayloadUsage(), Cache().Memory_.CurrentLimit(), bytes)
            || (softLimit == 0 && Cache().Memory_.Residency.ColdReclaimableItems() != 0))
        {
            if (!ReclaimCold(spaceOp, ECacheTier::Regular)
                && !ReclaimCold(spaceOp, ECacheTier::InMemory))
            {
                break;
            }
        } else if (Cache().Memory_.RetainedBytes() > softLimit) {
            if (!ProcessHotAtMinimum(spaceOp, ECacheTier::Regular)
                && !ProcessHotAtMinimum(spaceOp, ECacheTier::InMemory))
            {
                break;
            }
        } else {
            break;
        }
        progress = true;
    }
    return progress;
}

template <class TTraits>
ui32 TCacheEviction<TTraits>::ShrinkHotTarget(ui32 slots, ui32 step, ui32 minimum) const noexcept {
    return slots <= minimum ? 0 : slots - Min(slots - minimum, step);
}

template <class TTraits>
ui32 TCacheEviction<TTraits>::GrowHotTarget(
    const TSpaceOperation& spaceOp,
    ECacheTier tier,
    ui32 slots,
    ui32 step) const noexcept
{
    const ui32 maximum = static_cast<ui32>(spaceOp.View().Tiers[tier].HotStorage.SlotCount);
    return slots < maximum ? slots + Min(maximum - slots, Max<ui32>(1, step / 2)) : 0;
}

template <class TTraits>
ui32 TCacheEviction<TTraits>::HotResizeStep(ui32 slots) const noexcept {
    return Max(
        Cache().Policy_.MinResizeStep,
        static_cast<ui32>(std::ceil(slots * Cache().Policy_.ResizeStep)));
}

template <class TTraits>
bool TCacheEviction<TTraits>::DrainHotResize(TSpaceOperation& spaceOp) noexcept {
    bool progress = false;
    while (Cache().HotResize_.Phase() == EHotResizePhase::Cut) {
        const ECacheTier tier = Cache().HotResize_.Tier();
        ui32 level;
        ui64 raw;
        if (!Cache().Space().DrainHotResize(Cache().HotResize_, level, raw)) {
            break;
        }
        progress = true;
        if (raw != 0) {
            ProcessHot(spaceOp, tier, static_cast<EHotLevel>(level), TCacheItem::FromRaw(raw));
        }
    }
    return progress;
}

template <class TTraits>
bool TCacheEviction<TTraits>::EnforceCurrentLimit(
    TSpaceOperation& spaceOp,
    ui64 bytes,
    bool forceShrinkHot) noexcept
{
    const ui64 liveInMemory = InMemoryLimit();
    if (ObservedInMemoryLimit_.exchange(liveInMemory, std::memory_order_acq_rel) != liveInMemory) {
        Cache().Capacity().RequestTierRebalance();
    }
    const ui64 soft = Cache().RetentionLimit();
    const bool currentPressure =
        ExceedsLimit(Cache().Memory_.PayloadUsage(), Cache().Memory_.CurrentLimit(), bytes);
    // Successful cold replacement can leave a stale hint. Recheck limits before shrinking Hot
    const bool pressureHint = SoftLimitPressure_.exchange(false, std::memory_order_relaxed);
    const bool retentionPressure = Cache().Memory_.RetainedBytes() > soft;
    bool progress = false;
    if (currentPressure) {
        progress =
            ReclaimCold(spaceOp, ECacheTier::Regular) || ReclaimCold(spaceOp, ECacheTier::InMemory);
    }
    if (auto guard = Cache().HotResize_.TryLock()) {
        auto current = Cache().Space().BeginOperation();
        if (Cache().HotResize_.Phase() == EHotResizePhase::Cut) {
            progress = DrainHotResize(current) || progress;
        } else {
            const ui64 physical = Cache().Memory_.PayloadUsage();
            const ui64 limit = Cache().Memory_.CurrentLimit();
            const ui64 free = limit - Min(limit, physical);
            const ui64 headroom = Cache().Memory_.Residency.ColdReclaimableBytes(EItemKind::Page)
                + free
                - Min(free, bytes);
            const ui64 freeHandles = Cache().Memory_.Residency.ColdReclaimableItems()
                + current.View().FreeState->Count();
            const ui64 usable = current.AllocationLimit()
                - 2
                - Min(current.AllocationLimit() - 2, Cache().Memory_.Residency.Sticky().Pages());
            const bool low = headroom < FractionCeil(EvictableByteBudget(), Cache().Policy_.ColdMin)
                || freeHandles < (usable + 4) / 5;
            const bool high = headroom > FractionCeil(EvictableByteBudget(), Cache().Policy_.Grow)
                && freeHandles > (usable * 3 + 9) / 10;
            const bool pressure =
                ExceedsLimit(physical, limit, bytes) || forceShrinkHot || retentionPressure;
            const auto minimums = Cache().Policy_.HotMinimums(HasInMemoryWork());
            for (auto tier : { ECacheTier::Regular, ECacheTier::InMemory }) {
                const ui32 slots =
                    static_cast<ui32>(current.View().Tiers[tier].EffectiveHotSlotCount());
                const ui32 minimum = static_cast<ui32>(
                    Min<ui64>(minimums[tier], current.View().Tiers[tier].HotStorage.SlotCount));
                const ui32 step = HotResizeStep(slots);
                ui32 target = 0;
                if (slots < minimum) {
                    target = minimum;
                } else if (
                    pressure
                    || low
                    || (tier == ECacheTier::InMemory
                        && InMemoryAllocatedBytes_.load(std::memory_order_relaxed) == Max<ui64>()
                        && NeedsInMemoryTrim()))
                {
                    target = ShrinkHotTarget(slots, step, minimum);
                    if (!target) {
                        progress = ProcessHotAtMinimum(current, tier) || progress;
                    }
                } else if (high && !currentPressure) {
                    target = GrowHotTarget(current, tier, slots, step);
                }
                if (target && Cache().Space().BeginHotResize(tier, target, Cache().HotResize_)) {
                    progress = true;
                    progress = DrainHotResize(current) || progress;
                    break;
                }
                if (progress && tier == ECacheTier::Regular && !pressure) {
                    break;
                }
            }
        }
    }
    if (currentPressure || pressureHint || retentionPressure || soft == 0) {
        progress = ReclaimToLimits(spaceOp, soft, CacheTransitionWorkBatch, bytes) || progress;
        if (Cache().Memory_.RetainedBytes() > soft) {
            SoftLimitPressure_.store(true, std::memory_order_relaxed);
        }
    }
    return progress;
}

template ui64 TCacheEviction<TProdTraits>::FractionCeil(ui64, double) noexcept;
template ui64 TCacheEviction<TProdTraits>::InMemoryLimit() const noexcept;
template ui64 TCacheEviction<TProdTraits>::InMemoryAllocation() const noexcept;
template void TCacheEviction<TProdTraits>::SetInMemoryAllocation(ui64) noexcept;
template bool TCacheEviction<TProdTraits>::ReclaimRegularTo(
    TSpaceOperation&,
    ui64,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TProdTraits>::UpdateInMemoryLimit(ui64) noexcept;
template bool TCacheEviction<TProdTraits>::ReclaimRegularForInMemory(
    TSpaceOperation&,
    ui64,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TProdTraits>::ReclaimStaleInMemory(
    TSpaceOperation&,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template void TCacheEviction<TProdTraits>::RefreshInMemoryLimits() noexcept;
template bool TCacheEviction<TProdTraits>::TrimInMemory(
    TSpaceOperation&,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TProdTraits>::Reclaim(TSpaceOperation&, ui64) noexcept;
template bool
TCacheEviction<TProdTraits>::ReclaimToLimits(TSpaceOperation&, ui64, ui32, ui64) noexcept;
template ui32 TCacheEviction<TProdTraits>::ShrinkHotTarget(ui32, ui32, ui32) const noexcept;
template ui32 TCacheEviction<TProdTraits>::GrowHotTarget(
    const TSpaceOperation&,
    ECacheTier,
    ui32,
    ui32) const noexcept;
template ui32 TCacheEviction<TProdTraits>::HotResizeStep(ui32) const noexcept;
template bool TCacheEviction<TProdTraits>::DrainHotResize(TSpaceOperation&) noexcept;
template bool
TCacheEviction<TProdTraits>::EnforceCurrentLimit(TSpaceOperation&, ui64, bool) noexcept;
template ui64 TCacheEviction<TTestTraits>::FractionCeil(ui64, double) noexcept;
template ui64 TCacheEviction<TTestTraits>::InMemoryLimit() const noexcept;
template ui64 TCacheEviction<TTestTraits>::InMemoryAllocation() const noexcept;
template void TCacheEviction<TTestTraits>::SetInMemoryAllocation(ui64) noexcept;
template bool TCacheEviction<TTestTraits>::ReclaimRegularTo(
    TSpaceOperation&,
    ui64,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TTestTraits>::UpdateInMemoryLimit(ui64) noexcept;
template bool TCacheEviction<TTestTraits>::ReclaimRegularForInMemory(
    TSpaceOperation&,
    ui64,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TTestTraits>::ReclaimStaleInMemory(
    TSpaceOperation&,
    ui64,
    TInMemoryReclaimScan*) noexcept;
template void TCacheEviction<TTestTraits>::RefreshInMemoryLimits() noexcept;
template bool TCacheEviction<TTestTraits>::TrimInMemory(
    TSpaceOperation&,
    TInMemoryReclaimScan*) noexcept;
template bool TCacheEviction<TTestTraits>::Reclaim(TSpaceOperation&, ui64) noexcept;
template bool
TCacheEviction<TTestTraits>::ReclaimToLimits(TSpaceOperation&, ui64, ui32, ui64) noexcept;
template ui32 TCacheEviction<TTestTraits>::ShrinkHotTarget(ui32, ui32, ui32) const noexcept;
template ui32 TCacheEviction<TTestTraits>::GrowHotTarget(
    const TSpaceOperation&,
    ECacheTier,
    ui32,
    ui32) const noexcept;
template ui32 TCacheEviction<TTestTraits>::HotResizeStep(ui32) const noexcept;
template bool TCacheEviction<TTestTraits>::DrainHotResize(TSpaceOperation&) noexcept;
template bool
TCacheEviction<TTestTraits>::EnforceCurrentLimit(TSpaceOperation&, ui64, bool) noexcept;

} // namespace NKikimr::NSharedCache
