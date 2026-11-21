#pragma once

#include "cache_cyclic_buffer.h"
#include "cache_mapping.h"

#include <algorithm>
#include <array>

namespace NKikimr::NSharedCache {

enum ECacheTier : ui8;

enum EHotLevel : ui32 {
    L0,
    L1,
    L2,
    L3,
};

inline constexpr ui32 HotLevelCount = 4;
inline constexpr ui32 ColdSegmentCount = 4;

struct TCacheTierCapacity {
    ui64 HotSlots = 0;
    ui64 ColdSlots = 0;

    constexpr bool operator==(const TCacheTierCapacity&) const noexcept = default;
};

struct THotRingRange {
    ui64 Offset = 0;
    ui64 Size = 0;

    constexpr ui64 End() const noexcept {
        return Offset + Size;
    }
};

struct THotRingLayout {
    ui64 SlotCount = 0;

    constexpr bool IsValid() const noexcept {
        return SlotCount >= HotLevelCount;
    }

    constexpr THotRingRange Ring(EHotLevel level) const noexcept;

    TRingState::TSlots Ring(EHotLevel level, TRingState::TSlots storage) const noexcept {
        const auto range = Ring(level);
        return { storage.data() + range.Offset, range.Size };
    }
};

class TCacheTierRings {
public:
    Y_FORCE_INLINE TRingState& Hot(EHotLevel level) noexcept {
        Y_DEBUG_ABORT_UNLESS(level < HotLevelCount);
        return HotStates_[level];
    }

    Y_FORCE_INLINE TRingState& Cold(ui32 segment = 0) noexcept {
        Y_DEBUG_ABORT_UNLESS(segment < ColdSegmentCount);
        return ColdStates_[segment];
    }

    ui64 ColdEntries() const noexcept {
        return ColdEntries_.load(std::memory_order_relaxed);
    }

    void AddColdEntry() noexcept {
        ColdEntries_.fetch_add(1, std::memory_order_relaxed);
    }

    void RemoveColdEntry() noexcept {
        const ui64 previous = ColdEntries_.fetch_sub(1, std::memory_order_relaxed);
        Y_ABORT_UNLESS(previous != 0);
    }

private:
    std::array<TRingState, HotLevelCount> HotStates_;
    std::array<TRingState, ColdSegmentCount> ColdStates_;
    // Occupied physical words, including stale hints and enqueues in progress
    std::atomic<ui64> ColdEntries_{ 0 };
};

struct TCacheRingStorageView {
    std::atomic<ui64>* Slots = nullptr;
    size_t Bytes = 0;
    // Logical geometry can remain smaller than the mapped backing during migration
    ui64 SlotCount = 0;

    // Copy backing without changing this snapshot's logical bounds
    void CopyMapping(const TCacheRingStorageView& source) noexcept {
        Slots = source.Slots;
        Bytes = source.Bytes;
    }
};

// Borrows one tier's storage and stable ring states; the caller protects their lifetime
struct TCacheTierView {
    TCacheTierRings* Rings = nullptr;
    TCacheRingStorageView HotStorage;
    TCacheRingStorageView ColdStorage;
    std::atomic<ui64>* EffectiveHotSlots = nullptr;
    ECacheTier Id{};

    Y_FORCE_INLINE ui64 EffectiveHotSlotCount() const noexcept {
        const ui64 effective = EffectiveHotSlots
            ? EffectiveHotSlots->load(std::memory_order_relaxed)
            : HotStorage.SlotCount;
        return std::min(effective, HotStorage.SlotCount);
    }

    Y_FORCE_INLINE bool IsAllowedHotSlot(const std::atomic<ui64>* slot) const noexcept {
        Y_DEBUG_ABORT_UNLESS(
            slot >= HotStorage.Slots && slot < HotStorage.Slots + HotStorage.SlotCount);
        return static_cast<ui64>(slot - HotStorage.Slots) < EffectiveHotSlotCount();
    }

    Y_FORCE_INLINE TRingState::TRing MakeHotRing(EHotLevel level) const noexcept;

    Y_FORCE_INLINE ui32 ColdSegments() const noexcept {
        return static_cast<ui32>(std::min<ui64>(ColdStorage.SlotCount, ColdSegmentCount));
    }

    Y_FORCE_INLINE TRingState::TRing MakeColdRing(ui32 segment = 0) const noexcept {
        Y_DEBUG_ABORT_UNLESS(Rings && ColdStorage.Slots && segment < ColdSegments());
        return Rings->Cold(segment).MakeRing(ColdRingSlots(segment));
    }

    void CopyMappings(const TCacheTierView& source) noexcept {
        HotStorage.CopyMapping(source.HotStorage);
        ColdStorage.CopyMapping(source.ColdStorage);
    }

private:
    TRingState::TSlots ColdRingSlots(ui32 segment) const noexcept {
        const ui64 base = ColdStorage.SlotCount / ColdSegmentCount;
        const ui64 extra = ColdStorage.SlotCount % ColdSegmentCount;
        const ui64 capacity = base + (segment < extra);
        const ui64 offset = segment * base + std::min<ui64>(segment, extra);
        return { ColdStorage.Slots + offset, capacity };
    }
};

// Mapping ownership only; the shared space coordinates publication and reclamation
struct TCacheTierStorage {
    TSpaceMapping Hot;
    TSpaceMapping Cold;
};

constexpr THotRingRange THotRingLayout::Ring(EHotLevel level) const noexcept {
    Y_DEBUG_ABORT_UNLESS(IsValid() && level < HotLevelCount);
    // Existing 7:5:2:1 weights, with one slot per level for small standalone tiers
    const ui64 l3 = std::max<ui64>(1, SlotCount / 15);
    const ui64 l2 = std::max<ui64>(1, (SlotCount / 15) * 2 + ((SlotCount % 15) * 2) / 15);
    const ui64 l1 = std::max<ui64>(1, SlotCount / 3);
    const ui64 l0 = SlotCount - l3 - l2 - l1;
    const ui64 sizes[]{ l0, l1, l2, l3 };
    const ui64 offsets[]{ l3 + l2 + l1, l3 + l2, l3, 0 };
    return { offsets[level], sizes[level] };
}

Y_FORCE_INLINE TRingState::TRing TCacheTierView::MakeHotRing(EHotLevel level) const noexcept {
    Y_DEBUG_ABORT_UNLESS(Rings && HotStorage.Slots);
    const auto slots = THotRingLayout{ EffectiveHotSlotCount() }.Ring(
        level, { HotStorage.Slots, HotStorage.SlotCount });
    return Rings->Hot(level).MakeRing(slots);
}

} // namespace NKikimr::NSharedCache
