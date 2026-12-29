#pragma once

#include "cache_item.h"

#include <util/generic/algorithm.h>

#include <array>
#include <atomic>

namespace NKikimr::NSharedCache {

// State transitions can overtake category accounting, temporarily making these estimates negative.
class alignas(64) TCacheCategoryUsage {
public:
    i64 BytesEstimate() const noexcept {
        return Bytes_.load(std::memory_order_relaxed);
    }

    i64 PagesEstimate() const noexcept {
        return Pages_.load(std::memory_order_relaxed);
    }

    ui64 Bytes() const noexcept {
        return static_cast<ui64>(Max<i64>(BytesEstimate(), 0));
    }

    ui64 Pages() const noexcept {
        return static_cast<ui64>(Max<i64>(PagesEstimate(), 0));
    }

    void AddBytes(i64 bytes) noexcept {
        Bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    void RemoveBytes(i64 bytes) noexcept {
        Bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    }

    void AddPage(EItemKind kind) noexcept {
        if (kind == EItemKind::Page) {
            Pages_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void RemovePage(EItemKind kind) noexcept {
        if (kind == EItemKind::Page) {
            Pages_.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    void TransferBytesTo(TCacheCategoryUsage& destination, ui64 bytes) noexcept {
        const i64 estimatedBytes = static_cast<i64>(bytes);
        destination.Bytes_.fetch_add(estimatedBytes, std::memory_order_relaxed);
        Bytes_.fetch_sub(estimatedBytes, std::memory_order_relaxed);
    }

    void TransferPageTo(TCacheCategoryUsage& destination, EItemKind kind) noexcept {
        if (kind != EItemKind::Page) {
            return;
        }
        destination.Pages_.fetch_add(1, std::memory_order_relaxed);
        Pages_.fetch_sub(1, std::memory_order_relaxed);
    }

private:
    std::atomic<i64> Bytes_{ 0 };
    std::atomic<i64> Pages_{ 0 };
};

struct TCacheTierUsage {
    TCacheCategoryUsage Hot;
    TCacheCategoryUsage Cold;
    TCacheCategoryUsage Pending;
    std::array<std::atomic<i64>, 2> ReclaimableBytes{};
    std::atomic<i64> ReclaimableItems{ 0 };
};

class TCacheResidency {
public:
    TCacheTierUsage& Tier(ECacheTier tier) noexcept {
        return Tiers_[tier];
    }

    const TCacheTierUsage& Tier(ECacheTier tier) const noexcept {
        return Tiers_[tier];
    }

    TCacheCategoryUsage& Hot(ECacheTier tier = ECacheTier::Regular) noexcept {
        return Tier(tier).Hot;
    }

    const TCacheCategoryUsage& Hot(ECacheTier tier = ECacheTier::Regular) const noexcept {
        return Tier(tier).Hot;
    }

    TCacheCategoryUsage& Cold(ECacheTier tier = ECacheTier::Regular) noexcept {
        return Tier(tier).Cold;
    }

    const TCacheCategoryUsage& Cold(ECacheTier tier = ECacheTier::Regular) const noexcept {
        return Tier(tier).Cold;
    }

    TCacheCategoryUsage& Sticky() noexcept {
        return Sticky_;
    }

    const TCacheCategoryUsage& Sticky() const noexcept {
        return Sticky_;
    }

    void AddRetiredBytes(i64 bytes) noexcept {
        RetiredBytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    i64 RetiredBytes() const noexcept {
        return RetiredBytes_.load(std::memory_order_relaxed);
    }

    TCacheCategoryUsage& ResidentCategory(EHandleState state) noexcept;

    ui64 ReadyBytes(ECacheTier tier) const noexcept {
        const i64 retired = tier == ECacheTier::Regular ? RetiredBytes() : 0;
        return Hot(tier).Bytes() + Max<i64>(Cold(tier).BytesEstimate() - retired, 0);
    }

    ui64 ColdReclaimableBytes(ECacheTier tier, EItemKind kind = EItemKind::Page) const noexcept {
        const auto& bytes = Tier(tier).ReclaimableBytes[static_cast<ui32>(kind)];
        return static_cast<ui64>(Max<i64>(bytes.load(std::memory_order_relaxed), 0));
    }

    ui64 ColdReclaimableBytes(EItemKind kind = EItemKind::Page) const noexcept {
        return ColdReclaimableBytes(ECacheTier::Regular, kind)
            + ColdReclaimableBytes(ECacheTier::InMemory, kind);
    }

    ui64 ColdReclaimableItems(ECacheTier tier) const noexcept {
        return static_cast<ui64>(
            Max<i64>(Tier(tier).ReclaimableItems.load(std::memory_order_relaxed), 0));
    }

    ui64 ColdReclaimableItems() const noexcept {
        return ColdReclaimableItems(ECacheTier::Regular)
            + ColdReclaimableItems(ECacheTier::InMemory);
    }

    // Returns true when a newly unreferenced Cold item can make progress
    bool UpdateColdReclaimable(
        ui64 reclaimableBytes, THandleState before, THandleState after) noexcept;

private:
    std::array<TCacheTierUsage, CacheTierCount> Tiers_;
    TCacheCategoryUsage Sticky_;
    // Regular Cold includes retired items until their last reference is released
    std::atomic<i64> RetiredBytes_{ 0 };
};

inline bool TCacheResidency::UpdateColdReclaimable(
    ui64 reclaimableBytes,
    THandleState before,
    THandleState after) noexcept
{
    const auto reclaimable = [](THandleState state) {
        return state.IsCold() && state.IsStickyNoneField() && state.Refs() == 0;
    };
    const bool wasReclaimable = reclaimable(before);
    const bool isReclaimable = reclaimable(after);
    if (wasReclaimable == isReclaimable && (!wasReclaimable || before.Tier() == after.Tier())) {
        return false;
    }
    const i64 bytes = static_cast<i64>(reclaimableBytes);
    if (wasReclaimable) {
        auto& tier = Tier(before.Tier());
        tier.ReclaimableBytes[static_cast<ui32>(before.Kind())].fetch_sub(
            bytes, std::memory_order_relaxed);
        tier.ReclaimableItems.fetch_sub(1, std::memory_order_relaxed);
    }
    if (isReclaimable) {
        auto& tier = Tier(after.Tier());
        tier.ReclaimableBytes[static_cast<ui32>(after.Kind())].fetch_add(
            bytes, std::memory_order_relaxed);
        tier.ReclaimableItems.fetch_add(1, std::memory_order_relaxed);
    }
    return isReclaimable;
}

} // namespace NKikimr::NSharedCache
