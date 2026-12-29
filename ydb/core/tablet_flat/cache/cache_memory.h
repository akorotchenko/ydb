#pragma once

#include "cache_fwd.h"
#include "cache_budget.h"
#include "cache_item.h"
#include "cache_residency.h"

#include <util/generic/algorithm.h>
#include <util/generic/ylimits.h>
#include <util/system/yassert.h>

#include <atomic>

namespace NKikimr::NSharedCache {

class TCacheBudget {
public:
    TCacheResidency Residency;

    Y_FORCE_INLINE TCacheBudget(ui64 staticBytes, ui64 initialLimit, ui64 reservationLimit) noexcept
        : StaticBytes_(staticBytes)
        , OverallUsage_(staticBytes)
        , CurrentLimit_(initialLimit)
        , HardLimit_(initialLimit)
        , ReservationLimit_(reservationLimit)
    {}

    ui64 CurrentLimit() const noexcept {
        return CurrentLimit_.load(std::memory_order_relaxed);
    }

    ui64 SoftLimit() const noexcept {
        return SoftLimit_.load(std::memory_order_relaxed);
    }

    ui64 HardLimit() const noexcept {
        return HardLimit_.load(std::memory_order_relaxed);
    }

    ui64 ReservationLimit() const noexcept {
        return ReservationLimit_;
    }

    void SetCurrentLimit(ui64 limit) noexcept {
        CurrentLimit_.store(limit, std::memory_order_relaxed);
    }

    void SetHardLimit(ui64 limit) noexcept {
        HardLimit_.store(limit, std::memory_order_relaxed);
    }

    void SetSoftLimitOverride(ui64 limit) noexcept {
        SoftLimitOverride_.store(limit, std::memory_order_release);
    }

    ui64 RefreshSoftLimit(double gapFraction, ui64 minimumGap) noexcept;

    ui64 ResidentBytes() const noexcept {
        return ResidentBytes_.load(std::memory_order_relaxed);
    }

    ui64 StaticBytes() const noexcept {
        return StaticBytes_.load(std::memory_order_relaxed);
    }

    ui64 StaticDeltaBytes() const noexcept {
        return StaticDeltaBytes_.load(std::memory_order_relaxed);
    }

    ui64 OverallUsage() const noexcept {
        return OverallUsage_.load(std::memory_order_relaxed);
    }

    ui64 PayloadUsage() const noexcept {
        return PageUsage_.load(std::memory_order_relaxed);
    }

    ui64 RetainedBytes() const noexcept {
        return RetainedBytes_.load(std::memory_order_relaxed);
    }

    ui64 StickyOwnedBytes() const noexcept {
        return StickyOwnedBytes_.load(std::memory_order_relaxed);
    }

    void SetInMemoryPageLimit(ui64 pages) noexcept {
        InMemoryPageLimit_.store(pages, std::memory_order_relaxed);
    }

    ui64 InMemoryPageLimit() const noexcept {
        return InMemoryPageLimit_.load(std::memory_order_relaxed);
    }

    ui64 InMemoryOwnedBytes() const noexcept {
        return InMemoryOwnedBytes_.load(std::memory_order_relaxed);
    }

    ui64 InMemoryOwnedPages() const noexcept {
        return InMemoryOwnedPages_.load(std::memory_order_relaxed);
    }

    bool InMemoryOverLimit(ui64 byteLimit) const noexcept {
        return InMemoryOwnedBytes() > byteLimit || InMemoryOwnedPages() > InMemoryPageLimit();
    }

    bool CanReserveInMemory(ui64 bytes, ui64 pages, ui64 byteLimit) const noexcept;
    TInMemoryReservation TryReserveInMemory(ui64 bytes, ui64 byteLimit) noexcept;
    void ReleaseInMemory(ui64 bytes) noexcept;

    bool TryAddRetainedBytes(ui64 bytes, ui64 limit) noexcept;

    void AddRetainedBytes(ui64 bytes) noexcept {
        RetainedBytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    void ReleaseRetainedBytes(ui64 bytes) noexcept {
        SubtractExactBytes(RetainedBytes_, bytes);
    }

    void AddStickyOwnedBytes(ui64 bytes) noexcept {
        StickyOwnedBytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    // Sticky ownership counts page payloads; collection records contribute only to the resident-state estimates.
    void ReleaseStickyOwnedBytes(EItemKind kind, ui64 bytes) noexcept;

    ui64 InMemoryEligibleResidentBytes() const noexcept {
        return InMemoryEligibleResidentBytes_.load(std::memory_order_relaxed);
    }

    ui64 InMemoryEligibleReadyBytes() const noexcept {
        return InMemoryEligibleReadyBytes_.load(std::memory_order_relaxed);
    }

    void UpdateInMemoryEligibleResidentBytes(ui64 previous, ui64 current) noexcept {
        UpdateAggregate(InMemoryEligibleResidentBytes_, previous, current);
    }

    void UpdateInMemoryEligibleReadyBytes(ui64 previous, ui64 current) noexcept {
        UpdateAggregate(InMemoryEligibleReadyBytes_, previous, current);
    }

    // Counts claimed resource notifications, not every resource change
    ui64 AdmissionGeneration() const noexcept {
        return ResourceWaitState_.load(std::memory_order_acquire) >> 1;
    }

    // The caller notifies its resource waiter when this returns true
    bool NotifyResourcesAvailable() noexcept;

    void ArmResourceWait() noexcept;

    void DisarmResourceWait() noexcept {
        ResourceWaitState_.fetch_and(~ResourceWaitArmedMask, std::memory_order_release);
    }

    // The caller checks its current limit against usage before each attempt.
    bool TryReserve(ui64& usage, ui64 bytes, ui64 pages) noexcept;

    void AccountPageReservation(ui64 bytes, ui64 pages) noexcept;

    void ReleaseReservation(ui64 bytes, ui64) noexcept {
        SubtractExactBytes(OverallUsage_, bytes);
        SubtractExactBytes(PageUsage_, bytes);
    }

    void CompleteReservedPage() noexcept {}

    void CompleteReservedBytes(ui64) noexcept {}

    void AddResident(ui64 bytes) noexcept {
        ResidentBytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    void RemoveResident(ui64 bytes) noexcept {
        SubtractExactBytes(ResidentBytes_, bytes);
    }

    void ReleasePayloadCharge(ui64 bytes, EItemKind kind) noexcept;

    Y_FORCE_INLINE void PrepareStaticResize(ui64 bytes) noexcept {
        Y_DEBUG_ABORT_UNLESS(StaticDeltaBytes_.load(std::memory_order_relaxed) == 0);
        StaticDeltaBytes_.fetch_add(bytes, std::memory_order_relaxed);
        OverallUsage_.fetch_add(bytes, std::memory_order_relaxed);
    }

    Y_FORCE_INLINE void CancelStaticResize(ui64 bytes) noexcept {
        SubtractExactBytes(StaticDeltaBytes_, bytes);
        SubtractExactBytes(OverallUsage_, bytes);
    }

    void CommitStaticResize(ui64 oldStaticBytes, ui64 targetStaticBytes) noexcept;

private:
    static bool TryAddBounded(std::atomic<ui64>& counter, ui64 amount, ui64 limit) noexcept;

    static ui64 CalculateSoftLimit(ui64 currentLimit, double gapFraction, ui64 minimumGap) noexcept;

    static void UpdateAggregate(std::atomic<ui64>& total, ui64 previous, ui64 current) noexcept;

protected:
    static void SubtractExactBytes(std::atomic<ui64>& counter, ui64 bytes) noexcept {
        const ui64 previous = counter.fetch_sub(bytes, std::memory_order_relaxed);
        Y_ABORT_UNLESS(previous >= bytes);
    }

private: // Data members
    alignas(64) std::atomic<ui64> ResidentBytes_{ 0 };
    alignas(64) std::atomic<ui64> StaticBytes_{ 0 };
    std::atomic<ui64> StaticDeltaBytes_{ 0 };
    alignas(64) std::atomic<ui64> OverallUsage_{ 0 };
    alignas(64) std::atomic<ui64> PageUsage_{ 0 };
    alignas(64) std::atomic<ui64> RetainedBytes_{ 0 };
    alignas(64) std::atomic<ui64> StickyOwnedBytes_{ 0 };
    alignas(64) std::atomic<ui64> InMemoryPageLimit_{ 0 };
    alignas(64) std::atomic<ui64> InMemoryOwnedBytes_{ 0 };
    std::atomic<ui64> InMemoryOwnedPages_{ 0 };
    alignas(64) std::atomic<ui64> InMemoryEligibleResidentBytes_{ 0 };
    std::atomic<ui64> InMemoryEligibleReadyBytes_{ 0 };
    alignas(64) std::atomic<ui64> CurrentLimit_{ 0 };
    std::atomic<ui64> SoftLimitOverride_{ Max<ui64>() };
    std::atomic<ui64> SoftLimit_{ 0 };
    std::atomic<ui64> HardLimit_{ 0 };
    ui64 ReservationLimit_ = 0;
    static constexpr ui64 ResourceWaitArmedMask = 1;
    static constexpr ui64 ResourceWaitGenerationStep = 2;
    // Bit 0 arms the shared retry event; bits 1..63 count claimed notifications
    alignas(64) std::atomic<ui64> ResourceWaitState_{ 0 };
};

class TTestCacheBudget : public TCacheBudget {
public:
    using TCacheBudget::TCacheBudget;

    ui64 ReservedBytes() const noexcept {
        return ReservedBytes_.load(std::memory_order_relaxed);
    }

    ui64 ReservedPages() const noexcept {
        return ReservedPages_.load(std::memory_order_relaxed);
    }

    bool TryReserve(ui64& usage, ui64 bytes, ui64 pages) noexcept {
        if (!TCacheBudget::TryReserve(usage, bytes, pages)) {
            return false;
        }
        RecordReservation(bytes, pages);
        return true;
    }

    void AccountPageReservation(ui64 bytes, ui64 pages) noexcept {
        TCacheBudget::AccountPageReservation(bytes, pages);
        RecordReservation(bytes, pages);
    }

    void ReleaseReservation(ui64 bytes, ui64 pages) noexcept {
        SubtractExactBytes(ReservedBytes_, bytes);
        SubtractExactBytes(ReservedPages_, pages);
        TCacheBudget::ReleaseReservation(bytes, pages);
    }

    void CompleteReservedPage() noexcept {
        SubtractExactBytes(ReservedPages_, 1);
    }

    void CompleteReservedBytes(ui64 bytes) noexcept {
        SubtractExactBytes(ReservedBytes_, bytes);
    }

private:
    void RecordReservation(ui64 bytes, ui64 pages) noexcept {
        ReservedBytes_.fetch_add(bytes, std::memory_order_relaxed);
        ReservedPages_.fetch_add(pages, std::memory_order_relaxed);
    }

    std::atomic<ui64> ReservedBytes_{ 0 };
    std::atomic<ui64> ReservedPages_{ 0 };
};

// Inline implementations

inline bool TCacheBudget::TryAddRetainedBytes(ui64 bytes, ui64 limit) noexcept {
    ui64 retained = RetainedBytes_.load(std::memory_order_relaxed);
    for (;;) {
        if (retained > limit || bytes > limit - retained) {
            return false;
        }
        if (RetainedBytes_.compare_exchange_weak(
                retained, retained + bytes, std::memory_order_relaxed, std::memory_order_relaxed))
        {
            return true;
        }
    }
}

inline void TCacheBudget::ReleaseStickyOwnedBytes(EItemKind kind, ui64 bytes) noexcept {
    if (kind == EItemKind::Page) {
        SubtractExactBytes(StickyOwnedBytes_, bytes);
    }
}

inline bool TCacheBudget::NotifyResourcesAvailable() noexcept {
    ui64 expected = ResourceWaitState_.load(std::memory_order_relaxed);
    for (;;) {
        const bool armed = (expected & ResourceWaitArmedMask) != 0;
        const ui64 desired =
            armed ? (expected + ResourceWaitGenerationStep) & ~ResourceWaitArmedMask : expected;
        // Generic publishers retain the same-value RMW; unmarked Hot ref releases never enter here
        if (ResourceWaitState_.compare_exchange_weak(
                expected, desired, std::memory_order_acq_rel, std::memory_order_relaxed))
        {
            return armed;
        }
    }
}

inline void TCacheBudget::ArmResourceWait() noexcept {
    // Arm before probing; acquire resource changes published by earlier notifier RMWs
    ResourceWaitState_.fetch_or(ResourceWaitArmedMask, std::memory_order_acq_rel);
}

inline bool TCacheBudget::TryReserve(ui64& usage, ui64 bytes, ui64) noexcept {
    if (PageUsage_.compare_exchange_weak(
            usage, usage + bytes, std::memory_order_relaxed, std::memory_order_relaxed))
    {
        OverallUsage_.fetch_add(bytes, std::memory_order_relaxed);
        return true;
    }
    return false;
}

inline void TCacheBudget::AccountPageReservation(ui64 bytes, ui64 pages) noexcept {
    if (bytes == 0 && pages == 0) {
        return;
    }
    // Written pages and forward reads are charged without checking the cache byte target
    PageUsage_.fetch_add(bytes, std::memory_order_relaxed);
    OverallUsage_.fetch_add(bytes, std::memory_order_relaxed);
}

inline void TCacheBudget::ReleasePayloadCharge(ui64 bytes, EItemKind kind) noexcept {
    SubtractExactBytes(OverallUsage_, bytes);
    if (kind == EItemKind::Page) {
        SubtractExactBytes(PageUsage_, bytes);
    }
}

inline void
TCacheBudget::UpdateAggregate(std::atomic<ui64>& total, ui64 previous, ui64 current) noexcept
{
    if (current > previous) {
        total.fetch_add(current - previous, std::memory_order_relaxed);
    } else if (current < previous) {
        SubtractExactBytes(total, previous - current);
    }
}

} // namespace NKikimr::NSharedCache
