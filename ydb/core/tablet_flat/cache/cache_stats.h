#pragma once

#include "cache_fwd.h"

#include <util/system/types.h>

#include <atomic>

namespace NKikimr::NSharedCache {

struct TCacheRequestStats {
    ui64 RequestedPages = 0;
    ui64 RequestedBytes = 0;
    ui64 HitPages = 0;
    ui64 HitBytes = 0;
    ui64 MissPages = 0;
    ui64 MissBytes = 0;

    void AddAdmission(ECacheResultStatus status, ui64 bytes) noexcept {
        ++RequestedPages;
        RequestedBytes += bytes;
        if (status == ECacheResultStatus::Hit) {
            ++HitPages;
            HitBytes += bytes;
            return;
        }
        ++MissPages;
        MissBytes += bytes;
    }
};

class alignas(64) TCacheRequestCounters {
public:
    TCacheRequestStats Snapshot() const noexcept {
        return {
            .RequestedPages = RequestedPages_.load(std::memory_order_relaxed),
            .RequestedBytes = RequestedBytes_.load(std::memory_order_relaxed),
            .HitPages = HitPages_.load(std::memory_order_relaxed),
            .HitBytes = HitBytes_.load(std::memory_order_relaxed),
            .MissPages = MissPages_.load(std::memory_order_relaxed),
            .MissBytes = MissBytes_.load(std::memory_order_relaxed),
        };
    }

    void Add(const TCacheRequestStats& stats) noexcept {
        RequestedPages_.fetch_add(stats.RequestedPages, std::memory_order_relaxed);
        RequestedBytes_.fetch_add(stats.RequestedBytes, std::memory_order_relaxed);
        HitPages_.fetch_add(stats.HitPages, std::memory_order_relaxed);
        HitBytes_.fetch_add(stats.HitBytes, std::memory_order_relaxed);
        MissPages_.fetch_add(stats.MissPages, std::memory_order_relaxed);
        MissBytes_.fetch_add(stats.MissBytes, std::memory_order_relaxed);
    }

private:
    std::atomic<ui64> RequestedPages_{ 0 };
    std::atomic<ui64> RequestedBytes_{ 0 };
    std::atomic<ui64> HitPages_{ 0 };
    std::atomic<ui64> HitBytes_{ 0 };
    std::atomic<ui64> MissPages_{ 0 };
    std::atomic<ui64> MissBytes_{ 0 };
};

} // namespace NKikimr::NSharedCache
