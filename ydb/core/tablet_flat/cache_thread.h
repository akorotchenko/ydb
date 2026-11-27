#pragma once

#include <ydb/library/actors/core/subsystem.h>

#include <util/system/compiler.h>
#include <util/system/types.h>
#include <util/system/yassert.h>

#include <atomic>
#include <limits>
#include <unordered_map>

namespace NKikimr::NSharedCache {

class TCacheSpace;

inline constexpr ui64 SpaceHazardDrainWaiter = ui64{ 1 } << 31;
inline constexpr ui32 MaxSpaceHazardActiveCount = static_cast<ui32>(SpaceHazardDrainWaiter - 1);

inline constexpr ui64 SpaceHazardGeneration(ui64 state) noexcept {
    return state >> 32;
}

inline constexpr ui32 SpaceHazardActiveCount(ui64 state) noexcept {
    return static_cast<ui32>(state) & MaxSpaceHazardActiveCount;
}

inline constexpr bool SpaceHazardIsActive(ui64 state) noexcept {
    return SpaceHazardActiveCount(state) != 0;
}

inline constexpr bool SpaceHazardIsDrained(ui64 state, ui64 generation) noexcept {
    return !SpaceHazardIsActive(state) || SpaceHazardGeneration(state) == generation;
}

struct alignas(64) TSpaceHazard {
    // Threads update counts; drainers retag idle slots and arm old active slots for last-exit notification
    std::atomic<ui64> State{ 0 }; // {generation:32, drain-waiter:1, active-count:31}
    std::atomic<ui64> SpareItem{ 0 };
    const TCacheSpace* Space = nullptr;
    bool PreloadReclaim = false; // Current thread's synchronous handle reclamation
};

static_assert(sizeof(TSpaceHazard) == 64);
static_assert(alignof(TSpaceHazard) == 64);

inline constexpr ui32 InvalidCacheThreadIndex = std::numeric_limits<ui32>::max();
inline thread_local constinit ui32 TlsCacheThreadIndex = InvalidCacheThreadIndex;

inline bool HasCacheThreadIndex() noexcept {
    return TlsCacheThreadIndex != InvalidCacheThreadIndex;
}

class TCacheThreadSubSystem final : public NActors::ISubSystem {
public:
    explicit TCacheThreadSubSystem(ui32 threadCount = 0)
        : ThreadCount_(threadCount)
    {}

    TCacheThreadSubSystem(const TCacheThreadSubSystem&) = delete;
    TCacheThreadSubSystem& operator=(const TCacheThreadSubSystem&) = delete;

    Y_FORCE_INLINE void OnExecutorThreadPrepare(NActors::TThreadContext* context) override {
        Y_ABORT_UNLESS(ThreadCount_ != InvalidCacheThreadIndex);
        Y_ABORT_UNLESS(Threads_.emplace(context, ThreadCount_).second);
        ++ThreadCount_;
    }

    Y_FORCE_INLINE void OnExecutorThreadStart(NActors::TThreadContext* context) override {
        Y_ABORT_UNLESS(!HasCacheThreadIndex());
        TlsCacheThreadIndex = Threads_.at(context);
    }

    Y_FORCE_INLINE void OnExecutorThreadStop(NActors::TThreadContext* context) override {
        Y_DEBUG_ABORT_UNLESS(TlsCacheThreadIndex == Threads_.at(context));
        TlsCacheThreadIndex = InvalidCacheThreadIndex;
    }

    ui32 ThreadCount() const noexcept {
        return ThreadCount_;
    }

private:
    // Prepared before workers start; indices survive individual thread stops
    std::unordered_map<NActors::TThreadContext*, ui32> Threads_;
    ui32 ThreadCount_;
};

} // namespace NKikimr::NSharedCache
