#pragma once

#include <util/generic/noncopyable.h>
#include <util/system/types.h>

#include <utility>

namespace NKikimr::NSharedCache {

class TCacheBudget;

// Owns one page's in-memory admission until publication transfers it to the handle state
class TInMemoryReservation : TMoveOnly {
public:
    TInMemoryReservation() noexcept = default;
    ~TInMemoryReservation();

    TInMemoryReservation(TInMemoryReservation&& other) noexcept
        : Memory_(std::exchange(other.Memory_, nullptr))
        , Bytes_(other.Bytes_)
        , Pending_(other.Pending_)
    {}

    TInMemoryReservation& operator=(TInMemoryReservation&& other) noexcept;

    explicit operator bool() const noexcept {
        return Memory_ != nullptr;
    }

    void MarkPending() noexcept;
    void Commit() noexcept;
    void Reset() noexcept;

private:
    friend class TCacheBudget;

    TInMemoryReservation(TCacheBudget& memory, ui64 bytes) noexcept
        : Memory_(&memory)
        , Bytes_(bytes)
    {}

private:
    TCacheBudget* Memory_ = nullptr;
    ui64 Bytes_ = 0;
    bool Pending_ = false;
};

} // namespace NKikimr::NSharedCache
