#pragma once

#include <ydb/core/tablet_flat/defs.h>
#include "cache_fwd.h"
#include "cache_budget.h"
#include "cache_accounting.h"
#include <ydb/core/tablet_flat/flat_sausage_gut.h>

#include <ydb/library/actors/core/actorid.h>
#include <ydb/library/actors/util/shared_data.h>

#include <util/generic/deque.h>
#include <util/generic/function_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

namespace NKikimr::NSharedCache {

inline constexpr ui32 MaxItemVersion = (ui32{ 1 } << 31) - 1;
// The current Cold membership is owned by a publisher, queue slot, or removed-ticket carrier
inline constexpr ui32 ColdTicketOwnedMask = ui32{ 1 } << 31;
inline constexpr ui32 MaxHandleRefs = (ui32{ 1 } << 24) - 1;
inline constexpr ui32 ResizeMarkerIndex = 1;

enum ECacheTier : ui8 {
    Regular,
    InMemory,
};

inline constexpr ui32 CacheTierCount = 2;

enum class EItemKind : ui8 {
    Page = 0,
    Collection = 1,
};

enum class EStickyState : ui8 {
    None = 0,
    Sticky = 1,
    // Page: withdrawn from the Sticky list for relocation. Collection: attachment/detachment in progress.
    Transition = 2,
    // Ordinary shrink-wait encoding in bits 24..25; logical mode is still None
    ShrinkWaiter = 3,
};

enum class EHandleState : ui8 {
    Free = 0,
    Begin,
    Completing = 5,
    Sticky,
    Hot,
    InMemoryCold,
    Cold,
    Replacing,
    Replaced,
    BucketSplit,
    Tombstone,
    WaitingForMemory,
    InMemoryHot,
};

static_assert(static_cast<ui8>(EItemKind::Collection) <= 0x1);
static_assert(static_cast<ui8>(EStickyState::ShrinkWaiter) <= 0x3);
static_assert(static_cast<ui8>(EHandleState::WaitingForMemory) <= 0xF);
static_assert(static_cast<ui8>(EHandleState::InMemoryHot) <= 0xF);

constexpr bool IsPending(EHandleState state) noexcept {
    return state == EHandleState::Begin || state == EHandleState::WaitingForMemory;
}

constexpr bool IsReady(EHandleState state) noexcept {
    return state == EHandleState::Hot
        || state == EHandleState::InMemoryHot
        || state == EHandleState::Cold
        || state == EHandleState::InMemoryCold
        || state == EHandleState::Sticky;
}

constexpr bool IsRetained(EHandleState state) noexcept {
    return state == EHandleState::Hot
        || state == EHandleState::InMemoryHot
        || state == EHandleState::Sticky;
}

class THandleState;

class TCacheItem {
public:
    static constexpr ui64 IndexMask = 0x00000000FFFFFFFFULL;
    static constexpr ui64 FrozenMask = 0x0000000100000000ULL;
    static constexpr ui64 VersionMask = 0xFFFFFFFE00000000ULL;
    static constexpr ui32 VersionShift = 33;

    constexpr TCacheItem() noexcept = default;

    static constexpr TCacheItem Make(ui32 version, ui32 index, bool frozen = false) noexcept {
        return FromRaw(
            (ui64(version & MaxItemVersion) << VersionShift)
            | (frozen ? FrozenMask : 0)
            | ui64(index));
    }

    static constexpr TCacheItem FromRaw(ui64 raw) noexcept {
        return TCacheItem(raw);
    }

    static constexpr TCacheItem ClosedBucketHead() noexcept {
        return Make(MaxItemVersion, 0);
    }

    constexpr ui64 Raw() const noexcept {
        return Raw_;
    }

    constexpr ui32 Version() const noexcept {
        return static_cast<ui32>((Raw_ & VersionMask) >> VersionShift);
    }

    constexpr ui32 Index() const noexcept {
        return static_cast<ui32>(Raw_ & IndexMask);
    }

    constexpr bool IsNull() const noexcept {
        return Index() == 0;
    }

    constexpr bool IsClosedBucketHead() const noexcept {
        return Raw_ == ClosedBucketHead().Raw_;
    }

    constexpr bool IsResizeMarker() const noexcept {
        return Index() == ResizeMarkerIndex;
    }

    constexpr bool IsFrozen() const noexcept {
        return Raw_ & FrozenMask;
    }

    constexpr TCacheItem WithFrozen() const noexcept {
        return FromRaw(Raw_ | FrozenMask);
    }

    constexpr TCacheItem WithoutFrozen() const noexcept {
        return FromRaw(Raw_ & ~FrozenMask);
    }

    constexpr bool Matches(THandleState state) const noexcept;

    friend constexpr bool operator==(const TCacheItem&, const TCacheItem&) noexcept = default;

private:
    explicit constexpr TCacheItem(ui64 raw) noexcept
        : Raw_(raw)
    {}

private:
    ui64 Raw_ = 0;
};

// Cold and InMemoryCold rings carry membership generations, independently of handle generations.
class TColdCacheItem {
public:
    constexpr TColdCacheItem() noexcept = default;

    static constexpr TColdCacheItem Make(ui32 coldVersion, ui32 index) noexcept {
        return FromRaw(TCacheItem::Make(coldVersion, index).Raw());
    }

    static constexpr TColdCacheItem FromRaw(ui64 raw) noexcept {
        return TColdCacheItem(raw);
    }

    constexpr ui64 Raw() const noexcept {
        return Raw_;
    }

    constexpr ui32 ColdVersion() const noexcept {
        return TCacheItem::FromRaw(Raw_).Version();
    }

    constexpr ui32 Index() const noexcept {
        return TCacheItem::FromRaw(Raw_).Index();
    }

    constexpr bool IsNull() const noexcept {
        return Index() == 0;
    }

    constexpr bool IsFrozen() const noexcept {
        return TCacheItem::FromRaw(Raw_).IsFrozen();
    }

    friend constexpr bool operator==(const TColdCacheItem&, const TColdCacheItem&) noexcept =
        default;

private:
    explicit constexpr TColdCacheItem(ui64 raw) noexcept
        : Raw_(raw)
    {}

    ui64 Raw_ = 0;
};

class THandleState {
public:
    // State word layout, bit 0 is the least significant bit
    //  0..23  Refs
    // 24..25  Sticky: None=0, Sticky=1, Transition=2, ordinary ShrinkWaiter=3
    // 26..27  Frequency; overlaid for Sticky/Tombstone collections as described below
    //     28  Kind
    // 29..32  State
    // 33..63  Version
    //
    // Shrink waiter encoding:
    // - Non-Sticky Hot/InMemoryHot: Sticky=3 (bits 24..25), still logically None.
    // - Collection in Sticky/Tombstone: bit 27; bit 26 remains PageAttachment.
    // The 1->0 CAS clears the marker, then requests a shrink retry.
    static constexpr ui64 RefsMask = 0x0000000000FFFFFFULL;
    static constexpr ui32 RefsShift = 0;
    static constexpr ui64 StickyMask = 0x0000000003000000ULL;
    static constexpr ui32 StickyShift = 24;
    static constexpr ui64 FrequencyMask = 0x000000000C000000ULL;
    static constexpr ui32 FrequencyShift = 26;
    // This overlay is active only for collection handles in Sticky or Tombstone state
    static constexpr ui64 PageAttachmentMask = ui64{ 1 } << FrequencyShift;
    static constexpr ui64 CollectionShrinkWaiterMask = PageAttachmentMask << 1;
    static constexpr ui64 KindMask = 0x0000000010000000ULL;
    static constexpr ui32 KindShift = 28;
    static constexpr ui64 StateMask = 0x00000001E0000000ULL;
    static constexpr ui32 StateShift = 29;
    static constexpr ui64 VersionMask = 0xFFFFFFFE00000000ULL;
    static constexpr ui32 VersionShift = 33;

    constexpr THandleState() noexcept = default;

    static constexpr THandleState Make(
        ui32 version,
        EHandleState state,
        EItemKind kind,
        ui8 frequency,
        EStickyState sticky,
        ui32 refs) noexcept
    {
        return FromRaw(
            (ui64(version & MaxItemVersion) << VersionShift)
            | (ui64(state) << StateShift)
            | (ui64(kind) << KindShift)
            | (ui64(frequency & 0x3) << FrequencyShift)
            | (ui64(sticky) << StickyShift)
            | ui64(refs & MaxHandleRefs));
    }

    static constexpr THandleState FromRaw(ui64 raw) noexcept {
        return THandleState(raw);
    }

    constexpr ui64 Raw() const noexcept {
        return Raw_;
    }

    constexpr ui32 Version() const noexcept {
        return static_cast<ui32>((Raw_ & VersionMask) >> VersionShift);
    }

    constexpr EHandleState State() const noexcept {
        return static_cast<EHandleState>((Raw_ & StateMask) >> StateShift);
    }

    constexpr EItemKind Kind() const noexcept {
        return static_cast<EItemKind>((Raw_ & KindMask) >> KindShift);
    }

    constexpr bool IsPageKind() const noexcept {
        return Kind() == EItemKind::Page;
    }

    constexpr bool IsCollectionKind() const noexcept {
        return Kind() == EItemKind::Collection;
    }

    constexpr bool IsFree() const noexcept {
        return State() == EHandleState::Free;
    }

    constexpr bool IsBegin() const noexcept {
        return State() == EHandleState::Begin;
    }

    constexpr bool IsCompleting() const noexcept {
        return State() == EHandleState::Completing;
    }

    constexpr bool IsHot() const noexcept {
        return State() == EHandleState::Hot || State() == EHandleState::InMemoryHot;
    }

    constexpr bool IsCold() const noexcept {
        return State() == EHandleState::Cold || State() == EHandleState::InMemoryCold;
    }

    constexpr bool IsInMemoryCold() const noexcept {
        return State() == EHandleState::InMemoryCold;
    }

    constexpr bool IsHotInTier(ECacheTier tier) const noexcept {
        return State() == HotState(tier);
    }

    constexpr bool IsColdInTier(ECacheTier tier) const noexcept {
        return State() == ColdState(tier);
    }

    // Only Hot/Cold cache states carry a tier
    constexpr ECacheTier Tier() const noexcept {
        Y_DEBUG_ABORT_UNLESS(
            IsHotInTier(ECacheTier::Regular)
            || IsHotInTier(ECacheTier::InMemory)
            || IsColdInTier(ECacheTier::Regular)
            || IsColdInTier(ECacheTier::InMemory));
        return State() == EHandleState::InMemoryHot || State() == EHandleState::InMemoryCold
            ? ECacheTier::InMemory
            : ECacheTier::Regular;
    }

    constexpr bool IsSticky() const noexcept {
        return State() == EHandleState::Sticky;
    }

    constexpr bool HasPageAttachment() const noexcept {
        return IsCollectionKind() && (IsSticky() || IsTombstone()) && (Raw_ & PageAttachmentMask);
    }

    constexpr THandleState WithPageAttachment(bool value) const noexcept {
        return FromRaw(value ? Raw_ | PageAttachmentMask : Raw_ & ~PageAttachmentMask);
    }

    // Read the semantic waiter from either encoding, including a marker carried into retirement
    constexpr bool HasShrinkWaiter() const noexcept {
        return Sticky() == EStickyState::ShrinkWaiter
            || ((IsSticky() || IsTombstone())
                && IsCollectionKind()
                && (Raw_ & CollectionShrinkWaiterMask));
    }

    // Save HasShrinkWaiter() before State/Frequency changes; apply WithShrinkWaiter() last.
    constexpr THandleState WithShrinkWaiter(bool value) const noexcept {
        if (IsCollectionKind() && (IsSticky() || IsTombstone())) {
            const ui64 raw = Sticky() == EStickyState::ShrinkWaiter ? Raw_ & ~StickyMask : Raw_;
            return FromRaw(
                value ? raw | CollectionShrinkWaiterMask : raw & ~CollectionShrinkWaiterMask);
        }
        if (value) {
            Y_DEBUG_ABORT_UNLESS(IsStickyNoneField());
            return WithSticky(EStickyState::ShrinkWaiter);
        }
        return Sticky() == EStickyState::ShrinkWaiter ? WithSticky(EStickyState::None) : *this;
    }

    constexpr bool IsReplacing() const noexcept {
        return State() == EHandleState::Replacing;
    }

    constexpr bool IsReplaced() const noexcept {
        return State() == EHandleState::Replaced;
    }

    constexpr bool IsBucketSplit() const noexcept {
        return State() == EHandleState::BucketSplit;
    }

    constexpr bool IsTombstone() const noexcept {
        return State() == EHandleState::Tombstone;
    }

    constexpr bool IsPending() const noexcept {
        return NSharedCache::IsPending(State());
    }

    constexpr bool IsWaitingForMemory() const noexcept {
        return State() == EHandleState::WaitingForMemory;
    }

    constexpr bool IsReady() const noexcept {
        return NSharedCache::IsReady(State());
    }

    constexpr bool IsStickyNoneField() const noexcept {
        return Sticky() == EStickyState::None || Sticky() == EStickyState::ShrinkWaiter;
    }

    constexpr bool IsStickyField() const noexcept {
        return Sticky() == EStickyState::Sticky;
    }

    constexpr bool IsTransitionField() const noexcept {
        return Sticky() == EStickyState::Transition;
    }

    constexpr ui8 Frequency() const noexcept {
        return static_cast<ui8>((Raw_ & FrequencyMask) >> FrequencyShift);
    }

    constexpr EStickyState Sticky() const noexcept {
        return static_cast<EStickyState>((Raw_ & StickyMask) >> StickyShift);
    }

    constexpr ui32 Refs() const noexcept {
        return static_cast<ui32>((Raw_ & RefsMask) >> RefsShift);
    }

    constexpr THandleState WithVersion(ui32 value) const noexcept {
        return Replace(VersionMask, VersionShift, value & MaxItemVersion);
    }

    constexpr THandleState WithState(EHandleState value) const noexcept {
        return Replace(StateMask, StateShift, ui64(value));
    }

    constexpr THandleState WithHot(ECacheTier tier) const noexcept {
        return WithState(HotState(tier));
    }

    constexpr THandleState WithCold(ECacheTier tier) const noexcept {
        return WithState(ColdState(tier));
    }

    constexpr THandleState WithKind(EItemKind value) const noexcept {
        return Replace(KindMask, KindShift, ui64(value));
    }

    constexpr THandleState WithFrequency(ui8 value) const noexcept {
        return Replace(FrequencyMask, FrequencyShift, value & 0x3);
    }

    constexpr THandleState WithSticky(EStickyState value) const noexcept {
        return Replace(StickyMask, StickyShift, ui64(value));
    }

    constexpr THandleState WithRefs(ui32 value) const noexcept {
        return Replace(RefsMask, RefsShift, value & MaxHandleRefs);
    }

    constexpr THandleState IncrementRefs() const noexcept {
        Y_ABORT_UNLESS(Refs() < MaxHandleRefs, "Cache handle reference count overflow");
        return FromRaw(Raw_ + 1);
    }

    constexpr THandleState DecrementRefs() const noexcept {
        return FromRaw(Raw_ - 1);
    }

    friend constexpr bool operator==(const THandleState&, const THandleState&) noexcept = default;

    static constexpr EHandleState HotState(ECacheTier tier) noexcept {
        Y_DEBUG_ABORT_UNLESS(tier < CacheTierCount);
        return tier == ECacheTier::InMemory ? EHandleState::InMemoryHot : EHandleState::Hot;
    }

    static constexpr EHandleState ColdState(ECacheTier tier) noexcept {
        Y_DEBUG_ABORT_UNLESS(tier < CacheTierCount);
        return tier == ECacheTier::InMemory ? EHandleState::InMemoryCold : EHandleState::Cold;
    }

private:
    explicit constexpr THandleState(ui64 raw) noexcept
        : Raw_(raw)
    {}

    constexpr THandleState Replace(ui64 mask, ui32 shift, ui64 value) const noexcept {
        return FromRaw((Raw_ & ~mask) | ((value << shift) & mask));
    }

private:
    ui64 Raw_ = 0;
};

constexpr bool TCacheItem::Matches(THandleState state) const noexcept {
    return Version() == state.Version();
}

namespace NDetail {

// State is validated on a successful key lookup and used within the same operation
struct TFoundItem {
    TCacheItem Item;
    THandleState State;
    std::atomic<ui64>* Link = nullptr;
    TCacheItem Owner;
    bool Equal = false;
    bool SawSplit = false;

    Y_FORCE_INLINE bool IsValid() const noexcept {
        return IsValid(State);
    }

    Y_FORCE_INLINE bool IsValid(THandleState state) const noexcept {
        return Item.Matches(state)
            && !state.IsFree()
            && !state.IsReplacing()
            && !state.IsReplaced()
            && !state.IsTombstone();
    }
};

} // namespace NDetail

class TPageCacheItem {
public:
    constexpr TPageCacheItem() noexcept = default;

    static constexpr TPageCacheItem FromValidated(TCacheItem cacheItem) noexcept {
        return TPageCacheItem(cacheItem);
    }

    constexpr TCacheItem CacheItem() const noexcept {
        return CacheItem_;
    }

    constexpr ui32 Index() const noexcept {
        return CacheItem_.Index();
    }

    constexpr ui32 Version() const noexcept {
        return CacheItem_.Version();
    }

    constexpr bool Matches(THandleState state) const noexcept {
        return CacheItem_.Matches(state) && state.IsPageKind();
    }

    constexpr explicit operator bool() const noexcept {
        return !CacheItem_.IsNull();
    }

    friend constexpr bool operator==(const TPageCacheItem&, const TPageCacheItem&) noexcept =
        default;

private:
    explicit constexpr TPageCacheItem(TCacheItem cacheItem) noexcept
        : CacheItem_(cacheItem)
    {}

private:
    TCacheItem CacheItem_;
};

class TCollectionCacheItem {
public:
    constexpr TCollectionCacheItem() noexcept = default;

    static constexpr TCollectionCacheItem FromValidated(TCacheItem cacheItem) noexcept {
        return TCollectionCacheItem(cacheItem);
    }

    constexpr TCacheItem CacheItem() const noexcept {
        return CacheItem_;
    }

    constexpr ui64 Raw() const noexcept {
        return CacheItem_.Raw();
    }

    constexpr ui32 Index() const noexcept {
        return CacheItem_.Index();
    }

    constexpr ui32 Version() const noexcept {
        return CacheItem_.Version();
    }

    constexpr bool Matches(THandleState state) const noexcept {
        return CacheItem_.Matches(state) && state.IsCollectionKind();
    }

    constexpr explicit operator bool() const noexcept {
        return !CacheItem_.IsNull();
    }

    friend constexpr bool operator==(
        const TCollectionCacheItem&,
        const TCollectionCacheItem&) noexcept = default;

private:
    explicit constexpr TCollectionCacheItem(TCacheItem cacheItem) noexcept
        : CacheItem_(cacheItem)
    {}

private:
    TCacheItem CacheItem_;
};

constexpr ui32 AdvanceItemVersion(ui32 version) noexcept {
    return (version + 1) & MaxItemVersion;
}

constexpr ui32 AdvanceColdVersion(ui32 version) noexcept {
    return (version + 1) & MaxItemVersion;
}

// Pre-integration stand-in for the tablet-owned collection-list head.
class TCollectionRegistry : public TThrRefBase {
public:
    std::atomic<ui32> CollectionListHead{ 0 };
};

struct TPage;
class TCollection;
class TSpaceOperation;

template <class TTraits>
class TCacheImpl;

enum class EPageFetchCompletion {
    Pending,
    Ready,
    Failed,
    Retry,
};

class TPageFetchWaiter : public TThrRefBase {
public:
    virtual bool IsActive() const noexcept {
        return true;
    }

    // The operation is borrowed for this callback; terminal failure may have no operation
    virtual void Complete(TSpaceOperation*, TPageCacheItem, EPageFetchCompletion) noexcept {}

private:
    friend class TPageFetchState;

    std::atomic<TPageFetchWaiter*> Next_{ nullptr };
};

class TPageRequestCompletion;

// The slot lives in its completion's fixed array. Only an adopted fetch pins the owner
struct TPagePublication;

struct TPageRequestSlot {
    std::atomic<ui64> Ready;
    TPageRequestCompletion* Owner;

    void Ref() const noexcept;
    void UnRef() const noexcept;
    bool IsActive() const noexcept;
    void Visit(TFunctionRef<void(const TPageFetchWaiter&)> visitor) const noexcept;
    void Complete(
        TSpaceOperation* spaceOp,
        TPageCacheItem page,
        EPageFetchCompletion status,
        TPagePublication* publication = nullptr) const noexcept;
    void CompleteReady(TCachePageRef page, ui32* published) const noexcept;
    ui64 FinishPublished(ui32 count, const NActors::TActorId& currentActor = {}) const noexcept;
};

static_assert(sizeof(TPageRequestSlot) == 16);

class TPageFetchState : public TThrRefBase {
public:
    explicit TPageFetchState(TPageCacheItem page = {}) noexcept
        : Page_(page)
    {}

    ~TPageFetchState();

    TPageCacheItem Page() const noexcept {
        return Page_;
    }

    bool Subscribe(TIntrusivePtr<TPageFetchWaiter> waiter) noexcept;

    template <class TConsumer>
    bool CloseWaiters(TConsumer&& consumer) noexcept;

    bool Closed() const noexcept {
        return Waiters_.load(std::memory_order_acquire) == Sealed;
    }

private:
    template <class>
    friend class TCachePageFetches;

    template <class>
    friend class TCacheImpl;

    template <class>
    friend class TPageFetchImpl;

    template <class>
    friend class TCacheItems;

    // Accessed only by the fetch owner
    bool RetryOnDrop_ = false;

    void AbandonWaiters() noexcept;

    bool HasActiveWaiters() const noexcept;

    template <class TVisitor>
    void ForEachActiveWaiter(TVisitor&& visitor) const noexcept;

    void SetReady(NActors::TSharedData&& data, TCachePendingBuffers&& pendingBuffers) noexcept {
        Y_DEBUG_ABORT_UNLESS(
            data && Completion_.load(std::memory_order_relaxed) == EPageFetchCompletion::Pending);
        Data_ = std::move(data);
        PendingBuffers_ = std::move(pendingBuffers);
        Completion_.store(EPageFetchCompletion::Ready, std::memory_order_release);
    }

    void SetFailed(bool retry) noexcept {
        Y_DEBUG_ABORT_UNLESS(
            Completion_.load(std::memory_order_relaxed) == EPageFetchCompletion::Pending);
        Completion_.store(
            retry ? EPageFetchCompletion::Retry : EPageFetchCompletion::Failed,
            std::memory_order_release);
    }

    EPageFetchCompletion Completion() const noexcept {
        return Completion_.load(std::memory_order_acquire);
    }

    NActors::TSharedData TakeData() noexcept {
        Y_DEBUG_ABORT_UNLESS(Completion() == EPageFetchCompletion::Ready && Data_);
        return std::move(Data_);
    }

    TPageFetchWaiter* DetachWaiters() noexcept {
        return Waiters_.exchange(Sealed, std::memory_order_acq_rel);
    }

    template <class TConsumer>
    static void DrainWaiters(TPageFetchWaiter* head, TConsumer&& consumer) noexcept;

    inline static TPageFetchWaiter* const Sealed =
        reinterpret_cast<TPageFetchWaiter*>(~uintptr_t{ 0 });

private:
    TInMemoryReservation InMemoryReservation_;
    const TPageCacheItem Page_;
    TIntrusivePtr<TPageRequestSlot> Primary_;
    std::atomic<TPageFetchWaiter*> Waiters_{ nullptr };
    std::atomic<EPageFetchCompletion> Completion_{ EPageFetchCompletion::Pending };
    // Cleared permanently when an ordinary requester acquires the pending page
    std::atomic<bool> Preload_{ true };
    NActors::TSharedData Data_;
    TCachePendingBuffers PendingBuffers_;
};

// Payload words remain observable during reuse; publishers use release stores without adding ownership
// State validation decides whether a speculative key word belongs to the incoming link
// Word 1 uses size_t storage even when the slot is reused for a collection

template <class T, class TStorage = T>
class TCachePayloadWord {
public:
    explicit TCachePayloadWord(T value = {}) noexcept {
        store(value, std::memory_order_release);
    }

    TCachePayloadWord(const TCachePayloadWord&) = delete;
    TCachePayloadWord& operator=(const TCachePayloadWord&) = delete;

    Y_FORCE_INLINE T load(std::memory_order order = std::memory_order_relaxed) const noexcept {
        const auto raw = std::atomic_ref<TStorage>(const_cast<TStorage&>(Value_)).load(order);
        return std::bit_cast<T>(raw);
    }

    Y_FORCE_INLINE void store(
        T value,
        std::memory_order order = std::memory_order_release) noexcept
    {
        std::atomic_ref<TStorage>(Value_).store(std::bit_cast<TStorage>(value), order);
    }

    operator T() const noexcept {
        return load();
    }

    T operator->() const noexcept
        requires std::is_pointer_v<T>
    {
        return load();
    }

    bool PublishIfEmpty(T& expected, T value) noexcept
        requires std::is_same_v<T, TStorage>
    {
        return std::atomic_ref<T>(Value_).compare_exchange_strong(
            expected, value, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    TCachePayloadWord& operator=(T value) noexcept {
        store(value);
        return *this;
    }

private:
    TStorage Value_;
};

struct alignas(64) THandle {
    std::atomic<ui64> State{ 0 };
    std::atomic<ui64> Next{ 0 };
    std::atomic<ui64> Key0{ 0 };
    std::atomic<ui64> Key1{ 0 };

    struct TPendingPayload {
        TCachePayloadWord<TPageFetchState*> Fetch;
        TCachePayloadWord<size_t> Size;

        explicit TPendingPayload(ui64 size = 0) noexcept
            : Fetch(nullptr)
            , Size(size)
        {}
    };

    struct TCollectionPayload {
        TCachePayloadWord<ui64> Key2;
        TCachePayloadWord<TCollection*, size_t> Value;

        explicit TCollectionPayload(ui64 key2 = 0) noexcept
            : Key2(key2)
            , Value(nullptr)
        {}
    };

    union TPayload {
        NActors::TSharedData Page;
        TPendingPayload PendingPage;
        TCollectionPayload Collection;

        TPayload() noexcept
            : PendingPage()
        {}

        // Cache lifecycle code releases the active owner before reusing these words
        ~TPayload() noexcept {}

        // Speculative lookup relies on the packed layout and validates the generation after this load
        // A ready page stores its char* data pointer in word 0. Loading that pointer
        // through atomic_ref<ui64> is undefined behavior in C++
        Y_FORCE_INLINE ui64
        LoadWord(ui32 index, std::memory_order order = std::memory_order_acquire) const noexcept
        {
            const auto& words = reinterpret_cast<const TCachePayloadWord<ui64>(&)[2]>(*this);
            return words[index].load(order);
        }

        Y_FORCE_INLINE ui64
        LoadPageSize(std::memory_order order = std::memory_order_relaxed) const noexcept {
            // Pending size, shared data size and collection value share this numeric word
            const auto* word = reinterpret_cast<const size_t*>(
                reinterpret_cast<const std::byte*>(this) + offsetof(TPendingPayload, Size));
            return std::atomic_ref<size_t>(*const_cast<size_t*>(word)).load(order);
        }

        void ResetPending(ui64 size = 0) noexcept {
            new (&PendingPage) TPendingPayload(size);
        }

        void InitializeCollection(ui64 key2) noexcept {
            new (&Collection) TCollectionPayload(key2);
        }

        void InitializePage(NActors::TSharedData&& data) noexcept {
            NActors::TSharedData::ConstructAtomicAt(&Page, std::move(data));
        }
    } Payload;

    struct TMetadata {
        NTable::NPage::EPage Type = NTable::NPage::EPage::Undef;
        std::atomic<ui16> HashHigh16{ 0 };
        ui32 Crc32 = 0;
    } Metadata;

    std::atomic<ui32> ColdVersion{ 0 };
    std::atomic<ui32> NextInOwner{ 0 };
};

static_assert(sizeof(NActors::TSharedData) == 2 * sizeof(ui64));
static_assert(sizeof(THandle::TPayload) == 2 * sizeof(ui64));
static_assert(std::atomic_ref<ui64>::is_always_lock_free);
static_assert(std::atomic_ref<char*>::is_always_lock_free);
static_assert(sizeof(TCachePayloadWord<ui64>) == sizeof(ui64));
static_assert(offsetof(THandle::TPendingPayload, Size) == sizeof(ui64));
static_assert(offsetof(THandle::TCollectionPayload, Value) == sizeof(ui64));
static_assert(sizeof(size_t) == sizeof(ui64));
static_assert(std::atomic_ref<size_t>::is_always_lock_free);

static_assert(std::atomic<ui64>::is_always_lock_free);
static_assert(sizeof(std::atomic<ui64>) == sizeof(ui64));
static_assert(std::atomic<ui32>::is_always_lock_free);
static_assert(sizeof(std::atomic<ui32>) == sizeof(ui32));
static_assert(std::atomic<ui16>::is_always_lock_free);
static_assert(sizeof(std::atomic<ui16>) == sizeof(ui16));

static_assert(sizeof(TCacheItem) == sizeof(ui64));
static_assert(std::is_trivially_copyable_v<TCacheItem>);
static_assert(sizeof(TColdCacheItem) == sizeof(ui64));
static_assert(std::is_trivially_copyable_v<TColdCacheItem>);
static_assert(!std::is_convertible_v<TColdCacheItem, TCacheItem>);
static_assert(!std::is_convertible_v<TCacheItem, TColdCacheItem>);
static_assert(sizeof(THandleState) == sizeof(ui64));
static_assert(std::is_trivially_copyable_v<THandleState>);
static_assert(sizeof(TPageCacheItem) == sizeof(ui64));
static_assert(sizeof(TCollectionCacheItem) == sizeof(ui64));

static_assert(alignof(THandle) == 64);
static_assert(sizeof(THandle) == 64);
static_assert(offsetof(THandle, State) == 0);
static_assert(offsetof(THandle, Next) == 8);
static_assert(offsetof(THandle, Key0) == 16);
static_assert(offsetof(THandle, Key1) == 24);
static_assert(offsetof(THandle, Payload) == 32);
static_assert(offsetof(THandle, Metadata) == 48);
static_assert(offsetof(THandle, Metadata) + offsetof(THandle::TMetadata, HashHigh16) == 50);
static_assert(offsetof(THandle, ColdVersion) == 56);
static_assert(offsetof(THandle, NextInOwner) == 60);

// Inline implementations

inline TPageFetchState::~TPageFetchState() {
    if (Primary_) {
        Primary_->Complete(nullptr, Page_, EPageFetchCompletion::Failed);
    }
    CloseWaiters([this](TIntrusivePtr<TPageFetchWaiter> waiter) {
        waiter->Complete(nullptr, Page_, EPageFetchCompletion::Failed);
    });
}

inline bool TPageFetchState::Subscribe(TIntrusivePtr<TPageFetchWaiter> waiter) noexcept {
    Y_DEBUG_ABORT_UNLESS(waiter);
    TPageFetchWaiter* raw = waiter.Get();
    raw->Ref();
    TPageFetchWaiter* head = Waiters_.load(std::memory_order_acquire);
    for (;;) {
        if (head == Sealed) {
            raw->UnRef();
            return false;
        }
        raw->Next_.store(head, std::memory_order_relaxed);
        if (Waiters_.compare_exchange_weak(
                head, raw, std::memory_order_release, std::memory_order_acquire))
        {
            return true;
        }
    }
}

template <class TConsumer>
inline bool TPageFetchState::CloseWaiters(TConsumer&& consumer) noexcept {
    TPageFetchWaiter* head = DetachWaiters();
    if (head == Sealed) {
        return false;
    }
    DrainWaiters(head, std::forward<TConsumer>(consumer));
    return true;
}

inline void TPageFetchState::AbandonWaiters() noexcept {
    if (CloseWaiters([](TIntrusivePtr<TPageFetchWaiter>) {})) {
        Primary_.Drop();
    }
}

inline bool TPageFetchState::HasActiveWaiters() const noexcept {
    // The move-only fetch owner holds a pending item ref, preventing waiter-list closure and reclamation.
    // Subscribers only prepend nodes; existing links remain unchanged until that owner releases its ref.
    TPageFetchWaiter* waiter = Waiters_.load(std::memory_order_acquire);
    Y_DEBUG_ABORT_UNLESS(waiter != Sealed);
    if (Primary_ && Primary_->IsActive()) {
        return true;
    }
    while (waiter) {
        if (waiter->IsActive()) {
            return true;
        }
        waiter = waiter->Next_.load(std::memory_order_relaxed);
    }
    return false;
}

template <class TVisitor>
inline void TPageFetchState::ForEachActiveWaiter(TVisitor&& visitor) const noexcept {
    // The fetch owner keeps this list alive even when a visitor cancels a request.
    TPageFetchWaiter* waiter = Waiters_.load(std::memory_order_acquire);
    Y_DEBUG_ABORT_UNLESS(waiter != Sealed);
    if (Primary_ && Primary_->IsActive()) {
        Primary_->Visit(visitor);
    }
    while (waiter) {
        if (waiter->IsActive()) {
            visitor(*waiter);
        }
        waiter = waiter->Next_.load(std::memory_order_relaxed);
    }
}

template <class TConsumer>
inline void TPageFetchState::DrainWaiters(TPageFetchWaiter* head, TConsumer&& consumer) noexcept {
    Y_DEBUG_ABORT_UNLESS(head != Sealed);
    while (head) {
        TPageFetchWaiter* next = head->Next_.load(std::memory_order_relaxed);
        head->Next_.store(nullptr, std::memory_order_relaxed);
        consumer(
            TIntrusivePtr<TPageFetchWaiter>(head, TIntrusivePtr<TPageFetchWaiter>::TNoIncrement{}));
        head = next;
    }
}

} // namespace NKikimr::NSharedCache

template <>
struct THash<NKikimr::NSharedCache::TPageCacheItem> {
    size_t operator()(NKikimr::NSharedCache::TPageCacheItem item) const noexcept {
        return THash<ui64>()(item.CacheItem().Raw());
    }
};
