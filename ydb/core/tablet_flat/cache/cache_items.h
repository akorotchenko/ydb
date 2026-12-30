#pragma once

#include "cache_ref.h"
#include "cache_collection.h"
#include "cache_eviction.h"
#include "cache_traits.h"
#include "cache_space.h"

namespace NKikimr::NSharedCache {

template <class TTraits>
class TCacheItems {
public:
    enum class EAcquireStatus {
        Stale,
        Pending,
        Ready,
    };

    using TOperation = TCacheItemsOperation<TTraits>;

    // Payload sizes
    static ui64 PayloadBytes(const THandle& handle, EItemKind kind) noexcept {
        return kind == EItemKind::Page ? PageBytes(handle) : 0;
    }

    static ui64 PageBytes(const THandle& handle) noexcept {
        return AccountedPageBytes(handle.Payload.Page.size());
    }

    // Call while a reference or exclusive claim protects the published payload
    static ui64 ReclaimableBytes(const THandle& handle, EItemKind kind) noexcept {
        if (kind == EItemKind::Page) {
            return PageBytes(handle);
        }
        const auto* collection = handle.Payload.Collection.Value.load(std::memory_order_acquire);
        Y_DEBUG_ABORT_UNLESS(collection);
        return collection->MetadataBytes_;
    }

    static ui64 PendingPayloadBytes(const THandle& handle, EItemKind kind) noexcept {
        return kind == EItemKind::Page
            ? AccountedPageBytes(handle.Payload.PendingPage.Size.load(std::memory_order_relaxed))
            : 0;
    }

    // Sticky accounting can read PendingPage.Size or Page.size() while Completing replaces the payload
    static ui64 SnapshotPageBytes(const THandle& handle) noexcept {
        return AccountedPageBytes(handle.Payload.LoadPageSize());
    }

    static ui64 AccountedPageBytes(ui64 size) noexcept {
        Y_DEBUG_ABORT_UNLESS(size <= Max<ui64>() - NActors::TSharedData::OverheadSize);
        return size + NActors::TSharedData::OverheadSize;
    }

    Y_FORCE_INLINE TOperation BindOperation(TSpaceOperation& spaceOp) noexcept {
        return { spaceOp };
    }

    // Payload lifetime
    TCollection* RetirePayload(
        TSpaceOperation& spaceOp,
        THandle& handle,
        THandleState source,
        THandleState retired) noexcept;
    void DeletePayload(
        THandle& handle,
        EItemKind kind,
        EHandleState state,
        TCollection* owner = nullptr) noexcept;

private:
    friend class TCacheItemsOperation<TTraits>;
    friend class TCacheEviction<TTraits>;
    friend class TCachePageRefImpl<TTraits>;
    friend class TCacheCollectionRefImpl<TTraits>;
    // Structural reference acquisition
    TCacheItemRefImpl<TTraits> TryAcquireItemRef(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem) noexcept;

    // Reference acquisition
    TCacheItemRefImpl<TTraits> TryAcquireRetiredItemRef(
        TSpaceOperation& spaceOp,
        TCacheItem item) noexcept;
    Y_FORCE_INLINE EAcquireStatus TryAcquire(
        TSpaceOperation& spaceOp,
        const NDetail::TFoundItem& found,
        bool allowPending,
        TCacheItemRefImpl<TTraits>& ref,
        bool preload = false) noexcept;
    TCacheItemRefImpl<TTraits> TryAcquireHotItemRef(
        TSpaceOperation& spaceOp,
        TCacheItem item,
        ECacheTier expectedTier) noexcept;
    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> AcquireMorePageRef(TCacheItem item) noexcept;
    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> AcquireMoreCollectionRef(TCacheItem item) noexcept;

    // Shrink waiting
    bool TryRegisterShrinkWait(
        TSpaceOperation& spaceOp,
        TCacheItem item,
        THandleState expected) noexcept;

    // Reference construction
    TCachePageRefImpl<TTraits> BuildPageRef(
        const TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>&& ref) const noexcept;
    TCacheCollectionRefImpl<TTraits> BuildCollectionRef(
        const TSpaceOperation& spaceOp,
        TCacheItemRefImpl<TTraits>&& ref) const noexcept;

    // Reference release
    Y_FORCE_INLINE TCollection* ReleaseItem(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem,
        ui64 knownState = 0) noexcept;

    void ReleaseDemotedPage(TOperationItemRef<TTraits>& owner, THandleState cold) noexcept {
        if (!cold.IsPageKind() || !cold.IsColdInTier(ECacheTier::Regular)
            || cold.Refs() != 1 || !Cache().SoftLimit())
        {
            return;
        }
        const auto item = owner.CacheItem();
        // Start from the published Cold state. A failed CAS refreshes it in the normal release loop
        owner.Disarm();
        auto& spaceOp = owner.SpaceOperation();
        if (auto* collection = ReleaseItem(spaceOp, item, cold.Raw())) {
            Cache().CollectionOps().BindOperation(spaceOp).DropPageReference(*collection);
        }
    }

    Y_FORCE_INLINE bool
    TryReleaseItemRef(TSpaceOperation& spaceOp, TCacheItem cacheItem, ui64& expectedRaw) noexcept;

    TCollection* ReleaseTombstone(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem,
        TCollection* pageCollection = nullptr) noexcept;

    // Allocation
    ui32 TakeSpareHandle(TSpaceOperation& spaceOp) noexcept;
    ui32 TryAllocateAvailableHandle(TSpaceOperation& spaceOp) noexcept;
    ui32 TryReclaimSpareHandle(TSpaceOperation& spaceOp) noexcept;
    ui32 TryAllocateHandle(TSpaceOperation& spaceOp) noexcept;
    TCacheItem Allocate(TSpaceOperation& spaceOp, ui32 index) noexcept;
    TCacheItem Allocate(TSpaceOperation& spaceOp) noexcept;
    TCacheItem AllocateForPreload(TSpaceOperation& spaceOp) noexcept;
    TCacheItem TryAllocateReservedItem(TSpaceOperation& spaceOp, ui64 bytes, ui64 pages) noexcept;

    // Candidate cleanup
    void RecycleCandidate(TSpaceOperation& spaceOp, TCacheItem cacheItem, bool producerRef) noexcept;
    void DiscardCandidate(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem,
        EItemKind kind,
        ui64 reservedBytes) noexcept;

    // Handle initialization
    void InitializePage(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem,
        TCollectionCacheItem collection,
        ui64 offset,
        ui16 hashHigh16,
        ui64 size,
        NTable::NPage::EPage type,
        ui32 crc32,
        EStickyState sticky,
        bool reserved,
        bool collectionOwnerHeld,
        TCollection* owner = nullptr,
        bool lazyFetch = false,
        bool producerRef = false) noexcept;
    void InitializeCollection(
        TSpaceOperation& spaceOp,
        TCacheItem cacheItem,
        const TLogoBlobID& id,
        ui16 hashHigh16) noexcept;

private:
    friend class TCacheItemRefImpl<TTraits>;

    Y_FORCE_INLINE void Release(TCacheItem cacheItem) noexcept {
        Release<false>(cacheItem);
    }

    Y_FORCE_INLINE void Release(TPageCacheItem page) noexcept {
        Release<true>(page.CacheItem());
    }

    template <bool KnownPage>
    Y_FORCE_INLINE void Release(TCacheItem cacheItem) noexcept;

    // Dependencies
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }
};

// Leave operation constructors implicitly instantiated
template <class TTraits>
class TCacheItemsOperation {
public:
    using EAcquireStatus = typename TCacheItems<TTraits>::EAcquireStatus;

    // Structural protection
    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> TryAcquireStructural(TCacheItem item) noexcept {
        return Cache().Items().TryAcquireItemRef(SpaceOp_, item);
    }

    // Reference acquisition
    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> TryAcquireRetiredItemRef(TCacheItem item) noexcept {
        return Cache().Items().TryAcquireRetiredItemRef(SpaceOp_, item);
    }

    Y_FORCE_INLINE EAcquireStatus TryAcquire(
        const NDetail::TFoundItem& found,
        bool allowPending,
        TCacheItemRefImpl<TTraits>& ref,
        bool preload = false) noexcept
    {
        return Cache().Items().TryAcquire(SpaceOp_, found, allowPending, ref, preload);
    }

    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> TryAcquireHotItemRef(
        TCacheItem item,
        ECacheTier expectedTier) noexcept
    {
        return Cache().Items().TryAcquireHotItemRef(SpaceOp_, item, expectedTier);
    }

    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> AcquireMoreCollectionRef(TCacheItem item) noexcept {
        return Cache().Items().AcquireMoreCollectionRef(item);
    }

    // Shrink waiting
    Y_FORCE_INLINE bool TryRegisterShrinkWait(TCacheItem item, THandleState expected) noexcept {
        return Cache().Items().TryRegisterShrinkWait(SpaceOp_, item, expected);
    }

    // Reference construction
    Y_FORCE_INLINE TCachePageRefImpl<TTraits> BuildPageRef(
        TCacheItemRefImpl<TTraits>&& ref) const noexcept
    {
        return Cache().Items().BuildPageRef(SpaceOp_, std::move(ref));
    }

    Y_FORCE_INLINE TCacheCollectionRefImpl<TTraits> BuildCollectionRef(
        TCacheItemRefImpl<TTraits>&& ref) const noexcept
    {
        return Cache().Items().BuildCollectionRef(SpaceOp_, std::move(ref));
    }

    // Reference release
    Y_FORCE_INLINE TCollection* ReleaseItem(TCacheItem cacheItem) noexcept {
        return Cache().Items().ReleaseItem(SpaceOp_, cacheItem);
    }

    // Allocation
    Y_FORCE_INLINE ui32 TryAllocateHandle() noexcept {
        return Cache().Items().TryAllocateHandle(SpaceOp_);
    }

    Y_FORCE_INLINE TCacheItem Allocate() noexcept {
        return Cache().Items().Allocate(SpaceOp_);
    }

    Y_FORCE_INLINE TCacheItem AllocateAvailable() noexcept {
        auto& items = Cache().Items();
        return items.Allocate(SpaceOp_, items.TryAllocateAvailableHandle(SpaceOp_));
    }

    Y_FORCE_INLINE TCacheItem AllocateForPreload() noexcept {
        return Cache().Items().AllocateForPreload(SpaceOp_);
    }

    Y_FORCE_INLINE TCacheItem TryAllocateReservedItem(ui64 bytes, ui64 pages) noexcept {
        return Cache().Items().TryAllocateReservedItem(SpaceOp_, bytes, pages);
    }

    // Candidate cleanup
    Y_FORCE_INLINE void RecycleCandidate(TCacheItem cacheItem, bool producerRef = false) noexcept {
        Cache().Items().RecycleCandidate(SpaceOp_, cacheItem, producerRef);
    }

    Y_FORCE_INLINE void
    DiscardCandidate(TCacheItem cacheItem, EItemKind kind, ui64 reservedBytes) noexcept
    {
        Cache().Items().DiscardCandidate(SpaceOp_, cacheItem, kind, reservedBytes);
    }

    // Handle initialization
    Y_FORCE_INLINE void InitializePage(
        TCacheItem cacheItem,
        TCollectionCacheItem collection,
        ui64 offset,
        ui16 hashHigh16,
        ui64 size,
        NTable::NPage::EPage type,
        ui32 crc32,
        EStickyState sticky,
        bool reserved,
        bool collectionOwnerHeld,
        TCollection* owner = nullptr,
        bool lazyFetch = false,
        bool producerRef = false) noexcept
    {
        Cache().Items().InitializePage(
            SpaceOp_, cacheItem, collection, offset, hashHigh16, size, type, crc32, sticky,
            reserved, collectionOwnerHeld, owner, lazyFetch, producerRef);
    }

    Y_FORCE_INLINE void InitializeCollection(
        TCacheItem cacheItem, const TLogoBlobID& id, ui16 hashHigh16) noexcept
    {
        Cache().Items().InitializeCollection(SpaceOp_, cacheItem, id, hashHigh16);
    }

private:
    friend class TCacheItems<TTraits>;
    friend class TCacheImpl<TTraits>;
    friend class TCacheOperationView<TTraits>;

    Y_FORCE_INLINE TCacheItemsOperation(TSpaceOperation& spaceOp) noexcept
        : SpaceOp_(spaceOp)
    {}

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() const noexcept {
        return TCacheImpl<TTraits>::FromSpace(*SpaceOp_.View().Space);
    }

    TSpaceOperation& SpaceOp_;
};

// Reference construction
template <class TTraits>
TCachePageRefImpl<TTraits> TCacheItems<TTraits>::BuildPageRef(
    const TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>&& ref) const noexcept
{
    Y_DEBUG_ABORT_UNLESS(ref);
    const TCacheItem cacheItem = ref.CacheItem_;
    Y_DEBUG_ABORT_UNLESS(spaceOp.Contains(cacheItem));
    const THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    Y_DEBUG_ABORT_UNLESS([&] {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        return cacheItem.Matches(state)
            && state.IsPageKind()
            && (state.IsReady() || state.IsReplacing() || state.IsReplaced() || state.IsTombstone())
            && state.Refs() > 0
            && handle.Payload.Page.data();
    }());
    return TCachePageRefImpl<TTraits>(std::move(ref));
}

template <class TTraits>
TCacheCollectionRefImpl<TTraits> TCacheItems<TTraits>::BuildCollectionRef(
    const TSpaceOperation& spaceOp,
    TCacheItemRefImpl<TTraits>&& ref) const noexcept
{
    const TCacheItem cacheItem = ref.CacheItem_;
    Y_DEBUG_ABORT_UNLESS(spaceOp.Contains(cacheItem));
    const THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    Y_DEBUG_ABORT_UNLESS([&] {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
        return cacheItem.Matches(state)
            && state.IsCollectionKind()
            && (state.IsSticky() || state.IsHot() || state.IsCold() || state.IsTombstone())
            && state.Refs() > 0
            && handle.Payload.Collection.Value;
    }());
    return TCacheCollectionRefImpl<TTraits>(std::move(ref));
}

// Reference acquisition
template <class TTraits>
Y_FORCE_INLINE TCacheItemRefImpl<TTraits> TCacheItems<TTraits>::AcquireMorePageRef(
    TCacheItem item) noexcept
{
    THandle& handle = Cache().Space().OwnedHandle(item);
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        // The source owner protects this physical item, including a withdrawn or relocated predecessor.
        Y_DEBUG_ABORT_UNLESS(
            item.Matches(expected) && expected.IsPageKind() && expected.Refs() != 0);
        Cache().InvokeHook(ECacheHookPoint::BeforePageRefClone, item);
        if (handle.State.compare_exchange_weak(
                expectedRaw, expected.IncrementRefs().Raw(), std::memory_order_relaxed,
                std::memory_order_relaxed))
        {
            return TCacheItemRefImpl<TTraits>(item);
        }
    }
}

template <class TTraits>
Y_FORCE_INLINE TCacheItemRefImpl<TTraits> TCacheItems<TTraits>::AcquireMoreCollectionRef(
    TCacheItem item) noexcept
{
    // Ownership or a live page attachment protects this physical collection
    THandle& handle = Cache().Space().OwnedHandle(item);
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_DEBUG_ABORT_UNLESS(
            item.Matches(expected)
            && expected.IsCollectionKind()
            && (expected.Refs() != 0 || expected.HasPageAttachment())
            && handle.Payload.Collection.Value);
        Cache().InvokeHook(ECacheHookPoint::BeforeCollectionRefClone, item);
        if (handle.State.compare_exchange_weak(
                expectedRaw, expected.IncrementRefs().Raw(), std::memory_order_relaxed,
                std::memory_order_relaxed))
        {
            return TCacheItemRefImpl<TTraits>(item);
        }
    }
}

template <class TTraits>
Y_FORCE_INLINE typename TCacheItems<TTraits>::EAcquireStatus TCacheItems<TTraits>::TryAcquire(
    TSpaceOperation& spaceOp,
    const NDetail::TFoundItem& found,
    bool allowPending,
    TCacheItemRefImpl<TTraits>& ref,
    bool preload) noexcept
{
    auto cacheOp = Cache().BindOperation(spaceOp);
    const TCacheItem cacheItem = found.Item;
    Y_DEBUG_ABORT_UNLESS(spaceOp.Contains(cacheItem) && found.IsValid());
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = found.State.Raw();
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);

        if (expected.IsPending() && !allowPending) {
            return EAcquireStatus::Pending;
        }
        if (!expected.IsPending() && !expected.IsReady()) {
            return EAcquireStatus::Stale;
        }

        THandleState desired = expected.IncrementRefs();
        const bool pending = expected.IsPending();
        if (expected.IsHot() && !preload) {
            desired = desired.WithFrequency(Min<ui8>(expected.Frequency() + 1, 2));
        }

        if (!handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acquire, std::memory_order_relaxed))
        {
            if (!found.IsValid(THandleState::FromRaw(expectedRaw))) {
                return EAcquireStatus::Stale;
            }
            continue;
        }
        if (expected.IsCold()) {
            Cache().UpdateColdReclaimable(
                ReclaimableBytes(handle, expected.Kind()), expected, desired);
        }
        if (expected.IsCold() && expected.IsPageKind()) {
            TOperationItemRef<TTraits> owned(spaceOp, TCacheItemRefImpl<TTraits>(cacheItem));
            Cache().InvokeHook(ECacheHookPoint::AfterColdRefAcquired, cacheItem);
            if (preload) {
                if (cacheOp.Eviction().ReconcilePage(owned.Get())) {
                    cacheOp.Eviction().RouteOwnedHot(owned.Get(), EHotLevel::L1);
                }
                ref = owned.Take();
                return EAcquireStatus::Ready;
            }
            const bool changed = cacheOp.Eviction().TouchPage(owned.Get());
            const TCacheItem current = owned.CacheItem();
            const bool promoted = cacheOp.Eviction().PromoteCold(current);
            if (changed || promoted) {
                cacheOp.Eviction().RouteOwnedHot(owned.Get(), EHotLevel::L1);
            } else {
                Cache().AdvanceColdMembership(spaceOp.Handles()[current.Index()]);
            }
            ref = owned.Take();
            return EAcquireStatus::Ready;
        }
        if (pending && expected.IsPageKind() && !preload) {
            if (auto* fetch = handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire)) {
                fetch->Preload_.store(false, std::memory_order_relaxed);
            }
        }
        ref = TCacheItemRefImpl<TTraits>(cacheItem);
        return pending ? EAcquireStatus::Pending : EAcquireStatus::Ready;
    }
}

// Reference release
template <class TTraits>
template <bool KnownPage>
Y_FORCE_INLINE void TCacheItems<TTraits>::Release(TCacheItem cacheItem) noexcept {
    // The owner protects the stable handle until the release CAS
    THandle& handle = Cache().Space().OwnedHandle(cacheItem);
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_DEBUG_ABORT_UNLESS(!KnownPage || expected.IsPageKind());
        if (Y_UNLIKELY(
                !cacheItem.Matches(expected)
                || (!KnownPage && !expected.IsPageKind())
                || !expected.IsHot()
                || !expected.IsStickyNoneField()))
        {
            auto cacheOp = Cache().BeginOperation();
            cacheOp.ReleaseCleanup(cacheItem);
            return;
        }
        Y_DEBUG_ABORT_UNLESS(expected.Refs() != 0);
        THandleState desired = expected.DecrementRefs();
        const bool notifyShrink = desired.Refs() == 0 && expected.HasShrinkWaiter();
        if (Y_UNLIKELY(notifyShrink)) {
            desired = desired.WithShrinkWaiter(false);
        }
        Cache().InvokeHook(ECacheHookPoint::BeforeHotPageRefRelease, cacheItem);
        if (!handle.State.compare_exchange_strong(
                expectedRaw, desired.Raw(), std::memory_order_release, std::memory_order_relaxed))
        {
            continue;
        }
        // The last owner may enable immediate unmapping; only use captured state after the CAS
        if (Y_UNLIKELY(notifyShrink)) {
            Cache().NotifyResourcesAvailable();
        }
        return;
    }
}

template <class TTraits>
Y_FORCE_INLINE TCollection* TCacheItems<TTraits>::ReleaseItem(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    ui64 knownState) noexcept
{
    auto cacheOp = Cache().BindOperation(spaceOp);
    Y_DEBUG_ABORT_UNLESS(spaceOp.Contains(cacheItem));
    THandle* handle = &spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = knownState ? knownState : handle->State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (cacheItem.Matches(expected) && expected.IsTombstone()) {
            return ReleaseTombstone(spaceOp, cacheItem);
        }
        if (cacheItem.Matches(expected) && expected.IsReplacing()) {
            cacheOp.ReleaseReplacing(cacheItem);
            return nullptr;
        }
        if (cacheItem.Matches(expected) && expected.IsReplaced()) {
            cacheOp.ReleaseReplaced(cacheItem);
            return nullptr;
        }
        if (cacheItem.Matches(expected) && expected.IsPageKind() && expected.IsPending()) {
            auto* fetch = handle->Payload.PendingPage.Fetch.load(std::memory_order_acquire);
            // The producer cannot publish a completion without first installing an overflow
            // state or exclusively claiming Completing. Never decrement the last structural ref
            if (!fetch && expected.Refs() > 1) {
                if (handle->State.compare_exchange_weak(
                        expectedRaw, expected.DecrementRefs().Raw(), std::memory_order_release,
                        std::memory_order_relaxed))
                {
                    return nullptr;
                }
                continue;
            }
            if (!fetch) {
                fetch = Cache().FetchOps().EnsureState(*handle, cacheItem);
            }
            Y_DEBUG_ABORT_UNLESS(fetch && fetch->Page().CacheItem() == cacheItem);
            TOperationItemRef<TTraits> ownerRef(spaceOp, cacheItem);
            cacheOp.Fetches().Release(ownerRef, *fetch);
            return nullptr;
        }
        if (cacheItem.Matches(expected)
            && expected.IsCold()
            && expected.IsPageKind()
            && expected.Refs() == 1
            && (Cache().SoftLimit() == 0
                || (expected.Tier() == ECacheTier::InMemory
                    && Cache().Eviction().NeedsInMemoryTrim()
                    && cacheOp.Eviction().WantsInMemoryPage(*handle))))
        {
            TOperationItemRef<TTraits> ownerRef(spaceOp, cacheItem);
            THandleState checked = expected;
            if (!cacheOp.TryBeginErase(ownerRef.Get(), checked)) {
                ownerRef.Disarm();
                expectedRaw = checked.Raw();
                continue;
            }
            cacheOp.Eviction().FinishPageErase(cacheItem);
            return nullptr;
        }
        if (cacheItem.Matches(expected)
            && expected.IsCold()
            && expected.IsPageKind()
            && expected.Refs() == 1)
        {
            Cache().InvokeHook(ECacheHookPoint::BeforeLastColdModeCheck, cacheItem);
            const bool wantsInMemory = cacheOp.Eviction().WantsInMemoryPage(*handle);
            if ((expected.Tier() == ECacheTier::InMemory) != wantsInMemory) {
                TOperationItemRef<TTraits> owned(spaceOp, TCacheItemRefImpl<TTraits>(cacheItem));
                if (cacheOp.Eviction().ReconcilePage(owned.Get())) {
                    cacheOp.Eviction().RouteOwnedHot(owned.Get(), EHotLevel::L1);
                }
                cacheItem = owned.CacheItem();
                handle = &spaceOp.Handles()[cacheItem.Index()];
                THandleState checked =
                    THandleState::FromRaw(handle->State.load(std::memory_order_acquire));
                if (cacheItem.Matches(checked)
                    && checked.IsPageKind()
                    && checked.IsColdInTier(ECacheTier::Regular)
                    && checked.IsStickyNoneField()
                    && checked.Refs() == 1
                    && cacheOp.Eviction().WantsInMemoryPage(*handle))
                {
                    // This owner is being released; only the exact last reference may retire an uncredited page
                    if (cacheOp.TryBeginErase(owned.Get(), checked)) {
                        cacheOp.Eviction().FinishPageErase(cacheItem);
                        return nullptr;
                    }
                }
                owned.Disarm();
                expectedRaw = checked.Raw();
                continue;
            }
        }
        Y_DEBUG_ABORT_UNLESS(cacheItem.Matches(expected) && expected.Refs() > 0);
        if (TryReleaseItemRef(spaceOp, cacheItem, expectedRaw)) {
            return nullptr;
        }
    }
}

template <class TTraits>
Y_FORCE_INLINE bool TCacheItems<TTraits>::TryReleaseItemRef(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    ui64& expectedRaw) noexcept
{
    auto cacheOp = Cache().BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const THandleState expected = THandleState::FromRaw(expectedRaw);
    const bool publishCold = expected.IsCold() && expected.Refs() == 1;
    const ECacheTier coldTier = publishCold ? expected.Tier() : ECacheTier::Regular;
    ui64 coldBytes = 0;
    if (publishCold) {
        // Acquire the Cold payload before releasing its last reference.
        std::atomic_thread_fence(std::memory_order_acquire);
        coldBytes = ReclaimableBytes(handle, expected.Kind());
    }
    // Capture while the handle ref protects the payload; detach/reclaim may follow the final CAS.
    const bool lastCollectionRef = expected.IsCollectionKind()
        && expected.IsSticky()
        && expected.Refs() == 1
        && expected.IsStickyField();
    const bool releaseCollection = expected.IsCollectionKind()
        && expected.IsSticky()
        && expected.IsStickyNoneField()
        && expected.Refs() == 1
        && !expected.HasPageAttachment();
    ui32 collectionEpoch = 0;
    bool notifyCollectionRelease = false;
    if (lastCollectionRef) {
        collectionEpoch = handle.ColdVersion.load(std::memory_order_acquire);
        const auto& collection = *handle.Payload.Collection.Value;
        notifyCollectionRelease = !collection.GetActorState()
            || collection.StickyPageListHead.load(std::memory_order_acquire) != 0;
    }
    const TLogoBlobID collectionId =
        lastCollectionRef ? handle.Payload.Collection.Value->Id() : TLogoBlobID{};
    THandleState desired = expected.DecrementRefs();
    if (releaseCollection) {
        Y_DEBUG_ABORT_UNLESS(!expected.HasPageAttachment());
        desired = desired.WithState(EHandleState::Hot)
                      .WithFrequency(0)
                      .WithShrinkWaiter(expected.HasShrinkWaiter());
    }
    const bool notifyShrink = expected.HasShrinkWaiter() && desired.Refs() == 0;
    if (notifyShrink) {
        desired = desired.WithShrinkWaiter(false);
    }
    if (publishCold) {
        Cache().InvokeHook(ECacheHookPoint::BeforeLastColdRefRelease, cacheItem);
    }
    if (lastCollectionRef) {
        Cache().InvokeHook(ECacheHookPoint::BeforeLastCollectionRefRelease, cacheItem);
    }
    if (handle.State.compare_exchange_weak(
            expectedRaw, desired.Raw(), std::memory_order_release, std::memory_order_relaxed))
    {
        if (lastCollectionRef) {
            // Relay detach epochs across refcount ABA without touching the released payload
            std::atomic_thread_fence(std::memory_order_acquire);
            notifyCollectionRelease |=
                handle.ColdVersion.load(std::memory_order_relaxed) != collectionEpoch;
        }
        if (notifyCollectionRelease) {
            // No owner remains to use the metadata or hand writer-held Sticky pages to an executor
            Cache().NotifyCollectionReleased(
                collectionId, TCollectionCacheItem::FromValidated(cacheItem));
        }
        if (releaseCollection) {
            Cache().InvokeHook(ECacheHookPoint::BeforeCollectionHotPublished, cacheItem);
            cacheOp.Eviction().RouteHot(EHotLevel::L1, cacheItem);
        }
        Cache().UpdateColdReclaimable(coldBytes, expected, desired);
        if (publishCold) {
            // Acquire membership updates carried by earlier reference releases after a refcount ABA
            std::atomic_thread_fence(std::memory_order_acquire);
            Cache().InvokeHook(ECacheHookPoint::AfterLastColdRefReleased, cacheItem);
            cacheOp.Eviction().PublishCold(cacheItem, coldTier);
        }
        if (notifyShrink
            || (!expected.IsHot()
                && expected.IsReady()
                && desired.Refs() == 0
                && !desired.HasPageAttachment()
                && expected.IsStickyNoneField()))
        {
            Cache().NotifyResourcesAvailable();
        }
        return true;
    }
    return false;
}

// Inline implementations

template <class TTraits>
inline TCacheItemRefImpl<TTraits> TCacheItems<TTraits>::TryAcquireItemRef(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem) noexcept
{
    if (!spaceOp.Contains(cacheItem) || cacheItem.IsFrozen()) {
        return {};
    }

    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (!cacheItem.Matches(expected)
            || expected.IsFree()
            || expected.IsCompleting()
            || expected.IsReplacing()
            || expected.IsReplaced()
            || expected.IsTombstone())
        {
            return {};
        }

        const THandleState desired = expected.IncrementRefs();
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_relaxed, std::memory_order_relaxed))
        {
            if (expected.IsCold()) {
                // Acquire the payload published through State before reading its size.
                std::atomic_thread_fence(std::memory_order_acquire);
                Cache().UpdateColdReclaimable(
                    ReclaimableBytes(handle, expected.Kind()), expected, desired);
            }
            return TCacheItemRefImpl<TTraits>(cacheItem);
        }
    }
}

} // namespace NKikimr::NSharedCache
