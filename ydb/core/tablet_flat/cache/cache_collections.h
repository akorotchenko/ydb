#pragma once

#include "cache_collection.h"
#include "cache_items.h"
#include "cache_space.h"

#include <util/generic/function_ref.h>

#include <atomic>

namespace NKikimr::NSharedCache {

template <class TTraits>
class TCacheItemRefImpl;
template <class TTraits>
class TOperationItemRef;

template <class TTraits>
class TCacheCollections {
public:
    using TOperation = TCacheCollectionsOperation<TTraits>;

    explicit TCacheCollections(TCacheImpl<TTraits>& cache) noexcept
        : Cache_(cache)
    {}

    Y_FORCE_INLINE TOperation BindOperation(TSpaceOperation& spaceOp) noexcept {
        return { Cache_, spaceOp };
    }

    void AccountReadyPageAdmission(TCollection& owner, NTable::NPage::EPage type, i64 bytes) noexcept;
    void AddResidentPageBytes(TCollection& owner, NTable::NPage::EPage type, i64 bytes) noexcept;
    void AddReadyPageBytes(TCollection& owner, NTable::NPage::EPage type, i64 bytes) noexcept;
    void PublishInMemoryEligibleBytes(TCollection& owner) noexcept;

    void SetSkipBTreeIndexV1Shadow(TCollection& owner, bool skip) noexcept;

    Y_FORCE_INLINE void AcknowledgeBytes(TCollection& owner) noexcept {
        // Acquire coalesced updates before sampling bytes; later updates can schedule another notification
        owner.BytesNotificationPending_.exchange(false, std::memory_order_acq_rel);
    }

    static Y_FORCE_INLINE bool WantsStickyPage(const TCollection& collection) noexcept {
        return collection.CacheMode_.load(std::memory_order_acquire) == ECacheMode::Sticky;
    }

    static Y_FORCE_INLINE bool IsUnregisteredAndUnreferenced(
        const TCollection& collection) noexcept
    {
        return !collection.Registry_.load(std::memory_order_acquire)
            && collection.PageReferences.load(std::memory_order_acquire) == 0;
    }

private:
    void UpdateResidentPageBytes(TCollection& owner, NTable::NPage::EPage type, i64 bytes) noexcept;
    void UpdateReadyPageBytes(TCollection& owner, NTable::NPage::EPage type, i64 bytes) noexcept;
    void PublishResidentPageBytes(TCollection& owner) noexcept;

    friend class TCacheCollectionsOperation<TTraits>;
    friend class TCacheImpl<TTraits>;

    Y_FORCE_INLINE typename TCacheItems<TTraits>::TOperation Items(
        TSpaceOperation& spaceOp) const noexcept
    {
        return Cache_.Items_.BindOperation(spaceOp);
    }

    TCollectionRegistry& Registry() noexcept {
        return *CollectionRegistry_;
    }

    static Y_FORCE_INLINE TCollection* PageCollection(
        TSpaceOperation& spaceOp,
        const THandle& page) noexcept
    {
        return PageCollection(
            spaceOp,
            TCollectionCacheItem::FromValidated(
                TCacheItem::FromRaw(page.Key0.load(std::memory_order_relaxed))));
    }

    static Y_FORCE_INLINE TCollection* PageCollection(
        TSpaceOperation& spaceOp,
        TCollectionCacheItem item) noexcept
    {
        if (item.Index() >= spaceOp.AccessibleHandleCount()) {
            return nullptr;
        }
        THandle& collection = spaceOp.Handles()[item.Index()];
        const THandleState state =
            THandleState::FromRaw(collection.State.load(std::memory_order_acquire));
        if (!item.Matches(state) || !collection.Payload.Collection.Value) {
            return nullptr;
        }
        return collection.Payload.Collection.Value.load();
    }

    static Y_FORCE_INLINE void SubtractExactBytes(std::atomic<ui64>& counter, ui64 bytes) noexcept {
        const ui64 previous = counter.fetch_sub(bytes, std::memory_order_relaxed);
        Y_ABORT_UNLESS(previous >= bytes);
    }

    void SetPageAttachment(TSpaceOperation& spaceOp, TCollection& owner, bool attached) noexcept;
    void AddPageReference(TSpaceOperation& spaceOp, TCollection& owner) noexcept;
    void DropPageReference(TSpaceOperation& spaceOp, TCollection& owner) noexcept;
    void DropPageItemRef(TSpaceOperation& spaceOp, THandle& page) noexcept;
    void FinishCollectionRetain(TSpaceOperation& spaceOp, TCacheItem collection) noexcept;

    TCacheItemRefImpl<TTraits> AcquireSticky(
        TSpaceOperation& spaceOp,
        TCollectionCacheItem item,
        TCollection*& value) noexcept;
    static void RestoreStickyPageList(
        TSpaceOperation& spaceOp,
        TCollection& collection,
        ui32 detachedHead) noexcept;
    void MergeRetainedStickyPages(
        TSpaceOperation& spaceOp,
        TCollection& collection,
        ui32 retainedHead,
        ui32 retainedTail) noexcept;
    void DrainStickyPages(TSpaceOperation& spaceOp, TCollection& collection) noexcept;

    bool LinkStickyPage(
        TSpaceOperation& spaceOp,
        TCacheItem item,
        TCacheItemRefImpl<TTraits>& collectionRef) noexcept;
    void CancelStickyLink(TSpaceOperation& spaceOp, TCacheItem item) noexcept;
    void UnlinkPendingStickyPage(TSpaceOperation& spaceOp, TCacheItem item) noexcept;

    bool MakePageSticky(TSpaceOperation& spaceOp, TCacheItem item) noexcept;
    bool FinishStickyPromotion(TSpaceOperation& spaceOp, TCacheItem item, ui64 bytes) noexcept;
    static void PublishPageUnsticky(THandle& page, THandleState state) noexcept;
    bool UnstickyCutPages(TSpaceOperation& spaceOp, TCacheItem item, ui64 allocationLimit) noexcept;

    bool
    SetPagesCacheMode(TSpaceOperation& spaceOp, TCollection& collection, ECacheMode mode) noexcept;
    bool TryBeginDetach(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& registry,
        TCacheItem item) noexcept;
    void
    FinishDetach(TSpaceOperation& spaceOp, TCollectionRegistry& registry, TCacheItem item) noexcept;
    bool Detach(TSpaceOperation& spaceOp, TCollectionRegistry& registry, TCacheItem item) noexcept;
    bool DetachReleased(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& registry,
        TCacheItem item) noexcept;

    bool TryClaimDeletion(
        TSpaceOperation& spaceOp,
        TCollectionRegistry* expectedRegistry,
        TCacheItem item,
        THandleState& sourceState,
        TCacheItemRefImpl<TTraits>& owner) noexcept;
    bool Erase(
        TSpaceOperation& spaceOp,
        TCollectionRegistry* expectedRegistry,
        TCacheItem item) noexcept;
    bool MoveRegistry(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& source,
        TCollectionRegistry& destination,
        TCacheItem item) noexcept;

    bool TryBeginAttach(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& registry,
        TCacheItem item,
        THandleState& attachState) noexcept;
    void
    FinishAttach(TSpaceOperation& spaceOp, TCacheItem item, EHandleState detachedState) noexcept;
    bool Attach(TSpaceOperation& spaceOp, TCollectionRegistry& registry, TCacheItem item) noexcept;

    bool Link(TSpaceOperation& spaceOp, TCollectionRegistry& registry, TCacheItem item) noexcept;
    bool Unlink(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& registry,
        TCacheItem item,
        EHandleState expectedState) noexcept;
    bool Unlink(TSpaceOperation& spaceOp, TCollectionRegistry& registry, TCacheItem item) noexcept;

    Y_FORCE_INLINE void Unlink(
        TCollectionRegistry& registry,
        TOperationItemRef<TTraits>& owner) noexcept
    {
        const bool unlinked =
            Unlink(owner.SpaceOperation(), registry, owner.CacheItem(), EHandleState::Tombstone);
        Y_DEBUG_ABORT_UNLESS(unlinked);
    }

    void ForEach(
        TSpaceOperation& spaceOp,
        TCollectionRegistry& registry,
        TFunctionRef<void(TCollection&)> callback) noexcept;

private:
    TCacheImpl<TTraits>& Cache_;
    TIntrusivePtr<TCollectionRegistry> CollectionRegistry_ = new TCollectionRegistry;
};

// Leave operation constructors implicitly instantiated
template <class TTraits>
class TCacheCollectionsOperation {
public:
    Y_FORCE_INLINE TCollection* PageCollection(const THandle& page) noexcept {
        return Cache_.Collections_.PageCollection(SpaceOp_, page);
    }

    Y_FORCE_INLINE TCollection* PageCollection(TCollectionCacheItem item) noexcept {
        return Cache_.Collections_.PageCollection(SpaceOp_, item);
    }

    Y_FORCE_INLINE void AddPageReference(TCollection& owner) noexcept {
        Cache_.Collections_.AddPageReference(SpaceOp_, owner);
    }

    Y_FORCE_INLINE void DropPageReference(TCollection& owner) noexcept {
        Cache_.Collections_.DropPageReference(SpaceOp_, owner);
    }

    Y_FORCE_INLINE void DropPageItemRef(THandle& page) noexcept {
        Cache_.Collections_.DropPageItemRef(SpaceOp_, page);
    }

    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> AcquireSticky(
        TCollectionCacheItem item,
        TCollection*& value) noexcept
    {
        return Cache_.Collections_.AcquireSticky(SpaceOp_, item, value);
    }

    Y_FORCE_INLINE void DrainStickyPages(TCollection& collection) noexcept {
        Cache_.Collections_.DrainStickyPages(SpaceOp_, collection);
    }

    Y_FORCE_INLINE void MergeRetainedStickyPages(
        TCollection& collection,
        ui32 retainedHead,
        ui32 retainedTail) noexcept
    {
        Cache_.Collections_.MergeRetainedStickyPages(
            SpaceOp_, collection, retainedHead, retainedTail);
    }

    Y_FORCE_INLINE bool LinkStickyPage(
        TCacheItem item,
        TCacheItemRefImpl<TTraits>& collectionRef) noexcept
    {
        return Cache_.Collections_.LinkStickyPage(SpaceOp_, item, collectionRef);
    }

    Y_FORCE_INLINE void UnlinkPendingStickyPage(TCacheItem item) noexcept {
        Cache_.Collections_.UnlinkPendingStickyPage(SpaceOp_, item);
    }

    Y_FORCE_INLINE bool MakePageSticky(TCacheItem item) noexcept {
        return Cache_.Collections_.MakePageSticky(SpaceOp_, item);
    }

    Y_FORCE_INLINE bool UnstickyCutPages(TCacheItem item, ui64 allocationLimit) noexcept {
        return Cache_.Collections_.UnstickyCutPages(SpaceOp_, item, allocationLimit);
    }

    Y_FORCE_INLINE bool SetPagesCacheMode(TCollection& collection, ECacheMode mode) noexcept {
        return Cache_.Collections_.SetPagesCacheMode(SpaceOp_, collection, mode);
    }

    Y_FORCE_INLINE bool Detach(TCollectionRegistry& registry, TCacheItem item) noexcept {
        return Cache_.Collections_.Detach(SpaceOp_, registry, item);
    }

    Y_FORCE_INLINE bool DetachReleased(TCollectionRegistry& registry, TCacheItem item) noexcept {
        return Cache_.Collections_.DetachReleased(SpaceOp_, registry, item);
    }

    Y_FORCE_INLINE bool Erase(TCollectionRegistry* expectedRegistry, TCacheItem item) noexcept {
        return Cache_.Collections_.Erase(SpaceOp_, expectedRegistry, item);
    }

    Y_FORCE_INLINE bool MoveRegistry(
        TCollectionRegistry& source,
        TCollectionRegistry& destination,
        TCacheItem item) noexcept
    {
        return Cache_.Collections_.MoveRegistry(SpaceOp_, source, destination, item);
    }

    Y_FORCE_INLINE bool Attach(TCollectionRegistry& registry, TCacheItem item) noexcept {
        return Cache_.Collections_.Attach(SpaceOp_, registry, item);
    }

    Y_FORCE_INLINE bool Attach(TCollectionCacheItem item) noexcept {
        return SpaceOp_.Contains(item.CacheItem())
            && Attach(Cache_.Collections_.Registry(), item.CacheItem());
    }

    Y_FORCE_INLINE bool Link(TCollectionRegistry& registry, TCacheItem item) noexcept {
        return Cache_.Collections_.Link(SpaceOp_, registry, item);
    }

    Y_FORCE_INLINE bool
    Unlink(TCollectionRegistry& registry, TCacheItem item, EHandleState expectedState) noexcept
    {
        return Cache_.Collections_.Unlink(SpaceOp_, registry, item, expectedState);
    }

    Y_FORCE_INLINE bool Unlink(TCollectionRegistry& registry, TCacheItem item) noexcept {
        return Cache_.Collections_.Unlink(SpaceOp_, registry, item);
    }

    Y_FORCE_INLINE void Unlink(
        TCollectionRegistry& registry,
        TOperationItemRef<TTraits>& owner) noexcept
    {
        Cache_.Collections_.Unlink(registry, owner);
    }

    Y_FORCE_INLINE void ForEach(TFunctionRef<void(TCollection&)> callback) noexcept {
        Cache_.Collections_.ForEach(SpaceOp_, *Cache_.Collections_.CollectionRegistry_, callback);
    }

private:
    friend class TCacheCollections<TTraits>;
    friend class TCacheImpl<TTraits>;
    friend class TCacheOperationView<TTraits>;

    Y_FORCE_INLINE TCacheCollectionsOperation(
            TCacheImpl<TTraits>& cache,
            TSpaceOperation& spaceOp) noexcept
        : Cache_(cache)
        , SpaceOp_(spaceOp)
    {}

private:
    TCacheImpl<TTraits>& Cache_;
    TSpaceOperation& SpaceOp_;
};

} // namespace NKikimr::NSharedCache
