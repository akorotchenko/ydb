#include "cache_items.h"
#include "cache.h"

#include <new>

namespace NKikimr::NSharedCache {

template <class TTraits>
TCacheItemRefImpl<TTraits> TCacheItems<TTraits>::TryAcquireRetiredItemRef(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem) noexcept
{
    if (!spaceOp.Contains(cacheItem) || cacheItem.IsFrozen()) {
        return {};
    }
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 raw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const auto state = THandleState::FromRaw(raw);
        if (!cacheItem.Matches(state) || !state.IsTombstone() || state.Refs() == 0) {
            return {};
        }
        if (handle.State.compare_exchange_weak(
                raw, state.IncrementRefs().Raw(), std::memory_order_acquire,
                std::memory_order_relaxed))
        {
            return TCacheItemRefImpl<TTraits>(cacheItem);
        }
    }
}

template <class TTraits>
bool TCacheItems<TTraits>::TryRegisterShrinkWait(
    TSpaceOperation& spaceOp,
    TCacheItem item,
    THandleState expected) noexcept
{
    const bool ordinary = expected.IsHot() && expected.IsStickyNoneField();
    const bool collection =
        expected.IsCollectionKind() && (expected.IsSticky() || expected.IsTombstone());
    if (!spaceOp.Contains(item)
        || !item.Matches(expected)
        || expected.Refs() == 0
        || (!ordinary && !collection))
    {
        return false;
    }
    Cache_.InvokeHook(ECacheHookPoint::BeforeShrinkWaitRegistration, item);
    ui64 raw = expected.Raw();
    // The destination is value 3 for ordinary Hot items, or bit 27 for Sticky/Tombstone collections.
    // Validate even an existing marker. A successful CAS confirms Refs>0 in the marked word;
    // if releases have already left Refs=0, it fails and the caller retries instead of parking.
    return spaceOp.Handles()[item.Index()].State.compare_exchange_strong(
        raw, expected.WithShrinkWaiter(true).Raw(), std::memory_order_acq_rel,
        std::memory_order_acquire);
}

template <class TTraits>
TCacheItemRefImpl<TTraits> TCacheItems<TTraits>::TryAcquireHotItemRef(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    ECacheTier expectedTier) noexcept
{
    if (!spaceOp.Contains(cacheItem) || cacheItem.IsFrozen()) {
        return {};
    }
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (!cacheItem.Matches(expected)
            || !expected.IsHot()
            || expected.Tier() != expectedTier
            || !expected.IsStickyNoneField())
        {
            return {};
        }
        const auto desired = expected.IncrementRefs();
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acquire, std::memory_order_relaxed))
        {
            return TCacheItemRefImpl<TTraits>(cacheItem);
        }
    }
}

template <class TTraits>
TCollection* TCacheItems<TTraits>::ReleaseTombstone(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem) noexcept
{
    auto cacheOp = Cache_.BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_ABORT_UNLESS(
            cacheItem.Matches(expected) && expected.IsTombstone() && expected.Refs() > 0);
        if (expected.Refs() > 1 || expected.HasPageAttachment()) {
            THandleState desired = expected.DecrementRefs();
            const bool notifyShrink = expected.HasShrinkWaiter() && desired.Refs() == 0;
            if (notifyShrink) {
                desired = desired.WithShrinkWaiter(false);
            }
            if (handle.State.compare_exchange_weak(
                    expectedRaw, desired.Raw(), std::memory_order_release,
                    std::memory_order_relaxed))
            {
                if (notifyShrink || (cacheItem.IsResizeMarker() && expected.Refs() == 2)) {
                    Cache_.NotifyResourcesAvailable();
                }
                return nullptr;
            }
            continue;
        }

        if (cacheItem.IsResizeMarker()) {
            const ui32 nextVersion = AdvanceItemVersion(expected.Version());
            const THandleState desired = expected.WithVersion(nextVersion)
                                             .WithState(EHandleState::Free)
                                             .WithShrinkWaiter(false)
                                             .WithFrequency(0)
                                             .WithSticky(EStickyState::None)
                                             .WithRefs(0);
            if (handle.State.compare_exchange_weak(
                    expectedRaw, desired.Raw(), std::memory_order_acq_rel,
                    std::memory_order_relaxed))
            {
                Cache_.NotifyResourcesAvailable();
                return nullptr;
            }
            continue;
        }

        TCollection* owner =
            expected.IsPageKind() ? cacheOp.Collections().PageCollection(handle) : nullptr;
        TLogoBlobID collectionId;
        if (expected.IsCollectionKind()) {
            const TCacheKey key = LoadCacheKey(handle, expected.Kind());
            collectionId = TLogoBlobID(key.Word(0), key.Word(1), key.Word(2));
        }
        Y_DEBUG_ABORT_UNLESS(
            !expected.IsCollectionKind()
            || handle.Payload.Collection.Value->StickyPageListHead.load(std::memory_order_acquire)
                == 0);
        const ui32 nextVersion = AdvanceItemVersion(expected.Version());
        const THandleState desired = expected.WithVersion(nextVersion)
                                         .WithState(EHandleState::Free)
                                         .WithShrinkWaiter(false)
                                         .WithFrequency(0)
                                         .WithSticky(EStickyState::None)
                                         .WithRefs(0);
        Cache_.InvokeHook(ECacheHookPoint::BeforeTombstoneFinalCas, cacheItem);
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acq_rel, std::memory_order_relaxed))
        {
            Y_ABORT_UNLESS(handle.NextInOwner.load(std::memory_order_acquire) == 0);
            Y_DEBUG_ABORT_UNLESS(
                !expected.IsCollectionKind()
                || !handle.Payload.Collection.Value
                || handle.Payload.Collection.Value->PageReferences.load(std::memory_order_acquire)
                    == 0);
            const bool readyPage =
                owner && handle.Payload.Page.data() && !expected.HasShrinkWaiter();
            DeletePayload(handle, expected.Kind(), expected.State(), owner);
            // The payload destructor may reenter the cache or change the active view
            if (readyPage
                && !spaceOp.AvailableHandleCount()
                && cacheItem.Index() < spaceOp.AllocationLimit()
                && spaceOp.EntryGeneration() == Cache_.Space_->CurrentSpaceState().Generation()
                && !spaceOp.Hazard().SpareItem.load(std::memory_order_relaxed))
            {
                handle.State.store(
                    desired.WithState(EHandleState::Begin).Raw(), std::memory_order_release);
                if (spaceOp.TryStoreSpareItem(Allocate(spaceOp, cacheItem.Index()))) {
                    Cache_.NotifyResourcesAvailable();
                    return owner;
                }
                handle.State.store(desired.Raw(), std::memory_order_release);
            }
            Y_ABORT_UNLESS(spaceOp.ReturnFreeHandle(cacheItem.Index(), nextVersion));
            Cache_.NotifyResourcesAvailable();
            if (expected.IsCollectionKind()) {
                Cache_.NotifyCollectionReleased(
                    collectionId, TCollectionCacheItem::FromValidated(cacheItem));
            }
            return owner;
        }
    }
}

template <class TTraits>
ui32 TCacheItems<TTraits>::TakeSpareHandle(TSpaceOperation& spaceOp) noexcept {
    const TCacheItem spare =
        TCacheItem::FromRaw(spaceOp.Hazard().SpareItem.exchange(0, std::memory_order_relaxed));
    if (!spare.IsNull()) {
        Y_ABORT_UNLESS(
            !spare.IsFrozen()
            && spare.Index() >= 2
            && spare.Index() < spaceOp.AccessibleHandleCount());
        const THandle& handle = spaceOp.Handles()[spare.Index()];
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        Y_ABORT_UNLESS(spare.Matches(state) && state.IsBegin() && state.Refs() == 0);
        if (spare.Index() < spaceOp.AllocationLimit()
            && spaceOp.EntryGeneration() == Cache_.Space_->CurrentSpaceState().Generation())
        {
            return spare.Index();
        }
        DiscardCandidate(spaceOp, spare, state.Kind(), 0);
    }
    return 0;
}

template <class TTraits>
ui32 TCacheItems<TTraits>::TryAllocateAvailableHandle(TSpaceOperation& spaceOp) noexcept {
    if (const ui32 index = TakeSpareHandle(spaceOp)) {
        return index;
    }
    if (const ui32 index = spaceOp.TryAllocateHandle()) {
        return index;
    }
    if (spaceOp.ReclaimSpareHandle()) {
        Cache_.NotifyResourcesAvailable();
        return spaceOp.TryAllocateHandle();
    }
    return 0;
}

template <class TTraits>
ui32 TCacheItems<TTraits>::TryAllocateHandle(TSpaceOperation& spaceOp) noexcept {
    if (const ui32 index = TryAllocateAvailableHandle(spaceOp)) {
        return index;
    }
    auto evictionOp = Cache_.Eviction_.BindOperation(spaceOp);
    // Byte headroom does not guarantee a free handle when pages are much smaller than the expected size.
    // Reclaim Cold, or shrink Hot to feed Cold, before refusing the admission.
    const ui32 workLimit =
        static_cast<ui32>(Min<ui64>(spaceOp.HandleCount(), CacheTransitionWorkBatch));
    for (ui32 attempt = 0; attempt < workLimit; ++attempt) {
        bool progress = evictionOp.ReclaimCold() || evictionOp.ReclaimCold(ECacheTier::InMemory);
        if (!progress) {
            progress = evictionOp.EnforceCurrentLimit(0, true);
            // The caller's view may predate growth; drain with a fresh operation under the resize lock.
            progress = Cache_.DrainHotResize() || progress;
            progress = evictionOp.ReclaimCold()
                || evictionOp.ReclaimCold(ECacheTier::InMemory)
                || progress;
        }
        if (spaceOp.Hazard().SpareItem.load(std::memory_order_relaxed)) {
            if (const ui32 index = TakeSpareHandle(spaceOp)) {
                return index;
            }
        }
        if (const ui32 index = spaceOp.TryAllocateHandle()) {
            return index;
        }
        if (!progress) {
            return 0;
        }
        Cache_.InvokeHook(ECacheHookPoint::AfterAdmissionReclaimStep, TCacheItem{});
    }
    Cache_.NotifyResourcesAvailable();
    return 0;
}

template <class TTraits>
TCacheItem TCacheItems<TTraits>::Allocate(TSpaceOperation& spaceOp, ui32 index) noexcept {
    if (!index) {
        return {};
    }
    const THandleState state =
        THandleState::FromRaw(spaceOp.Handles()[index].State.load(std::memory_order_relaxed));
    Y_DEBUG_ABORT_UNLESS(state.IsBegin() && state.Refs() == 0);
    spaceOp.Handles()[index].Key0.store(0, std::memory_order_release);
    spaceOp.Handles()[index].Payload.ResetPending();
    return TCacheItem::Make(state.Version(), index);
}

template <class TTraits>
TCacheItem TCacheItems<TTraits>::Allocate(TSpaceOperation& spaceOp) noexcept {
    return Allocate(spaceOp, TryAllocateHandle(spaceOp));
}

template <class TTraits>
TCacheItem TCacheItems<TTraits>::AllocateForPreload(TSpaceOperation& spaceOp) noexcept {
    return Allocate(spaceOp, TryAllocateAvailableHandle(spaceOp));
}

template <class TTraits>
TCacheItem TCacheItems<TTraits>::TryAllocateReservedItem(
    TSpaceOperation& spaceOp,
    ui64 bytes,
    ui64 pages) noexcept
{
    if (!Cache_.TryReserve(spaceOp, bytes, pages)) {
        return {};
    }
    const TCacheItem cacheItem = Allocate(spaceOp);
    if (cacheItem.IsNull()) {
        Cache_.ReleaseReservation(bytes, pages);
    }
    return cacheItem;
}

template <class TTraits>
void TCacheItems<TTraits>::RefillSpareItem(TSpaceOperation& spaceOp) noexcept {
    if (spaceOp.Hazard().SpareItem.load(std::memory_order_relaxed) != 0) {
        return;
    }
    const ui32 index = spaceOp.TryAllocateHandle();
    if (!index) {
        return;
    }
    const auto cacheItem = Allocate(spaceOp, index);
    if (spaceOp.TryStoreSpareItem(cacheItem)) {
        Cache_.NotifyResourcesAvailable();
    } else {
        const auto state =
            THandleState::FromRaw(spaceOp.Handles()[index].State.load(std::memory_order_relaxed));
        DiscardCandidate(spaceOp, cacheItem, state.Kind(), 0);
    }
}

template <class TTraits>
void TCacheItems<TTraits>::RecycleCandidate(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    bool producerRef) noexcept
{
    auto collectionsOp = Cache_.Collections_.BindOperation(spaceOp);
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    THandleState state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (state.IsPageKind() && state.IsPending() && state.IsStickyField()) {
        collectionsOp.UnlinkPendingStickyPage(cacheItem);
        state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    }
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Matches(state)
        && !state.IsFree()
        && !state.IsTombstone()
        && state.Refs() == ui32(producerRef)
        && !state.HasPageAttachment());
    // A losing candidate was never linked. Its private producer ref has no release callback
    if (producerRef) {
        Y_DEBUG_ABORT_UNLESS(state.IsPageKind() && state.IsPending());
        state = state.DecrementRefs();
    }
    const bool pending = state.IsPending();
    const bool reserved = pending && !state.IsWaitingForMemory();
    const ui64 reservedBytes = reserved ? PendingPayloadBytes(handle, state.Kind()) : 0;
    if (!pending) {
        Y_DEBUG_ABORT_UNLESS(state.IsReady());
        Y_DEBUG_ABORT_UNLESS(!state.IsPageKind() || !state.IsSticky());
        Y_DEBUG_ABORT_UNLESS(
            !state.IsCollectionKind()
            || handle.Payload.Collection.Value->StickyPageListHead.load(std::memory_order_acquire)
                == 0);
        Y_DEBUG_ABORT_UNLESS(
            !state.IsCollectionKind()
            || handle.Payload.Collection.Value->Registry_.load(std::memory_order_acquire)
                == nullptr);
        DeletePayload(
            handle, state.Kind(), state.State(),
            state.IsPageKind() ? collectionsOp.PageCollection(handle) : nullptr);
        collectionsOp.DropPageItemRef(handle);
        if (state.IsPageKind()) {
            handle.Key0.store(0, std::memory_order_release);
            handle.Payload.ResetPending();
        }
        state = state.WithState(EHandleState::Begin)
                    .WithShrinkWaiter(false)
                    .WithFrequency(0)
                    .WithSticky(EStickyState::None);
        handle.State.store(state.Raw(), std::memory_order_relaxed);
    }
    if (pending) {
        const bool page = state.IsPageKind();
        if (page) {
            collectionsOp.DropPageItemRef(handle);
            handle.Key0.store(0, std::memory_order_release);
            if (state.IsStickyField()) {
                Cache_.Memory_.ReleaseStickyOwnedBytes(
                    EItemKind::Page, PendingPayloadBytes(handle, EItemKind::Page));
            }
            Cache_.Fetches_.DeletePendingFetch(handle);
        }
        if (reserved) {
            Cache_.ReleaseReservation(reservedBytes, page ? 1 : 0);
        }
        state = state.WithState(EHandleState::Begin)
                    .WithShrinkWaiter(false)
                    .WithFrequency(0)
                    .WithSticky(EStickyState::None);
        handle.State.store(state.Raw(), std::memory_order_release);
    }
    if (spaceOp.TryStoreSpareItem(cacheItem)) {
        Cache_.NotifyResourcesAvailable();
    } else {
        DiscardCandidate(spaceOp, cacheItem, state.Kind(), 0);
    }
}

template <class TTraits>
void TCacheItems<TTraits>::DiscardCandidate(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    EItemKind kind,
    ui64 reservedBytes) noexcept
{
    auto collectionsOp = Cache_.Collections_.BindOperation(spaceOp);
    const ui32 index = cacheItem.Index();
    Y_DEBUG_ABORT_UNLESS(index >= 2 && index < spaceOp.AccessibleHandleCount());

    THandle& handle = spaceOp.Handles()[index];
    THandleState expected = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (expected.IsPageKind() && expected.IsPending() && expected.IsStickyField()) {
        collectionsOp.UnlinkPendingStickyPage(cacheItem);
        expected = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    }
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Matches(expected)
        && expected.Kind() == kind
        && !expected.IsFree()
        && !expected.IsTombstone()
        && expected.Refs() == 0
        && !expected.HasPageAttachment());

    Y_DEBUG_ABORT_UNLESS(!expected.IsPageKind() || !expected.IsSticky());
    Y_DEBUG_ABORT_UNLESS(
        !expected.IsCollectionKind()
        || !expected.IsReady()
        || handle.Payload.Collection.Value->StickyPageListHead.load(std::memory_order_acquire)
            == 0);
    Y_DEBUG_ABORT_UNLESS(
        !expected.IsCollectionKind()
        || !expected.IsReady()
        || handle.Payload.Collection.Value->Registry_.load(std::memory_order_acquire) == nullptr);

    const THandleState desired = expected.WithState(EHandleState::Free)
                                     .WithShrinkWaiter(false)
                                     .WithFrequency(0)
                                     .WithSticky(EStickyState::None);
    TCollection* owner = nullptr;
    if (expected.IsPageKind() && handle.Payload.LoadWord(0, std::memory_order_relaxed) != 0) {
        owner = collectionsOp.PageCollection(handle);
    }
    if (expected.IsCold()) {
        Cache_.UpdateColdReclaimable(ReclaimableBytes(handle, expected.Kind()), expected, desired);
    }
    handle.State.store(desired.Raw(), std::memory_order_release);
    if (expected.IsPageKind() && expected.IsStickyField() && !expected.IsReady()) {
        Cache_.Memory_.ReleaseStickyOwnedBytes(
            EItemKind::Page, PendingPayloadBytes(handle, EItemKind::Page));
    }
    if (expected.IsReady()) {
        DeletePayload(handle, expected.Kind(), expected.State(), owner);
    } else if (expected.IsPageKind() && expected.IsPending()) {
        Cache_.Fetches_.DeletePendingFetch(handle);
    }
    if (owner) {
        collectionsOp.DropPageReference(*owner);
    }
    Y_ABORT_UNLESS(spaceOp.ReturnFreeHandle(index, desired.Version()));
    if (reservedBytes != 0) {
        Cache_.ReleaseReservation(reservedBytes, expected.IsPageKind() ? 1 : 0);
    } else {
        Cache_.NotifyResourcesAvailable();
    }
}

template <class TTraits>
void TCacheItems<TTraits>::InitializePage(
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
    bool lazyFetch,
    bool producerRef) noexcept
{
    auto collectionsOp = Cache_.Collections_.BindOperation(spaceOp);
    TOperationItemRef<TTraits> collectionRef(spaceOp);
    if (!collectionOwnerHeld && collection.Index() < spaceOp.AccessibleHandleCount()) {
        const auto state = THandleState::FromRaw(
            spaceOp.Handles()[collection.Index()].State.load(std::memory_order_acquire));
        if (collection.Matches(state) && state.IsReady()) {
            collectionRef.Get() = TryAcquireItemRef(spaceOp, collection.CacheItem());
        }
    }
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Index() >= 2 && cacheItem.Index() < spaceOp.AccessibleHandleCount());
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const THandleState claimed =
        THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    Y_DEBUG_ABORT_UNLESS(cacheItem.Matches(claimed) && claimed.IsBegin() && claimed.Refs() == 0);
    Cache_.AdvanceColdMembership(handle);
    StoreCacheKey(handle, TCacheKey::Page(collection, offset), hashHigh16);
    handle.Payload.PendingPage.Size.store(size, std::memory_order_release);
    handle.Metadata.Type = type;
    handle.Metadata.Crc32 = crc32;
    Y_DEBUG_ABORT_UNLESS(!handle.Payload.PendingPage.Fetch);
    if (TCollection* owner = collectionsOp.PageCollection(handle)) {
        const THandle& collection = spaceOp.Handles()[owner->CacheItem.CacheItem().Index()];
        const THandleState state =
            THandleState::FromRaw(collection.State.load(std::memory_order_acquire));
        Y_ABORT_UNLESS(
            (state.IsSticky() && (state.IsStickyField() || collectionOwnerHeld))
            || (state.IsTombstone() && (collectionOwnerHeld || collectionRef)));
        Cache_.InvokeHook(
            ECacheHookPoint::AfterPageCollectionStateChecked, owner->CacheItem.CacheItem());
        collectionsOp.AddPageReference(*owner);
    }
    if (!lazyFetch) {
        Cache_.InvokeHook(ECacheHookPoint::BeforeFetchStateAllocation, cacheItem);
        auto* fetch = new TPageFetchState(TPageCacheItem::FromValidated(cacheItem));
        if (producerRef) {
            fetch->Preload_.store(false, std::memory_order_relaxed);
        }
        fetch->Ref();
        handle.Payload.PendingPage.Fetch = fetch;
    }
    handle.Next.store(TCacheItem::Make(claimed.Version(), 0).Raw(), std::memory_order_release);
    handle.NextInOwner.store(0, std::memory_order_relaxed);
    if (sticky == EStickyState::Sticky) {
        Cache_.Memory_.AddStickyOwnedBytes(AccountedPageBytes(size));
    }
    const THandleState initialized =
        claimed.WithState(reserved ? EHandleState::Begin : EHandleState::WaitingForMemory)
            .WithKind(EItemKind::Page)
            .WithFrequency(0)
            .WithSticky(sticky)
            .WithRefs(ui32(producerRef));
    handle.State.store(initialized.Raw(), std::memory_order_relaxed);
    if (sticky == EStickyState::Sticky) {
        TOperationItemRef<TTraits> collectionRef(spaceOp);
        collectionsOp.LinkStickyPage(cacheItem, collectionRef.Get());
    }
}

template <class TTraits>
void TCacheItems<TTraits>::InitializeCollection(
    TSpaceOperation& spaceOp,
    TCacheItem cacheItem,
    const TLogoBlobID& id,
    ui16 hashHigh16) noexcept
{
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Index() >= 2 && cacheItem.Index() < spaceOp.AccessibleHandleCount());
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const THandleState claimed =
        THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    Y_DEBUG_ABORT_UNLESS(cacheItem.Matches(claimed) && claimed.IsBegin() && claimed.Refs() == 0);
    Cache_.AdvanceColdMembership(handle);
    StoreCacheKey(handle, TCacheKey::Collection(id), hashHigh16);
    handle.Next.store(TCacheItem::Make(claimed.Version(), 0).Raw(), std::memory_order_release);
    handle.NextInOwner.store(0, std::memory_order_relaxed);
    const THandleState initialized =
        claimed.WithKind(EItemKind::Collection).WithFrequency(0).WithSticky(EStickyState::Sticky);
    handle.State.store(initialized.Raw(), std::memory_order_relaxed);
}

template <class TTraits>
TCollection* TCacheItems<TTraits>::RetirePayload(
    TSpaceOperation& spaceOp,
    THandle& handle,
    THandleState source,
    THandleState retired) noexcept
{
    if (!source.IsReady()) {
        return nullptr;
    }
    Cache_.InvokeHook(
        ECacheHookPoint::BeforeRetirementAccounting,
        TCacheItem::Make(source.Version(), static_cast<ui32>(&handle - spaceOp.Handles())));
    // The successful erase owner pins payload and collection through this accounting handoff
    const ui64 bytes = PayloadBytes(handle, source.Kind());
    auto& residency = Cache_.Memory_.Residency;
    if (source.State() != EHandleState::Cold) {
        auto& usage = residency.ResidentCategory(source.State());
        usage.TransferBytesTo(residency.Cold(), bytes);
        usage.TransferPageTo(residency.Cold(), source.Kind());
    }
    residency.AddRetiredBytes(static_cast<i64>(bytes));
    if (IsRetained(source.State())) {
        Cache_.Memory_.ReleaseRetainedBytes(bytes);
    }
    if ((source.IsHot() || source.IsCold()) && source.Tier() == ECacheTier::InMemory) {
        Cache_.Memory_.ReleaseInMemory(bytes);
        Cache_.NotifyResourcesAvailable();
    }
    if (source.IsSticky()) {
        Cache_.Memory_.ReleaseStickyOwnedBytes(source.Kind(), bytes);
    }
    TCollection* owner = nullptr;
    if (source.IsPageKind()) {
        owner = Cache_.Collections_.BindOperation(spaceOp).PageCollection(handle);
        if (owner) {
            Cache_.Collections_.AddReadyPageBytes(
                *owner, handle.Metadata.Type, -static_cast<i64>(bytes));
        }
    }
    if (source.IsCold() && source.Refs() == 0) {
        const ui64 reclaimable =
            source.IsPageKind() ? bytes : ReclaimableBytes(handle, source.Kind());
        Cache_.UpdateColdReclaimable(reclaimable, source, retired);
    }
    return owner;
}

template <class TTraits>
void TCacheItems<TTraits>::DeletePayload(
    THandle& handle,
    EItemKind kind,
    EHandleState state,
    TCollection* owner) noexcept
{
    Y_DEBUG_ABORT_UNLESS(IsReady(state) || state == EHandleState::Tombstone);
    Y_DEBUG_ABORT_UNLESS(kind == EItemKind::Page || handle.Payload.Collection.Value);
    const bool hasPayload = kind != EItemKind::Page || (handle.Payload.Page.data() != nullptr);
    Y_DEBUG_ABORT_UNLESS(state == EHandleState::Tombstone || hasPayload);
    const ui64 bytes = hasPayload ? PayloadBytes(handle, kind) : 0;
    if (kind == EItemKind::Page) {
        if (hasPayload && owner) {
            Cache_.Collections_.AddResidentPageBytes(
                *owner, handle.Metadata.Type, -static_cast<i64>(bytes));
            if (state != EHandleState::Tombstone) {
                Cache_.Collections_.AddReadyPageBytes(
                    *owner, handle.Metadata.Type, -static_cast<i64>(bytes));
            }
        }
        if (hasPayload) {
            Cache_.Accounting().ReleaseBuffer(handle.Payload.Page);
        }
        handle.Payload.Page.~TSharedData();
    } else {
        Y_DEBUG_ABORT_UNLESS(hasPayload);
        TCollection* collection = handle.Payload.Collection.Value;
        const ui64 metadataBytes = collection->MetadataBytes_;
        handle.Payload.Collection.Value = nullptr;
        delete collection;
        Cache_.Accounting().RemoveCollection(metadataBytes);
    }
    if (hasPayload) {
        const i64 estimatedBytes = static_cast<i64>(bytes);
        if (state == EHandleState::Tombstone) {
            Cache_.Memory_.Residency.AddRetiredBytes(-estimatedBytes);
        }
        auto& usage = Cache_.Memory_.Residency.ResidentCategory(state);
        usage.RemoveBytes(estimatedBytes);
        usage.RemovePage(kind);
        if (state == EHandleState::Sticky) {
            Cache_.Memory_.ReleaseStickyOwnedBytes(kind, bytes);
        }
        if (state == EHandleState::InMemoryHot || state == EHandleState::InMemoryCold) {
            Cache_.Memory_.ReleaseInMemory(bytes);
        }
        Cache_.Memory_.RemoveResident(bytes);
        if (IsRetained(state)) {
            Cache_.Memory_.ReleaseRetainedBytes(bytes);
        }
        Cache_.Memory_.ReleasePayloadCharge(bytes, kind);
        if (kind == EItemKind::Page) {
            Cache_.NotifyResourcesAvailable();
        }
    }
}

// Item operations are instantiated here for both trait variants
template class TCacheItems<TProdTraits>;
template class TCacheItems<TTestTraits>;

} // namespace NKikimr::NSharedCache
