#include "cache.h"

namespace NKikimr::NSharedCache {

#define CACHE_TEMPLATE template <class TTraits>
#define TCacheTable TCacheTableImpl<TTraits>
#define TOperationItemRef TOperationItemRef<TTraits>

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::FindSplitBoundary(
    const TSpaceOperation& spaceOp,
    ui32 bucket,
    ui32 splitBit,
    bool suffix,
    TFoundItem& result) noexcept
{
    result.Link = &spaceOp.Buckets()[bucket];
    result.Item = TCacheItem::FromRaw(result.Link->load(std::memory_order_acquire));
    result.Owner = {};
    result.Equal = false;
    result.SawSplit = false;
    result.State = {};
    bool atBucketHead = true;
    for (;;) {
        if (atBucketHead && result.Item.IsClosedBucketHead()) {
            return EResizeStep::Blocked;
        }
        if (result.Item.IsNull()) {
            if (!ValidateTerminalOwner(spaceOp, result)) {
                return EResizeStep::Retry;
            }
            return EResizeStep::Complete;
        }
        if (!spaceOp.Contains(result.Item)) {
            return EResizeStep::Retry;
        }

        THandle& handle = spaceOp.Handles()[result.Item.Index()];
        const TCacheItem next = TCacheItem::FromRaw(handle.Next.load(std::memory_order_acquire));
        const ui64 key0 = handle.Key0.load(std::memory_order_acquire);
        const ui64 key1 = handle.Key1.load(std::memory_order_acquire);
        const ui64 key2 = handle.Payload.LoadWord(0);
        Cache().InvokeHook(ECacheHookPoint::BeforeTableItemValidation, result.Item);
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        if (!result.Item.Matches(state) || state.IsFree()) {
            return EResizeStep::Retry;
        }
        if (state.IsTombstone() && !result.Item.IsResizeMarker()) {
            return EResizeStep::Blocked;
        }
        if (state.IsReplacing() || state.IsReplaced()) {
            if (!next.IsFrozen()
                || next.WithoutFrozen().IsNull()
                || next.WithoutFrozen() == result.Item)
            {
                return EResizeStep::Retry;
            }
            result.Item = next.WithoutFrozen();
            continue;
        }
        if (state.IsBucketSplit() || (state.IsTombstone() && result.Item.IsResizeMarker())) {
            if (result.Item.IsResizeMarker()) {
                return EResizeStep::Complete;
            }
            result.Link = &handle.Next;
            result.Owner = result.Item;
            result.Item = next.WithoutFrozen();
            atBucketHead = false;
            continue;
        }

        const TCacheKey key = TCacheKey::FromWords(state.Kind(), key0, key1, key2);
        const bool isSuffix = splitBit != 0 && (key.Hash() & splitBit) != 0;
        if (splitBit == 0 || suffix != isSuffix) {
            result.Link = &handle.Next;
            result.Owner = result.Item;
            result.Item = next.WithoutFrozen();
            atBucketHead = false;
            continue;
        }
        return EResizeStep::Complete;
    }
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::ResizeOwnerResult(
    const TSpaceOperation& spaceOp,
    TCacheItem owner) const noexcept
{
    const THandleState state = THandleState::FromRaw(
        spaceOp.Handles()[owner.Index()].State.load(std::memory_order_acquire));
    return owner.Matches(state) && (state.IsCompleting() || state.IsTombstone())
        ? EResizeStep::Blocked
        : EResizeStep::Retry;
}

CACHE_TEMPLATE
bool TCacheTable::PrepareSplitMarker(const TSpaceOperation& spaceOp, TCacheItem suffix) noexcept {
    THandle& marker = spaceOp.Handles()[ResizeMarkerIndex];
    ui64 expectedRaw = marker.State.load(std::memory_order_acquire);
    const THandleState expected = THandleState::FromRaw(expectedRaw);
    // Helpers may still hold the retired marker from the previous pair.
    if ((expected.IsBucketSplit() || expected.IsTombstone()) && expected.Refs() > 0) {
        return false;
    }
    Y_ABORT_UNLESS(expected.IsFree() && expected.Refs() == 0);
    const TCacheItem next = suffix.IsNull() ? TCacheItem::Make(expected.Version(), 0) : suffix;
    marker.Next.store(next.Raw(), std::memory_order_release);
    const THandleState desired = expected.WithState(EHandleState::BucketSplit)
                                     .WithFrequency(0)
                                     .WithSticky(EStickyState::None)
                                     .WithRefs(1);
    if (!marker.State.compare_exchange_strong(
            expectedRaw, desired.Raw(), std::memory_order_release, std::memory_order_relaxed))
    {
        return false;
    }
    return true;
}

CACHE_TEMPLATE
bool TCacheTable::TransitionSplitMarkerToTombstone(
    const TSpaceOperation& spaceOp,
    TCacheItem marker) noexcept
{
    THandle& handle = spaceOp.Handles()[ResizeMarkerIndex];
    ui64 expectedRaw = handle.State.load(std::memory_order_acquire);
    for (;;) {
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        if (!marker.Matches(expected)) {
            return false;
        }
        if (expected.IsTombstone()) {
            return true;
        }
        if (!expected.IsBucketSplit()) {
            return false;
        }
        const THandleState desired = expected.WithState(EHandleState::Tombstone).WithFrequency(0);
        if (handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), std::memory_order_acq_rel, std::memory_order_acquire))
        {
            return true;
        }
    }
}

CACHE_TEMPLATE
bool TCacheTable::SplitMarkerIsSoleOwner(const TSpaceOperation& spaceOp, TCacheItem marker)
    const noexcept
{
    const THandleState state = THandleState::FromRaw(
        spaceOp.Handles()[ResizeMarkerIndex].State.load(std::memory_order_acquire));
    return marker.Matches(state)
        && (state.IsBucketSplit() || state.IsTombstone())
        && state.Refs() == 1;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::PrepareBucketSplit(
    TSpaceOperation& spaceOp) noexcept
{
    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    const ui32 pairCount = resize.PairCount();
    if (!resize || resize.Phase() != EBucketResizePhase::Prepared || resize.Cursor() >= pairCount) {
        return EResizeStep::Blocked;
    }

    const THandleState markerState = THandleState::FromRaw(
        spaceOp.Handles()[ResizeMarkerIndex].State.load(std::memory_order_acquire));
    if (markerState.IsBucketSplit()) {
        return EResizeStep::Complete;
    }
    const ui32 bucket = resize.Cursor();
    TFoundItem boundary;
    TCacheItem suffix;
    if (resize.Direction() == EBucketResize::Growing) {
        const auto step = FindSplitBoundary(spaceOp, bucket, resize.SplitBit(), true, boundary);
        if (step != EResizeStep::Complete) {
            return step;
        }
        suffix = boundary.Item;
    } else {
        const auto step = FindSplitBoundary(spaceOp, bucket, 0, false, boundary);
        if (step != EResizeStep::Complete) {
            return step;
        }
        suffix = TCacheItem::FromRaw(
            spaceOp.Buckets()[bucket | resize.SplitBit()].load(std::memory_order_acquire));
    }

    return PrepareSplitMarker(spaceOp, suffix) ? EResizeStep::Complete : EResizeStep::Blocked;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::ActivateBucketSplitOrMerge(
    TSpaceOperation& spaceOp) noexcept
{
    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    const ui32 pairCount = resize.PairCount();
    if (!resize || resize.Phase() != EBucketResizePhase::Prepared || resize.Cursor() >= pairCount) {
        return EResizeStep::Blocked;
    }

    const THandleState markerState = THandleState::FromRaw(
        spaceOp.Handles()[ResizeMarkerIndex].State.load(std::memory_order_acquire));
    if (!markerState.IsBucketSplit()) {
        return EResizeStep::Blocked;
    }
    const TCacheItem marker = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);
    return resize.Direction() == EBucketResize::Growing
        ? ActivateBucketSplit(spaceOp, resize, marker)
        : ActivateBucketMerge(spaceOp, resize, marker);
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::ActivateBucketSplit(
    TSpaceOperation& spaceOp,
    const TBucketResizeState& resize,
    TCacheItem marker) noexcept
{
    TFoundItem boundary;
    const ui32 bucket = resize.Cursor();
    const auto step = FindSplitBoundary(spaceOp, bucket, resize.SplitBit(), true, boundary);
    if (step != EResizeStep::Complete) {
        return step;
    }
    if (boundary.Item == marker) {
        return Cache().Space().AdvanceBucketResizePhase(EBucketResizePhase::Activated)
            ? EResizeStep::Complete
            : EResizeStep::Blocked;
    }
    TOperationItemRef ownerRef(spaceOp);
    if (!boundary.Owner.IsNull()) {
        ownerRef.Get() = TryAcquire(spaceOp, boundary.Owner);
        if (!ownerRef) {
            return ResizeOwnerResult(spaceOp, boundary.Owner);
        }
        const THandleState ownerState = THandleState::FromRaw(
            spaceOp.Handles()[boundary.Owner.Index()].State.load(std::memory_order_relaxed));
        if (!boundary.Owner.Matches(ownerState)
            || ownerState.IsFree()
            || boundary.Link->load(std::memory_order_acquire) != boundary.Item.Raw())
        {
            return EResizeStep::Retry;
        }
        if (ownerState.IsTombstone()) {
            return EResizeStep::Blocked;
        }
    }
    const TCacheItem next =
        boundary.Item.IsNull() ? TCacheItem::Make(marker.Version(), 0) : boundary.Item;
    spaceOp.Handles()[ResizeMarkerIndex].Next.store(next.Raw(), std::memory_order_release);
    ui64 expectedPeer = 0;
    if (!spaceOp.Buckets()[bucket | resize.SplitBit()].compare_exchange_strong(
            expectedPeer, marker.Raw(), std::memory_order_release, std::memory_order_acquire)
        && expectedPeer != marker.Raw())
    {
        return EResizeStep::Retry;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterGrowthBucketPublished, marker);
    ui64 expected = boundary.Item.Raw();
    if (!boundary.Link->compare_exchange_strong(
            expected, marker.Raw(), std::memory_order_release, std::memory_order_acquire))
    {
        return EResizeStep::Retry;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterBucketSplitActivated, marker);
    return Cache().Space().AdvanceBucketResizePhase(EBucketResizePhase::Activated)
        ? EResizeStep::Complete
        : EResizeStep::Blocked;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::ActivateBucketMerge(
    TSpaceOperation& spaceOp,
    const TBucketResizeState& resize,
    TCacheItem marker) noexcept
{
    const ui32 bucket = resize.Cursor();
    const TCacheItem highHead = TCacheItem::FromRaw(
        spaceOp.Buckets()[bucket | resize.SplitBit()].load(std::memory_order_acquire));
    const TCacheItem next = highHead.IsNull() ? TCacheItem::Make(marker.Version(), 0) : highHead;
    spaceOp.Handles()[ResizeMarkerIndex].Next.store(next.Raw(), std::memory_order_release);
    TFoundItem boundary;
    const auto step = FindSplitBoundary(spaceOp, bucket, 0, false, boundary);
    if (step != EResizeStep::Complete) {
        return step;
    }
    if (boundary.Item != marker) {
        ui64 expected = boundary.Item.Raw();
        if (!boundary.Link->compare_exchange_strong(
                expected, marker.Raw(), std::memory_order_release, std::memory_order_acquire))
        {
            return EResizeStep::Retry;
        }
    }
    ui64 expectedHigh = highHead.Raw();
    if (!spaceOp.Buckets()[bucket | resize.SplitBit()].compare_exchange_strong(
            expectedHigh, marker.Raw(), std::memory_order_release, std::memory_order_acquire)
        && expectedHigh != marker.Raw())
    {
        return EResizeStep::Retry;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterBucketSplitActivated, marker);
    return Cache().Space().AdvanceBucketResizePhase(EBucketResizePhase::Activated)
        ? EResizeStep::Complete
        : EResizeStep::Blocked;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::PublishBucketSplit(
    TSpaceOperation& spaceOp) noexcept
{
    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    if (!resize
        || resize.Phase() != EBucketResizePhase::Activated
        || resize.Cursor() >= resize.PairCount())
    {
        return EResizeStep::Blocked;
    }
    if (!Cache().Space().PublishBucketResizeCursor(resize.Cursor() + 1)) {
        return EResizeStep::Blocked;
    }
    const THandleState markerState = THandleState::FromRaw(
        spaceOp.Handles()[ResizeMarkerIndex].State.load(std::memory_order_relaxed));
    const TCacheItem marker = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);
    Cache().InvokeHook(ECacheHookPoint::AfterBucketResizeCursorPublished, marker);
    return EResizeStep::Complete;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::CloseBucketSplit(TSpaceOperation& spaceOp) noexcept {
    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    if (!resize
        || resize.Direction() != EBucketResize::Shrinking
        || resize.Phase() != EBucketResizePhase::CursorPublished
        || resize.Cursor() == 0)
    {
        return EResizeStep::Blocked;
    }
    const ui32 bucket = resize.Cursor() - 1;
    const TCacheItem marker = TCacheItem::FromRaw(
        spaceOp.Buckets()[bucket | resize.SplitBit()].load(std::memory_order_acquire));
    if (!marker.IsResizeMarker()) {
        return EResizeStep::Blocked;
    }
    ui64 expected = marker.Raw();
    if (!spaceOp.Buckets()[bucket | resize.SplitBit()].compare_exchange_strong(
            expected, TCacheItem::ClosedBucketHead().Raw(), std::memory_order_release,
            std::memory_order_acquire)
        && expected != TCacheItem::ClosedBucketHead().Raw())
    {
        return EResizeStep::Retry;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterShrinkBucketClosed, marker);
    return Cache().Space().AdvanceBucketResizePhase(EBucketResizePhase::Closed)
        ? EResizeStep::Complete
        : EResizeStep::Blocked;
}

CACHE_TEMPLATE
typename TCacheTable::EResizeStep TCacheTable::RemoveBucketSplit(
    TSpaceOperation& spaceOp) noexcept
{
    auto cacheOp = Cache().BindOperation(spaceOp);
    const TBucketResizeState resize = Cache().Space().BucketResizeState();
    if (!resize
        || (resize.Direction() == EBucketResize::Shrinking
            && resize.Phase() != EBucketResizePhase::Closed)
        || (resize.Direction() == EBucketResize::Growing
            && resize.Phase() != EBucketResizePhase::CursorPublished)
        || resize.Cursor() == 0)
    {
        return EResizeStep::Blocked;
    }

    const THandleState markerState = THandleState::FromRaw(
        spaceOp.Handles()[ResizeMarkerIndex].State.load(std::memory_order_acquire));
    if (!markerState.IsBucketSplit() && !markerState.IsTombstone()) {
        return EResizeStep::Blocked;
    }
    const TCacheItem markerIdentity = TCacheItem::Make(markerState.Version(), ResizeMarkerIndex);

    const auto unlinkMarker = [&](const TFoundItem& markerLink, TCacheItem successor,
                                  TOperationItemRef& ownerRef) noexcept
    {
        Cache().InvokeHook(ECacheHookPoint::BeforeBucketSplitLinkClaim, markerLink.Owner);
        if (!markerLink.Owner.IsNull()) {
            ownerRef.Get() = TryAcquire(spaceOp, markerLink.Owner);
            if (!ownerRef) {
                return ResizeOwnerResult(spaceOp, markerLink.Owner);
            }
        }
        const TCacheItem replacement =
            successor.IsNull() ? TCacheItem::Make(markerLink.Owner.Version(), 0) : successor;
        ui64 expected = markerIdentity.Raw();
        Cache().InvokeHook(ECacheHookPoint::BeforeTableLinkCas, markerLink.Owner);
        const bool removed = markerLink.Link->compare_exchange_strong(
            expected, replacement.Raw(), std::memory_order_release, std::memory_order_acquire);
        if (removed) {
            Cache().InvokeHook(ECacheHookPoint::AfterTableLinkCas, markerLink.Owner);
        }
        return removed ? EResizeStep::Complete : EResizeStep::Retry;
    };

    const ui32 bucket = resize.Cursor() - 1;
    // Releasing a Cold predecessor may reclaim another page; keep both refs until the marker is retired.
    TOperationItemRef oldOwnerRef(spaceOp);
    TOperationItemRef markerOwnerRef(spaceOp);
    if (resize.Direction() == EBucketResize::Growing && markerState.IsBucketSplit()) {
        TFoundItem oldLink;
        if (!FindLinkOnBucket(spaceOp, markerIdentity, bucket, oldLink)) {
            return EResizeStep::Retry;
        }
        const auto step = unlinkMarker(oldLink, {}, oldOwnerRef);
        if (step != EResizeStep::Complete) {
            return step;
        }
    }
    // A Tombstone marker must have only one incoming link, so ordinary helpers can retire it safely.
    if (!TransitionSplitMarkerToTombstone(spaceOp, markerIdentity)
        || !SplitMarkerIsSoleOwner(spaceOp, markerIdentity))
    {
        return EResizeStep::Blocked;
    }
    Cache().InvokeHook(ECacheHookPoint::AfterBucketSplitOwnerCheck, markerIdentity);
    const ui32 markerBucket =
        resize.Direction() == EBucketResize::Growing ? bucket | resize.SplitBit() : bucket;
    TFoundItem markerLink;
    if (FindLinkOnBucket(spaceOp, markerIdentity, markerBucket, markerLink)) {
        const TCacheItem successor =
            TCacheItem::FromRaw(
                spaceOp.Handles()[ResizeMarkerIndex].Next.load(std::memory_order_acquire))
                .WithoutFrozen();
        const auto step = unlinkMarker(markerLink, successor, markerOwnerRef);
        if (step != EResizeStep::Complete) {
            return step;
        }
    }
    Cache().InvokeHook(ECacheHookPoint::AfterBucketSplitRemoved, markerIdentity);
    cacheOp.ReleaseCleanup(markerIdentity);
    const ui32 pairCount = resize.PairCount();
    if (resize.Cursor() < pairCount) {
        return Cache().Space().PrepareNextBucketResizePair() ? EResizeStep::Complete
                                                            : EResizeStep::Blocked;
    }
    return EResizeStep::Complete;
}

#undef TOperationItemRef
#undef TCacheTable
#undef CACHE_TEMPLATE

// Resize members are instantiated here; other table members are instantiated in cache_table.cpp.
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::FindSplitBoundary(
    const TSpaceOperation&,
    ui32,
    ui32,
    bool,
    TCacheTableImpl<TProdTraits>::TFoundItem&) noexcept;
template bool TCacheTableImpl<TProdTraits>::PrepareSplitMarker(
    const TSpaceOperation&,
    TCacheItem) noexcept;
template bool TCacheTableImpl<TProdTraits>::TransitionSplitMarkerToTombstone(
    const TSpaceOperation&,
    TCacheItem) noexcept;
template bool TCacheTableImpl<TProdTraits>::SplitMarkerIsSoleOwner(
    const TSpaceOperation&,
    TCacheItem) const noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::ResizeOwnerResult(
    const TSpaceOperation&,
    TCacheItem) const noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::PrepareBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep
TCacheTableImpl<TProdTraits>::ActivateBucketSplitOrMerge(TSpaceOperation&) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep
TCacheTableImpl<TProdTraits>::ActivateBucketSplit(
    TSpaceOperation&,
    const TBucketResizeState&,
    TCacheItem) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep
TCacheTableImpl<TProdTraits>::ActivateBucketMerge(
    TSpaceOperation&,
    const TBucketResizeState&,
    TCacheItem) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::PublishBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::CloseBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TProdTraits>::EResizeStep TCacheTableImpl<TProdTraits>::RemoveBucketSplit(
    TSpaceOperation&) noexcept;

template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::FindSplitBoundary(
    const TSpaceOperation&,
    ui32,
    ui32,
    bool,
    TCacheTableImpl<TTestTraits>::TFoundItem&) noexcept;
template bool TCacheTableImpl<TTestTraits>::PrepareSplitMarker(
    const TSpaceOperation&,
    TCacheItem) noexcept;
template bool TCacheTableImpl<TTestTraits>::TransitionSplitMarkerToTombstone(
    const TSpaceOperation&,
    TCacheItem) noexcept;
template bool TCacheTableImpl<TTestTraits>::SplitMarkerIsSoleOwner(
    const TSpaceOperation&,
    TCacheItem) const noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::ResizeOwnerResult(
    const TSpaceOperation&,
    TCacheItem) const noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::PrepareBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep
TCacheTableImpl<TTestTraits>::ActivateBucketSplitOrMerge(TSpaceOperation&) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep
TCacheTableImpl<TTestTraits>::ActivateBucketSplit(
    TSpaceOperation&,
    const TBucketResizeState&,
    TCacheItem) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep
TCacheTableImpl<TTestTraits>::ActivateBucketMerge(
    TSpaceOperation&,
    const TBucketResizeState&,
    TCacheItem) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::PublishBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::CloseBucketSplit(
    TSpaceOperation&) noexcept;
template TCacheTableImpl<TTestTraits>::EResizeStep TCacheTableImpl<TTestTraits>::RemoveBucketSplit(
    TSpaceOperation&) noexcept;

} // namespace NKikimr::NSharedCache
