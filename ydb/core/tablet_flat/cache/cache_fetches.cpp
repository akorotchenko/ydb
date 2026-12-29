#include "cache_fetches.h"
#include "cache_items.h"
#include "cache.h"
#include "cache_collections.h"

#include <new>

namespace NKikimr::NSharedCache {

void TPageFetchBatch::AdoptRange(TArrayRef<TPageFetch> pages, TPageRequestSlot* first) noexcept {
    for (size_t i = 0; i < pages.size(); ++i) {
        if (pages[i]) {
            pages[i].Adopt(first[i]);
        }
    }
}

TPageFetchBatch::~TPageFetchBatch() {
    if (First_ && TCache::TryGet()) {
        AdoptRange(Pages_, First_.Get());
    }
}

TPageFetchBatch& TPageFetchBatch::operator=(TPageFetchBatch&& other) noexcept {
    if (this != &other) {
        TPageFetchBatch previous(std::move(*this));
        Pages_ = std::move(other.Pages_);
        First_ = std::move(other.First_);
    }
    return *this;
}

bool TPageFetchBatch::MakeReady(
        TCacheOperationView<TProdTraits>& op,
        size_t index,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers,
        ui32* published) noexcept
{
    TPagePublication publication{ op, published };
    return Pages_[index].MakeReady(
        op, std::move(data), pendingBuffers, First_ ? First_.Get() + index : nullptr,
        First_ ? &publication : nullptr);
}

bool TPageFetchBatch::FailReady(TCacheOperationView<TProdTraits>& op, size_t index) noexcept {
    if (First_ && Pages_[index]) {
        Pages_[index].Adopt(First_.Get()[index]);
    }
    return Pages_[index].FailReady(op);
}

template <class TTraits>
TPageFetchState* TCachePageFetches<TTraits>::EnsureState(THandle& handle, TCacheItem item) noexcept {
    auto& word = handle.Payload.PendingPage.Fetch;
    auto* current = word.load(std::memory_order_acquire);
    if (current) {
        return current;
    }
    Cache().InvokeHook(ECacheHookPoint::BeforeFetchStateAllocation, item);
    auto* candidate = new TPageFetchState(TPageCacheItem::FromValidated(item));
    candidate->Preload_.store(false, std::memory_order_relaxed);
    candidate->Ref();
    // The pending handle owns the winning initial ref. Only the publisher transfers its slot
    if (word.PublishIfEmpty(current, candidate)) {
        return candidate;
    }
    candidate->UnRef();
    return current;
}

template <class TTraits>
THandle* TCachePageFetches<TTraits>::TryGetPendingHandle(
    TOperationItemRef<TTraits>& owner,
    TPageFetchState& fetch) noexcept
{
    Y_DEBUG_ABORT_UNLESS(owner);
    TSpaceOperation& spaceOp = owner.SpaceOperation();
    const TCacheItem cacheItem = owner.CacheItem();
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Index() >= 2 && cacheItem.Index() < spaceOp.AccessibleHandleCount());
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    const THandleState state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (!MatchesPendingFetch(handle, state, cacheItem, fetch)
        || fetch.Completion() != EPageFetchCompletion::Pending)
    {
        return nullptr;
    }
    return &handle;
}

template <class TTraits>
bool TCachePageFetches<TTraits>::Complete(
    TOperationItemRef<TTraits>& owner,
    TPageFetchState& fetch,
    NActors::TSharedData&& data,
    TCachePendingBuffers* pendingBuffers) noexcept
{
    Y_DEBUG_ABORT_UNLESS(data);
    THandle* handle = TryGetPendingHandle(owner, fetch);
    if (!handle
        || THandleState::FromRaw(handle->State.load(std::memory_order_acquire))
               .IsWaitingForMemory())
    {
        return false;
    }
    Y_DEBUG_ABORT_UNLESS(
        handle->Payload.PendingPage.Size.load(std::memory_order_relaxed) == data.size());
    auto pending = pendingBuffers ? pendingBuffers->Take(data) : TCachePendingBuffers{};
    if (!pending) {
        pending = Cache().TrackPendingBuffers();
        pending.AccountBuffer(Cache().Accounting(), data);
    }
    fetch.SetReady(std::move(data), std::move(pending));
    // Drop the I/O-owner ref; the last pending releaser performs MakeReadyState.
    Release(owner, fetch);
    return true;
}

template <class TTraits>
bool TCachePageFetches<TTraits>::CompleteLazy(
    TOperationItemRef<TTraits>& owner,
    TPageRequestSlot* primary,
    TPagePublication* publication,
    NActors::TSharedData&& data,
    TCachePendingBuffers* pendingBuffers) noexcept
{
    Y_DEBUG_ABORT_UNLESS(data);
    auto& spaceOp = owner.SpaceOperation();
    const auto item = owner.CacheItem();
    THandle& handle = spaceOp.Handles()[item.Index()];
    ui64 raw = handle.State.load(std::memory_order_acquire);
    for (;;) {
        const auto state = THandleState::FromRaw(raw);
        if (!item.Matches(state) || !state.IsPageKind() || !state.IsPending()
            || state.IsWaitingForMemory())
        {
            return false;
        }
        Y_DEBUG_ABORT_UNLESS(
            handle.Payload.PendingPage.Size.load(std::memory_order_relaxed) == data.size());
        if (state.Refs() != 1) {
            auto* fetch = EnsureState(handle, item);
            fetch->Primary_ = primary;
            return Complete(owner, *fetch, std::move(data), pendingBuffers);
        }
        Cache().InvokeHook(ECacheHookPoint::BeforePendingFetchRefRelease, item);
        const auto desired = state.WithState(EHandleState::Completing).WithFrequency(0);
        if (handle.State.compare_exchange_weak(
                raw, desired.Raw(), std::memory_order_acq_rel, std::memory_order_acquire))
        {
            break;
        }
    }

    Cache().InvokeHook(ECacheHookPoint::AfterFetchCompletingClaim, item);
    // Refs can return to one after a subscriber publishes its waiter. The acquire CAS
    // observes its release and seals the handle against further pending acquisitions.
    auto* fetch = handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire);
    auto pending = pendingBuffers ? pendingBuffers->Take(data) : TCachePendingBuffers{};
    if (!pending) {
        pending = Cache().TrackPendingBuffers();
        pending.AccountBuffer(Cache().Accounting(), data);
    }
    if (fetch) {
        fetch->Primary_ = primary;
        fetch->SetReady(std::move(data), std::move(pending));
        Finish(owner, *fetch, true);
    } else {
        FinishReady(
            owner, nullptr, {}, false, primary, publication, nullptr, std::move(data),
            std::move(pending));
    }
    return true;
}

template <class TTraits>
bool TCachePageFetches<TTraits>::Fail(
        TOperationItemRef<TTraits>& owner,
        TPageFetchState& fetch,
        bool retry) noexcept
{
    if (!TryGetPendingHandle(owner, fetch)) {
        return false;
    }
    fetch.SetFailed(retry);
    Release(owner, fetch);
    return true;
}

template <class TTraits>
void TCachePageFetches<TTraits>::Release(
    TOperationItemRef<TTraits>& owner,
    TPageFetchState& fetch) noexcept
{
    Y_DEBUG_ABORT_UNLESS(owner);
    TSpaceOperation& spaceOp = owner.SpaceOperation();
    const TCacheItem cacheItem = owner.CacheItem();
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    ui64 expectedRaw = handle.State.load(std::memory_order_relaxed);
    for (;;) {
        // Acquire each State observation before checking the separate completion, including CAS retries
        std::atomic_thread_fence(std::memory_order_acquire);
        const THandleState expected = THandleState::FromRaw(expectedRaw);
        Y_DEBUG_ABORT_UNLESS(
            MatchesPendingFetch(handle, expected, cacheItem, fetch) && expected.Refs() > 0);
        Cache().InvokeHook(ECacheHookPoint::BeforePendingFetchRefRelease, cacheItem);
        const bool finish =
            expected.Refs() == 1 && fetch.Completion() != EPageFetchCompletion::Pending;
        if (finish
            && expected.IsStickyField()
            && fetch.Completion() != EPageFetchCompletion::Ready) {
            // List owners may need this pending predecessor while withdrawing Sticky siblings
            Cache().CollectionOps().BindOperation(spaceOp).UnlinkPendingStickyPage(cacheItem);
            expectedRaw = handle.State.load(std::memory_order_relaxed);
            continue;
        }
        const THandleState desired = finish
            ? expected.WithState(EHandleState::Completing).WithFrequency(0)
            : expected.DecrementRefs();
        const std::memory_order successOrder =
            finish ? std::memory_order_acq_rel : std::memory_order_release;
        if (!handle.State.compare_exchange_weak(
                expectedRaw, desired.Raw(), successOrder, std::memory_order_relaxed))
        {
            continue;
        }
        if (finish) {
            Cache().InvokeHook(ECacheHookPoint::AfterFetchCompletingClaim, cacheItem);
            Finish(owner, fetch, !expected.IsWaitingForMemory());
        } else {
            // The CAS above already decremented this ref.
            owner.Disarm();
        }
        return;
    }
}

template <class TTraits>
void TCachePageFetches<TTraits>::FinishFailed(
    TOperationItemRef<TTraits>& finalizerRef,
    TPageFetchState& fetch,
    TPageFetchWaiter* waiters,
    bool reserved) noexcept
{
    TSpaceOperation& spaceOp = finalizerRef.SpaceOperation();
    const TCacheItem cacheItem = finalizerRef.CacheItem();
    THandle& handle = spaceOp.Handles()[cacheItem.Index()];
    THandleState completing = THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
    Y_DEBUG_ABORT_UNLESS(
        cacheItem.Matches(completing)
        && completing.IsCompleting()
        && completing.Refs() == 1
        && handle.Payload.PendingPage.Fetch == &fetch);
    Y_DEBUG_ABORT_UNLESS(completing.IsStickyNoneField());
    const ui64 reservedBytes =
        reserved ? TCacheItems<TTraits>::PendingPayloadBytes(handle, EItemKind::Page) : 0;
    const auto completion = fetch.Completion();
    auto primary = std::move(fetch.Primary_);
    handle.Payload.InitializePage({});
    ReleaseFetch(fetch);
    if (reserved) {
        Cache().ReleaseReservation(reservedBytes, 1);
    }
    const bool begun = Cache().Table().TryBeginErase(spaceOp, finalizerRef.Get(), completing);
    Y_DEBUG_ABORT_UNLESS(begun);
    Cache().InvokeHook(ECacheHookPoint::AfterTombstoneOwnerClaim, cacheItem);
    const TCacheKey key = LoadCacheKey(handle, EItemKind::Page);
    Cache().Table().FinishErase(spaceOp, cacheItem, key);
    if (primary) {
        primary->Complete(&spaceOp, TPageCacheItem::FromValidated(cacheItem), completion);
    }
    TPageFetchState::DrainWaiters(
        waiters, [&spaceOp, cacheItem, completion](TIntrusivePtr<TPageFetchWaiter> waiter) {
            waiter->Complete(&spaceOp, TPageCacheItem::FromValidated(cacheItem), completion);
        });
}

template <class TTraits>
void TCachePageFetches<TTraits>::Finish(
    TOperationItemRef<TTraits>& finalizerRef,
    TPageFetchState& fetch,
    bool reserved) noexcept
{
    TSpaceOperation& spaceOp = finalizerRef.SpaceOperation();
    const TCacheItem page = finalizerRef.CacheItem();
    THandle& handle = spaceOp.Handles()[page.Index()];
    const THandleState completing =
        THandleState::FromRaw(handle.State.load(std::memory_order_relaxed));
    Y_DEBUG_ABORT_UNLESS(
        page.Matches(completing)
        && completing.IsCompleting()
        && completing.Refs() == 1
        && handle.Payload.PendingPage.Fetch == &fetch);
    TPageFetchWaiter* waiters = fetch.DetachWaiters();
    Y_DEBUG_ABORT_UNLESS(waiters != TPageFetchState::Sealed);
    if (fetch.Completion() != EPageFetchCompletion::Ready) {
        FinishFailed(finalizerRef, fetch, waiters, reserved);
        return;
    }

    Y_DEBUG_ABORT_UNLESS(reserved && fetch.Completion() == EPageFetchCompletion::Ready);
    const bool preload = fetch.Preload_.load(std::memory_order_relaxed);
    auto primary = std::move(fetch.Primary_);
    FinishReady(
        finalizerRef, &fetch, std::move(fetch.InMemoryReservation_), preload, primary.Get(), nullptr,
        waiters, fetch.TakeData(), std::move(fetch.PendingBuffers_));
}

template <class TTraits>
void TCachePageFetches<TTraits>::FinishReady(
    TOperationItemRef<TTraits>& finalizerRef,
    TPageFetchState* fetch,
    TInMemoryReservation inMemory,
    bool preload,
    TPageRequestSlot* primary,
    TPagePublication* publication,
    TPageFetchWaiter* waiters,
    NActors::TSharedData&& data,
    TCachePendingBuffers pending) noexcept
{
    auto& spaceOp = finalizerRef.SpaceOperation();
    const auto page = finalizerRef.CacheItem();
    THandle& handle = spaceOp.Handles()[page.Index()];
    {
        Cache().InvokeHook(ECacheHookPoint::BeforePageReadyState, page);
        handle.Payload.InitializePage(std::move(data));
        if (fetch) {
            ReleaseFetch(*fetch);
        }
        TCollection* owner = Cache().CollectionOps().BindOperation(spaceOp).PageCollection(handle);
        Cache().Memory_.CompleteReservedPage();
        Cache().MakeReadyState(spaceOp, page, EHandleState::Hot, owner, &inMemory, &pending);
    }
    Cache().InvokeHook(ECacheHookPoint::BeforeReadyWaiters, page);
    auto* count = publication ? publication->Published : nullptr;
    const ui32 before = count ? *count : 0;
    // A sole demand requester can take the producer reference after reconciliation
    const bool transfer = std::is_same_v<TTraits, TProdTraits> && primary && !waiters && !preload;
    if (primary && !transfer) {
        primary->Complete(
            &spaceOp, TPageCacheItem::FromValidated(page), EPageFetchCompletion::Ready,
            publication);
    }
    TPageFetchState::DrainWaiters(
        waiters, [&spaceOp, page](TIntrusivePtr<TPageFetchWaiter> waiter) {
            waiter->Complete(
                &spaceOp, TPageCacheItem::FromValidated(page), EPageFetchCompletion::Ready);
        });
    Cache().InvokeHook(ECacheHookPoint::BeforeReadyReconcile, finalizerRef.CacheItem());
    auto eviction = Cache().Eviction().BindOperation(spaceOp);
    eviction.ReconcileAfterReady(finalizerRef.Get(), preload);
    if constexpr (std::is_same_v<TTraits, TProdTraits>) {
        if (transfer) {
            auto cacheOp = Cache().BindOperation(spaceOp);
            primary->CompleteReady(cacheOp.BuildPageRef(finalizerRef.Take()), count);
        }
    }
    // CompleteFetch flushes successful inline publications together
    if (!count || *count == before) {
        Cache().NotifyResourcesAvailable();
    }
}

template <class TTraits>
std::optional<ui64> TCachePageFetches<TTraits>::TryReserveBatch(
    TSpaceOperation& spaceOp,
    TArrayRef<TPageFetchImpl<TTraits>> pages,
    bool readAhead,
    const TFetchBatchSize* measured) noexcept
{
    TFetchBatchSize total;
    if (measured) {
        total = *measured;
    } else {
        for (const auto& page : pages) {
            page.AddPendingSize(spaceOp.Handles()[page.CacheItem().Index()], total);
        }
    }
    auto& [payloadBytes, reservationBytes, waiting] = total;
    // Reserve the missing batch as a whole; two non-transactional requests must not each
    // hold a partial batch while waiting for the other one's bytes.
    if (readAhead) {
        Cache().Memory_.AccountPageReservation(reservationBytes, waiting);
    } else if (!Cache().TryReserve(spaceOp, reservationBytes, waiting)) {
        return std::nullopt;
    }
    // Only the fetch owner can reserve or complete these pages
    for (const auto& page : pages) {
        if (!waiting) {
            break;
        }
        const auto item = page.CacheItem().CacheItem();
        THandle& handle = spaceOp.Handles()[item.Index()];
        ui64 raw = handle.State.load(std::memory_order_relaxed);
        for (;;) {
            const auto state = THandleState::FromRaw(raw);
            Y_ABORT_UNLESS(item.Matches(state) && state.IsPageKind() && state.IsPending());
            if (!state.IsWaitingForMemory()) {
                break;
            }
            if (handle.State.compare_exchange_weak(
                    raw, state.WithState(EHandleState::Begin).Raw(), std::memory_order_release,
                    std::memory_order_relaxed))
            {
                if (auto* fetch = handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire)) {
                    fetch->InMemoryReservation_.MarkPending();
                }
                --waiting;
                break;
            }
        }
    }
    Y_ABORT_UNLESS(!waiting);
    return payloadBytes;
}

template class TCachePageFetches<TProdTraits>;
template class TCachePageFetches<TTestTraits>;

} // namespace NKikimr::NSharedCache
