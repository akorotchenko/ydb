#pragma once

#include "cache_fwd.h"
#include "cache_space.h"

#include <util/generic/array_ref.h>
#include <util/generic/vector.h>
#include <util/generic/function_ref.h>
#include <util/generic/noncopyable.h>
#include <util/generic/ptr.h>

#include <optional>
#include <utility>

namespace NKikimr::NSharedCache {

template <class TTraits>
class TOperationItemRef;

struct TPagePublication {
    TCacheOperationView<TProdTraits>& Op;
    ui32* Published;
};

class TCollection;

template <class TTraits>
class TCacheItems;

// Valid only while the owner keeps the pending batch unchanged
struct TFetchBatchSize {
    ui64 PayloadBytes = 0;
    ui64 ReservationBytes = 0;
    ui64 Waiting = 0;
};

template <class TTraits>
class TCachePageFetches {
public:
    using TOperation = TCachePageFetchesOperation<TTraits>;

    Y_FORCE_INLINE TOperation BindOperation(TSpaceOperation& spaceOp) noexcept {
        return { spaceOp };
    }

    Y_FORCE_INLINE void DeletePendingFetch(THandle& handle) noexcept {
        if (TPageFetchState* fetch = handle.Payload.PendingPage.Fetch) {
            DeletePendingFetch(handle, *fetch);
        }
    }

    Y_FORCE_INLINE void DeletePendingFetch(THandle& handle, TPageFetchState& fetch) noexcept {
        handle.Payload.PendingPage.Fetch = nullptr;
        ReleaseFetch(fetch);
    }

    Y_FORCE_INLINE void ReleaseFetch(TPageFetchState& fetch) noexcept {
        fetch.InMemoryReservation_.Reset();
        fetch.PendingBuffers_.Reset(Cache().Accounting());
        fetch.UnRef();
    }

    // A structural reference keeps this pending payload alive through publication
    TPageFetchState* EnsureState(THandle& handle, TCacheItem item) noexcept;
    bool CompleteLazy(
        TOperationItemRef<TTraits>& owner,
        TPageRequestSlot* primary,
        TPagePublication* publication,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers) noexcept;

private:
    friend class TCachePageFetchesOperation<TTraits>;

    static Y_FORCE_INLINE bool MatchesPendingFetch(
        const THandle& handle,
        THandleState state,
        TCacheItem cacheItem,
        const TPageFetchState& fetch) noexcept
    {
        return cacheItem.Matches(state)
            && state.IsPageKind()
            && state.IsPending()
            && handle.Payload.PendingPage.Fetch == &fetch
            && fetch.Page().CacheItem() == cacheItem;
    }

    THandle* TryGetPendingHandle(
        TOperationItemRef<TTraits>& owner,
        TPageFetchState& fetch) noexcept;
    bool Complete(
        TOperationItemRef<TTraits>& owner,
        TPageFetchState& fetch,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers) noexcept;
    bool Fail(TOperationItemRef<TTraits>& owner, TPageFetchState& fetch, bool retry) noexcept;
    void Release(TOperationItemRef<TTraits>& owner, TPageFetchState& fetch) noexcept;

    void Finish(
        TOperationItemRef<TTraits>& finalizerRef,
        TPageFetchState& fetch,
        bool reserved) noexcept;
    void FinishReady(
        TOperationItemRef<TTraits>& finalizerRef,
        TPageFetchState* fetch,
        TInMemoryReservation inMemory,
        bool preload,
        TPageRequestSlot* primary,
        TPagePublication* publication,
        TPageFetchWaiter* waiters,
        NActors::TSharedData&& data,
        TCachePendingBuffers pending) noexcept;
    void FinishFailed(
        TOperationItemRef<TTraits>& finalizerRef,
        TPageFetchState& fetch,
        TPageFetchWaiter* waiters,
        bool reserved) noexcept;

    std::optional<ui64> TryReserveBatch(
        TSpaceOperation& spaceOp,
        TArrayRef<TPageFetchImpl<TTraits>> pages,
        bool readAhead = false,
        const TFetchBatchSize* measured = nullptr) noexcept;

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() noexcept {
        return static_cast<TCacheImpl<TTraits>&>(*this);
    }

    Y_FORCE_INLINE const TCacheImpl<TTraits>& Cache() const noexcept {
        return static_cast<const TCacheImpl<TTraits>&>(*this);
    }
};

// Leave operation constructors implicitly instantiated
template <class TTraits>
class TCachePageFetchesOperation {
public:
    Y_FORCE_INLINE bool CompleteLazy(
        TOperationItemRef<TTraits>& owner,
        TPageRequestSlot* primary,
        TPagePublication* publication,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers) noexcept
    {
        return Cache().FetchOps().CompleteLazy(
            owner, primary, publication, std::move(data), pendingBuffers);
    }

    Y_FORCE_INLINE bool Complete(
        TOperationItemRef<TTraits>& owner,
        TPageFetchState& fetch,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers) noexcept
    {
        return Cache().FetchOps().Complete(owner, fetch, std::move(data), pendingBuffers);
    }

    Y_FORCE_INLINE bool Fail(
            TOperationItemRef<TTraits>& owner,
            TPageFetchState& fetch,
            bool retry = false) noexcept
    {
        return Cache().FetchOps().Fail(owner, fetch, retry);
    }

    Y_FORCE_INLINE void Release(
        TOperationItemRef<TTraits>& owner,
        TPageFetchState& fetch) noexcept
    {
        Cache().FetchOps().Release(owner, fetch);
    }

    Y_FORCE_INLINE void NotifyResourcesAvailable() noexcept {
        Cache().NotifyResourcesAvailable();
    }

    Y_FORCE_INLINE std::optional<ui64> TryReserveBatch(
        TArrayRef<TPageFetchImpl<TTraits>> pages,
        bool readAhead = false,
        const TFetchBatchSize* measured = nullptr) noexcept
    {
        return Cache().FetchOps().TryReserveBatch(SpaceOp_, pages, readAhead, measured);
    }

private:
    friend class TCachePageFetches<TTraits>;
    friend class TCacheImpl<TTraits>;
    friend class TCacheOperationView<TTraits>;

    Y_FORCE_INLINE TCachePageFetchesOperation(TSpaceOperation& spaceOp) noexcept
        : SpaceOp_(spaceOp)
    {}

private:
    Y_FORCE_INLINE TCacheImpl<TTraits>& Cache() const noexcept {
        return TCacheImpl<TTraits>::FromSpace(*SpaceOp_.View().Space);
    }

    TSpaceOperation& SpaceOp_;
};

template <class TTraits = TProdTraits>
class TPageFetchImpl : private TMoveOnly {
public:
    TPageFetchImpl() noexcept = default;

    Y_FORCE_INLINE TPageFetchImpl(TPageFetchImpl&& other) noexcept
        : FetchState_(std::move(other.FetchState_))
        , Page_(std::exchange(other.Page_, {}))
        , Primary_(std::move(other.Primary_))
    {}

    Y_FORCE_INLINE TPageFetchImpl& operator=(TPageFetchImpl&& other) noexcept;

    Y_FORCE_INLINE ~TPageFetchImpl() {
        Drop();
    }

    explicit operator bool() const noexcept {
        return bool(Page_);
    }

    Y_FORCE_INLINE TPageCacheItem CacheItem() const noexcept {
        Y_DEBUG_ABORT_UNLESS(Page_);
        return Page_;
    }

    Y_FORCE_INLINE NTable::NPage::TPageOffset Offset() const noexcept;
    Y_FORCE_INLINE NTable::NPage::TPageLocation Location() const noexcept;
    Y_FORCE_INLINE NTable::NPage::TPageLocation Location(const TCacheImpl<TTraits>& cache) const noexcept;

    Y_FORCE_INLINE ui64 Size() const noexcept {
        return Location().Size;
    }

    void Adopt(TPageRequestSlot& slot) noexcept {
        Y_ABORT_UNLESS(Page_ && !Primary_);
        if (FetchState_) {
            Y_ABORT_UNLESS(!FetchState_->Primary_ && !FetchState_->Closed());
            FetchState_->Primary_ = &slot;
            FetchState_->RetryOnDrop_ = false;
        } else {
            Primary_ = &slot;
        }
    }

    bool CancelIfUnused() noexcept {
        if (HasActiveWaiters()) {
            return false;
        }
        // A pending reference may still be in transit to the actor
        if (auto* cache = TCacheImpl<TTraits>::TryGet(); Page_ && cache) {
            Materialize(*cache).RetryOnDrop_ = true;
        }
        Drop();
        return true;
    }

    Y_FORCE_INLINE void MeasureAndVisitWaiters(
        const TCacheImpl<TTraits>& cache,
        TFetchBatchSize& total,
        TFunctionRef<void(const TPageFetchWaiter&)> visitor) const noexcept
    {
        const auto& handle = cache.Space().OwnedHandle(Page_.CacheItem());
        const auto* fetch = AddPendingSize(handle, total);
        VisitActiveWaiters(fetch, visitor);
    }

    Y_FORCE_INLINE bool HasActiveWaiters() const noexcept {
        if (Primary_ && Primary_->IsActive()) {
            return true;
        }
        const auto* fetch = State();
        return fetch && fetch->HasActiveWaiters();
    }

    Y_FORCE_INLINE void ForEachActiveWaiter(
        TFunctionRef<void(const TPageFetchWaiter&)> visitor) const noexcept
    {
        VisitActiveWaiters(State(), visitor);
    }

    Y_FORCE_INLINE std::optional<ui64> ReservedSize() const noexcept;

    Y_FORCE_INLINE bool MakeReady(
        TCacheOperationView<TTraits>& cacheOp,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers = nullptr,
        TPageRequestSlot* borrowed = nullptr,
        TPagePublication* publication = nullptr) noexcept;
    Y_FORCE_INLINE bool FailReady(TCacheOperationView<TTraits>& cacheOp) noexcept;

private:
    friend class TCacheImpl<TTraits>;
    friend class TCachePageFetches<TTraits>;

    Y_FORCE_INLINE const THandle& PendingHandle(const TCacheImpl<TTraits>& cache) const noexcept;
    Y_FORCE_INLINE void Drop() noexcept;

    Y_FORCE_INLINE explicit TPageFetchImpl(TPageFetchState* fetch) noexcept
        : FetchState_(fetch)
        , Page_(fetch->Page())
    {
        Y_DEBUG_ABORT_UNLESS(FetchState_ && FetchState_->Page());
    }

private:
    explicit TPageFetchImpl(TPageCacheItem page) noexcept
        : Page_(page)
    {}

    Y_FORCE_INLINE void VisitActiveWaiters(
        const TPageFetchState* fetch,
        TFunctionRef<void(const TPageFetchWaiter&)> visitor) const noexcept
    {
        if (Primary_ && Primary_->IsActive()) {
            Primary_->Visit(visitor);
        }
        if (fetch) {
            fetch->ForEachActiveWaiter(visitor);
        }
    }

    Y_FORCE_INLINE const TPageFetchState* AddPendingSize(
        const THandle& handle,
        TFetchBatchSize& total) const noexcept
    {
        const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        Y_ABORT_UNLESS(Page_.CacheItem().Matches(state) && state.IsPageKind() && state.IsPending());
        const auto* fetch = handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire);
        Y_ABORT_UNLESS(!FetchState_ || fetch == FetchState_.Get());
        const ui64 size = handle.Payload.PendingPage.Size.load(std::memory_order_relaxed);
        total.PayloadBytes += size;
        if (state.IsWaitingForMemory()) {
            total.ReservationBytes += TCacheItems<TTraits>::AccountedPageBytes(size);
            ++total.Waiting;
        }
        return fetch;
    }

    const TPageFetchState* State() const noexcept {
        if (FetchState_ || !Page_) {
            return FetchState_.Get();
        }
        auto* cache = TCacheImpl<TTraits>::TryGet();
        if (!cache) {
            return nullptr;
        }
        const auto& handle = cache->Space().OwnedHandle(Page_.CacheItem());
        return handle.Payload.PendingPage.Fetch.load(std::memory_order_acquire);
    }

    TPageFetchState& Materialize(TCacheImpl<TTraits>& cache) noexcept {
        if (!FetchState_) {
            const auto item = Page_.CacheItem();
            auto& handle = cache.Space().OwnedHandle(item);
            FetchState_ = cache.FetchOps().EnsureState(handle, item);
            FetchState_->RetryOnDrop_ = !Primary_;
            FetchState_->Primary_ = std::move(Primary_);
        }
        return *FetchState_;
    }

    TIntrusivePtr<TPageFetchState> FetchState_;
    TPageCacheItem Page_;
    TIntrusivePtr<TPageRequestSlot> Primary_;
};

template <class TTraits>
Y_FORCE_INLINE TPageFetchImpl<TTraits>& TPageFetchImpl<TTraits>::operator=(
    TPageFetchImpl<TTraits>&& other) noexcept
{
    if (this != &other) {
        Drop();
        FetchState_ = std::move(other.FetchState_);
        Page_ = std::exchange(other.Page_, {});
        Primary_ = std::move(other.Primary_);
    }
    return *this;
}

template <class TTraits>
Y_FORCE_INLINE const THandle& TPageFetchImpl<TTraits>::PendingHandle(const TCacheImpl<TTraits>& cache) const noexcept {
    Y_DEBUG_ABORT_UNLESS(Page_);
    const TCacheItem cacheItem = Page_.CacheItem();
    // The fetch owner retains its pending handle reference until completion or failure
    const THandle& handle = cache.Space().OwnedHandle(cacheItem);
    Y_DEBUG_ABORT_UNLESS([&] {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        return cacheItem.Matches(state)
            && state.IsPageKind()
            && state.IsPending()
            && (!FetchState_ || handle.Payload.PendingPage.Fetch == FetchState_.Get());
    }());
    return handle;
}

template <class TTraits>
Y_FORCE_INLINE NTable::NPage::TPageOffset TPageFetchImpl<TTraits>::Offset() const noexcept {
    return NTable::NPage::TPageOffset::FromRaw(
        PendingHandle(TCacheImpl<TTraits>::Get()).Key1.load(std::memory_order_relaxed));
}

template <class TTraits>
Y_FORCE_INLINE NTable::NPage::TPageLocation TPageFetchImpl<TTraits>::Location() const noexcept {
    return Location(TCacheImpl<TTraits>::Get());
}

template <class TTraits>
Y_FORCE_INLINE NTable::NPage::TPageLocation TPageFetchImpl<TTraits>::Location(
    const TCacheImpl<TTraits>& cache) const noexcept
{
    const auto& handle = PendingHandle(cache);
    return {
        NTable::NPage::TPageOffset::FromRaw(handle.Key1.load(std::memory_order_relaxed)),
        handle.Payload.PendingPage.Size.load(std::memory_order_relaxed),
        handle.Metadata.Type,
        handle.Metadata.Crc32,
    };
}

template <class TTraits>
Y_FORCE_INLINE std::optional<ui64> TPageFetchImpl<TTraits>::ReservedSize() const noexcept {
    if (!Page_) {
        return std::nullopt;
    }
    const auto item = Page_.CacheItem();
    const auto& handle = TCacheImpl<TTraits>::Get().Space().OwnedHandle(item);
    const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    if (!Page_.Matches(state) || !state.IsBegin()
        || (FetchState_ && handle.Payload.PendingPage.Fetch != FetchState_.Get()))
    {
        return std::nullopt;
    }
    return handle.Payload.PendingPage.Size.load(std::memory_order_relaxed);
}

template <class TTraits>
Y_FORCE_INLINE bool TPageFetchImpl<TTraits>::MakeReady(
    TCacheOperationView<TTraits>& cacheOp,
    NActors::TSharedData&& data,
    TCachePendingBuffers* pendingBuffers,
    TPageRequestSlot* borrowed,
    TPagePublication* publication) noexcept
{
    if (!Page_) {
        return false;
    }
    if (borrowed && FetchState_) {
        Adopt(*borrowed);
    }
    const auto item = std::exchange(Page_, {}).CacheItem();
    TOperationItemRef<TTraits> owner(cacheOp.SpaceOperation(), item);
    if (!FetchState_) {
        auto primary = std::move(Primary_);
        return cacheOp.Fetches().CompleteLazy(
            owner, borrowed ? borrowed : primary.Get(), publication, std::move(data),
            pendingBuffers);
    }
    const bool ready = cacheOp.Fetches().Complete(owner, *FetchState_, std::move(data), pendingBuffers);
    FetchState_.Drop();
    return ready;
}

template <class TTraits>
Y_FORCE_INLINE void TPageFetchImpl<TTraits>::Drop() noexcept {
    if (!Page_) {
        return;
    }
    auto* cache = TCacheImpl<TTraits>::TryGet();
    if (!cache) {
        // Shutdown owns the handle and any overflow subscribers
        if (FetchState_) {
            FetchState_->AbandonWaiters();
            FetchState_.Drop();
        }
        Primary_.Drop();
        Page_ = {};
        return;
    }
    auto cacheOp = cache->BeginOperation();
    const bool retry = Materialize(*cache).RetryOnDrop_;
    TOperationItemRef<TTraits> owner(cacheOp.SpaceOperation(), std::exchange(Page_, {}).CacheItem());
    cacheOp.Fetches().Fail(owner, *FetchState_, retry);
    FetchState_.Drop();
}

template <class TTraits>
Y_FORCE_INLINE bool TPageFetchImpl<TTraits>::FailReady(
    TCacheOperationView<TTraits>& cacheOp) noexcept
{
    if (!Page_) {
        return false;
    }
    auto& fetch = Materialize(cacheOp.Cache());
    TOperationItemRef<TTraits> owner(cacheOp.SpaceOperation(), std::exchange(Page_, {}).CacheItem());
    const bool failed = cacheOp.Fetches().Fail(owner, fetch);
    FetchState_.Drop();
    return failed;
}

// Immediate demand reads own a contiguous range of completion slots with one reference.
// Any page that outlives the batch takes its own reference before the handoff.
class TPageFetchBatch : private TMoveOnly {
public:
    TPageFetchBatch() = default;

    TPageFetchBatch(TVector<TPageFetch>&& pages, TPageRequestSlot* first = nullptr) noexcept
        : Pages_(std::move(pages))
        , First_(first)
    {}

    TPageFetchBatch(TPageFetchBatch&&) noexcept = default;
    TPageFetchBatch& operator=(TPageFetchBatch&& other) noexcept;
    ~TPageFetchBatch();

    explicit operator bool() const noexcept {
        return !empty();
    }

    bool empty() const noexcept {
        return Pages_.empty();
    }

    size_t size() const noexcept {
        return Pages_.size();
    }

    auto begin() const noexcept {
        return Pages_.begin();
    }

    auto end() const noexcept {
        return Pages_.end();
    }

    const TPageFetch& operator[](size_t index) const noexcept {
        return Pages_[index];
    }

    // Called after every page has been consumed, including failed pages.
    void FinishBatch(ui32 published) noexcept {
        if (published) {
            First_->FinishPublished(published);
        }
        First_.Drop();
    }

    bool MakeReady(
        TCacheOperationView<TProdTraits>& op,
        size_t index,
        NActors::TSharedData&& data,
        TCachePendingBuffers* pendingBuffers = nullptr,
        ui32* published = nullptr) noexcept;
    bool FailReady(TCacheOperationView<TProdTraits>& op, size_t index) noexcept;

    static void AdoptRange(TArrayRef<TPageFetch> pages, TPageRequestSlot* first) noexcept;

private:
    TVector<TPageFetch> Pages_;
    TIntrusivePtr<TPageRequestSlot> First_;
};

} // namespace NKikimr::NSharedCache
