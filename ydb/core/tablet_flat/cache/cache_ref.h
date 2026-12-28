#pragma once

#include "cache_fwd.h"
#include "cache_item.h"

#include <util/generic/noncopyable.h>
#include <util/system/compiler.h>

#include <utility>

namespace NKikimr::NSharedCache {

class TCollection;
class TSpaceOperation;
template <class TTraits>
class TCacheTableImpl;
template <class TTraits>
class TCacheItems;
template <class TTraits>
class TOperationItemRef;

template <class TTraits = TProdTraits>
class TCacheItemRefImpl {
public:
    TCacheItemRefImpl() noexcept = default;
    TCacheItemRefImpl(const TCacheItemRefImpl&) = delete;
    TCacheItemRefImpl& operator=(const TCacheItemRefImpl&) = delete;

    Y_FORCE_INLINE TCacheItemRefImpl(TCacheItemRefImpl&& other) noexcept
        : CacheItem_(other.Take())
    {}

    Y_FORCE_INLINE TCacheItemRefImpl& operator=(TCacheItemRefImpl&& other) noexcept;

    Y_FORCE_INLINE ~TCacheItemRefImpl() {
        Drop();
    }

    explicit operator bool() const noexcept {
        return !CacheItem_.IsNull();
    }

    ui32 Index() const noexcept {
        return CacheItem_.Index();
    }

    ui32 Version() const noexcept {
        return CacheItem_.Version();
    }

    TCacheItem CacheItem() const noexcept {
        return CacheItem_;
    }

    Y_FORCE_INLINE void Drop() noexcept;

private:
    friend class TCacheTableImpl<TTraits>;
    friend class TCacheImpl<TTraits>;
    friend class TCacheItems<TTraits>;
    friend class TCachePageRefImpl<TTraits>;
    friend class TCacheCollectionRefImpl<TTraits>;
    friend class TOperationItemRef<TTraits>;

    Y_FORCE_INLINE explicit TCacheItemRefImpl(TCacheItem cacheItem) noexcept
        : CacheItem_(cacheItem)
    {}

    Y_FORCE_INLINE TCacheItem Take() noexcept {
        return std::exchange(CacheItem_, {});
    }

    Y_FORCE_INLINE void Disarm() noexcept {
        Y_DEBUG_ABORT_UNLESS(!CacheItem_.IsNull());
        CacheItem_ = {};
    }

    Y_FORCE_INLINE void Drop(TSpaceOperation& spaceOp) noexcept;

    template <class TItem>
    static Y_FORCE_INLINE void Release(
        TItem item,
        TCacheImpl<TTraits>* cache = TCacheImpl<TTraits>::TryGet()) noexcept
    {
        // A missing resolver is the explicit terminal-shutdown abandonment path
        if (cache) {
            cache->Items_.Release(item);
        }
    }

    static Y_FORCE_INLINE void Release(TSpaceOperation& spaceOp, TCacheItem item) noexcept {
        auto cacheOp = TCacheImpl<TTraits>::Get().BindOperation(spaceOp);
        cacheOp.ReleaseCleanup(item);
    }

private:
    TCacheItem CacheItem_;
};

using TCacheItemRef = TCacheItemRefImpl<>;

template <class TTraits>
class TOperationItemRef {
public:
    Y_FORCE_INLINE explicit TOperationItemRef(TSpaceOperation& spaceOp) noexcept
        : SpaceOp_(spaceOp)
    {}

    Y_FORCE_INLINE TOperationItemRef(TSpaceOperation& spaceOp, TCacheItem cacheItem) noexcept
        : SpaceOp_(spaceOp)
        , Ref_(cacheItem)
    {}

    Y_FORCE_INLINE TOperationItemRef(
            TSpaceOperation& spaceOp,
            TCacheItemRefImpl<TTraits>&& ref) noexcept
        : SpaceOp_(spaceOp)
        , Ref_(std::move(ref))
    {}

    TOperationItemRef(const TOperationItemRef&) = delete;
    TOperationItemRef& operator=(const TOperationItemRef&) = delete;
    TOperationItemRef(TOperationItemRef&&) = delete;
    TOperationItemRef& operator=(TOperationItemRef&&) = delete;

    Y_FORCE_INLINE ~TOperationItemRef() {
        Ref_.Drop(SpaceOp_);
    }

    Y_FORCE_INLINE explicit operator bool() const noexcept {
        return bool(Ref_);
    }

    Y_FORCE_INLINE TCacheItem CacheItem() const noexcept {
        return Ref_.CacheItem();
    }

    Y_FORCE_INLINE TCacheItemRefImpl<TTraits>& Get() noexcept {
        return Ref_;
    }

    Y_FORCE_INLINE TCacheItemRefImpl<TTraits> Take() noexcept {
        return std::move(Ref_);
    }

    Y_FORCE_INLINE void Drop() noexcept {
        Ref_.Drop(SpaceOp_);
    }

    Y_FORCE_INLINE TSpaceOperation& SpaceOperation() const noexcept {
        return SpaceOp_;
    }

    Y_FORCE_INLINE void Disarm() noexcept {
        Ref_.Disarm();
    }

private:
    TSpaceOperation& SpaceOp_;
    TCacheItemRefImpl<TTraits> Ref_;
};

// The owner must outlive every copy of this borrowed token
template <class TTraits = TProdTraits>
class TCachePageConstRefImpl {
public:
    TCachePageConstRefImpl() noexcept = default;

    explicit operator bool() const noexcept {
        return !CacheItem_.IsNull();
    }

    Y_FORCE_INLINE TPageCacheItem CacheItem() const noexcept {
        Y_DEBUG_ABORT_UNLESS(*this);
        return TPageCacheItem::FromValidated(CacheItem_);
    }

    Y_FORCE_INLINE const char* data() const noexcept {
        return WithHandle([](const THandle& handle) {
            return handle.Payload.Page.data();
        });
    }

    Y_FORCE_INLINE size_t size() const noexcept {
        if (!*this) {
            return 0;
        }
        return WithHandle([](const THandle& handle) {
            return handle.Payload.Page.size();
        });
    }

    Y_FORCE_INLINE NTable::NPage::TPageOffset GetOffset() const noexcept {
        return WithHandle([](const THandle& handle) {
            return NTable::NPage::TPageOffset::FromRaw(handle.Key1.load(std::memory_order_relaxed));
        });
    }

    Y_FORCE_INLINE NTable::NPage::TPageLocation GetLocation() const noexcept {
        return WithHandle([](const THandle& handle) {
            return NTable::NPage::TPageLocation(
                NTable::NPage::TPageOffset::FromRaw(handle.Key1.load(std::memory_order_relaxed)),
                handle.Payload.Page.size(), handle.Metadata.Type, handle.Metadata.Crc32);
        });
    }

    Y_FORCE_INLINE TLogoBlobID GetCollectionId() const noexcept;

    Y_FORCE_INLINE NTable::NPage::EPage GetType() const noexcept {
        return WithHandle([](const THandle& handle) {
            return handle.Metadata.Type;
        });
    }

    Y_FORCE_INLINE bool IsSticky() const noexcept {
        if (!*this) {
            return false;
        }
        return TCacheImpl<TTraits>::Get().IsPageSticky(CacheItem());
    }

private:
    friend class TCachePageRefImpl<TTraits>;

    template <class T>
    friend NActors::TSharedData SharePageBuffer(TCachePageConstRefImpl<T> page) noexcept;

    Y_FORCE_INLINE explicit TCachePageConstRefImpl(TCacheItem cacheItem) noexcept
        : CacheItem_(cacheItem)
    {}

    template <class TCallback>
    Y_FORCE_INLINE decltype(auto) WithHandle(TCallback&& callback) const noexcept;

    template <class TCallback>
    Y_FORCE_INLINE decltype(auto) WithHandle(
        const TCacheImpl<TTraits>& cache, TCallback&& callback) const noexcept;

    TCacheItem CacheItem_;
};

// Retain exact page bytes; the owner must be alive during this call
template <class TTraits>
Y_FORCE_INLINE NActors::TSharedData SharePageBuffer(TCachePageConstRefImpl<TTraits> page) noexcept {
    if (!page) {
        return {};
    }
    return page.WithHandle([](const THandle& handle) {
        return handle.Payload.Page;
    });
}

// Ordinary eviction must keep a owned page findable and its payload valid
template <class TTraits = TProdTraits>
class TCachePageRefImpl : private TMoveOnly {
public:
    TCachePageRefImpl() noexcept = default;

    Y_FORCE_INLINE ~TCachePageRefImpl() noexcept {
        Drop();
    }

    Y_FORCE_INLINE TCachePageRefImpl(TCachePageRefImpl&& other) noexcept
        : Ref_(std::move(other.Ref_))
    {}

    Y_FORCE_INLINE TCachePageRefImpl& operator=(TCachePageRefImpl&& other) noexcept;

    explicit operator bool() const noexcept {
        return bool(Ref_);
    }

    Y_FORCE_INLINE TPageCacheItem CacheItem() const noexcept {
        Y_DEBUG_ABORT_UNLESS(Ref_);
        return TPageCacheItem::FromValidated(Ref_.CacheItem_);
    }

    Y_FORCE_INLINE const char* data() const noexcept {
        return Borrow().data();
    }

    Y_FORCE_INLINE size_t size() const noexcept {
        return Borrow().size();
    }

    Y_FORCE_INLINE TCollectionCacheItem GetCollectionItem() const noexcept {
        return WithHandle([](const THandle& handle) {
            return TCollectionCacheItem::FromValidated(
                TCacheItem::FromRaw(handle.Key0.load(std::memory_order_relaxed)));
        });
    }

    Y_FORCE_INLINE const NActors::TSharedData& GetData() const& noexcept {
        return GetData(TCacheImpl<TTraits>::Get());
    }

    Y_FORCE_INLINE const NActors::TSharedData& GetData(
        const TCacheImpl<TTraits>& cache) const& noexcept
    {
        return Borrow().WithHandle(cache, [](const THandle& handle) -> const NActors::TSharedData& {
            return handle.Payload.Page;
        });
    }

    Y_FORCE_INLINE const NActors::TSharedData& GetData(
        const TCacheImpl<TTraits>& cache,
        bool& sticky) const& noexcept
    {
        return Borrow().WithHandle(
            cache, [&](const THandle& handle) -> const NActors::TSharedData& {
                const auto state =
                    THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
                sticky = state.IsReplacing() || state.IsReplaced() ? cache.IsPageSticky(CacheItem())
                                                                   : state.IsSticky();
                return handle.Payload.Page;
            });
    }

    const NActors::TSharedData& GetData(const TCacheImpl<TTraits>&, bool&) const&& = delete;
    const NActors::TSharedData& GetData() const&& = delete;
    const NActors::TSharedData& GetData(const TCacheImpl<TTraits>&) const&& = delete;

    Y_FORCE_INLINE NActors::TSharedData BuildSharedData() const noexcept {
        return WithHandle([](const THandle& handle) {
            return handle.Payload.Page;
        });
    }

    // Construct an independent owner only when moving or borrowing cannot preserve the required lifetime.
    Y_FORCE_INLINE TCachePageRefImpl Acquire() const& noexcept {
        if (!Ref_) {
            return {};
        }
        TCacheImpl<TTraits>& cache = TCacheImpl<TTraits>::Get();
        return TCachePageRefImpl(cache.Items_.AcquireMorePageRef(Ref_.CacheItem()));
    }

    Y_FORCE_INLINE TCachePageConstRefImpl<TTraits> Borrow() const& noexcept {
        return TCachePageConstRefImpl<TTraits>(Ref_.CacheItem());
    }

    TCachePageConstRefImpl<TTraits> Borrow() const&& = delete;

    Y_FORCE_INLINE NTable::NPage::TPageOffset GetOffset() const noexcept {
        return Borrow().GetOffset();
    }

    Y_FORCE_INLINE NTable::NPage::TPageLocation GetLocation() const noexcept {
        return Borrow().GetLocation();
    }

    Y_FORCE_INLINE TLogoBlobID GetCollectionId() const noexcept {
        return Borrow().GetCollectionId();
    }

    Y_FORCE_INLINE NTable::NPage::EPage GetType() const noexcept {
        return Borrow().GetType();
    }

    Y_FORCE_INLINE bool IsSticky() const noexcept {
        return Borrow().IsSticky();
    }

    Y_FORCE_INLINE bool IsSticky(const TCacheImpl<TTraits>& cache) const noexcept {
        return Ref_ && cache.IsPageSticky(CacheItem());
    }

    Y_FORCE_INLINE void Drop() noexcept {
        if (Ref_) {
            Drop(TCacheImpl<TTraits>::TryGet());
        }
    }

    Y_FORCE_INLINE void Drop(TCacheImpl<TTraits>* cache) noexcept {
        const TCacheItem item = Ref_.Take();
        if (!item.IsNull()) {
            TCacheItemRefImpl<TTraits>::Release(TPageCacheItem::FromValidated(item), cache);
        }
    }

private:
    friend class TCacheItems<TTraits>;
    friend class TPageRequestCompletion;
    friend struct TEvSaveCompactedPages;

    // Transfer an existing owner without acquiring another reference
    Y_FORCE_INLINE TCacheItem TakeItemRef() noexcept {
        return Ref_.Take();
    }

    static Y_FORCE_INLINE TCachePageRefImpl AdoptItemRef(TCacheItem item) noexcept {
        return TCachePageRefImpl(TCacheItemRefImpl<TTraits>(item));
    }

    Y_FORCE_INLINE explicit TCachePageRefImpl(TCacheItemRefImpl<TTraits>&& ref) noexcept
        : Ref_(std::move(ref))
    {
        Y_DEBUG_ABORT_UNLESS(Ref_);
    }

    template <class TCallback>
    Y_FORCE_INLINE decltype(auto) WithHandle(TCallback&& callback) const noexcept;

private:
    TCacheItemRefImpl<TTraits> Ref_;
};

// An owning ref or the actor's serialized registry attachment must outlive the borrow
template <class TTraits = TProdTraits>
class TCacheCollectionConstRefImpl {
public:
    TCacheCollectionConstRefImpl() noexcept = default;

    explicit operator bool() const noexcept {
        return !CacheItem_.IsNull();
    }

    Y_FORCE_INLINE TCollectionCacheItem CacheItem() const noexcept {
        Y_DEBUG_ABORT_UNLESS(*this);
        return TCollectionCacheItem::FromValidated(CacheItem_);
    }

    Y_FORCE_INLINE const TCollection& GetCollection() const noexcept;

    const TCollection* operator->() const noexcept {
        return &GetCollection();
    }

private:
    friend class TCollection;
    friend class TCacheCollectionRefImpl<TTraits>;

    Y_FORCE_INLINE explicit TCacheCollectionConstRefImpl(TCacheItem cacheItem) noexcept
        : CacheItem_(cacheItem)
    {}

    TCacheItem CacheItem_;
};

template <class TTraits = TProdTraits>
class TCacheCollectionRefImpl : private TMoveOnly {
public:
    TCacheCollectionRefImpl() noexcept = default;

    Y_FORCE_INLINE TCacheCollectionRefImpl(TCacheCollectionRefImpl&& other) noexcept
        : Ref_(std::move(other.Ref_))
    {}

    Y_FORCE_INLINE TCacheCollectionRefImpl& operator=(TCacheCollectionRefImpl&& other) noexcept;

    explicit operator bool() const noexcept {
        return bool(Ref_);
    }

    Y_FORCE_INLINE TCollectionCacheItem CacheItem() const noexcept {
        Y_DEBUG_ABORT_UNLESS(Ref_);
        return TCollectionCacheItem::FromValidated(Ref_.CacheItem_);
    }

    Y_FORCE_INLINE TCollection& GetCollection() const noexcept;
    Y_FORCE_INLINE TCollection& GetCollection(const TCacheImpl<TTraits>& cache) const noexcept;

    Y_FORCE_INLINE TCacheCollectionRefImpl Acquire() const& noexcept {
        if (!Ref_) {
            return {};
        }
        TCacheImpl<TTraits>& cache = TCacheImpl<TTraits>::Get();
        return TCacheCollectionRefImpl(cache.Items_.AcquireMoreCollectionRef(Ref_.CacheItem()));
    }

    Y_FORCE_INLINE TCacheCollectionConstRefImpl<TTraits> Borrow() const& noexcept {
        return TCacheCollectionConstRefImpl<TTraits>(Ref_.CacheItem());
    }

    TCacheCollectionConstRefImpl<TTraits> Borrow() const&& = delete;

    Y_FORCE_INLINE bool IsSoleReference() const noexcept;

    TCollection* Get() const noexcept {
        return Ref_ ? &GetCollection() : nullptr;
    }

    TCollection* operator->() const noexcept {
        return &GetCollection();
    }

    TCollection& operator*() const noexcept {
        return GetCollection();
    }

    Y_FORCE_INLINE void Drop() noexcept {
        Ref_.Drop();
    }

private:
    friend class TCacheItems<TTraits>;

    Y_FORCE_INLINE explicit TCacheCollectionRefImpl(TCacheItemRefImpl<TTraits>&& ref) noexcept
        : Ref_(std::move(ref))
    {
        Y_DEBUG_ABORT_UNLESS(Ref_);
    }

private:
    TCacheItemRefImpl<TTraits> Ref_;
};

// Inline implementations

template <class TTraits>
Y_FORCE_INLINE TCacheItemRefImpl<TTraits>& TCacheItemRefImpl<TTraits>::operator=(
    TCacheItemRefImpl&& other) noexcept
{
    if (this != &other) {
        Drop();
        CacheItem_ = other.Take();
    }
    return *this;
}

template <class TTraits>
Y_FORCE_INLINE void TCacheItemRefImpl<TTraits>::Drop() noexcept {
    const TCacheItem item = Take();
    if (!item.IsNull()) {
        Release(item);
    }
}

template <class TTraits>
Y_FORCE_INLINE void TCacheItemRefImpl<TTraits>::Drop(TSpaceOperation& spaceOp) noexcept {
    const TCacheItem item = Take();
    if (!item.IsNull()) {
        Release(spaceOp, item);
    }
}

template <class TTraits>
Y_FORCE_INLINE TCachePageRefImpl<TTraits>& TCachePageRefImpl<TTraits>::operator=(
    TCachePageRefImpl&& other) noexcept
{
    if (this != &other) {
        Drop();
        Ref_ = std::move(other.Ref_);
    }
    return *this;
}

template <class TTraits>
template <class TCallback>
Y_FORCE_INLINE decltype(auto) TCachePageConstRefImpl<TTraits>::WithHandle(
    TCallback&& callback) const noexcept
{
    return WithHandle(TCacheImpl<TTraits>::Get(), std::forward<TCallback>(callback));
}

template <class TTraits>
template <class TCallback>
Y_FORCE_INLINE decltype(auto) TCachePageConstRefImpl<TTraits>::WithHandle(
    const TCacheImpl<TTraits>& cache,
    TCallback&& callback) const noexcept
{
    Y_DEBUG_ABORT_UNLESS(*this);
    const TCacheItem item = CacheItem_;
    const THandle& handle = cache.Space_->OwnedHandle(item);
    Y_DEBUG_ABORT_UNLESS([&] {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        return item.Matches(state) && state.IsPageKind() && state.Refs() != 0;
    }());
    return std::forward<TCallback>(callback)(handle);
}

template <class TTraits>
template <class TCallback>
Y_FORCE_INLINE decltype(auto) TCachePageRefImpl<TTraits>::WithHandle(
    TCallback&& callback) const noexcept
{
    return Borrow().WithHandle(std::forward<TCallback>(callback));
}

template <class TTraits>
Y_FORCE_INLINE TCacheCollectionRefImpl<TTraits>& TCacheCollectionRefImpl<TTraits>::operator=(
    TCacheCollectionRefImpl<TTraits>&& other) noexcept
{
    if (this != &other) {
        Drop();
        Ref_ = std::move(other.Ref_);
    }
    return *this;
}

template <class TTraits>
Y_FORCE_INLINE TLogoBlobID TCachePageConstRefImpl<TTraits>::GetCollectionId() const noexcept {
    return WithHandle([](const THandle& page) {
        TCacheImpl<TTraits>& cache = TCacheImpl<TTraits>::Get();
        const TCacheItem item = TCacheItem::FromRaw(page.Key0.load(std::memory_order_relaxed));
        // The page owner retains its collection's handle and metadata through its page attachment
        const auto& collection = cache.Space_->OwnedHandle(item);
        Y_DEBUG_ABORT_UNLESS([&] {
            const THandleState state =
                THandleState::FromRaw(collection.State.load(std::memory_order_acquire));
            return item.Matches(state)
                && state.IsCollectionKind()
                && collection.Payload.Collection.Value;
        }());
        return collection.Payload.Collection.Value->Id();
    });
}

template <class TTraits>
Y_FORCE_INLINE const TCollection& TCacheCollectionConstRefImpl<TTraits>::GetCollection()
    const noexcept
{
    Y_DEBUG_ABORT_UNLESS(*this);
    auto& cache = TCacheImpl<TTraits>::Get();
    const auto& handle = cache.Space_->OwnedHandle(CacheItem_);
    const auto state = THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
    const auto* collection = handle.Payload.Collection.Value.load();
    Y_DEBUG_ABORT_UNLESS(
        CacheItem_.Matches(state)
        && state.IsCollectionKind()
        && collection
        && (state.Refs() != 0 || (state.IsSticky() && state.IsStickyField())));
    return *collection;
}

template <class TTraits>
Y_FORCE_INLINE TCollection& TCacheCollectionRefImpl<TTraits>::GetCollection() const noexcept {
    return GetCollection(TCacheImpl<TTraits>::Get());
}

template <class TTraits>
Y_FORCE_INLINE TCollection& TCacheCollectionRefImpl<TTraits>::GetCollection(
    const TCacheImpl<TTraits>& cache) const noexcept
{
    Y_DEBUG_ABORT_UNLESS(Ref_);
    const THandle& handle = cache.Space_->OwnedHandle(Ref_.CacheItem());
    Y_DEBUG_ABORT_UNLESS([&] {
        const THandleState state =
            THandleState::FromRaw(handle.State.load(std::memory_order_acquire));
        return Ref_.CacheItem().Matches(state) && state.IsCollectionKind() && state.Refs() != 0;
    }());
    return *handle.Payload.Collection.Value;
}

template <class TTraits>
Y_FORCE_INLINE bool TCacheCollectionRefImpl<TTraits>::IsSoleReference() const noexcept {
    Y_DEBUG_ABORT_UNLESS(Ref_);
    auto& cache = TCacheImpl<TTraits>::Get();
    const THandleState state = THandleState::FromRaw(
        cache.Space_->OwnedHandle(Ref_.CacheItem()).State.load(std::memory_order_acquire));
    Y_DEBUG_ABORT_UNLESS(
        Ref_.CacheItem().Matches(state) && state.IsCollectionKind() && state.Refs() != 0);
    return state.Refs() == 1;
}

} // namespace NKikimr::NSharedCache
