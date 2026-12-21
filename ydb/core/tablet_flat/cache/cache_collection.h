#pragma once

#include <ydb/core/tablet_flat/defs.h>
#include "cache_fwd.h"
#include "cache_item.h"
#include "cache_accounting.h"

#include <util/generic/ptr.h>

namespace NKikimr::NSharedCache {

// The cache collection owns its page metadata, Sticky list, and resident-byte estimates.

struct TCollectionLocation {
    TLogoBlobID Id;
    ui64 BackingSize = 0;

    ui64 AccountedBytes() const noexcept;
};

template <class TTraits>
class TCacheImpl;

using ECacheMode = NTable::NPage::ECacheMode;

struct TPageCollectionStats {
    ui64 PageCollections = 0;
    ui64 SharedBodyBytes = 0;
    ui64 StickyBytes = 0;
    ui64 TryKeepInMemoryBytes = 0;
};

// One shared accumulator per executor, updated by the cache actor's owner registration.
struct TCollectionOwnerStats : public TThrRefBase {
    std::atomic<ui64> PageCollections{ 0 };
    std::atomic<ui64> SharedBodyBytes{ 0 };
    std::atomic<ui64> StickyBytes{ 0 };
    std::atomic<ui64> TryKeepInMemoryBytes{ 0 };

    TPageCollectionStats Read() const noexcept {
        return {
            .PageCollections = PageCollections.load(std::memory_order_relaxed),
            .SharedBodyBytes = SharedBodyBytes.load(std::memory_order_relaxed),
            .StickyBytes = StickyBytes.load(std::memory_order_relaxed),
            .TryKeepInMemoryBytes = TryKeepInMemoryBytes.load(std::memory_order_relaxed),
        };
    }
};

struct TCollectionActorState;

class TCollection {
public:
    TCollection(const TCollection&) = delete;
    TCollection& operator=(const TCollection&) = delete;

    Y_FORCE_INLINE ~TCollection() {
        ResetActorState();
    }

    const TLogoBlobID& Id() const noexcept {
        return PageCollection()->Label();
    }

    const TIntrusiveConstPtr<NPageCollection::IPageCollection>& PageCollection() const noexcept {
        return PageCollection_;
    }

    // The caller retains the collection or serializes its registry detachment during the borrow
    TCacheCollectionConstRef Borrow() const& noexcept;
    TCacheCollectionConstRef Borrow() const&& = delete;

    NTable::NPage::TPageLocation GetLocation(ui32 pageId) const {
        return PageCollection()->GetLocation(pageId);
    }

    NTable::NPage::EPage GetPageType(ui32 pageId) const noexcept {
        return NTable::NPage::EPage(PageCollection()->Page(pageId).Type);
    }

    ui64 GetPageSize(ui32 pageId) const noexcept {
        return PageCollection()->Page(pageId).Size;
    }

    ECacheMode GetCacheMode() const noexcept {
        return CacheMode_.load(std::memory_order_acquire);
    }

    void SetSkipBTreeIndexV1Shadow(bool skip);

    bool SkipBTreeIndexV1Shadow() const noexcept {
        return SkipBTreeIndexV1Shadow_.load(std::memory_order_relaxed);
    }
    void DrainStickyPages();

    TCachePageRef TryGetPage(
        TCacheOperationView<TProdTraits>& cacheOp,
        const NTable::NPage::TPageLocation& location) const;

    TCachePageRef TryGetPage(
        TCacheOperationView<TProdTraits>& cacheOp,
        NTable::NPage::TPageOffset offset,
        ui32 hash) const;

    ui64 TotalSize() const noexcept {
        return NActors::TSharedData::OverheadSize * PageCollection()->Total()
            + PageCollection()->BackingSize();
    }

    // Actor-only bookkeeping; page readers and writers do not access it.
    TCollectionActorState* GetActorState() const noexcept {
        return ActorState_.load(std::memory_order_acquire);
    }

    TCollectionActorState& EnsureActorState();
    void ResetActorState() noexcept;

    // Page items retain metadata through pending I/O, residency and retirement.
    bool HasPageItems() const noexcept {
        return PageReferences.load(std::memory_order_acquire) != 0;
    }

    ui64 AccountedBytes() const noexcept {
        // Metadata is charged separately from page admission
        return 0;
    }

    ui64 InMemoryGeneration() const noexcept {
        return InMemoryGeneration_.load(std::memory_order_acquire);
    }

    ui64 ResidentPageBytes() const noexcept {
        return ResidentPageBytes_.load(std::memory_order_relaxed);
    }

    ui64 ReadyPageBytes() const noexcept {
        const i64 bytes = ReadyPageBytes_.load(std::memory_order_relaxed);
        return bytes > 0 ? static_cast<ui64>(bytes) : 0;
    }

    bool IsInMemoryEligiblePage(NTable::NPage::EPage type) const noexcept {
        return type != NTable::NPage::EPage::Skip
            && (!SkipBTreeIndexV1Shadow() || type != NTable::NPage::EPage::BTreeIndex);
    }

    ui64 InMemoryEligibleResidentBytes() const noexcept {
        const ui64 bytes = InMemoryEligibleResidentBytes_.load(std::memory_order_relaxed);
        const ui64 shadowBytes = SkipBTreeIndexV1Shadow()
            ? BTreeIndexV1ResidentBytes_.load(std::memory_order_relaxed)
            : 0;
        return bytes - Min(bytes, shadowBytes);
    }

    ui64 InMemoryEligibleReadyBytes() const noexcept {
        const i64 bytes = InMemoryEligibleReadyBytes_.load(std::memory_order_relaxed)
            - (SkipBTreeIndexV1Shadow()
                   ? BTreeIndexV1ReadyBytes_.load(std::memory_order_relaxed)
                   : 0);
        return bytes > 0 ? static_cast<ui64>(bytes) : 0;
    }

public:
    TCollectionCacheItem CacheItem;
    std::atomic<ui32> StickyPageListHead{ 0 };
    // Page items and in-flight batch admission share one collection attachment
    std::atomic<ui64> PageReferences{ 0 };

private:
    explicit TCollection(
            TIntrusiveConstPtr<NPageCollection::IPageCollection> collection,
            ECacheMode initialMode,
            ui64 metadataBytes) noexcept
        : PageCollection_(std::move(collection))
        , MetadataBytes_(metadataBytes)
        , CacheMode_(initialMode)
    {}

    template <class>
    friend class TCacheCollections;

    template <class>
    friend class TCacheItems;

    template <class>
    friend class TCacheImpl;

    std::atomic<TCollectionActorState*> ActorState_{ nullptr };
    const TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection_;
    const ui64 MetadataBytes_;
    std::atomic<TCollectionRegistry*> Registry_{ nullptr };
    std::atomic<ECacheMode> CacheMode_;
    std::atomic<ui64> InMemoryGeneration_{ 0 };
    std::atomic<ui64> ResidentPageBytes_{ 0 };
    // Ring transitions update this estimate after publishing their page state.
    std::atomic<i64> ReadyPageBytes_{ 0 };
    std::atomic<ui64> InMemoryEligibleResidentBytes_{ 0 };
    std::atomic<i64> InMemoryEligibleReadyBytes_{ 0 };
    // Keep accounting excludes Skip permanently. Track V1 bytes independently so
    // changing the reader's shadow selection cannot change publication/reclaim deltas.
    std::atomic<bool> SkipBTreeIndexV1Shadow_{ false };
    std::atomic<ui64> BTreeIndexV1ResidentBytes_{ 0 };
    std::atomic<i64> BTreeIndexV1ReadyBytes_{ 0 };

    // A nonblocking publisher folds concurrent counter/mode changes into core totals.
    std::atomic<ui32> InMemoryAccountingState_{ 0 };
    std::atomic<bool> BytesNotificationPending_{ false };
    // Only the current publisher accesses these contributions.
    ui64 ReportedInMemoryEligibleResidentBytes_ = 0;
    ui64 ReportedInMemoryEligibleReadyBytes_ = 0;
};

inline ui64 TCollectionLocation::AccountedBytes() const noexcept {
    // Metadata is charged separately from page admission
    return 0;
}

} // namespace NKikimr::NSharedCache
