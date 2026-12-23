#pragma once

#include "flat_exec_seat.h"
#include "cache/cache.h"

#include <util/generic/hash.h>

namespace NKikimr::NTabletFlatExecutor {

struct TCacheSeat final : public TSeat {
    using TSeat::TSeat;

    using TPinnedPageMap = THashMap<NTable::NPage::TPageOffset, TCachePageRef>;

    TPinnedPageMap& GetPinnedCollection(NSharedCache::TCollectionCacheItem item) {
        if (!LastPinnedCollection || LastPinnedCollection->first != item) {
            LastPinnedCollection = &*Pinned.try_emplace(item).first;
        }
        return LastPinnedCollection->second;
    }

    const auto& GetPinnedPages() const noexcept {
        return Pinned;
    }

    bool HasPins() const noexcept {
        for (const auto& entry : Pinned) {
            if (!entry.second.empty()) {
                return true;
            }
        }
        return false;
    }

    void ClearPins() {
        LastPinnedCollection = nullptr;
        auto* cache = TCache::TryGet();
        Pinned.clear_with([cache](auto& collection) noexcept {
            collection.second.clear_with([cache](auto& page) noexcept {
                page.second.Drop(cache);
            });
        });
    }

private:
    struct TCollectionHash {
        size_t operator()(NSharedCache::TCollectionCacheItem item) const noexcept {
            return ::THash<ui64>()(item.Raw());
        }
    };

    using TPinnedCollections =
        THashMap<NSharedCache::TCollectionCacheItem, TPinnedPageMap, TCollectionHash>;

    TPinnedCollections Pinned;
    // THashMap keeps node addresses stable across rehashes
    TPinnedCollections::value_type* LastPinnedCollection = nullptr;
};

} // namespace NKikimr::NTabletFlatExecutor
