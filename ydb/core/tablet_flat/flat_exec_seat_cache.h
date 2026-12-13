#pragma once

#include "flat_exec_seat.h"
#include "cache/cache.h"

#include <util/generic/hash.h>

namespace NKikimr::NTabletFlatExecutor {

struct TCacheSeat final : public TSeat {
    using TSeat::TSeat;

    using TPageKey = std::pair<NSharedCache::TCollectionCacheItem, NTable::NPage::TPageOffset>;

    struct TPageProbe {
        NSharedCache::TCollectionCacheItem first;
        NTable::NPage::TPageOffset second;
        ui32 Hash;
    };

    struct TPageKeyHash {
        size_t operator()(const TPageKey& key) const noexcept {
            return HashPageKey(key.first, static_cast<ui64>(key.second));
        }

        size_t operator()(const TPageProbe& probe) const noexcept {
            return probe.Hash;
        }
    };

    using TPinMap = THashMap<TPageKey, TCachePageRef, TPageKeyHash>;

    TPinMap Pinned;
};

} // namespace NKikimr::NTabletFlatExecutor
