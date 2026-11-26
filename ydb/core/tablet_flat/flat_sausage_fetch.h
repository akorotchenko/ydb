#pragma once

#include <atomic>

#include "flat_sausage_solid.h"

#include <ydb/library/actors/util/shared_data.h>

#include <util/generic/xrange.h>
#include <util/generic/hash.h>
#include "cache/cache.h"

namespace NKikimr {
namespace NPageCollection {

    struct TPagesWaitPad : public TThrRefBase {
        ui64 PendingRequests = 0;
        ui64 WorkingSetBytes =
            0; // Immutable page budget for retry after releasing this attempt's pins.
        THashMap<TLogoBlobID, TVector<TPageLocation>>
            WorkingSetPages; // Immutable identities, including Sticky pages.
        // Non-owning identities of the requester's retained collections, including those without requested pages.
        TVector<NSharedCache::TCollectionCacheItem> RetainedCollections;
        // Set by page clients or fetch completions when the attempt retains pins; stays set for this attempt.
        // Includes Sticky pins: their collection mode may change while the attempt waits.
        std::atomic<bool> HasPinnedPages{ false };
        bool PostponedForResources =
            false; // Cache-actor-owned; closes late requests of the abandoned attempt.
    };

    struct TPageData {
        TPageData() = default;

        TPageData(TPageLocation location, TSharedData data)
            : Location(location)
            , Data(std::move(data))
        {

        }

        explicit operator bool() const noexcept
        {
            return Data && bool(Location);
        }

        TPageLocation Location;
        TSharedData Data;
    };

    // Lightweight: offset+data only; Size/Type/Crc32 come from the fetch location.
    struct TLoadedPageData {
        TLoadedPageData() = default;

        TLoadedPageData(TPageOffset offset, TSharedData data)
            : Offset(offset)
            , Data(std::move(data))
        {

        }

        explicit operator bool() const noexcept
        {
            return Data && bool(Offset);
        }

        TPageOffset Offset;
        TSharedData Data;
    };

    } // namespace NPageCollection
    } // namespace NKikimr
