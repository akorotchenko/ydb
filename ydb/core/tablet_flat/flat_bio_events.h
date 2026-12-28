#pragma once

#include "flat_bio_eggs.h"
#include "flat_sausage_fetch.h"
#include "flat_sausage_gut.h"
#include "cache/cache_ref.h"
#include "cache/cache_fetches.h"
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/base/events.h>
#include <ydb/library/actors/core/event_local.h>

namespace NKikimr {
namespace NTabletFlatExecutor {
namespace NBlockIO {

    using TPageLocation = NTable::NPage::TPageLocation;

    enum class EEv : ui32 {
        Base_ = EventSpaceBegin(TKikimrEvents::ES_FLAT_EXECUTOR) + 1088,

        Fetch   = Base_ + 0,
        Data    = Base_ + 1,
        Stat    = Base_ + 8,
    };

    struct TEvFetch : public TEventLocal<TEvFetch, ui32(EEv::Fetch)> {
        TEvFetch(
                EPriority priority,
                TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
                TVector<TPageLocation> pages,
                ui64 cookie,
                NWilson::TTraceId traceId = {},
                bool accountMetadata = false)
            : Priority(priority)
            , PageCollection(std::move(pageCollection))
            , Pages(std::move(pages))
            , TraceId(std::move(traceId))
            , Cookie(cookie)
            , AccountMetadata(accountMetadata)
        {}

        TEvFetch(
                EPriority priority,
                TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
                NSharedCache::TPageFetchBatch pendingPages,
                ui64 cookie,
                NWilson::TTraceId traceId = {})
            : Priority(priority)
            , PageCollection(std::move(pageCollection))
            , TraceId(std::move(traceId))
            , Cookie(cookie)
            , PendingPages(std::move(pendingPages))
        {}

        size_t PageCount() const noexcept {
            return PendingPages.empty() ? Pages.size() : PendingPages.size();
        }

        const EPriority Priority;
        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        TVector<TPageLocation> Pages;
        NWilson::TTraceId TraceId;
        const ui64 Cookie;
        bool AccountMetadata = false;
        NSharedCache::TPageFetchBatch PendingPages;
    };

    struct TEvData: public TEventLocal<TEvData, ui32(EEv::Data)> {
        using EStatus = NKikimrProto::EReplyStatus;

        ~TEvData() override;

        TEvData(
                EStatus status,
                TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
                ui64 cookie,
                TVector<NPageCollection::TLoadedPageData> pages = {},
                NSharedCache::TPageFetchBatch pendingPages = {},
                NSharedCache::TCachePendingBuffers pendingBuffers = {})
            : Status(status)
            , PageCollection(std::move(pageCollection))
            , PendingPages(std::move(pendingPages))
            , Pages(std::move(pages))
            , PendingBuffers(std::move(pendingBuffers))
            , Cookie(cookie)
        {}

        void Describe(IOutputStream &out) const
        {
            out
                << "Blocks{" << Pages.size() << " pages"
                << " " << PageCollection->Label()
                << " " << (Status == NKikimrProto::OK ? "ok" : "fail")
                << " " << NKikimrProto::EReplyStatus_Name(Status) << "}";
        }

        const EStatus Status;
        TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
        NSharedCache::TPageFetchBatch PendingPages;
        TVector<NPageCollection::TLoadedPageData> Pages;
        NSharedCache::TCachePendingBuffers PendingBuffers;
        const ui64 Cookie;
    };

}
}
}
