#pragma once

#include "flat_sausage_solid.h"
#include "shared_cache_events_lf.h"

#include <util/generic/hash_set.h>

#include <atomic>

namespace NKikimr::NSharedCache {

enum class ECollectionLoadKind {
    Unknown,
    Regular,
    Outer,
};

class TCollectionLoadWorkingSet : public TThrRefBase {
public:
    // Only the owning mailbox adds identities; the cache actor reads the published count
    bool AddCollection(const TLogoBlobID& id);

    ui64 CollectionCount() const noexcept {
        return CollectionCount_.load(std::memory_order_acquire);
    }

private:
    THashSet<TLogoBlobID> Collections_;
    std::atomic<ui64> CollectionCount_ = 0;
};

// Cancellation and role resolution may precede delivery of the request event
class TCacheMetadataRequest : public TThrRefBase {
public:
    explicit TCacheMetadataRequest(
            const NPageCollection::TPageCollectionId& id,
            ECollectionLoadKind kind = ECollectionLoadKind::Unknown,
            TIntrusivePtr<TCollectionLoadWorkingSet> workingSet = {})
        : Id(id)
        , Descriptor(Id.LargeGlobId)
        , WorkingSet(std::move(workingSet))
        , Kind_(kind)
    {
        if (WorkingSet) {
            WorkingSet->AddCollection(Descriptor.Lead);
        }
    }

    ECollectionLoadKind Kind() const noexcept {
        return Kind_.load(std::memory_order_acquire);
    }

    // Send TEvCollectionRequestUpdate after Resolve or Cancel to wake a joined load
    bool Resolve(ECollectionLoadKind kind) noexcept;

    void Cancel() noexcept {
        Cancelled_.store(true, std::memory_order_release);
    }

    bool IsActive() const noexcept {
        return !Cancelled_.load(std::memory_order_acquire)
            && !Completed_.load(std::memory_order_acquire);
    }

    const NPageCollection::TPageCollectionId Id;
    const NPageCollection::TLargeGlobId& Descriptor;
    const TIntrusivePtr<TCollectionLoadWorkingSet> WorkingSet;

private:
    friend class TCacheMetadataFetches;

    bool TryComplete() noexcept;

    std::atomic<ECollectionLoadKind> Kind_;
    std::atomic<bool> Cancelled_ = false;
    std::atomic<bool> Completed_ = false;
    bool Joined_ = false; // Cache actor only
};

struct TEvCollectionRequest : public TEventLocal<TEvCollectionRequest, EvCollectionRequest> {
    TIntrusivePtr<TCacheMetadataRequest> Request;
    const EPriority Priority;

    explicit TEvCollectionRequest(
        TIntrusivePtr<TCacheMetadataRequest> request,
        EPriority priority = EPriority::Fast) noexcept
        : Request(std::move(request))
        , Priority(priority)
    {}
};

// A hint to re-read durable request or shared working-set state
struct TEvCollectionRequestUpdate
    : public TEventLocal<TEvCollectionRequestUpdate, EvCollectionRequestUpdate>
{
    TIntrusivePtr<TCacheMetadataRequest> Request;
    TIntrusivePtr<TCollectionLoadWorkingSet> WorkingSet;

    explicit TEvCollectionRequestUpdate(TIntrusivePtr<TCacheMetadataRequest> request) noexcept
        : Request(std::move(request))
    {}

    explicit TEvCollectionRequestUpdate(
            TIntrusivePtr<TCollectionLoadWorkingSet> workingSet) noexcept
        : WorkingSet(std::move(workingSet))
    {}
};

struct TEvCollectionResult : public TEventLocal<TEvCollectionResult, EvCollectionResult> {
    TIntrusivePtr<TCacheMetadataRequest> Request;
    const NKikimrProto::EReplyStatus Status;
    TCacheCollectionRef Collection;
    const TString Error;

    TEvCollectionResult(
            TIntrusivePtr<TCacheMetadataRequest> request,
            NKikimrProto::EReplyStatus status,
            TCacheCollectionRef collection = {},
            TString error = {}) noexcept
        : Request(std::move(request))
        , Status(status)
        , Collection(std::move(collection))
        , Error(std::move(error))
    {}
};

struct TEvCollectionLoad : public TEventLocal<TEvCollectionLoad, EvCollectionLoad> {
    const ui64 LoadId;
    const NPageCollection::TPageCollectionId CollectionId;
    const EPriority Priority;

    TEvCollectionLoad(
            ui64 loadId,
            const NPageCollection::TPageCollectionId& collectionId,
            EPriority priority = EPriority::Fast) noexcept
        : LoadId(loadId)
        , CollectionId(collectionId)
        , Priority(priority)
    {}
};

struct TEvCollectionCancel : public TEventLocal<TEvCollectionCancel, EvCollectionCancel> {
    const ui64 LoadId;

    explicit TEvCollectionCancel(ui64 loadId) noexcept
        : LoadId(loadId)
    {}
};

struct TEvCollectionRawReady : public TEventLocal<TEvCollectionRawReady, EvCollectionRawReady> {
    const ui64 LoadId;
    const ui64 Bytes;

    TEvCollectionRawReady(ui64 loadId, ui64 bytes) noexcept
        : LoadId(loadId)
        , Bytes(bytes)
    {}
};

// The owner grants parsing only after the representation and parser slot are available
struct TEvCollectionParse : public TEventLocal<TEvCollectionParse, EvCollectionParse> {
    const ui64 LoadId;
    const ECollectionLoadKind Kind;

    TEvCollectionParse(ui64 loadId, ECollectionLoadKind kind) noexcept
        : LoadId(loadId)
        , Kind(kind)
    {}
};

struct TEvCollectionData : public TEventLocal<TEvCollectionData, EvCollectionData> {
    using EStatus = NKikimrProto::EReplyStatus;
    ~TEvCollectionData() override;

    const EStatus Status;
    TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
    TCachePendingBuffers RawBuffers;
    const ui64 LoadId;
    const TString Error;

    TEvCollectionData(
            EStatus status,
            TIntrusiveConstPtr<NPageCollection::IPageCollection> pageCollection,
            ui64 loadId,
            TString error = {},
            TCachePendingBuffers rawBuffers = {}) noexcept
        : Status(status)
        , PageCollection(std::move(pageCollection))
        , RawBuffers(std::move(rawBuffers))
        , LoadId(loadId)
        , Error(std::move(error))
    {}
};

NActors::IActor* CreateCacheMetadataLoadActor(const TActorId& owner);

} // namespace NKikimr::NSharedCache
