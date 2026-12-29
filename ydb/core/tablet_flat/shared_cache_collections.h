#pragma once

#include "shared_cache_collection_load.h"
#include "cache/cache_accounting.h"

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NSharedCache {

// Temporary work only; these limits do not change canonical metadata accounting
struct TCollectionLoadLimits {
    ui64 Bytes = 512_MB; // Normal serialized-byte allowance; one known job may exceed it
    ui32 Count = 64;
};

class TCacheMetadataFetches {
public:
    TCacheMetadataFetches(
        TCacheAccounting accounting,
        const TActorId& owner,
        TCollectionLoadLimits limits = {});
    ~TCacheMetadataFetches();

    void Request(const TActorId& sender, ui64 cookie, const TEvCollectionRequest& message);
    void Update(const TCacheMetadataRequest& request);
    void CancelRequests(const TActorId& owner, const TLogoBlobID& collectionId = {});
    void Ready(const TLogoBlobID& id);
    void RawReady(const TActorId& sender, const TEvCollectionRawReady& result);
    void Data(TCache& cache, const TActorId& sender, TEvCollectionData& result);

    // The owner arms the resource gate before Pump and disarms it only when both wait queues are empty
    void Pump(TCache& cache);
    void Stop();

    bool HasResourceWaits() const noexcept {
        return !ResourceWaits_.empty();
    }

private:
    struct TWaiter {
        TIntrusivePtr<TCacheMetadataRequest> Request;
        TActorId Sender;
        ui64 Cookie;
    };

    struct TLoad {
        ui64 Id = 0;
        NPageCollection::TPageCollectionId CollectionId;
        EPriority Priority = EPriority::Fast;
        ECollectionLoadKind Kind = ECollectionLoadKind::Unknown;
        TVector<TWaiter> Waiters;
        bool Working = false;
        TCacheCollectionRef Canonical;
        bool Queued = false;
        bool Retained = false;
    };

    struct TJob {
        TLogoBlobID Key;
        ui64 Bytes;
        bool Known;
        bool Raw = false;
        bool Parsing = false;
        bool Terminal = false;
        bool Revoked = false;
        THolder<TCollection> Candidate;
        TCachePendingBuffers RawBuffers;
    };

    struct TQueuedLoad {
        TLogoBlobID Key;
        ui64 LoadId;
    };

    void Queue(TLoad& load);
    void Queue(const TLogoBlobID& id);
    void WakeWorkWaits();
    void WakeParserWaits();
    void Advance(TCache& cache, TLoad& load);
    bool CheckWaiters(TLoad& load);
    bool RejectOversizedWaiters(TCache& cache, TLoad& load);
    void Deliver(TLoad& load);
    void Retain(TLoad& load);
    void Forget(const TLoad& load, const TWaiter& waiter);
    void Fail(TLoad& load, NKikimrProto::EReplyStatus status, const TString& error);
    void Reply(
        TWaiter& waiter,
        NKikimrProto::EReplyStatus status,
        TCacheCollectionRef ref,
        const TString& error);
    void Erase(TLoad& load);
    bool StartJob(TLoad& load);
    void GrantParser(TLoad& load, TJob& job);
    void StopJob(TLoad& load);
    void ReleaseJob(ui64 loadId);
    void FinishParsing(TJob& job);
    TLoad* Current(ui64 loadId, const TJob& job);
    TJob* Job(const TActorId& worker, ui64 loadId);

private:
    TCacheAccounting Accounting_;
    const TActorId Owner_;
    const TCollectionLoadLimits Limits_;
    THashMap<TLogoBlobID, TLoad> Loads_;
    // Completed snapshots awaiting role confirmation cannot accept new requests
    THashMap<ui64, TLoad> Retained_;
    THashMap<const TCacheMetadataRequest*, ui64> RetainedRequests_;
    TActorId Loader_;
    // Revoked jobs remain here until their terminal outcome arrives
    THashMap<ui64, TJob> Jobs_;
    TDeque<TQueuedLoad> Runnable_;
    THashSet<TLogoBlobID> ResourceWaits_;
    THashSet<TLogoBlobID> WorkWaits_;
    THashSet<TLogoBlobID> ParserWaits_;
    ui64 NextLoadId_ = 1;
    ui64 ChargedBytes_ = 0;
    ui64 UnknownBytes_ = 0;
    ui32 KnownJobs_ = 0;
    ui32 Parsers_ = 0;
};

} // namespace NKikimr::NSharedCache
