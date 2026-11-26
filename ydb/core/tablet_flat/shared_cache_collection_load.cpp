#include "shared_cache_collection_load.h"
#include "cache/cache.h"
#include "flat_load_blob_queue.h"
#include "flat_sausage_packet.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/yexception.h>

namespace NKikimr::NSharedCache {
namespace {

    class TCacheMetadataLoadActor final
        : public NActors::TActorBootstrapped<TCacheMetadataLoadActor>,
          private NTabletFlatExecutor::ILoadBlob
    {
        using TThis = TCacheMetadataLoadActor;

    public:
        TCacheMetadataLoadActor(
                const TActorId& owner,
                ui64 loadId,
                const NPageCollection::TPageCollectionId& id,
                EPriority priority);

        ~TCacheMetadataLoadActor() override {
            if (RawBuffers_) {
                RawBuffers_.Reset(GetCacheAccounting());
            }
        }

        void Bootstrap();

    private:
        void StateWork(TAutoPtr<NActors::IEventHandle>& ev);
        void Handle(TEvBlobStorage::TEvGetResult::TPtr& ev);
        void Handle(TEvCollectionParse::TPtr& ev);
        void OnBlobLoaded(const TLogoBlobID& id, TString body, uintptr_t cookie) override;
        void TryParse();
        void ClearBuffers();
        void Fail(NKikimrProto::EReplyStatus status, TString error);
        void Stop();

private:
        const TActorId Owner_;
        const ui64 LoadId_;
        const NPageCollection::TPageCollectionId CollectionId_;
        NTabletFlatExecutor::TLoadBlobQueue Queue_;
        THolder<NPageCollection::TLargeGlobIdRestoreState> Restore_;
        NActors::TSharedData Raw_;
        TCachePendingBuffers RawBuffers_;
        ECollectionLoadKind Kind_ = ECollectionLoadKind::Unknown;
        bool ParseRequested_ = false;
    };

    TCacheMetadataLoadActor::TCacheMetadataLoadActor(const TActorId& owner, ui64 loadId,
        const NPageCollection::TPageCollectionId& id, EPriority priority)
        : Owner_(owner)
        , LoadId_(loadId)
        , CollectionId_(id)
    {
        Queue_.Config.TabletID = CollectionId_.Label().TabletID();
        Queue_.Config.Generation = CollectionId_.Label().Generation();
        switch (priority) {
            case EPriority::None:
            case EPriority::Fast:
                Queue_.Config.ReadPrio = NKikimrBlobStorage::FastRead;
                break;
            case EPriority::Bulk:
            case EPriority::Bkgr:
                Queue_.Config.ReadPrio = NKikimrBlobStorage::AsyncRead;
                break;
            case EPriority::Low:
                Queue_.Config.ReadPrio = NKikimrBlobStorage::LowRead;
                break;
    }
    }

    void TCacheMetadataLoadActor::Bootstrap() {
        const auto& descriptor = CollectionId_.LargeGlobId;
        if (!descriptor
            || !descriptor.Lead
            || !descriptor.Lead.BlobSize()
            || descriptor.Bytes < descriptor.Lead.BlobSize()
            || descriptor.Bytes > Max<ui32>()
            || descriptor.Group == NPageCollection::TLargeGlobId::InvalidGroup
            || CollectionId_.DataGroup == NPageCollection::TLargeGlobId::InvalidGroup) {
            Fail(NKikimrProto::ERROR, "Invalid collection metadata descriptor");
            return;
        }
        Restore_ = MakeHolder<NPageCollection::TLargeGlobIdRestoreState>(descriptor);
        for (const auto& id : Restore_->GetBlobs()) {
            Queue_.Enqueue(id, descriptor.Group, this);
        }
        Become(&TThis::StateWork);
        Queue_.SendRequests(SelfId());
    }

    STFUNC(TCacheMetadataLoadActor::StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvGetResult, Handle);
            hFunc(TEvCollectionParse, Handle);
            cFunc(NActors::TEvents::TSystem::PoisonPill, Stop);
            case NActors::TEvents::TEvUndelivered::EventType:
                Fail(NKikimrProto::UNKNOWN, "Collection metadata read was not delivered");
                break;
    }
    }

    void TCacheMetadataLoadActor::OnBlobLoaded(const TLogoBlobID& id, TString body, uintptr_t) {
        Restore_->Apply(id, std::move(body));
    }

    void TCacheMetadataLoadActor::Handle(TEvBlobStorage::TEvGetResult::TPtr& ev) {
        if (!Restore_) {
            return;
        }
        auto* msg = ev->Get();
        auto status = msg->Status;
        if (status == NKikimrProto::OK) {
            for (ui32 index = 0; index < msg->ResponseSz; ++index) {
                if (msg->Responses[index].Status != NKikimrProto::OK) {
                    status = msg->Responses[index].Status;
                    break;
                }
        }
    }
        try {
            // ProcessResult owns callback iteration; advance only after it returns
            if (!Queue_.ProcessResult(msg)) {
                Fail(status, "Collection metadata blob read failed");
            return;
        }
            Queue_.SendRequests(SelfId());
            if (!*Restore_) {
            return;
        }
            Raw_ = Restore_->ExtractSharedData();
            auto& cache = TCache::Get();
            RawBuffers_ = cache.TrackMetadataBuffers();
            RawBuffers_.AccountBuffer(cache.Accounting(), Raw_);
            Restore_.Destroy();
            Queue_.Clear();
        } catch (const yexception&) {
            Fail(NKikimrProto::CORRUPTED, CurrentExceptionMessage());
            return;
    }
        Send(Owner_, new TEvCollectionRawReady(LoadId_, Raw_.size()));
        TryParse();
    }

    void TCacheMetadataLoadActor::Handle(TEvCollectionParse::TPtr& ev) {
        if (ev->Sender != Owner_) {
            return;
        }
        const auto kind = ev->Get()->Kind;
        if ((kind != ECollectionLoadKind::Regular && kind != ECollectionLoadKind::Outer)
            || (ParseRequested_ && kind != Kind_)) {
            Fail(NKikimrProto::ERROR, "Invalid collection metadata parse grant");
            return;
    }
        Kind_ = kind;
        ParseRequested_ = true;
        TryParse();
    }

    void TCacheMetadataLoadActor::TryParse() {
        if (!ParseRequested_ || !Raw_) {
            return;
        }
        TIntrusiveConstPtr<NPageCollection::IPageCollection> candidate;
        try {
            switch (Kind_) {
                case ECollectionLoadKind::Regular:
                    candidate = MakeIntrusiveConst<NPageCollection::TPageCollection>(
                        CollectionId_, std::move(Raw_));
                    break;
                case ECollectionLoadKind::Outer:
                    candidate = MakeIntrusiveConst<NPageCollection::TOuterPageCollection>(
                        CollectionId_, std::move(Raw_));
                    break;
                case ECollectionLoadKind::Unknown:
                    Y_UNREACHABLE();
        }
        } catch (const yexception&) {
            Fail(NKikimrProto::CORRUPTED, CurrentExceptionMessage());
            return;
    }
        // The outcome owns the parsed buffer until the coordinator publishes or discards it
        Send(Owner_,
            new TEvCollectionData(
                NKikimrProto::OK, std::move(candidate), LoadId_, {}, std::move(RawBuffers_)));
        PassAway();
    }

    void TCacheMetadataLoadActor::ClearBuffers() {
        Queue_.Clear();
        Restore_.Destroy();
        if (RawBuffers_) {
            RawBuffers_.Reset(GetCacheAccounting());
    }
        Raw_ = {};
    }

    void TCacheMetadataLoadActor::Fail(NKikimrProto::EReplyStatus status, TString error) {
        ClearBuffers();
        Send(Owner_, new TEvCollectionData(status, {}, LoadId_, std::move(error)));
        PassAway();
    }

    void TCacheMetadataLoadActor::Stop() {
        ClearBuffers();
        Send(Owner_,
            new TEvCollectionData(
                NKikimrProto::RACE, {}, LoadId_, "Collection metadata worker stopped"));
        PassAway();
    }

} // anonymous namespace

TEvCollectionData::~TEvCollectionData() {
    if (RawBuffers) {
        RawBuffers.Reset(GetCacheAccounting());
    }
}

NActors::IActor* CreateCacheMetadataLoadActor(const TActorId& owner, ui64 loadId,
    const NPageCollection::TPageCollectionId& id, EPriority priority)
{
    return new TCacheMetadataLoadActor(owner, loadId, id, priority);
}

} // namespace NKikimr::NSharedCache
