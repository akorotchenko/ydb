#include "shared_cache_collection_load.h"
#include "cache.h"
#include "flat_load_blob_queue.h"
#include "flat_sausage_packet.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/yexception.h>

namespace NKikimr::NSharedCache {
namespace {

    struct TMetadataLoadJob final : NTabletFlatExecutor::ILoadBlob {
        const NPageCollection::TLargeGlobId Descriptor;
        NTabletFlatExecutor::TLoadBlobQueue Queue;
        THolder<NPageCollection::TLargeGlobIdRestoreState> Restore;
        TSharedData Raw;
        TCachePendingBuffers RawBuffers;
        ECollectionLoadKind Kind = ECollectionLoadKind::Unknown;

        TMetadataLoadJob(const NPageCollection::TLargeGlobId& descriptor, EPriority priority)
            : Descriptor(descriptor)
            , Restore(MakeHolder<NPageCollection::TLargeGlobIdRestoreState>(descriptor)) {
            Queue.Config.TabletID = descriptor.Lead.TabletID();
            Queue.Config.Generation = descriptor.Lead.Generation();
            switch (priority) {
                case EPriority::None:
                case EPriority::Fast:
                    Queue.Config.ReadPrio = NKikimrBlobStorage::FastRead;
                    break;
                case EPriority::Bulk:
                case EPriority::Bkgr:
                    Queue.Config.ReadPrio = NKikimrBlobStorage::AsyncRead;
                    break;
                case EPriority::Low:
                    Queue.Config.ReadPrio = NKikimrBlobStorage::LowRead;
                    break;
            }
        }

        void OnBlobLoaded(const TLogoBlobID& id, TString body, uintptr_t) override {
            Restore->Apply(id, std::move(body));
        }
    };

    class TCacheMetadataLoadActor final
        : public NActors::TActorBootstrapped<TCacheMetadataLoadActor>
    {
        using TThis = TCacheMetadataLoadActor;

    public:
        explicit TCacheMetadataLoadActor(const TActorId& owner)
            : Owner_(owner) {}

        ~TCacheMetadataLoadActor() override {
            for (auto& [_, job] : Jobs_) {
                if (job.RawBuffers) {
                    job.RawBuffers.Reset(GetCacheAccounting());
                }
            }
        }

        void Bootstrap() {
            Become(&TThis::StateWork);
        }

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvCollectionLoad, Handle);
                hFunc(TEvCollectionCancel, Handle);
                hFunc(TEvCollectionParse, Handle);
                hFunc(TEvBlobStorage::TEvGetResult, Handle);
                hFunc(NActors::TEvents::TEvUndelivered, Handle);
                case NActors::TEvents::TSystem::PoisonPill:
                    if (ev->Sender == Owner_) {
                        PassAway();
                    }
                    break;
            }
        }

        void Handle(TEvCollectionLoad::TPtr& ev) {
            if (ev->Sender != Owner_) {
                return;
            }
            const auto& request = *ev->Get();
            const auto& descriptor = request.Descriptor;
            if (!descriptor
                || !descriptor.Lead
                || !descriptor.Lead.BlobSize()
                || descriptor.Bytes < descriptor.Lead.BlobSize()
                || descriptor.Bytes > Max<ui32>()
                || descriptor.Group == NPageCollection::TLargeGlobId::InvalidGroup) {
                Send(Owner_,
                    new TEvCollectionData(NKikimrProto::ERROR, {}, request.LoadId,
                        "Invalid collection metadata descriptor"));
                return;
            }
            auto [it, inserted] = Jobs_.try_emplace(request.LoadId, descriptor, request.Priority);
            if (!inserted) {
                return;
            }
            auto& job = it->second;
            for (const auto& id : job.Restore->GetBlobs()) {
                job.Queue.Enqueue(id, descriptor.Group, &job);
            }
            job.Queue.SendRequests(SelfId(), request.LoadId);
        }

        void Handle(TEvCollectionCancel::TPtr& ev) {
            if (ev->Sender == Owner_) {
                Finish(ev->Get()->LoadId, NKikimrProto::RACE, "Collection metadata load cancelled");
            }
        }

        void Handle(NActors::TEvents::TEvUndelivered::TPtr& ev) {
            if (ev->Get()->SourceType == TEvBlobStorage::TEvGet::EventType) {
                Finish(ev->Cookie, NKikimrProto::UNKNOWN,
                    "Collection metadata read was not delivered");
            }
        }

        void Handle(TEvBlobStorage::TEvGetResult::TPtr& ev) {
            const ui64 loadId = ev->Cookie;
            auto* job = Jobs_.FindPtr(loadId);
            if (!job || !job->Restore) {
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
                if (!job->Queue.ProcessResult(msg)) {
                    Finish(loadId, status, "Collection metadata blob read failed");
                    return;
                }
                job->Queue.SendRequests(SelfId(), loadId);
                if (!*job->Restore) {
                    return;
                }
                job->Raw = job->Restore->ExtractSharedData();
                auto& cache = TCache::Get();
                job->RawBuffers = cache.TrackMetadataBuffers();
                job->RawBuffers.AccountBuffer(cache.Accounting(), job->Raw);
                job->Restore.Destroy();
                job->Queue.Clear();
            } catch (const yexception&) {
                Finish(loadId, NKikimrProto::CORRUPTED, CurrentExceptionMessage());
                return;
            }
            Send(Owner_, new TEvCollectionRawReady(loadId, job->Raw.size()));
            TryParse(loadId, *job);
        }

        void Handle(TEvCollectionParse::TPtr& ev) {
            if (ev->Sender != Owner_) {
                return;
            }
            const auto& grant = *ev->Get();
            auto* job = Jobs_.FindPtr(grant.LoadId);
            if (!job) {
                return;
            }
            if ((grant.Kind != ECollectionLoadKind::Regular
                    && grant.Kind != ECollectionLoadKind::Outer)
                || (job->Kind != ECollectionLoadKind::Unknown && job->Kind != grant.Kind)) {
                Finish(
                    grant.LoadId, NKikimrProto::ERROR, "Invalid collection metadata parse grant");
                return;
            }
            job->Kind = grant.Kind;
            TryParse(grant.LoadId, *job);
        }

        void TryParse(ui64 loadId, TMetadataLoadJob& job) {
            if (job.Kind == ECollectionLoadKind::Unknown || !job.Raw) {
                return;
            }
            TIntrusiveConstPtr<NPageCollection::IPageCollection> candidate;
            try {
                switch (job.Kind) {
                    case ECollectionLoadKind::Regular:
                        candidate = MakeIntrusiveConst<NPageCollection::TPageCollection>(
                            job.Descriptor, std::move(job.Raw));
                        break;
                    case ECollectionLoadKind::Outer:
                        candidate = MakeIntrusiveConst<NPageCollection::TOuterPageCollection>(
                            job.Descriptor, std::move(job.Raw));
                        break;
                    case ECollectionLoadKind::Unknown:
                        Y_UNREACHABLE();
                }
            } catch (const yexception&) {
                Finish(loadId, NKikimrProto::CORRUPTED, CurrentExceptionMessage());
                return;
            }
            Finish(loadId, NKikimrProto::OK, {}, std::move(candidate));
        }

        void Finish(ui64 loadId, NKikimrProto::EReplyStatus status, TString error,
            TIntrusiveConstPtr<NPageCollection::IPageCollection> candidate = {})
        {
            auto it = Jobs_.find(loadId);
            if (it == Jobs_.end()) {
                return;
            }
            auto& pending = it->second.RawBuffers;
            if (status != NKikimrProto::OK && pending) {
                pending.Reset(GetCacheAccounting());
            }
            auto result = MakeHolder<TEvCollectionData>(
                status, std::move(candidate), loadId, std::move(error), std::move(pending));
            Jobs_.erase(it);
            Send(Owner_, result.Release());
        }

        const TActorId Owner_;
        THashMap<ui64, TMetadataLoadJob> Jobs_;
    };

} // anonymous namespace

TEvCollectionData::~TEvCollectionData() {
    if (RawBuffers) {
        RawBuffers.Reset(GetCacheAccounting());
    }
}

NActors::IActor* CreateCacheMetadataLoadActor(const TActorId& owner) {
    return new TCacheMetadataLoadActor(owner);
}

} // namespace NKikimr::NSharedCache
