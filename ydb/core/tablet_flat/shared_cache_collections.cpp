#include "shared_cache_collections.h"
#include "flat_sausage_packet.h"

#include <ydb/library/actors/core/actor.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <utility>

namespace NKikimr::NSharedCache {
namespace {

void Send(const TActorId& owner, const TActorId& recipient, IEventBase* event, ui64 cookie = 0) {
    NActors::TActivationContext::Send(
        new NActors::IEventHandle(recipient, owner, event, 0, cookie));
}

ECollectionLoadKind CollectionKind(const NPageCollection::IPageCollection& collection) {
    return dynamic_cast<const NPageCollection::TOuterPageCollection*>(&collection)
        ? ECollectionLoadKind::Outer
        : ECollectionLoadKind::Regular;
}

} // anonymous namespace

bool TCollectionLoadWorkingSet::AddCollection(const TLogoBlobID& id) {
    if (!id || !Collections_.insert(id).second) {
        return false;
    }
    CollectionCount_.store(Collections_.size(), std::memory_order_release);
    return true;
}

bool TCacheMetadataRequest::Resolve(ECollectionLoadKind kind) noexcept {
    if (kind != ECollectionLoadKind::Regular && kind != ECollectionLoadKind::Outer) {
        return false;
    }
    auto expected = ECollectionLoadKind::Unknown;
    return Kind_.compare_exchange_strong(
               expected, kind, std::memory_order_acq_rel, std::memory_order_acquire)
        || expected == kind;
}

bool TCacheMetadataRequest::TryComplete() noexcept {
    return !Cancelled_.load(std::memory_order_acquire)
        && !Completed_.exchange(true, std::memory_order_acq_rel);
}

TCacheMetadataFetches::TCacheMetadataFetches(
    TCache& cache,
    const TActorId& owner,
    TCollectionLoadLimits limits)
    : Cache_(cache)
    , Owner_(owner)
    , Limits_(limits)
{
    Y_ENSURE(Limits_.Count >= 2 && Limits_.Bytes > 0, "Invalid collection-load work limits");
}

TCacheMetadataFetches::~TCacheMetadataFetches() {
    if (!Loads_.empty()) {
        Cache_.SetCollectionReadyHints(false);
    }
    for (auto& [_, job] : Jobs_) {
        job.RawBuffers.Reset(Cache_.Accounting());
    }
}

void TCacheMetadataFetches::Request(
    const TActorId& sender,
    ui64 cookie,
    const TEvCollectionRequest& message)
{
    Y_ENSURE(message.Request);
    auto& request = *message.Request;
    if (!request.IsActive() || std::exchange(request.Joined_, true)) {
        return;
    }
    TWaiter waiter{ message.Request, sender, cookie };
    const auto& descriptor = request.Descriptor;
    if (!descriptor
        || !descriptor.Lead
        || !descriptor.Lead.BlobSize()
        || descriptor.Bytes < descriptor.Lead.BlobSize()
        || descriptor.Bytes > Max<ui32>()
        || descriptor.Group == NPageCollection::TLargeGlobId::InvalidGroup
        || request.Id.DataGroup == NPageCollection::TLargeGlobId::InvalidGroup)
    {
        Reply(waiter, NKikimrProto::ERROR, {}, "Invalid collection metadata descriptor");
        return;
    }
    auto [it, inserted] = Loads_.try_emplace(request.Descriptor.Lead);
    auto& load = it->second;
    if (inserted) {
        if (Loads_.size() == 1) {
            // RetryResourceWaits arms the cache after Request and before Pump probes the table
            Cache_.SetCollectionReadyHints(true);
        }
        load.Id = NextLoadId_++;
        load.CollectionId = request.Id;
        load.Priority = message.Priority;
    } else if (!(load.CollectionId == request.Id)) {
        Reply(waiter, NKikimrProto::ERROR, {}, "Conflicting collection metadata descriptor");
        return;
    }
    load.Waiters.push_back(std::move(waiter));
    Queue(load);
}

void TCacheMetadataFetches::Update(const TCacheMetadataRequest& request) {
    if (const auto* id = RetainedRequests_.FindPtr(&request)) {
        if (auto* load = Retained_.FindPtr(*id)) {
            Queue(*load);
        }
        return;
    }
    auto* load = Loads_.FindPtr(request.Descriptor.Lead);
    if (!load) {
        return;
    }
    for (const auto& waiter : load->Waiters) {
        if (waiter.Request.Get() == &request) {
            Queue(*load);
            return;
        }
    }
}

void TCacheMetadataFetches::CancelRequests(const TActorId& owner, const TLogoBlobID& collectionId) {
    const auto cancel = [&](auto& loads) {
        for (auto& [_, load] : loads) {
            if (collectionId && load.CollectionId.Label() != collectionId) {
                continue;
            }
            bool matched = false;
            for (auto& waiter : load.Waiters) {
                if (waiter.Sender == owner) {
                    Reply(
                        waiter, NKikimrProto::RACE, {},
                        "Collection metadata request cancelled by owner");
                    matched = true;
                }
            }
            if (matched) {
                Queue(load);
            }
        }
    };
    cancel(Loads_);
    cancel(Retained_);
}

void TCacheMetadataFetches::Ready(const TLogoBlobID& id) {
    Queue(id);
}

void TCacheMetadataFetches::Queue(TLoad& load) {
    if (!std::exchange(load.Queued, true)) {
        Runnable_.push_back({ load.CollectionId.Label(), load.Id });
    }
}

void TCacheMetadataFetches::Queue(const TLogoBlobID& id) {
    if (auto* load = Loads_.FindPtr(id)) {
        Queue(*load);
    }
}

void TCacheMetadataFetches::WakeWorkWaits() {
    auto waiting = std::exchange(WorkWaits_, {});
    for (bool known : { true, false }) {
        for (const auto& id : waiting) {
            if (auto* load = Loads_.FindPtr(id);
                load && (load->Kind != ECollectionLoadKind::Unknown) == known)
            {
                Queue(*load);
            }
        }
    }
}

void TCacheMetadataFetches::WakeParserWaits() {
    auto waiting = std::exchange(ParserWaits_, {});
    for (const auto& id : waiting) {
        Queue(id);
    }
}

void TCacheMetadataFetches::Pump() {
    auto waiting = std::exchange(ResourceWaits_, {});
    for (const auto& id : waiting) {
        Queue(id);
    }
    while (!Runnable_.empty()) {
        const auto next = Runnable_.front();
        Runnable_.pop_front();
        auto* load = Loads_.FindPtr(next.Key);
        if (!load || load->Id != next.LoadId) {
            load = Retained_.FindPtr(next.LoadId);
        }
        if (load) {
            load->Queued = false;
            Advance(*load);
        }
    }
}

bool TCacheMetadataFetches::CheckWaiters(TLoad& load) {
    EraseIf(load.Waiters, [&](TWaiter& waiter) {
        if (!waiter.Request->IsActive()) {
            Forget(load, waiter);
            return true;
        }
        const auto kind = waiter.Request->Kind();
        if (kind == ECollectionLoadKind::Unknown) {
            return false;
        }
        if (load.Kind == ECollectionLoadKind::Unknown) {
            load.Kind = kind;
        } else if (kind != load.Kind) {
            Reply(
                waiter, NKikimrProto::ERROR, {}, "Conflicting collection metadata representation");
            Forget(load, waiter);
            return true;
        }
        return false;
    });
    if (load.Waiters.empty()) {
        Erase(load);
        return false;
    }
    return true;
}

bool TCacheMetadataFetches::RejectOversizedWaiters(TLoad& load) {
    const ui64 capacity = Cache_.TargetHandleCount() - 2;
    for (auto& waiter : load.Waiters) {
        const auto& workingSet = waiter.Request->WorkingSet;
        const ui64 required = workingSet ? workingSet->CollectionCount() : 0;
        if (required > capacity && capacity == Cache_.TargetHandleCount() - 2) {
            Reply(
                waiter, NKikimrProto::ERROR, {},
                TStringBuilder()
                    << "Collection metadata working set needs " << required
                    << " handles, but cache capacity is " << capacity);
        }
    }
    return CheckWaiters(load);
}

void TCacheMetadataFetches::Advance(TLoad& load) {
    if (load.Retained) {
        if (CheckWaiters(load)) {
            Deliver(load);
        }
        return;
    }
    EraseIf(load.Waiters, [](const TWaiter& waiter) {
        return !waiter.Request->IsActive();
    });
    if (load.Waiters.empty()) {
        Erase(load);
        return;
    }
    if (!load.Canonical) {
        switch (Cache_.FindCollection(load.CollectionId.Label(), load.Canonical)) {
            case ECacheCollectionLookupStatus::Pending:
                ResourceWaits_.insert(load.CollectionId.Label());
                return;
            case ECacheCollectionLookupStatus::Miss:
                break;
            case ECacheCollectionLookupStatus::Hit:
                break;
        }
    }
    if (load.Canonical) {
        const auto& collection = *load.Canonical->PageCollection();
        const auto* packet = dynamic_cast<const NPageCollection::TPageCollection*>(&collection);
        if (!packet || !(packet->GetId() == load.CollectionId)) {
            Fail(
                load, NKikimrProto::ERROR,
                "Canonical collection metadata descriptor does not match");
            return;
        }
        load.Kind = CollectionKind(collection);
        // Keep the owner before revoking work or closing any request
        StopJob(load);
        if (CheckWaiters(load)) {
            Deliver(load);
        }
        return;
    }
    if (!CheckWaiters(load)) {
        return;
    }
    if (!load.Working && !StartJob(load)) {
        return;
    }
    auto& job = Jobs_.at(load.Id);
    if (!job.Terminal) {
        GrantParser(load, job);
        return;
    }

    TCollectionCacheItem inserted;
    TCacheCollectionRef canonical;
    const TCollectionLocation location{
        .Id = load.CollectionId.Label(),
        .BackingSize =
            job.Candidate->PageCollection()->BackingSize(),
    };
    switch (Cache_.FindOrInsert(location, inserted, canonical)) {
        case ECacheResultStatus::Inserted: {
            // The holder was allocated before inserting the short-lived publisher
            Y_ENSURE(Cache_.MakeReady(inserted, std::move(job.Candidate), load.Canonical));
            load.Working = false;
            ReleaseJob(load.Id);
            Queue(load);
            return;
        }
        case ECacheResultStatus::Hit:
            load.Canonical = std::move(canonical);
            Queue(load);
            return;
        case ECacheResultStatus::Pending:
            // Reclassify failed attachment versus an active publisher without parking blindly
            Queue(load);
            return;
        case ECacheResultStatus::NoResource:
            if (!RejectOversizedWaiters(load)) {
                return;
            }
            ResourceWaits_.insert(load.CollectionId.Label());
            return;
        case ECacheResultStatus::Miss:
            Y_UNREACHABLE();
    }
}

void TCacheMetadataFetches::Reply(
    TWaiter& waiter,
    NKikimrProto::EReplyStatus status,
    TCacheCollectionRef ref,
    const TString& error)
{
    if (waiter.Request->TryComplete()) {
        Send(
            Owner_, waiter.Sender,
            new TEvCollectionResult(waiter.Request, status, std::move(ref), error), waiter.Cookie);
    }
}

void TCacheMetadataFetches::Deliver(TLoad& load) {
    TVector<TWaiter> unresolved;
    for (size_t index = 0; index < load.Waiters.size(); ++index) {
        auto& waiter = load.Waiters[index];
        const auto kind = waiter.Request->Kind();
        if (kind == ECollectionLoadKind::Unknown) {
            unresolved.push_back(std::move(waiter));
            continue;
        }
        Forget(load, waiter);
        if (kind != load.Kind) {
            Reply(
                waiter, NKikimrProto::ERROR, {}, "Conflicting collection metadata representation");
        } else {
            auto ref = index + 1 == load.Waiters.size() && unresolved.empty()
                ? std::move(load.Canonical)
                : load.Canonical.Acquire();
            Reply(waiter, NKikimrProto::OK, std::move(ref), {});
        }
    }
    load.Waiters = std::move(unresolved);
    EraseIf(load.Waiters, [&](const TWaiter& waiter) {
        if (waiter.Request->IsActive()) {
            return false;
        }
        Forget(load, waiter);
        return true;
    });
    if (load.Waiters.empty()) {
        Erase(load);
    } else if (!load.Retained) {
        Retain(load);
    }
}

void TCacheMetadataFetches::Retain(TLoad& load) {
    Y_DEBUG_ABORT_UNLESS(load.Canonical && !load.Working);
    const auto key = load.CollectionId.Label();
    const ui64 id = load.Id;
    auto [it, inserted] = Retained_.emplace(id, std::move(load));
    Y_DEBUG_ABORT_UNLESS(inserted);
    auto& retained = it->second;
    retained.Retained = true;
    for (const auto& waiter : retained.Waiters) {
        RetainedRequests_.emplace(waiter.Request.Get(), id);
    }
    ResourceWaits_.erase(key);
    WorkWaits_.erase(key);
    ParserWaits_.erase(key);
    Loads_.erase(key);
    if (Loads_.empty()) {
        Cache_.SetCollectionReadyHints(false);
    }
}

void TCacheMetadataFetches::Forget(const TLoad& load, const TWaiter& waiter) {
    if (load.Retained) {
        auto it = RetainedRequests_.find(waiter.Request.Get());
        if (it != RetainedRequests_.end() && it->second == load.Id) {
            RetainedRequests_.erase(it);
        }
    }
}

void TCacheMetadataFetches::Fail(
    TLoad& load,
    NKikimrProto::EReplyStatus status,
    const TString& error)
{
    for (auto& waiter : load.Waiters) {
        Reply(waiter, status, {}, error);
    }
    Erase(load);
}

void TCacheMetadataFetches::Erase(TLoad& load) {
    const auto id = load.CollectionId.Label();
    StopJob(load);
    if (load.Retained) {
        for (const auto& waiter : load.Waiters) {
            Forget(load, waiter);
        }
        Retained_.erase(load.Id);
        return;
    }
    const auto it = Loads_.find(id);
    Y_DEBUG_ABORT_UNLESS(it != Loads_.end() && it->second.Id == load.Id);
    ResourceWaits_.erase(id);
    WorkWaits_.erase(id);
    ParserWaits_.erase(id);
    Loads_.erase(it);
    if (Loads_.empty()) {
        Cache_.SetCollectionReadyHints(false);
    }
}

bool TCacheMetadataFetches::StartJob(TLoad& load) {
    const ui64 bytes = load.CollectionId.LargeGlobId.Bytes;
    const bool known = load.Kind != ECollectionLoadKind::Unknown;
    const bool fitsBytes = bytes <= Limits_.Bytes && ChargedBytes_ <= Limits_.Bytes - bytes;
    const bool fitsUnknown =
        bytes <= Limits_.Bytes / 2 && UnknownBytes_ <= Limits_.Bytes / 2 - bytes;
    if (Jobs_.size() >= Limits_.Count
        || (!known && (Jobs_.size() >= Limits_.Count - 1 || !fitsUnknown || !fitsBytes))
        || (known && !fitsBytes && KnownJobs_))
    {
        WorkWaits_.insert(load.CollectionId.Label());
        return false;
    }
    // Unresolved tails cannot consume the known/root slot or its single oversized-job allowance
    if (!Loader_) {
        Loader_ =
            NActors::TActivationContext::Register(CreateCacheMetadataLoadActor(Owner_), Owner_);
    }
    Y_ENSURE(
        Jobs_
            .emplace(
                load.Id, TJob{ .Key = load.CollectionId.Label(), .Bytes = bytes, .Known = known })
            .second);
    load.Working = true;
    ChargedBytes_ += bytes;
    if (known) {
        ++KnownJobs_;
    } else {
        UnknownBytes_ += bytes;
    }
    WorkWaits_.erase(load.CollectionId.Label());
    Send(Owner_, Loader_, new TEvCollectionLoad(load.Id, load.CollectionId, load.Priority));
    return true;
}

void TCacheMetadataFetches::GrantParser(TLoad& load, TJob& job) {
    if (!job.Raw || job.Parsing || load.Kind == ECollectionLoadKind::Unknown) {
        return;
    }
    if (Parsers_) {
        ParserWaits_.insert(load.CollectionId.Label());
        return;
    }
    job.Parsing = true;
    ++Parsers_;
    ParserWaits_.erase(load.CollectionId.Label());
    Send(Owner_, Loader_, new TEvCollectionParse(load.Id, load.Kind));
}

TCacheMetadataFetches::TJob* TCacheMetadataFetches::Job(const TActorId& worker, ui64 loadId) {
    return worker == Loader_ ? Jobs_.FindPtr(loadId) : nullptr;
}

TCacheMetadataFetches::TLoad* TCacheMetadataFetches::Current(ui64 loadId, const TJob& job) {
    auto* load = Loads_.FindPtr(job.Key);
    return load && load->Id == loadId && load->Working && !job.Revoked ? load : nullptr;
}

void TCacheMetadataFetches::RawReady(const TActorId& sender, const TEvCollectionRawReady& result) {
    auto* job = Job(sender, result.LoadId);
    if (!job || job->Terminal) {
        return;
    }
    if (auto* load = Current(result.LoadId, *job)) {
        Y_ENSURE(result.Bytes == job->Bytes);
        job->Raw = true;
        Queue(*load);
    }
}

void TCacheMetadataFetches::Data(const TActorId& sender, TEvCollectionData& result) {
    auto* job = Job(sender, result.LoadId);
    if (!job || job->Terminal) {
        return;
    }
    job->Terminal = true;
    FinishParsing(*job);
    if (auto* load = Current(result.LoadId, *job)) {
        if (result.Status != NKikimrProto::OK) {
            // Existing metadata readers treat storage failures as terminal for this load
            Fail(*load, result.Status, result.Error);
            return;
        }
        // Allocate before starting publication
        job->Candidate =
            Cache_.PrepareCollection(std::move(result.PageCollection), ECacheMode::Regular);
        job->RawBuffers = std::move(result.RawBuffers);
        Queue(*load);
    } else {
        result.RawBuffers.Reset(Cache_.Accounting());
        result.PageCollection.Reset();
        ReleaseJob(result.LoadId);
    }
}

void TCacheMetadataFetches::FinishParsing(TJob& job) {
    if (std::exchange(job.Parsing, false)) {
        Y_DEBUG_ABORT_UNLESS(Parsers_ == 1);
        --Parsers_;
        WakeParserWaits();
    }
}

void TCacheMetadataFetches::ReleaseJob(ui64 loadId) {
    auto it = Jobs_.find(loadId);
    Y_DEBUG_ABORT_UNLESS(it != Jobs_.end() && it->second.Terminal);
    auto& job = it->second;
    FinishParsing(job);
    ChargedBytes_ -= job.Bytes;
    if (job.Known) {
        --KnownJobs_;
    } else {
        UnknownBytes_ -= job.Bytes;
    }
    job.RawBuffers.Reset(Cache_.Accounting());
    Jobs_.erase(it);
    WakeWorkWaits();
}

void TCacheMetadataFetches::StopJob(TLoad& load) {
    if (!std::exchange(load.Working, false)) {
        return;
    }
    auto& job = Jobs_.at(load.Id);
    if (job.Terminal) {
        ReleaseJob(load.Id);
    } else {
        job.Revoked = true;
        Send(Owner_, Loader_, new TEvCollectionCancel(load.Id));
    }
}

void TCacheMetadataFetches::Stop() {
    while (!Loads_.empty()) {
        Fail(Loads_.begin()->second, NKikimrProto::RACE, "Shared cache stopped");
    }
    while (!Retained_.empty()) {
        Fail(Retained_.begin()->second, NKikimrProto::RACE, "Shared cache stopped");
    }
    if (const auto loader = std::exchange(Loader_, {})) {
        Send(Owner_, loader, new NActors::TEvents::TEvPoison);
    }
}

} // namespace NKikimr::NSharedCache
