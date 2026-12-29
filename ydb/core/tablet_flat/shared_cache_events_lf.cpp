#include "cache/cache.h"
#include "flat_page_blobs.h"
#include "shared_cache_events_lf.h"

#include <ydb/library/actors/core/actorsystem.h>

namespace NKikimr::NSharedCache {

void TEvSaveCompactedPages::EnsureCollection(TCache& cache) {
    if (!Collection_) {
        auto cacheOp = cache.BeginOperation();
        const auto status = cacheOp.AdmitCollection(PageCollection, Collection_);
        Y_ENSURE(
            status != ECacheResultStatus::NoResource,
            "NoResource admitting written collection "
                << PageCollection->Label()
                << ", handle capacity " << cache.TargetHandleCount());
        CacheItem = Collection_.CacheItem();
    }
}

TCachePageRef TEvSaveCompactedPages::AddPage(
    TCacheOperationView<TProdTraits>& cacheOp,
    NPageCollection::TPageData&& page,
    bool sticky)
{
    Pages.push_back(page.Location);
    return cacheOp.AdmitPage(CacheItem, page.Location, std::move(page.Data), sticky);
}

void TEvSaveCompactedPages::AddWrittenBatch(
    TCache::TOpBatch& batch,
    TArrayRef<NPageCollection::TPageData> pages,
    bool sticky,
    TCacheCollectionRef* pseudo)
{
    if (pages.empty()) {
        return;
    }
    Y_DEBUG_ABORT_UNLESS(Collection_);
    for (auto& pageData : pages) {
        batch.ProcessPage([&](auto& cacheOp) {
            if (pseudo && pageData.Location.Type == NTable::NPage::EPage::Globs) {
                using TExtBlobs = NTable::NPage::TExtBlobs;
                Y_ENSURE(!*pseudo);
                auto blobs = MakeIntrusiveConst<TExtBlobs>(
                    std::move(pageData.Data), TExtBlobs::CollectionLabel(PageCollection->Label()));
                const auto status = cacheOp.AdmitCollection(std::move(blobs), *pseudo);
                Y_ENSURE(status != ECacheResultStatus::NoResource);
                return;
            }
            auto page = AddWrittenPage(cacheOp, std::move(pageData), sticky);
            // Release this producer's owner under the same guard, including Sticky/Cold cleanup
            TOperationItemRef<TProdTraits> owner(cacheOp.SpaceOperation(), page.TakeItemRef());
        });
    }
}

TPageRequestCompletion::TPageRequestCompletion(TPageRequestCompletionParams&& params) noexcept
    : ActorSystem_(params.ActorSystem)
    , ReplyTo_(params.ReplyTo)
    , EventCookie_(params.EventCookie)
    , ExecutorGeneration_(params.ExecutorGeneration)
    , RequestId_(params.RequestId)
    , PageCollection_(
          params.Collection ? params.Collection->PageCollection()
                            : std::move(params.PageCollection))
    , CollectionItem_(params.Collection ? params.Collection.CacheItem() : TCollectionCacheItem{})
    , OwnedLocations_(std::move(params.Pages))
    , Locations_(
          params.PreparedLocations.empty() ? MakeConstArrayRef(OwnedLocations_)
                                           : params.PreparedLocations)
    , Slots_(Locations_.empty() ? nullptr : new TPageRequestSlot[Locations_.size()])
    , WaitPad_(std::move(params.WaitPad))
    , Cookie_(params.Cookie)
    , Notify_(params.Notify)
    , CoreRoute_(params.CoreRoute)
    , CompletionId_(params.CompletionId)
    , Control_(params.Status)
    , RemainingPages_(static_cast<ui32>(Locations_.size()))
{
    Y_DEBUG_ABORT_UNLESS(Locations_.size() <= Max<ui32>());
    Y_DEBUG_ABORT_UNLESS(ActorSystem_ && ReplyTo_ && PageCollection_);
    for (ui32 index = 0; index < Locations_.size(); ++index) {
        Slots_[index].Owner = this;
        Slots_[index].Ready.store(
            params.Status == NKikimrProto::OK ? 0 : ClosedPageSlot, std::memory_order_relaxed);
    }
    if (RemainingPages_.load(std::memory_order_relaxed) == 0 || params.Status != NKikimrProto::OK) {
        Apply(Update(EAction::Finish, EReplyMode::Now));
    }
}

TPageRequestCompletion::~TPageRequestCompletion() {
    // The exclusive OK reply already transferred every page to the result
    const ui64 control = Control_.load(std::memory_order_relaxed);
    if (!(control & ReplyClaimedMask) || Status(control) != NKikimrProto::OK) {
        ReleasePages();
    }
}

bool TPageRequestCompletion::BindCollection(TCacheCollectionConstRef collection) noexcept {
    Y_DEBUG_ABORT_UNLESS(collection);
    if (CollectionItem_) {
        return CollectionItem_ == collection.CacheItem();
    }
    const auto& canonical = collection->PageCollection();
    if (canonical->Label() != PageCollection_->Label()) {
        return false;
    }
    auto descriptor = canonical;
    CollectionItem_ = collection.CacheItem();
    // The old input is released after both canonical fields have been initialized
    PageCollection_.Swap(descriptor);
    return true;
}

void TPageRequestCompletion::Fail() noexcept {
    Apply(Update(EAction::Fail, EReplyMode::Now));
}

void TPageRequestCompletion::Complete(
    ui32 index,
    TCachePageRef page,
    EPageFetchCompletion completion,
    ui32* published) noexcept
{
    Y_DEBUG_ABORT_UNLESS(index < Locations_.size());
    Y_DEBUG_ABORT_UNLESS(completion != EPageFetchCompletion::Pending);
    if (completion == EPageFetchCompletion::Retry && Notify_ && CompletionId_ && IsActive()) {
        // Keep this slot outstanding while the cache actor replaces the abandoned fetch.
        ActorSystem_->Send(Notify_, new TEvRetryPage(this, index), 0, 0);
        return;
    }
    TAction action;
    if (completion != EPageFetchCompletion::Ready || !IsActive() || !PublishPage(index, page)) {
        action = Update(EAction::Fail, EReplyMode::Now);
    } else if (published) {
        ++*published;
        return;
    }
    // A rejected local owner survives countdown and sending, including destructor reentry
    Apply(FinishPage(action));
}

void TPageRequestCompletion::Cancel(EReplyMode replyMode) noexcept {
    Apply(Update(EAction::Cancel, replyMode));
}

void TPageRequestCompletion::PostponeForResources() noexcept {
    Apply(Update(EAction::Postpone, EReplyMode::Now));
}

bool TPageRequestCompletion::PublishPage(ui32 index, TCachePageRef& page) noexcept {
    Y_DEBUG_ABORT_UNLESS(page);
    // Disarm before publication: a closer may take and destroy this owner as soon as CAS succeeds
    const TCacheItem item = page.TakeItemRef();
    ui64 expected = 0;
    if (!Slots_[index].Ready.compare_exchange_strong(
            expected, item.Raw(), std::memory_order_release, std::memory_order_relaxed))
    {
        page = TCachePageRef::AdoptItemRef(item);
        return false;
    }
    if (WaitPad_) {
        WaitPad_->HasPinnedPages.store(true, std::memory_order_release);
    }
    return true;
}

TPageRequestCompletion::TAction TPageRequestCompletion::Update(
    EAction action,
    EReplyMode replyMode) noexcept
{
    ui64 expected = Control_.load(std::memory_order_acquire);
    for (;;) {
        if (expected & ReplyClaimedMask) {
            return {};
        }
        ui64 desired = expected;
        const bool active = Status(expected) == NKikimrProto::OK;
        // A late page failure and an explicit failure both preserve the first stop reason
        if (action == EAction::Fail && !active) {
            return {};
        }
        if (active) {
            switch (action) {
                case EAction::Fail:
                    desired = (expected & ~StatusMask) | NKikimrProto::ERROR;
                    break;
                case EAction::Cancel:
                    desired = (expected & ~StatusMask) | NKikimrProto::RACE;
                    break;
                case EAction::Postpone:
                    desired = (expected & ~StatusMask) | NKikimrProto::RACE | ResourcePressureMask;
                    break;
                case EAction::Finish:
                    break;
            }
        }

        TAction result;
        // Only the first stop closes slots; a claimed reply cannot change its outcome
        result.ReleasePages = active && Status(desired) != NKikimrProto::OK;
        if (replyMode == EReplyMode::Now) {
            desired |= ReplyClaimedMask;
            result.Reply = desired;
        }
        if (desired == expected
            || Control_.compare_exchange_weak(
                expected, desired, std::memory_order_acq_rel, std::memory_order_acquire))
        {
            return result;
        }
    }
}

TPageRequestCompletion::TAction TPageRequestCompletion::FinishPage(
    TAction action,
    ui32 count) noexcept
{
    Y_ABORT_UNLESS(count > 0);
    const ui32 remaining = RemainingPages_.fetch_sub(count, std::memory_order_acq_rel);
    Y_ABORT_UNLESS(remaining >= count);
    if (remaining == count) {
        const TAction last = Update(EAction::Finish, EReplyMode::Now);
        if (last.Reply) {
            Y_DEBUG_ABORT_UNLESS(!action.Reply);
            action.Reply = last.Reply;
        }
        action.ReleasePages |= last.ReleasePages;
    }
    return action;
}

void TPageRequestCompletion::Apply(TAction action) noexcept {
    if (action.Reply) {
        SendResult(TakeResult(action.Reply));
    }
    if (action.ReleasePages) {
        ReleasePages();
    }
}

void TPageRequestCompletion::ReleasePages() noexcept {
    for (ui32 index = 0; index < Locations_.size(); ++index) {
        const TCacheItem item = TCacheItem::FromRaw(
            Slots_[index].Ready.exchange(ClosedPageSlot, std::memory_order_acq_rel));
        if (!item.IsNull()) {
            // No other callback helps this closer, even if reference release reenters Complete
            auto page = TCachePageRef::AdoptItemRef(item);
        }
    }
}

void TPageRequestCompletion::NotifyResourcesReady() noexcept {
    auto* result = new TEvResult(
        PageCollection(), NKikimrProto::OK, Cookie_,
        TEvResult::TOptions{
            .ResourcesReady = true,
            .WaitPad = WaitPad_,
            .ExecutorGeneration = ExecutorGeneration_,
            .RequestId = RequestId_,
            .CoreRoute = CoreRoute_,
        });
    ActorSystem_->Send(ReplyTo_, result, 0, EventCookie_);
}

void TPageRequestCompletion::NotifyWorkingSetTooLarge() noexcept {
    auto* result = new TEvResult(
        PageCollection(), NKikimrProto::ERROR, Cookie_,
        TEvResult::TOptions{
            .WorkingSetTooLarge = true,
            .WaitPad = WaitPad_,
            .ExecutorGeneration = ExecutorGeneration_,
            .RequestId = RequestId_,
            .CoreRoute = CoreRoute_,
        });
    ActorSystem_->Send(ReplyTo_, result, 0, EventCookie_);
}

TEvResult::~TEvResult() {
    // Drop the suffix immediately even when the completion outlives this event
    while (Prepared_ && Consumed_ < PageCount()) {
        TakeNextPage();
    }
}

TEvResult::TLoaded TEvResult::TakeNextPage() noexcept {
    Y_ABORT_UNLESS(Consumed_ < PageCount());
    const size_t index = Consumed_++;
    return Prepared_ ? Prepared_->AdoptSlot(static_cast<ui32>(index)) : std::move(Pages[index]);
}

TEvResult::TLoaded TPageRequestCompletion::AdoptSlot(ui32 index) noexcept {
    const auto& location = Locations_[index];
    const auto item = TCacheItem::FromRaw(Slots_[index].Ready.load(std::memory_order_relaxed));
    Y_DEBUG_ABORT_UNLESS(!item.IsNull());
    return { location.Offset, location.Size, TCachePageRef::AdoptItemRef(item) };
}

THolder<TEvResult> TPageRequestCompletion::TakeResult(ui64 reply) noexcept {
    const TEvResult::EStatus status = Status(reply);
    auto result = MakeHolder<TEvResult>(
        PageCollection(), status, Cookie_,
        TEvResult::TOptions{
            .ResourcePressure = (reply & ResourcePressureMask) != 0,
            .WaitPad = WaitPad_,
            .ExecutorGeneration = ExecutorGeneration_,
            .RequestId = RequestId_,
            .CoreRoute = CoreRoute_,
        });
    if (status == NKikimrProto::OK) {
        // The final acq_rel countdown observes every publication. The exclusive OK claim
        // transfers ownership to the result. Consumed slots contain only inert bits
        if (CoreRoute_ && WaitPad_ && OwnedLocations_.empty() && !Locations_.empty()) {
            result->Prepared_ = this;
        } else {
            result->Pages.reserve(Locations_.size());
            for (ui32 index = 0; index < Locations_.size(); ++index) {
                result->Pages.push_back(AdoptSlot(index));
            }
        }
    }
    return result;
}

void TPageRequestCompletion::SendResult(THolder<TEvResult> result) noexcept {
    if (!result) {
        return;
    }
    if (Notify_) {
        const auto* local = TProdTraits::GetLocalNotifications(ActorSystem_, Notify_);
        if (local && local->Answered && CompletionId_ && result->Status == NKikimrProto::OK) {
            auto& answer = local->Answered->emplace_back();
            answer.CompletionId = CompletionId_;
            if (ReplyTo_ == Notify_) {
                // Only preload and B-tree walk requests reply to the cache actor itself
                answer.EventCookie = EventCookie_;
                answer.InternalResult = std::move(result);
                return;
            }
        } else {
            ActorSystem_->Send(
                Notify_, new TEvRequestAnswered(result->Status, CompletionId_), 0, 0);
        }
    }
    ActorSystem_->Send(ReplyTo_, result.Release(), 0, EventCookie_);
}

void TPageRequestSlot::Ref() const noexcept {
    Owner->Ref();
}

void TPageRequestSlot::UnRef() const noexcept {
    Owner->UnRef();
}

bool TPageRequestSlot::IsActive() const noexcept {
    return Owner->IsActive();
}

void TPageRequestSlot::Visit(TFunctionRef<void(const TPageFetchWaiter&)> visitor) const noexcept {
    TRequestPageWaiter view(Owner, static_cast<ui32>(this - Owner->Slots_.Get()));
    visitor(view);
}

void TRequestPageWaiter::CompleteRequestPage(
    TPageRequestCompletion& request,
    ui32 index,
    TSpaceOperation* spaceOp,
    TPageCacheItem page,
    EPageFetchCompletion completion,
    TPagePublication* publication) noexcept
{
    TCachePageRef result;
    if (completion == EPageFetchCompletion::Ready) {
        if (publication) {
            if (!publication->Op.AcquirePage(page, result)) {
                completion = EPageFetchCompletion::Failed;
            }
        } else if (TCache* cache = TCache::TryGet(); cache && spaceOp) {
            auto cacheOp = cache->BindOperation(*spaceOp);
            if (!cacheOp.AcquirePage(page, result)) {
                completion = EPageFetchCompletion::Failed;
            }
        } else {
            completion = EPageFetchCompletion::Failed;
        }
    }
    request.Complete(
        index, std::move(result), completion, publication ? publication->Published : nullptr);
}

void TPageRequestSlot::Complete(
    TSpaceOperation* spaceOp,
    TPageCacheItem page,
    EPageFetchCompletion completion,
    TPagePublication* publication) const noexcept
{
    TRequestPageWaiter::CompleteRequestPage(
        *Owner, static_cast<ui32>(this - Owner->Slots_.Get()), spaceOp, page, completion,
        publication);
}

void TPageRequestSlot::CompleteReady(TCachePageRef page, ui32* published) const noexcept {
    Owner->Complete(
        static_cast<ui32>(this - Owner->Slots_.Get()), std::move(page), EPageFetchCompletion::Ready,
        published);
}

void TPageRequestSlot::FinishPublished(ui32 count) const noexcept {
    if (count) {
        Owner->Apply(Owner->FinishPage({}, count));
    }
}

void TRequestPageWaiter::Complete(
    TSpaceOperation* spaceOp,
    TPageCacheItem page,
    EPageFetchCompletion completion) noexcept
{
    CompleteRequestPage(*Completion_, Index_, spaceOp, page, completion);
    Completion_.Drop();
}

} // namespace NKikimr::NSharedCache
