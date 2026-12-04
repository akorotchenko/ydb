#include "cache/cache_collection.h"
#include "flat_page_btree_index.h"
#include "shared_cache_btree_walk.h"
#include "shared_cache_pages.h"
#include "shared_sausagecache_state.h"

#include <util/generic/algorithm.h>

#include <type_traits>
#include <utility>

namespace NKikimr::NSharedCache {

namespace {
    constexpr ui64 MaxWalkBatchBytes = NTabletFlatExecutor::NBlockIO::BlockSize;

    const TLogoBlobID& WalkCollectionId(const NLegacy::TCollection& collection) {
        return collection.Id;
    }

    const TLogoBlobID& WalkCollectionId(const TCollection& collection) {
        return collection.Id();
    }

    bool HasWalkPageCollection(const NLegacy::TCollection& collection) {
        return bool(collection.PageCollection);
    }

    bool HasWalkPageCollection(const TCollection& collection) {
        return bool(collection.PageCollection());
    }

}

void TWalkCollectionState::UpdateWalkIndex(
    const TLogoBlobID& collectionId, THashMap<TLogoBlobID, TVector<TLogoBlobID>>& walksByIndex)
{
    TLogoBlobID indexCollectionId;
    HasIndexOnlySeed = false;
    // Check every owner; production owners have at most two seeds (current and historic).
    for (const auto& [_, seeds] : SeedsByOwner) {
        for (const auto& seed : seeds) {
            Y_ENSURE(seed.DataCollectionId == collectionId);
            HasIndexOnlySeed |= !seed.QueueDataPages && !seed.Sticky && !seed.IndexCollectionSticky;
            if (!indexCollectionId) {
                indexCollectionId = seed.IndexCollectionId;
            } else {
                Y_ENSURE(indexCollectionId == seed.IndexCollectionId);
            }
        }
    }

    if (indexCollectionId == IndexCollectionId) {
        return;
    }

    if (IndexCollectionId) {
        auto* walkCollections = walksByIndex.FindPtr(IndexCollectionId);
        Y_ENSURE(walkCollections);
        auto it = Find(*walkCollections, collectionId);
        Y_ENSURE(it != walkCollections->end());
        walkCollections->erase(it);
        if (walkCollections->empty()) {
            walksByIndex.erase(IndexCollectionId);
        }
    }
    if (indexCollectionId) {
        walksByIndex[indexCollectionId].push_back(collectionId);
    }

    IndexCollectionId = indexCollectionId;
}

bool TWalkCollectionState::StartWalkRun() {
    if (Run || ControllerState != EWalkControllerState::Pending) {
        return false;
    }
    ControllerState = EWalkControllerState::Idle;

    if (!SeedsByOwner) {
        return false;
    }

    TWalkRun run;
    for (const auto& [owner, seeds] : SeedsByOwner) {
        for (const auto& seed : seeds) {
            run.Walks.push_back(TCacheBTreeWalk{
                .Owner = owner,
                .Seed = seed,
            });
        }
    }
    Run.emplace(std::move(run));
    return true;
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::FinishWalkRunIfDrained(TLogoBlobID collectionId) {
    if (FinishDrainedRun(collectionId)) {
        if (auto* current = Host.FindWalkCollection(collectionId)) {
            Host.TryDropExpiredCollection(*current);
        }
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::CancelWalkRun(TCollection& collection) {
    const TLogoBlobID collectionId = WalkCollectionId(collection);
    if (CancelRun(collectionId, [&] {
            Host.CancelQueuedWalkRequestsAndPump(collectionId);
        })) {
        FinishWalkRunIfDrained(collectionId);
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::UpdateSeeds(
    TCollection& collection,
    const TActorId& owner,
    TVector<NPageCollection::TBtreeSeed> seeds,
    bool replayStickyWalk)
{
    const TLogoBlobID collectionId = WalkCollectionId(collection);
    // Attach seeds describe both endpoints and may include the V1 tree for preload selection
    EraseIf(seeds, [&](const auto& seed) {
        return seed.DataCollectionId != collectionId
            || seed.Version != NPageCollection::TBtreeSeed::EVersion::V2;
    });
    auto& state = State(collectionId);
    const auto* current = state.SeedsByOwner.FindPtr(owner);
    // Production seeds are ordered current then historic, with at most two per owner.
    const bool same = current ? *current == seeds : seeds.empty();
    const bool unblock = state.ControllerState == EWalkControllerState::Blocked;
    if (same && !unblock && !replayStickyWalk) {
        return;
    }

    if (seeds) {
        state.SeedsByOwner[owner] = std::move(seeds);
    } else {
        state.SeedsByOwner.erase(owner);
    }
    state.ControllerState = EWalkControllerState::Pending;
    const TLogoBlobID oldIndexId = state.IndexCollectionId;
    UpdateWalkIndex(collectionId);
    const bool recheckOldIndex =
        oldIndexId && oldIndexId != collectionId && oldIndexId != state.IndexCollectionId;
    CancelWalkRun(collection);
    if (recheckOldIndex) {
        if (auto* oldIndex = Host.FindWalkCollection(oldIndexId)) {
            Host.TryDropExpiredCollection(*oldIndex);
        }
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::RestartWalkRun(TCollection& collection) {
    State(WalkCollectionId(collection)).ControllerState = EWalkControllerState::Pending;
    CancelWalkRun(collection);
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::InvalidateWalkRun(TCollection& collection) {
    State(WalkCollectionId(collection)).ControllerState = EWalkControllerState::Blocked;
    CancelWalkRun(collection);
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::FinishFetch(const TLogoBlobID& walkCollectionId) {
    if (!walkCollectionId) {
        return;
    }

    // A run outlives every fetch it starts; the last arriving fetch may finish the run.
    auto* collection = Host.FindWalkCollection(walkCollectionId);
    Y_ENSURE(collection && State(walkCollectionId).Run);
    auto& run = *State(walkCollectionId).Run;
    Y_ENSURE(run.FetchesInFlight > 0);
    --run.FetchesInFlight;

    FinishWalkRunIfDrained(walkCollectionId);
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::FetchStarted(const TLogoBlobID& walkCollectionId) {
    auto* collection = Host.FindWalkCollection(walkCollectionId);
    Y_ENSURE(
        collection
        && State(walkCollectionId).Run
        && State(walkCollectionId).Run->State != EWalkRunState::Cancelled);
    ++State(walkCollectionId).Run->FetchesInFlight;
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::InvalidateRun(const TLogoBlobID& walkCollectionId) {
    auto* collection = Host.FindWalkCollection(walkCollectionId);
    Y_ENSURE(collection);
    InvalidateWalkRun(*collection);
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::InvalidateDataCollection(
    const TLogoBlobID& collectionId)
{
    if (auto* collection = Host.FindWalkCollection(collectionId)) {
        if (HasWalkRun(collectionId)) {
            InvalidateWalkRun(*collection);
        }
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::InvalidateIndexCollection(
    const TLogoBlobID& collectionId)
{
    for (const TLogoBlobID& id : GetWalkCollections(collectionId)) {
        InvalidateDataCollection(id);
    }
}

void TCacheBTreeWalk::PrepareIndexBatch() {
    if (Next >= BatchEnd) {
        ui64 batchBytes = 0;
        BatchEnd = Next;
        while (BatchEnd < CurrentLevel.size()) {
            const ui64 pageSize = CurrentLevel[BatchEnd].Size;
            if (BatchEnd > Next && pageSize > MaxWalkBatchBytes - batchBytes) {
                break;
            }

            batchBytes += pageSize;
            ++BatchEnd;
            if (batchBytes >= MaxWalkBatchBytes) {
                break;
            }
        }
    }
}

TVector<TPageLocation> TCacheBTreeWalk::ReadChildren(const NTable::NPage::TBtreeIndexNode& node, bool childrenAreData) {
    TVector<TPageLocation> children;
    children.reserve(node.GetChildrenCount());
    for (NTable::NPage::TRecIdx pos : xrange(node.GetChildrenCount())) {
        children.push_back(std::get<NTable::NPage::TPageLocation>(node.GetChild(pos, childrenAreData)));
    }
    return children;
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::AdvanceWalk(
    TCacheBTreeWalk& walk,
    const TLogoBlobID& walkCollectionId)
{
    auto* indexCollection = Host.FindWalkCollection(walk.Seed.IndexCollectionId);
    auto* dataCollection = Host.FindWalkCollection(walk.Seed.DataCollectionId);
    if (!indexCollection || !HasWalkPageCollection(*indexCollection) || !dataCollection) {
        // Only an attach creates a walk, so a missing collection means the part is gone.
        walk.Invalid = true;
        walk.Done = true;
        return;
    }

    if (!walk.Started) {
        walk.Started = true;
        walk.CurrentLevel.push_back(walk.Seed.Root);
        HandOverIndexLevel(walk, walk.CurrentLevel, walk.Level);
    }

    walk.AdvanceLevels(
        [&] {
            return AddNodeDataPagesToBatch(walk, *dataCollection);
        },
        [&] {
            return AdvanceIndexPage(walk, *indexCollection, walkCollectionId);
        },
        [&] {
            if (FlushDataPageBatch(walk, *dataCollection) != EBatchResult::Flushed) {
                return false;
            }
            FlushPagesToNotify(walk);
            return true;
        });
}

template <class TCollection>
bool TCacheBTreeWalkController<TCollection>::AdvanceIndexPage(
    TCacheBTreeWalk& walk,
    TCollection& indexCollection,
    const TLogoBlobID& walkCollectionId)
{
    const bool childrenAreData = walk.Level + 1 >= walk.Seed.LevelCount;
    const bool readChildren = !childrenAreData || walk.Seed.QueueDataPages || walk.Seed.Sticky;
    const TArrayRef<const TPageLocation> batch(
        walk.CurrentLevel.data() + walk.Next, walk.BatchEnd - walk.Next);
    TVector<TPageLocation> toRequest;
    const auto status = Host.ReadWalkIndexPage(
        indexCollection, batch, toRequest, readChildren, [&](const NActors::TSharedData& data) {
            NTable::NPage::TBtreeIndexNode node(data, /*v2Format=*/true);
            walk.AcceptChildren(
                node, childrenAreData, [&](TArrayRef<const TPageLocation> children, ui32 level) {
                    HandOverIndexLevel(walk, children, level);
                });
        });
    if (status == EWalkIndexPage::Ready) {
        ++walk.Next;
        return true;
    }

    if (status == EWalkIndexPage::Missing) {
        // Index pages always live in the main group; its mode decides how they are fetched.
        if (indexCollection.GetCacheMode() == ECacheMode::TryKeepInMemory) {
            Host.QueueWalkInMemoryPages(indexCollection, toRequest);
            // Sticky owners fetch and pin these index pages even when the preload tier is full.
            // Hand over their locations before waiting for a page to arrive.
            FlushPagesToNotify(walk);
        } else {
            Host.FetchWalkIndexLevel(indexCollection, std::move(toRequest), walkCollectionId);
        }
    }
    return false; // wait for the pages to arrive, the next drive continues the walk
}

EWalkIndexPage NLegacy::ReadLegacyWalkIndexPage(
    TCollection& collection,
    TArrayRef<const TPageLocation> batch,
    TVector<TPageLocation>& missing,
    bool readChildren,
    ICacheBTreeWalkHost<TCollection>::TReadIndexPage read,
    TSharedCachePages& cachePages)
{
    auto* page = collection.PageSet.FindPage(batch.front().Offset);
    if (!page || page->State == PageStateNo) {
        for (const auto& location : batch) {
            auto* batchPage = collection.PageSet.FindPage(location.Offset);
            if (!batchPage || batchPage->State == PageStateNo) {
                missing.push_back(location);
            }
        }
        return EWalkIndexPage::Missing;
    }

    if (page->State != PageStateLoaded && page->State != PageStateEvicted) {
        return EWalkIndexPage::Waiting;
    }
    if (readChildren) {
        auto ref = TSharedPageRef::MakeUsed(page, cachePages.GCList, page->Type);
        Y_DEBUG_ABORT_UNLESS(ref.IsUsed(), "walked B-tree page cannot be used");
        TPinnedPageRef pinned(ref);
        read(pinned.GetData());
    }
    return EWalkIndexPage::Ready;
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::HandOverIndexLevel(
    TCacheBTreeWalk& walk,
    TArrayRef<const TPageLocation> locations,
    ui32 level)
{
    if ((!walk.Seed.Sticky && !walk.Seed.IndexCollectionSticky) || level >= walk.Seed.LevelCount) {
        return; // not sticky, or these are the data pages
    }

    for (const auto& location : locations) {
        AppendPageToNotify(walk, walk.Seed.IndexCollectionId, location);
    }
}

bool NLegacy::QueueLegacyWalkInMemoryPages(
    TCollection& collection,
    TArrayRef<const TPageLocation> locations,
    TPendingInMemoryPages& pendingPages)
{
    auto& queue = pendingPages[collection.Id];
    bool queued = false;
    for (const auto& location : locations) {
        auto* page = collection.PageSet.FindPage(location.Offset);
        if (!page || page->State == PageStateNo) {
            if (queue.emplace(location).second) {
                queued = true;
            }
        }
    }
    return queued;
}

template <class TCollection>
auto TCacheBTreeWalkController<TCollection>::FlushDataPageBatch(
    TCacheBTreeWalk& walk,
    TCollection& dataCollection) -> EBatchResult
{
    if (!walk.DataPageBatch) {
        return EBatchResult::Flushed;
    }

    const bool queueDataPages =
        walk.Seed.QueueDataPages && dataCollection.GetCacheMode() == ECacheMode::TryKeepInMemory;
    // Like V1's mode-switch scan, keep discovering locations while the loader is out of cache budget.
    const bool queued =
        queueDataPages && Host.QueueWalkInMemoryPages(dataCollection, walk.DataPageBatch);

    if (walk.Seed.Sticky) {
        // Index notifications are parents-first; flush them before handing over data pages.
        FlushPagesToNotify(walk);
        Host.SendWalkStickyPages(dataCollection, walk.Owner, walk.DataPageBatch);
    }

    walk.DataPageBatch.clear();
    walk.DataPageBatchBytes = 0;
    if (queued) {
        ContinueWalk(WalkCollectionId(dataCollection));
    }
    return queued ? EBatchResult::Queued : EBatchResult::Flushed;
}

bool TCacheBTreeWalk::AppendNodeDataPages(bool queueDataPages, TFunctionRef<bool()> flush) {
    if (!Seed.Sticky && !queueDataPages) {
        PendingDataPages.clear();
        return true;
    }

    ui64 nodeBytes = 0;
    for (const auto& location : PendingDataPages) {
        nodeBytes += location.Size;
    }

    if (DataPageBatch &&
        (DataPageBatchBytes >= MaxWalkBatchBytes || nodeBytes > MaxWalkBatchBytes - DataPageBatchBytes))
    {
        if (!flush()) {
            return false;
        }
    }

    DataPageBatch.reserve(DataPageBatch.size() + PendingDataPages.size());
    for (auto& location : PendingDataPages) {
        DataPageBatch.push_back(std::move(location));
    }
    DataPageBatchBytes += nodeBytes;
    PendingDataPages.clear();

    if (DataPageBatchBytes >= MaxWalkBatchBytes) {
        return flush();
    }
    return true;
}

template <class TCollection>
bool TCacheBTreeWalkController<TCollection>::AddNodeDataPagesToBatch(
    TCacheBTreeWalk& walk,
    TCollection& dataCollection)
{
    const bool queueDataPages =
        walk.Seed.QueueDataPages && dataCollection.GetCacheMode() == ECacheMode::TryKeepInMemory;
    return walk.AppendNodeDataPages(queueDataPages, [&] {
        return FlushDataPageBatch(walk, dataCollection) == EBatchResult::Flushed;
    });
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::AppendPageToNotify(
    TCacheBTreeWalk& walk,
    const TLogoBlobID& collectionId,
    const TPageLocation& location)
{
    if (walk.NotifyCollectionId != collectionId) {
        FlushPagesToNotify(walk);
        walk.NotifyCollectionId = collectionId;
    }

    walk.PagesToNotify.push_back(location);
    if (walk.PagesToNotify.size() >= MaxPreloadBatchLocations) {
        FlushPagesToNotify(walk);
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::FlushPagesToNotify(TCacheBTreeWalk& walk) {
    if (walk.PagesToNotify.empty()) {
        return;
    }

    if (auto* collection = Host.FindWalkCollection(walk.NotifyCollectionId)) {
        Host.SendWalkStickyPages(*collection, walk.Owner, walk.PagesToNotify);
    }
    walk.PagesToNotify.clear();
    walk.NotifyCollectionId = TLogoBlobID();
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::Advance() {
    const bool schedule = AdvanceRuns(
        [&](const TLogoBlobID& id) {
            auto* collection = Host.FindWalkCollection(id);
            Y_ENSURE(collection && State(id).Run);
            auto& run = *State(id).Run;
            const auto result = run.Advance([&](TCacheBTreeWalk& walk) {
                AdvanceWalk(walk, id);
            });
            if constexpr (std::is_same_v<TCollection, NLegacy::TCollection>) {
                if (result == TWalkRun::EAdvanceResult::Draining) {
                    // Another read may have supplied pages the walk still has queued
                    const auto& indexId = run.Walks.front().Seed.IndexCollectionId;
                    if (auto* index = Host.FindWalkCollection(indexId)) {
                        index->Requests.ForEach([&](NLegacy::TRequest* request) {
                            if (request->DataCollectionId == id) {
                                request->RetireQueuedWalk();
                            }
                        });
                    }
                }
            }
            return result;
        },
        [&](const TLogoBlobID& id) {
            if (auto* collection = Host.FindWalkCollection(id)) {
                InvalidateWalkRun(*collection);
            }
        });
    if (schedule) {
        Host.ScheduleWalkContinuation();
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::FinishReady() {
    FinishReadyRuns([&](const TLogoBlobID& id) {
        if (Host.FindWalkCollection(id)) {
            FinishWalkRunIfDrained(id);
        }
    });
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::DropIndexOnlyWalks(
    const TLogoBlobID& indexCollectionId)
{
    for (const TLogoBlobID& id : GetWalkCollections(indexCollectionId)) {
        auto* collection = Host.FindWalkCollection(id);
        Y_ENSURE(collection);
        if (State(id).HasIndexOnlySeed) {
            InvalidateWalkRun(*collection);
        }
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::DropForIndexCollection(
    const TLogoBlobID& indexCollectionId)
{
    for (const TLogoBlobID& id : GetWalkCollections(indexCollectionId)) {
        auto* collection = Host.FindWalkCollection(id);
        Y_ENSURE(collection);
        InvalidateWalkRun(*collection);
    }
}

template <class TCollection>
void TCacheBTreeWalkController<TCollection>::RestartForIndexCollection(
    const TLogoBlobID& indexCollectionId)
{
    for (const TLogoBlobID& id : GetWalkCollections(indexCollectionId)) {
        auto* collection = Host.FindWalkCollection(id);
        Y_ENSURE(collection);
        RestartWalkRun(*collection);
    }
}

template class TCacheBTreeWalkController<NLegacy::TCollection>;
template class TCacheBTreeWalkController<TCollection>;

} // namespace NKikimr::NSharedCache
