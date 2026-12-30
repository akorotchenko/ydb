#pragma once
#include "defs.h"
#include "flat_exec_seat_cache.h"
#include "flat_transaction_pages.h"
#include "flat_table_misc.h"
#include "flat_part_store_cache.h"
#include "tablet_flat_executor.h"
#include "flat_executor_snapshot.h"
#include "flat_direct_part_writer.h"
#include "flat_store_hotdog.h"
#include "flat_store_solid.h"
#include <util/generic/hash_set.h>
#include <algorithm>
#include <iterator>
#include <optional>
#include <type_traits>
#include <utility>
#include <ydb/core/util/pb.h>
#include <ydb/core/tablet_flat/protos/flat_executor.pb.h>

namespace NKikimr {
namespace NTabletFlatExecutor {

    struct TCachePageAccess {
        using TBackend = NKikimr::TCache;
        using TSeat = TCacheSeat;
        using TPageCollection = NSharedCache::TCollection;

        explicit TCachePageAccess(TSeat& seat)
            : Seat(seat)
        {}

        TBackend& Backend() const noexcept {
            return OpBatch_ ? OpBatch_->Cache() : TBackend::Get();
        }

        static TPageCollection* Locate(const NTable::TPartStore* partStore, NTable::ELargeObj lob, ui64 ref) {
            return CheckedCast<const NTable::TCachePartStore*>(partStore)->Locate(lob, ref);
        }

        TPageCollection* GetPageCollection(const NTable::TPartStore* partStore, ui32 slot) {
            const auto& ref =
                CheckedCast<const NTable::TCachePartStore*>(partStore)->PageCollections.at(slot);
            return ref ? &ref.GetCollection(Backend()) : nullptr;
        }

        static const TLogoBlobID& GetCollectionId(const TPageCollection* pageCollection) noexcept {
            return pageCollection->Id();
        }

        static const NPageCollection::IPageCollection& GetDescriptor(
            const TPageCollection& collection) noexcept
        {
            return *collection.PageCollection();
        }

        static void CheckMissingPage(
            const NTable::TPageLocation&,
            const TPageCollection*) noexcept
        {}

        bool BeginOpBatch() noexcept {
            if (OpBatch_) {
                return false;
            }
            OpBatch_.emplace(TBackend::Get().BeginOpBatch());
            return true;
        }

        void EndOpBatch() noexcept {
            OpBatch_.reset();
        }

        const TBackend::TOpBatch* GetOpBatch() const noexcept {
            return OpBatch_ ? &*OpBatch_ : nullptr;
        }

        template <class TEnv, class TResolveLocation>
        const TSharedData* TryGetPage(
            NTable::TPageOffset offset,
            TPageCollection* pageCollection,
            TEnv& env,
            TResolveLocation&& resolveLocation,
            const NSharedCache::TPageHint* hint = nullptr)
        {
            const auto item = pageCollection->CacheItem;
            auto& pinnedPages = Seat.GetPinnedCollection(item);
            TCacheSeat::TPinnedPageMap::insert_ctx insertCtx = nullptr;
            if (const auto pinned = pinnedPages.find(offset, insertCtx);
                pinned != pinnedPages.end())
            {
                return &Backend().GetData(pinned->second);
            }

            typename TEnv::TRequestGroup* group = nullptr;
            THashSet<NTable::TPageOffset>::insert_ctx offsetCtx = nullptr;
            if (!env.ToLoad.empty()) {
                const auto it = env.ToLoad.find(pageCollection->Id());
                if (it != env.ToLoad.end()) {
                    group = &it->second;
                    if (group->Contains(offset, offsetCtx, *this)) {
                        return nullptr;
                    }
                }
            }
            auto readScope = env.BeginOpBatch();
            auto sharedBody = OpBatch_->ProcessPage([&](auto& cacheOp) {
                NSharedCache::TCachePageRef page;
                if (hint && OpBatch_->TryGetPrefetchedPage(*hint, *pageCollection, offset, page)) {
                    return page;
                }
                NSharedCache::TPageFetch fetch;
                NSharedCache::TCacheItemRef pending;
                std::optional<NTable::NPage::TPageLocation> resolved;
                const auto resolve = [&]() -> NTable::NPage::TPageLocation {
                    if (!resolved) {
                        resolved = resolveLocation();
                    }
                    return *resolved;
                };
                Y_DEBUG_ABORT_UNLESS(
                    !hint || hint->Hash() == HashPageKey(item, static_cast<ui64>(offset)));
                const ui32 pageHash =
                    hint ? hint->Hash() : HashPageKey(item, static_cast<ui64>(offset));
                const auto status = cacheOp.FindOrInsertPage(
                    *pageCollection, offset, pageHash, resolve, page, fetch, pending);
                if (status != NSharedCache::ECacheResultStatus::Hit) {
                    const auto location =
                        pending ? cacheOp.Cache().PendingLocation(pending) : resolve();
                    RecordMiss(
                        env, group, offset, offsetCtx, *pageCollection, location, fetch, pending);
                }
                return page;
            });

            if (!sharedBody) {
                return nullptr;
            }

            const auto pinned =
                pinnedPages.emplace_direct(insertCtx, offset, std::move(sharedBody));
            const auto& page = pinned->second;
            bool sticky;
            const auto& data = OpBatch_->Cache().GetData(page, sticky);

            env.Stats.NewlyPinnedPages++;
            if (!sticky) {
                env.Stats.NewlyPinnedBytes += data.size();
            }
            return &data;
        }

    private:
        template <class TEnv>
        static Y_NO_INLINE void RecordMiss(
                TEnv& env,
                typename TEnv::TRequestGroup* group,
                NTable::TPageOffset offset,
                THashSet<NTable::TPageOffset>::insert_ctx offsetCtx,
                const TPageCollection& collection,
                const NTable::NPage::TPageLocation& location,
                NSharedCache::TPageFetch& fetch,
                NSharedCache::TCacheItemRef& pending)
        {
            if (!group) {
                group = &env.ToLoad[collection.Id()];
            } else if (group->Offsets) {
                group->Offsets->emplace_direct(offsetCtx, offset);
            }
            group->LastOffset = offset;
            env.Stats.ToLoadPages++;
            env.Stats.ToLoadBytes += location.Size;
            auto& request = group->Request;
            if (fetch) {
                request.Fetches.push_back(std::move(fetch));
            } else if (pending) {
                request.Pending.push_back(std::move(pending));
            } else {
                request.Locations.push_back(location);
            }
        }

        TSeat& Seat;
        std::optional<TBackend::TOpBatch> OpBatch_;
    };

    template <class TPageAccess>
    struct TPageCollectionReadEnvImpl : public ITransactionPages {
        explicit TPageCollectionReadEnvImpl(typename TPageAccess::TSeat& seat)
            requires std::is_same_v<TPageAccess, TCachePageAccess>
            : Cache(seat)
        {}

        TPageCollectionReadEnvImpl(typename TPageAccess::TBackend& cache, typename TPageAccess::TSeat& seat)
            : Cache(cache, seat)
        {}

        using TPageCollection = typename TPageAccess::TPageCollection;

        using TStats = TPageReadStats;

        const TStats& GetStats() const override {
            return Stats;
        }

    protected: /* NTable::IPages, page collection backend implementation */
        TResult Locate(const TMemTable *memTable, ui64 ref, ui32 tag) override
        {
            return NTable::MemTableRefLookup(memTable, ref, tag);
        }

        TResult Locate(const TPart *part, ui64 ref, ELargeObj lob) override
        {
            auto *partStore = CheckedCast<const NTable::TPartStore*>(part);

            auto *info = Cache.Locate(partStore, lob, ref);
            const TSharedData* page = TryGetPage(info->GetLocation(ref), info);

            if (!page && ReadMissingReferences) {
                MissingReferencesSize_ += Max<ui64>(1, part->GetPageSize(lob, ref));
            }

            return { !ReadMissingReferences, page };
        }

        const TSharedData* TryGetPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override
        {
            CheckPageKind(location, false);

            auto *partStore = CheckedCast<const NTable::TPartStore*>(part);

            return TryGetPage(location, Cache.GetPageCollection(partStore, part->DataSlot(groupId)));
        }

        const TSharedData* TryGetPageById(
            const TPart* part, TPageId pageId, TGroupId groupId) override
        {
            auto* partStore = CheckedCast<const NTable::TPartStore*>(part);
            return TryGetPageById(
                pageId, Cache.GetPageCollection(partStore, part->DataSlot(groupId)), false);
        }

        const TSharedData* TryGetIndexPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override
        {
            CheckPageKind(location, true);

            auto *partStore = CheckedCast<const NTable::TPartStore*>(part);

            return TryGetPage(location, Cache.GetPageCollection(partStore, part->IndexSlot(groupId)));
        }

        const TSharedData* TryGetIndexPageById(
            const TPart* part, TPageId pageId, TGroupId groupId) override
        {
            auto* partStore = CheckedCast<const NTable::TPartStore*>(part);
            return TryGetPageById(
                pageId, Cache.GetPageCollection(partStore, part->IndexSlot(groupId)), true);
        }

        void EnableReadMissingReferences() override {
            ReadMissingReferences = true;
        }

        void DisableReadMissingReferences() override {
            ReadMissingReferences = false;
            MissingReferencesSize_ = 0;
        }

        ui64 MissingReferencesSize() const override
        {
            return MissingReferencesSize_;
        }

    private:
        struct TLocationEqual {
            bool operator()(const TPageLocation& left, const TPageLocation& right) const noexcept {
                return left.Offset == right.Offset;
            }
        };

        using THashSetOfLocation =
            THashSet<TPageLocation, NTable::NPage::TPageLocationByOffsetHash, TLocationEqual>;

        struct TRequestGroup {
            THolder<THashSet<NTable::TPageOffset>> Offsets;
            TTransactionPageRequest Request;
            NTable::TPageOffset LastOffset;
            bool Descending = false;

            Y_NO_INLINE bool Contains(
                    NTable::TPageOffset offset,
                    THashSet<NTable::TPageOffset>::insert_ctx& offsetCtx,
                    const TCachePageAccess& access)
            {
                if (offset == LastOffset) {
                    return true;
                }
                // Ordered misses are unique until the first change of direction.
                if (!Offsets) {
                    const bool descending = offset < LastOffset;
                    if (Request.PageCount() == 1) {
                        Descending = descending;
                    }
                    if (descending == Descending) {
                        return false;
                    }
                    auto& cache = access.Backend();
                    Offsets = MakeHolder<THashSet<NTable::TPageOffset>>();
                    Offsets->reserve(Request.PageCount());
                    for (const auto& location : Request.Locations) {
                        Offsets->insert(location.Offset);
                    }
                    for (const auto& fetch : Request.Fetches) {
                        Offsets->insert(fetch.Location(cache).Offset);
                    }
                    for (const auto& pending : Request.Pending) {
                        Offsets->insert(cache.PendingLocation(pending).Offset);
                    }
                }
                return Offsets->contains(offset, offsetCtx);
            }
        };

        static bool IsExpectedPageKind(NTable::NPage::EPage type, bool index) noexcept {
            const bool isIndex = NTable::NPage::IsIndexPage(type);
            return index ? isIndex || type == NTable::NPage::EPage::Undef : !isIndex;
        }

        void ToLoadPage(const TPageLocation& location, TPageCollection* pageCollection) {
            auto res = ToLoad[Cache.GetCollectionId(pageCollection)].insert(location);
            if (res.second) {
                Stats.ToLoadPages++;
                Cache.CheckMissingPage(location, pageCollection);
                Stats.ToLoadBytes += location.Size;
            } else {
                Y_ASSERT(res.first->Type == location.Type && res.first->Size == location.Size && res.first->Crc32 == location.Crc32);
            }
        }

    protected:
        static void CheckPageKind(const TPageLocation& location, bool index) {
            Y_ENSURE(
                IsExpectedPageKind(location.Type, index),
                (index ? "Page " : "Index page ")
                    << location
                    << (index ? " is requested as an index page" : " is requested as a data page"));
        }

        template <class... TArgs>
        const TSharedData* TryGetPage(
            const TPageLocation& location,
            TPageCollection* pageCollection,
            TArgs&&... args)
        {
            return Cache.TryGetPage(
                location.Offset, pageCollection, *this,
                [&]() -> const TPageLocation& {
                    return location;
                },
                std::forward<TArgs>(args)...);
        }

        template <class... TArgs>
        const TSharedData* TryGetPageById(
            TPageId pageId,
            TPageCollection* pageCollection,
            bool index,
            TArgs&&... args)
        {
            const auto& descriptor = Cache.GetDescriptor(*pageCollection);
            const auto [offset, type] = descriptor.GetPageOffsetAndType(pageId);
            const auto* page = Cache.TryGetPage(
                offset, pageCollection, *this,
                [&] {
                    auto location = descriptor.CompleteLocation(pageId, offset, type);
                    CheckPageKind(location, index);
                    return location;
                },
                std::forward<TArgs>(args)...);
            Y_DEBUG_ABORT_UNLESS(
                !page || IsExpectedPageKind(type, index),
                "Page %u has type %u and was requested as %s page", pageId,
                static_cast<unsigned>(type), index ? "an index" : "a data");
            return page;
        }

    public:
        TPageRequests ObtainToLoad() override {
            if constexpr (std::is_same_v<TPageAccess, TCachePageAccess>) {
                TPageRequests requests;
                for (auto& [id, group] : ToLoad) {
                    auto& request = group.Request;
                    if (group.Offsets) {
                        std::sort(request.Locations.begin(), request.Locations.end());
                        std::sort(
                            request.Fetches.begin(), request.Fetches.end(),
                            [](const auto& left, const auto& right) {
                                return left.Offset() < right.Offset();
                            });
                    } else if (group.Descending) {
                        if (request.Locations.size() > 1) {
                            request.Locations = TVector<TPageLocation>(
                                request.Locations.rbegin(), request.Locations.rend());
                        }
                        if (request.Fetches.size() > 1) {
                            request.Fetches = TVector<NSharedCache::TPageFetch>(
                                std::make_move_iterator(request.Fetches.rbegin()),
                                std::make_move_iterator(request.Fetches.rend()));
                        }
                    }
                    requests.emplace(id, std::move(request));
                }
                ToLoad.clear();
                return requests;
            } else {
                TPageRequests result;
                for (auto& [pageCollectionId, pages_] : ToLoad) {
                    TVector<TPageLocation> pages(pages_.begin(), pages_.end());
                    std::sort(pages.begin(), pages.end());
                    result.emplace(
                        pageCollectionId, TTransactionPageRequest{ .Locations = std::move(pages) });
                }
                ToLoad.clear();
                return result;
            }
        }

    protected:
        TPageAccess Cache;

    private:
        friend TPageAccess;

        using TRequestedPages = std::conditional_t<
            std::is_same_v<TPageAccess, TCachePageAccess>,
            TRequestGroup,
            THashSetOfLocation>;
        THashMap<TLogoBlobID, TRequestedPages> ToLoad;

        bool ReadMissingReferences = false;
        ui64 MissingReferencesSize_ = 0;

        TStats Stats;
    };

    struct TPageCollectionReadEnv : public TPageCollectionReadEnvImpl<TCachePageAccess> {
        TPageCollectionReadEnv(TCacheSeat& seat)
            : TPageCollectionReadEnvImpl(seat)
        {}

    protected:
        const TSharedData* TryGetPrefetchedPage(
            const TPart* part,
            const NTable::NPage::TPageRef& ref,
            TGroupId groupId,
            const NSharedCache::TPageHint& hint) override
        {
            const auto* partStore = CheckedCast<const NTable::TPartStore*>(part);
            auto* collection = Cache.GetPageCollection(partStore, part->DataSlot(groupId));
            if (const auto* location = std::get_if<TPageLocation>(&ref)) {
                CheckPageKind(*location, false);
                return TryGetPage(*location, collection, &hint);
            }
            return TryGetPageById(std::get<TPageId>(ref), collection, false, &hint);
        }

        bool DoBeginOpBatch() noexcept override {
            if (!Cache.BeginOpBatch()) {
                return false;
            }
            SetOpBatch(Cache.GetOpBatch());
            return true;
        }

        void DoEndOpBatch() noexcept override {
            SetOpBatch(nullptr);
            Cache.EndOpBatch();
        }
    };

    struct TTransactionEnv : public IExecuting {
        TTransactionEnv(NTable::TDatabase& db)
            : DB(db)
        {}

        using TLogoId = TLogoBlobID;

        struct TBorrowSnap {
            TIntrusivePtr<TTableSnapshotContext> SnapContext;
        };

        struct TBorrowUpdate {
            TDeque<ui64> StoppedLoans;
        };

        struct TLoanConfirmation {
            const TLogoId BorrowId;
        };

        struct TLoanBundle {
            TLoanBundle(ui32 sourceTableId, ui32 localTableId, ui64 lender, NTable::TPartComponents&& pc)
                : SourceTableId(sourceTableId)
                , LocalTableId(localTableId)
                , Lender(lender)
                , PartComponents(std::move(pc))
            {}

            const ui32 SourceTableId;
            const ui32 LocalTableId;
            const ui64 Lender;

            NTable::TPartComponents PartComponents;
        };

        struct TLoanTxStatus {
            TLoanTxStatus(ui32 sourceTableId, ui32 localTableId, ui64 lender,
                          const NPageCollection::TLargeGlobId& dataId, NTable::TEpoch epoch,
                          const TString& data)
                : SourceTableId(sourceTableId)
                , LocalTableId(localTableId)
                , Lender(lender)
                , DataId(dataId)
                , Epoch(epoch)
                , Data(data)
            {}

            const ui32 SourceTableId;
            const ui32 LocalTableId;
            const ui64 Lender;
            const NPageCollection::TLargeGlobId DataId;
            const NTable::TEpoch Epoch;
            const TString Data;
        };

        struct TSnapshot {
            TVector<TIntrusivePtr<TTableSnapshotContext>> Context;
            std::optional<NTable::TEpoch> Epoch;
        };

        bool HasChanges() const
        {
            return
                DropSnap
                || MakeSnap
                || LoanBundle
                || LoanTxStatus
                || BorrowUpdates
                || LoanConfirmation
                || AttachedParts;
        }

        void Clear() {
            MakeSnap.clear();
            DropSnap.Reset();
            BorrowUpdates.clear();
            LoanBundle.clear();
            LoanTxStatus.clear();
            LoanConfirmation.clear();
            AttachedParts.clear();
        }

    protected: /* IExecuting, tx stage func implementation */
        void MakeSnapshot(TIntrusivePtr<TTableSnapshotContext> snap) override;

        void DropSnapshot(TIntrusivePtr<TTableSnapshotContext> snap) override
        {
            Y_ENSURE(!DropSnap, "only one snapshot per transaction");

            DropSnap.Reset(new TBorrowSnap{ snap });
        }

        void MoveSnapshot(const TTableSnapshotContext &snap, ui32 src, ui32 dst) override
        {
            snap.Impl->Moved(src, dst);
        }

        void ClearSnapshot(const TTableSnapshotContext &snap) override
        {
            snap.Impl->Clear();
        }

        // NOTE: It's allowed to add parts in the same Tx where the table gets created (and is not visible yet)
        void LoanTable(ui32 tableId, const TString &raw) override
        {
            TProtoBox<NKikimrExecutorFlat::TDatabaseBorrowPart> proto(raw);

            const ui64 lender = proto.GetLenderTablet();
            const ui32 source = proto.GetSourceTable();

            for (auto &part : proto.GetParts()) {
                Y_ENSURE(part.HasBundle(), "Cannot find attached hotdogs in borrow");

                LoanBundle.emplace_back(new TLoanBundle(source, tableId, lender,
                        TPageCollectionProtoHelper::MakePageCollectionComponents(part.GetBundle(), /* unsplit */ true)));
            }

            for (auto &part : proto.GetTxStatusParts()) {
                LoanTxStatus.emplace_back(new TLoanTxStatus(
                    source, tableId, lender,
                    TLargeGlobIdProto::Get(part.GetDataId()),
                    NTable::TEpoch(part.GetEpoch()),
                    part.GetData()));
            }
        }

        void AttachPart(ui32 tableId, THolder<TDirectPartResult> result) override
        {
            Y_ENSURE(result, "AttachPart called with an empty result");
            AttachedParts.emplace_back(TAttachedPart{ tableId, std::move(result) });
        }

        void CleanupLoan(const TLogoId &bundle, ui64 from) override
        {
            Y_ENSURE(!DropSnap, "must not drop snapshot and update loan in same transaction");
            BorrowUpdates[bundle].StoppedLoans.push_back(from);
        }

        void ConfirmLoan(const TLogoId &bundle, const TLogoId &borrow) override
        {
            LoanConfirmation.insert(std::make_pair(bundle, TLoanConfirmation{borrow}));
        }

    protected:
        NTable::TDatabase& DB;

    public:
        /*_ Pending database snapshots      */

        TMap<ui32, TSnapshot> MakeSnap;

        /*_ In tx tables borrow proto API   */

        THolder<TBorrowSnap> DropSnap;
        THashMap<TLogoId, TBorrowUpdate> BorrowUpdates;
        TVector<THolder<TLoanBundle>> LoanBundle;
        TVector<THolder<TLoanTxStatus>> LoanTxStatus;
        THashMap<TLogoId, TLoanConfirmation> LoanConfirmation;

        /*_ Directly written parts to attach as bottom layers */

        struct TAttachedPart {
            ui32 TableId;
            THolder<TDirectPartResult> Result;
        };
        TVector<TAttachedPart> AttachedParts;
    };

    template <class TReadEnv>
    struct TPageCollectionTxEnvImpl : public TReadEnv, public TTransactionEnv {
        template <class... TArgs>
        TPageCollectionTxEnvImpl(NTable::TDatabase& db, TArgs&&... args)
            : TReadEnv(std::forward<TArgs>(args)...)
            , TTransactionEnv(db)
        {}

    protected:
        void OnRollbackChanges() override {
            Clear();
        }

        void EnableReadMissingReferences() override
        {
            TReadEnv::EnableReadMissingReferences();
        }

        void DisableReadMissingReferences() override
        {
            TReadEnv::DisableReadMissingReferences();
        }

        ui64 MissingReferencesSize() const override
        {
            return TReadEnv::MissingReferencesSize();
        }
    };

    struct TPageCollectionTxEnv final : TPageCollectionTxEnvImpl<TPageCollectionReadEnv> {
        using TPageCollectionTxEnvImpl::TPageCollectionTxEnvImpl;
    };

}
}
