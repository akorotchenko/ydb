#pragma once

#include "cache_item.h"
#include "cache_thread.h"
#include "cache_tier.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/function_ref.h>
#include <util/generic/ptr.h>

#include <array>

namespace NActors {

struct TActivationContext;
class TActorSystem;

}

namespace NKikimr::NSharedCache {

struct TEvResult;

enum class ECacheHookPoint {
    AfterPageRetierClaim,
    BeforeInMemoryRingPut,
    BeforeColdEraseClaim,
    BeforeReferencedColdTicketReset,
    AfterLastColdRefReleased,
    AfterColdTicketClaim,
    BeforeRetirementAccounting,
    BeforeReadyWaiters,
    BeforeReadyReconcile,
    AfterColdRefAcquired,
    BeforeLastColdModeCheck,

    AfterAdmissionReclaimStep, // No payload; a successful admission reclamation step has completed.
    ResourcesAvailable, // No item payload; test traits observe a resource-waiter notification.
    BeforeInMemoryEligibleBytesPublished, // Payload is the collection whose contribution is being published.
    AfterPageBatchPrepared, // Payload is the collection after the batch presence checks.
    AfterPageCollectionStateChecked, // Collection, before InitializePage increments its owner count.
    BeforeInsertOwnerAcquire, // Payload is the insertion predecessor, before acquiring its structural ref.
    AfterInsertPositionFound, // Payload is the link owner, before candidate preparation or publication.
    BeforeTableLinkCas, // Payload is the link owner, may be null.
    AfterTableLinkCas, // Payload is the link owner, may be null.
    BeforeTableItemValidation, // Linked identity, after sampling Next/keys and before checking State
    BeforeLookupItemAcquire, // Matched identity, after table validation and before acquiring a handle reference
    AfterTombstoneOwnerClaim, // Payload is the claimed item.
    AfterTombstoneHelperClaim, // Payload is the claimed item.
    BeforeTombstoneFinalCas, // Payload is the item at its final CAS.
    BeforeHotExchange, // Payload is the Hot item; the target slot has been reserved but not exchanged.
    AfterHotEvictionPublished, // Payload is the evicted item, before category accounting.
    BeforeLastColdRefRelease, // Handle identity, before the final Cold reference CAS
    BeforeShrinkWaitRegistration, // Referenced item, before registering a shrink waiter in its State
    BeforePageRefClone, // Owned page, before increasing its handle reference count
    BeforeCollectionRefClone, // Owned collection, before increasing its handle reference count
    BeforeHotPageRefRelease, // Owned Hot page, before the unguarded reference-release CAS
    BeforeLastCollectionRefRelease, // Collection, after sampling final-release notification eligibility
    BeforeColdExchange, // Payload is the Cold membership after occupancy accounting, before ring publication.
    BeforeColdRingPop, // No item payload; an occupied Cold ring is about to be probed.
    AfterGrowthBucketPublished, // Payload is the resize marker.
    AfterBucketSplitActivated, // Payload is the resize marker.
    AfterBucketResizeCursorPublished, // Payload is the resize marker.
    AfterShrinkBucketClosed, // Payload is the resize marker.
    BeforeBucketSplitLinkClaim, // Payload is the marker's link owner, before acquiring its structural ref.
    AfterBucketSplitOwnerCheck, // Tombstone marker, after observing the resize owner's sole reference.
    AfterBucketSplitRemoved, // Payload is the resize marker.
    BeforeStickyPageListLink, // Payload is the page after its collection mode check, before list publication.
    AfterStickyPageLinked, // Payload is the linked Sticky page, including pending admissions.
    BeforePageReadyState, // Payload is the completing page before its payload is published.
    BeforeReadyStatePublication, // Payload is the accounted item before the common ready CAS.
    AfterStickyPageListDetached, // Payload is the owning collection while the detached list is private.
    AfterStickyPageListHeadPublished, // Payload is the owning collection after its retained list is published.
    BeforeFetchStateAllocation, // Payload is the pending page
    AfterFetchWaiterSubscribed, // Payload is the pending page while the subscriber still owns its structural ref.
    AfterFetchCompletingClaim, // Payload is the page after the last pending releaser claims exclusive finalization.
    BeforePendingFetchRefRelease, // Pending identity, after State observation and before the completion check
    BeforeCollectionHotPublished, // Payload is the collection before insertion into a Hot ring.
    BeforePageReplacementRetry, // Source, while a held-page reader waits for its forwarder.
    BeforePageReplacementLinkCas, // Source, after preparing the successor but before freezing the forwarder.
    AfterReplacingPublished, // Payload is the old forwarding item before its incoming link is replaced.
    AfterReplacedPublished, // Payload is the completed old replacement before its owner ref is dropped.
    AfterCollectionOwnerReferenceDropped, // Payload is the collection after its owner count is decremented.
    BeforePageAttachmentPublished, // Payload is the collection after the first page reference is counted.
    AfterPageAttachmentWithdrawn, // Payload is the collection before the last-page counter CAS.
    BeforeCollectionEraseClaim, // Payload is the collection after observing no page references.
    BeforeCollectionShrinkWait, // Payload is the collection before arming its owner-release wakeup.
    BeforeCollectionAttachClaim, // Payload is the collection before its transition claim CAS.
    BeforeCollectionAttachPublished, // Payload is the collection before its attached-state CAS.
    BeforeCollectionRefAcquired, // Collection found in the table, before acquiring its handle reference
    BeforeCollectionAdmissionRetry, // No item payload; synchronous admission found a concurrent publisher/attachment
    CollectionReady, // Collection published and its constructor holder released
    CollectionReleased, // Collection identity after an enabling ownership release
};

struct TProdTraits {
    NActors::TActorSystem* NotificationActorSystem = nullptr;
    TActorId NotificationActor;

    static Y_FORCE_INLINE void* TryGetCache() noexcept;
    static bool InstallCache(void* cache) noexcept;

    void NotifyResourcesAvailable() const noexcept;
    void NotifyCollectionReleased(const TLogoBlobID& collectionId, TCollectionCacheItem cacheItem)
        const noexcept;
    void NotifyCollectionReady(const TLogoBlobID& collectionId, TCollectionCacheItem cacheItem)
        const noexcept;

    struct TLocalAnswer {
        ui64 CompletionId;
        ui64 EventCookie;
        THolder<TEvResult> InternalResult;
    };

    using TLocalAnswers = TStackVec<TLocalAnswer, 1>;

    struct TLocalNotifications {
        NActors::TActivationContext* Activation;
        NActors::TActorSystem* ActorSystem;
        TActorId Actor;
        TFunctionRef<void(TCollection&, ui64, const NTable::NPage::TPageLocation&)> Queue;
        TLocalAnswers* Answered = nullptr;
        bool ResourceWake = false;
    };

    static inline thread_local constinit TLocalNotifications* LocalNotifications = nullptr;

    static TLocalNotifications* GetLocalNotifications(
        NActors::TActorSystem* actorSystem,
        const TActorId& actor) noexcept;

    void NotifyInMemoryPageEviction(
        TCollection& owner,
        ui64 generation,
        NTable::NPage::TPageLocation location) const noexcept;

    Y_FORCE_INLINE void Invoke(ECacheHookPoint, TCacheItem) const noexcept {}
};

struct TTestTraits {
    void* Context = nullptr;
    // The TCacheItem argument follows the payload rules documented on ECacheHookPoint.
    void (*Function)(void*, ECacheHookPoint, TCacheItem) noexcept = nullptr;

    void Invoke(ECacheHookPoint point, TCacheItem cacheItem) const noexcept;

    void NotifyInMemoryPageEviction(
        TCollection&,
        ui64,
        NTable::NPage::TPageLocation) const noexcept
    {}

    void NotifyResourcesAvailable() const noexcept {
        Invoke(ECacheHookPoint::ResourcesAvailable, {});
    }

    void NotifyCollectionReleased(const TLogoBlobID&, TCollectionCacheItem cacheItem)
        const noexcept
    {
        Invoke(ECacheHookPoint::CollectionReleased, cacheItem.CacheItem());
    }

    void NotifyCollectionReady(const TLogoBlobID&, TCollectionCacheItem cacheItem) const noexcept {
        Invoke(ECacheHookPoint::CollectionReady, cacheItem.CacheItem());
    }

    static void* TryGetCache() noexcept {
        return HasCacheThreadIndex() ? CurrentCache : nullptr;
    }

    static bool InstallCache(void*) noexcept {
        return true;
    }

    static inline thread_local constinit void* CurrentCache = nullptr;
};

struct TCachePolicy {
    double CurrentLimitGap = 0.15;
    ui64 MinCurrentLimitGap =
        0; // An absolute floor would drain the payload of a small cache on pressure.
    double ColdMin = 0.20;
    double Grow = 0.30;
    double ResizeStep = 0.05;
    ui32 MinHotSlots = 128; // Shared minimum for active tiers
    ui32 MinResizeStep = 256;

    constexpr std::array<ui32, CacheTierCount> HotMinimums(bool inMemoryActive) const noexcept;
};

template <class TTraits>
inline constexpr TCachePolicy CachePolicyFor{};

template <>
inline constexpr TCachePolicy CachePolicyFor<TTestTraits>{
    .MinCurrentLimitGap = 0,
    .MinHotSlots = 15, // Scaled geometry for small cache fixtures
    .MinResizeStep = 1,
};

// Inline implementations

inline constexpr std::array<ui32, CacheTierCount> TCachePolicy::HotMinimums(
    bool inMemoryActive) const noexcept
{
    if (!inMemoryActive) {
        return { MinHotSlots, HotLevelCount };
    }
    const ui32 inMemory = Max<ui32>(HotLevelCount, MinHotSlots / CacheTierCount);
    return { Max<ui32>(HotLevelCount, MinHotSlots - inMemory), inMemory };
}

inline void TTestTraits::Invoke(ECacheHookPoint point, TCacheItem cacheItem) const noexcept {
    if (Function) {
        Function(Context, point, cacheItem);
    }
}

} // namespace NKikimr::NSharedCache
