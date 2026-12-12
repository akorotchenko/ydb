#pragma once

namespace NKikimr::NSharedCache {

enum class ECacheResultStatus {
    Miss,
    Inserted,
    Pending,
    Hit,
    NoResource, // Admission could not obtain resources in this attempt
};

enum class ECacheCollectionLookupStatus {
    Miss,
    Pending, // A publisher or attach/detach transition will notify on completion
    Hit,
};

struct TProdTraits;
template <class TTraits>
class TCacheImpl;

template <class TTraits>
class TCacheOperation;
template <class TTraits>
class TCacheOpBatch;
template <class TTraits>
class TCacheOperationView;
template <class TTraits>
class TCacheItemsOperation;
template <class TTraits>
class TCacheCollectionsOperation;
template <class TTraits>
class TCacheEvictionOperation;
template <class TTraits>
class TCachePageFetchesOperation;
using TCache = TCacheImpl<TProdTraits>;

template <class TTraits>
class TCachePageRefImpl;
template <class TTraits>
class TCachePageConstRefImpl;
template <class TTraits>
class TCacheCollectionRefImpl;
template <class TTraits>
class TCacheCollectionConstRefImpl;
template <class TTraits>
class TPageFetchImpl;

using TCachePageRef = TCachePageRefImpl<TProdTraits>;
using TCachePageConstRef = TCachePageConstRefImpl<TProdTraits>;
using TCacheCollectionRef = TCacheCollectionRefImpl<TProdTraits>;
using TCacheCollectionConstRef = TCacheCollectionConstRefImpl<TProdTraits>;
using TPageFetch = TPageFetchImpl<TProdTraits>;

} // namespace NKikimr::NSharedCache

namespace NKikimr {

using NSharedCache::TCache;
using NSharedCache::TCacheCollectionConstRef;
using NSharedCache::TCacheCollectionRef;
using NSharedCache::TCachePageConstRef;
using NSharedCache::TCachePageRef;

} // namespace NKikimr
