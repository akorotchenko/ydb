#include "flat_sausagecache_lf.h"
#include "cache/cache.h"

namespace NKikimr::NSharedCache {

TCachePageRef TCollection::TryGetPage(
    TCacheOperationView<TProdTraits>& cacheOp,
    const NTable::NPage::TPageLocation& location) const
{
    return TryGetPage(
        cacheOp, location.Offset, HashPageKey(CacheItem, static_cast<ui64>(location.Offset)));
}

TCachePageRef TCollection::TryGetPage(
    TCacheOperationView<TProdTraits>& cacheOp,
    NTable::NPage::TPageOffset offset,
    ui32 hash) const
{
    TOperationItemRef<TProdTraits> pageRef(cacheOp.SpaceOperation());
    if (cacheOp.FindPage(CacheItem, static_cast<ui64>(offset), hash, pageRef.Get())
        != ECacheResultStatus::Hit)
    {
        return {};
    }
    return cacheOp.BuildPageRef(pageRef.Take());
}

} // namespace NKikimr::NSharedCache
