#include "cache_thread.h"

namespace NKikimr::NSharedCache {

TCacheThreadSubSystem::TCacheThreadSubSystem(ui32 threadCount)
    : ThreadCount_(threadCount)
{}

} // namespace NKikimr::NSharedCache
