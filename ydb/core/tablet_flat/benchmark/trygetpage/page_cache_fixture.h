#pragma once

#include <util/system/types.h>

#include <atomic>
#include <memory>

namespace NKikimr::NTabletFlatExecutor::NPageCacheBench {

constexpr ui32 PageBytes = 8192;
constexpr ui32 HotPages = 64;
constexpr ui32 RowsPerPage = 10;
constexpr ui32 RowsPerScan = HotPages * RowsPerPage;
constexpr ui32 FieldsPerRow = 10;
constexpr ui32 FieldBytes = 100;
constexpr ui32 PayloadBytesPerRow = FieldsPerRow * FieldBytes;

struct TStats {
    ui64 FirstPassMisses = 0;
    ui64 TxRetries = 0;
    ui64 Requested = 0;
    ui64 Misses = 0;
    ui64 Loaded = 0;
    ui64 Evicted = 0;
    ui64 Resident = 0;
    ui64 GrowingRequests = 0;
    ui64 Buckets = 0;
    ui64 StaticBytes = 0;
};

struct TScanStats {
    ui64 Requests = 0;
    ui64 Pages = 0;
    ui64 DataPages = 0;
    ui64 MaxBatch = 0;
    ui64 Retries = 0;
    ui64 StorageReads = 0;
    double Seconds = 0;
};

class IFixture {
public:
    virtual ~IFixture() = default;
    virtual void PrepareCompaction(ui32 reader) = 0;
    virtual TScanStats Scan() = 0;
    virtual void Load(ui32 collection, ui32 first, ui32 count) = 0;
    virtual TStats Stats() const = 0;
    virtual void Read(
        ui32 worker,
        const std::atomic<bool>& stop,
        std::atomic<ui32>& ready,
        ui64& reads,
        bool noPrefetch) = 0;
};

std::unique_ptr<IFixture>
MakeFixture(bool lf, ui32 collections, ui32 pagesPerCollection, ui32 readers);

} // namespace NKikimr::NTabletFlatExecutor::NPageCacheBench
