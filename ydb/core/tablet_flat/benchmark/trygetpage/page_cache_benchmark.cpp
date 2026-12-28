#include "page_cache_fixture.h"

#include <benchmark/benchmark.h>

#include <util/string/builder.h>
#include <util/system/rusage.h>

#ifdef __linux__
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <chrono>
#include <numeric>
#include <thread>
#include <vector>

namespace NKikimr::NTabletFlatExecutor::NPageCacheBench {
namespace {

using TClock = std::chrono::steady_clock;

class TPerfCounter {
public:
    enum EEvent {
        Cycles,
        Instructions
    };

    explicit TPerfCounter(EEvent event) {
#ifdef __linux__
        perf_event_attr attr = {};
        attr.type = PERF_TYPE_HARDWARE;
        attr.size = sizeof(attr);
        attr.config = event == Cycles ? PERF_COUNT_HW_CPU_CYCLES : PERF_COUNT_HW_INSTRUCTIONS;
        attr.disabled = 1;
        attr.exclude_kernel = 1;
        attr.exclude_hv = 1;
        Fd = syscall(SYS_perf_event_open, &attr, 0, -1, -1, 0);
#else
        (void)event;
#endif
    }

    ~TPerfCounter() {
#ifdef __linux__
        if (Fd >= 0) {
            close(Fd);
        }
#endif
    }

    void Start() {
#ifdef __linux__
        if (Fd >= 0) {
            ioctl(Fd, PERF_EVENT_IOC_ENABLE, 0);
        }
#endif
    }

    ui64 Stop() {
#ifdef __linux__
        ui64 value = 0;
        if (Fd >= 0
            && ioctl(Fd, PERF_EVENT_IOC_DISABLE, 0) == 0
            && read(Fd, &value, sizeof(value)) == sizeof(value))
        {
            return value;
        }
#endif
        return 0;
    }

private:
#ifdef __linux__
    int Fd;
#endif
};

void Measure(benchmark::State& state, bool fill, ui32 readers, bool noPrefetch = false) {
    const bool lf = state.range(0);
    const ui32 pages = state.range(1);
    const ui32 collections = state.range(2);
    const ui32 batch = state.range(3);
    const ui32 perCollection = pages / collections;
    const ui32 requested = pages * (fill ? 1 : 10);

    auto fixture = MakeFixture(lf, collections, perCollection, readers);

    // Visit the same quarter of every collection before advancing to the next quarter
    auto loadBatch = [&](ui32 offset) {
        for (ui32 remaining = batch; remaining;) {
            const ui32 collection = offset % pages / perCollection;
            const ui32 local = offset % perCollection;
            const ui32 count = std::min(remaining, perCollection - local);
            fixture->Load(collection, offset / pages % 4 * perCollection + local, count);
            remaining -= count;
            offset += count;
        }
    };
    if (!fill) {
        for (ui32 offset = 0; offset < pages; offset += batch) {
            loadBatch(offset);
        }
    }

    std::atomic<bool> stop{ false };
    std::atomic<ui32> ready{ 0 };
    std::vector<ui64> reads(readers);
    std::vector<std::thread> threads;
    for (ui32 worker = 0; worker < readers; ++worker) {
        threads.emplace_back([&, worker] {
            fixture->Read(worker, stop, ready, reads[worker], noPrefetch);
        });
    }
    while (ready.load() < readers) {
        std::this_thread::yield();
    }

    std::vector<double> latency(requested / batch);
    const auto before = fixture->Stats();
    TPerfCounter cycles(TPerfCounter::Cycles);
    TPerfCounter instructions(TPerfCounter::Instructions);
    ui64 instructionCount = 0;
    ui64 cycleCount = 0;
    double seconds = 0;
    // Each case uses one iteration so the timed sweep starts from a known cache state
    for (auto _ : state) {
        cycles.Start();
        instructions.Start();
        const auto start = TClock::now();
        ++ready;
        auto previous = start;
        for (ui32 i = 0; i < latency.size(); ++i) {
            loadBatch((fill ? 0 : pages) + i * batch);
            const auto now = TClock::now();
            latency[i] = std::chrono::duration<double, std::nano>(now - previous).count();
            previous = now;
        }
        stop = true;
        instructionCount = instructions.Stop();
        cycleCount = cycles.Stop();
        seconds = std::chrono::duration<double>(previous - start).count();
        state.SetIterationTime(seconds);
    }
    for (auto& thread : threads) {
        thread.join();
    }

    const auto after = fixture->Stats();
    const ui64 firstPassMisses = after.FirstPassMisses - before.FirstPassMisses;
    const ui64 retries = after.TxRetries - before.TxRetries;
    const ui64 admitted = after.Loaded - before.Loaded;
    const ui64 evicted = after.Evicted - before.Evicted;
    const ui64 hits = std::accumulate(reads.begin(), reads.end(), ui64{ 0 });
    if (firstPassMisses > requested
        || after.Requested - before.Requested != firstPassMisses
        || admitted > firstPassMisses
        || !retries
        || retries > firstPassMisses
        || after.Misses - before.Misses != admitted
        || !admitted
        || (fill && (evicted || admitted != requested))
        || (!fill && !evicted)
        || std::find(reads.begin(), reads.end(), ui64{ 0 }) != reads.end())
    {
        const auto progressing = std::count_if(reads.begin(), reads.end(), [](ui64 count) {
            return count > 0;
        });
        const TString message = TStringBuilder()
            << "Cache validation failed: requested=" << requested
            << " sent=" << after.Requested - before.Requested
            << " first_pass_misses=" << firstPassMisses
            << " admitted=" << admitted
            << " shared_misses=" << after.Misses - before.Misses
            << " evicted=" << evicted
            << " retries=" << retries
            << " readers_progressed=" << progressing << "/" << readers
            << " reads=" << hits;
        state.SkipWithError(message.c_str());
        return;
    }

    std::sort(latency.begin(), latency.end());
    auto& counters = state.counters;
    counters["max_rss_bytes"] = TRusage::Get().MaxRss;
    if (instructionCount && cycleCount) {
        counters["instructions_per_page"] = double(instructionCount) / admitted;
        counters["cycles_per_page"] = double(cycleCount) / admitted;
    }
    counters["first_pass_misses"] = firstPassMisses;
    counters["tx_retries"] = retries;
    counters["admitted"] = admitted;
    counters["loader_hit_rate"] = double(requested - firstPassMisses) / requested;
    counters["shared_hits"] = firstPassMisses - admitted;
    counters["evicted"] = evicted;
    counters["resident"] = after.Resident;
    counters["ns_per_requested_page"] = seconds * 1e9 / requested;
    counters["ns_per_page"] = seconds * 1e9 / admitted;
    counters["pages_per_s"] = admitted / seconds;
    counters["batch_p50_ns"] = latency[(latency.size() - 1) / 2];
    counters["batch_p99_ns"] = latency[(latency.size() * 99 - 1) / 100];
    counters["batch_max_ns"] = latency.back();
    if (readers) {
        counters["reads"] = hits;
        // Reads count data pages. Payload counts the ten projected values without the key
        counters["reads_per_s"] = hits / seconds;
        const ui64 scans = hits / HotPages;
        counters["scans"] = scans;
        const ui64 rows = scans * RowsPerScan;
        counters["scans_per_s"] = scans / seconds;
        counters["rows_per_s"] = rows / seconds;
        counters["payload_bytes_per_s"] = rows * PayloadBytesPerRow / seconds;
    }
    if (lf) {
        counters["static_bytes"] = after.StaticBytes;
    } else {
        counters["buckets"] = after.Buckets;
        counters["growing_requests"] = after.GrowingRequests - before.GrowingRequests;
    }
}

void PageCacheFill(benchmark::State& state) {
    Measure(state, true, 0);
}

void PageCacheChurn(benchmark::State& state) {
    Measure(state, false, 0);
}

void PageCacheReadWhileLoading(benchmark::State& state) {
    Measure(state, false, state.range(4));
}

void PageCacheReadWhileLoadingNoPrefetch(benchmark::State& state) {
    Measure(state, false, state.range(4), true);
}

void Cases(benchmark::Benchmark* bench, bool concurrent = false) {
    if (concurrent) {
        bench->ArgNames({ "lf", "pages", "collections", "batch", "readers" });
    } else {
        bench->ArgNames({ "lf", "pages", "collections", "batch" });
    }
    auto add = [&](int lf, int pages, int collections, int batch) {
        if (concurrent) {
            for (int readers : { 1, 4, 16 }) {
                bench->Args({ lf, pages, collections, batch, readers });
            }
        } else {
            bench->Args({ lf, pages, collections, batch });
        }
    };
    for (int lf : { 0, 1 }) {
        if (concurrent) {
            bench->Args({ lf, 1024, 1, 64, 1 });
        } else {
            add(lf, 1024, 1, 64);
        }
        for (int collections : { 1, 256 }) {
            for (int batch : { 1, 64, 512, 4096 }) {
                add(lf, 65536, collections, batch);
            }
        }
    }
    bench->Iterations(1)->UseManualTime();
}

void LoaderCases(benchmark::Benchmark* bench) {
    Cases(bench);
}

void ReaderCases(benchmark::Benchmark* bench) {
    Cases(bench, true);
}

void NoPrefetchCases(benchmark::Benchmark* bench) {
    bench->ArgNames({ "lf", "pages", "collections", "batch", "readers" });
    bench->Args({ 1, 1024, 1, 64, 1 });
    for (int readers : { 1, 4, 16 }) {
        bench->Args({ 1, 65536, 1, 64, readers });
    }
    bench->Iterations(1)->UseManualTime();
}

void PageCacheScanAfterCompaction(benchmark::State& state) {
    auto fixture = MakeFixture(state.range(0), 0, 0, 0);
    fixture->PrepareCompaction(state.range(1));
    for (auto _ : state) {
        double seconds = 0;
        for (TString prefix : { "first_", "warm_" }) {
            const auto stats = fixture->Scan();
            seconds += stats.Seconds;
            state.counters[prefix + "ns"] = stats.Seconds * 1e9;
            state.counters[prefix + "requests"] = stats.Requests;
            state.counters[prefix + "pages"] = stats.Pages;
            state.counters[prefix + "data_pages"] = stats.DataPages;
            state.counters[prefix + "index_pages"] = stats.Pages - stats.DataPages;
            state.counters[prefix + "max_batch"] = stats.MaxBatch;
            state.counters[prefix + "retries"] = stats.Retries;
            state.counters[prefix + "storage_reads"] = stats.StorageReads;
            state.counters[prefix + "bytes"] = RowsPerScan * PayloadBytesPerRow;
        }
        state.SetIterationTime(seconds);
    }
}

BENCHMARK(PageCacheScanAfterCompaction)
    ->ArgNames({ "lf", "reader" })
    ->Args({ 0, 0 })
    ->Args({ 0, 1 })
    ->Args({ 0, 2 })
    ->Args({ 1, 0 })
    ->Args({ 1, 1 })
    ->Args({ 1, 2 })
    ->Iterations(1)
    ->UseManualTime();

BENCHMARK(PageCacheFill)->Apply(LoaderCases);
BENCHMARK(PageCacheChurn)->Apply(LoaderCases);
BENCHMARK(PageCacheReadWhileLoading)->Apply(ReaderCases);
BENCHMARK(PageCacheReadWhileLoadingNoPrefetch)->Apply(NoPrefetchCases);

} // namespace
} // namespace NKikimr::NTabletFlatExecutor::NPageCacheBench
