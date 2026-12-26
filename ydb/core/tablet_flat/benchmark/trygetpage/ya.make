G_BENCHMARK(trygetpage_benchmark)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
SIZE(LARGE)
TAG(ya:manual)

# Build this target explicitly with ya make ydb/core/tablet_flat/benchmark/trygetpage.
# Run one filtered case per fresh process for comparisons. For B-tree cases set --benchmark_min_time=<N>x,
# where N is a multiple of the trace batch size: collections * cached_data_pages / 4
# for RangeStart, or collections * cached_data_pages for Scan.
# PageCache arguments are LF (0 legacy, 1 LF), resident pages, collections, batch, optional readers.
# Use one process per case for max_rss_bytes and leave iteration count at 1.
SRCS(
    trygetpage_benchmark.cpp
    page_cache_benchmark.cpp
    page_cache_fixture.cpp
)

PEERDIR(
    ydb/core/tablet_flat
    ydb/core/tablet_flat/test/libs/table
    ydb/library/actors/testlib
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

END()
