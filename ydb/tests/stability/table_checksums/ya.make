PY3TEST()

SRCDIR(ydb/tests/stress/s3_backups/tests)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/tools/s3_recipe/recipe.inc)

TEST_SRCS(
    test_table_checksums_s3.py
    test_table_checksums_fs.py
)

PY_SRCS(
    NAMESPACE ydb.tests.stress.s3_backups.tests
    table_checksums.py
)

DEPENDS(
    ydb/tests/stress/s3_backups/table_checksums
)

PEERDIR(
    ydb/tests/library
    ydb/tests/library/stress
)

FORK_TEST_FILES()
SIZE(LARGE)
TAG(ya:manual)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
REQUIREMENTS(ram:32 cpu:1)

END()
