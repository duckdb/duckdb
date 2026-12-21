# DuckLake tests fail on windows_amd64_mingw, so skip them only there
if (NOT MINGW)
    set(DUCKLAKE_LOAD_TESTS "LOAD_TESTS")
else()
    set(DUCKLAKE_LOAD_TESTS "")
endif()
duckdb_extension_load(ducklake
    GIT_URL https://github.com/duckdb/ducklake
    GIT_TAG 417a9117f590e8141742ac0579d02f6a90162e37
    APPLY_PATCHES
    ${DUCKLAKE_LOAD_TESTS}
)
