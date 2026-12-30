duckdb_extension_load(quack
    LOAD_TESTS
    GIT_URL https://github.com/duckdb/duckdb-quack
    GIT_TAG 2494b00d6e4839ad2acdb1f16ccb033bc33aa1e3
    APPLY_PATCHES
    SUBMODULES extension-ci-tools
)
