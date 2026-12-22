# Static linking on windows does not properly work due to symbol collision
duckdb_extension_load(sqlite_scanner
        LOAD_TESTS
        GIT_URL https://github.com/duckdb/duckdb-sqlite
        GIT_TAG fe7d285096a101f0e2a57c1be5146460191aa6f9
        APPLY_PATCHES
        SUBMODULES database-connector
        APPLY_PATCHES
        )
