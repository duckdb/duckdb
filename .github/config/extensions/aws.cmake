if (NOT MINGW)
    duckdb_extension_load(aws
            LOAD_TESTS
            GIT_URL https://github.com/duckdb/duckdb-aws
            GIT_TAG 3f853e74594450c72f61ee3a89702e714fe7151d
            )
endif()
