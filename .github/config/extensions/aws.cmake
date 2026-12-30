if (NOT MINGW)
    duckdb_extension_load(aws
            LOAD_TESTS
            GIT_URL https://github.com/duckdb/duckdb-aws
            GIT_TAG 3c1e10ee7fb17c10f0dd7367c6628a72b819cb7b
            )
endif()
