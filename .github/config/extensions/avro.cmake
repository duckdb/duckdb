if (NOT MINGW)
    duckdb_extension_load(avro
            LOAD_TESTS
            GIT_URL https://github.com/duckdb/duckdb-avro
            GIT_TAG 25dd050a91d43387c84474d78fc90162249a9b2f
            SUBMODULES "third_party/avro-c"
            APPLY_PATCHES
    )
endif()
