if (NOT MINGW AND NOT ${WASM_ENABLED})
    duckdb_extension_load(mysql_scanner
            GIT_URL https://github.com/duckdb/duckdb-mysql
            GIT_TAG 90c5072b927f7984e575d136aebeeae0cc5b6518
            APPLY_PATCHES
            SUBMODULES database-connector
            APPLY_PATCHES
            )
endif()
