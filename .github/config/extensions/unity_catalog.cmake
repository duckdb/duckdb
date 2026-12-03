if(NOT MINGW AND NOT ${WASM_ENABLED} AND NOT ${MUSL_ENABLED})
  duckdb_extension_load(unity_catalog
            GIT_URL https://github.com/duckdb/unity_catalog
            GIT_TAG 261d2e00aeaa5ffbc961bd7050244df67793ddf5
            LOAD_TESTS
  )
endif()
