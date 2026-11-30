if(NOT MINGW AND NOT ${WASM_ENABLED})
  duckdb_extension_load(delta
            GIT_URL https://github.com/duckdb/duckdb-delta
            GIT_TAG 59af49c03c0f4a24ec31b7f1240e821dab2a7208
            SUBMODULES extension-ci-tools
  )
endif()
