if (NOT DEFINED LANCE_ENABLED)
    set(LANCE_ENABLED ON)
endif()
# lance cannot write datasets to absolute Windows paths yet, so its tests fail on Windows
if (NOT WIN32)
    set(LOAD_LANCE_TESTS "LOAD_TESTS")
else()
    set(LOAD_LANCE_TESTS "")
endif()
if (LANCE_ENABLED AND NOT MINGW AND NOT ${WASM_ENABLED})
    duckdb_extension_load(lance
            GIT_URL https://github.com/lance-format/lance-duckdb
            GIT_TAG f122dac034d5fa4c6b4cd98f42871f1ebd7f2bb6
            APPLY_PATCHES
            SUBMODULES extension-ci-tools
            ${LOAD_LANCE_TESTS}
    )
endif()
