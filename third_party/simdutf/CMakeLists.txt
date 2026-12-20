include_directories(include)

add_library(duckdb_simdutf STATIC simdutf.cpp)

set_target_properties(duckdb_simdutf PROPERTIES EXPORT_NAME
                                                duckdb_duckdb_simdutf)

install(TARGETS duckdb_simdutf
        EXPORT "${DUCKDB_EXPORT_SET}"
        LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
        ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")

disable_target_warnings(duckdb_simdutf)
