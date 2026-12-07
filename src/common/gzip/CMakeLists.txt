add_library_unity(duckdb_common_gzip OBJECT crc32.cpp deflate.cpp inflate.cpp
                  gzip_stream.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common_gzip>
    PARENT_SCOPE)
