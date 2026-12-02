add_library_unity(duckdb_common_compression OBJECT compression_codec.cpp
                  compressed_file_reader.cpp gzip_codec.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common_compression>
    PARENT_SCOPE)
