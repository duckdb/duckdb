add_library_unity(duckdb_common_compression OBJECT compressed_file_handle.cpp
                  compressed_file_reader.cpp compressed_file_writer.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common_compression>
    PARENT_SCOPE)
