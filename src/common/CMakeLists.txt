if(NOT CLANG_TIDY)
  add_subdirectory(adbc)
endif()

add_subdirectory(allocator)
add_subdirectory(arrow)
add_subdirectory(compression)
add_subdirectory(crypto)
add_subdirectory(enums)
add_subdirectory(exception)
add_subdirectory(gzip)
add_subdirectory(multi_file)
add_subdirectory(operator)
add_subdirectory(progress_bar)
add_subdirectory(tree_renderer)
add_subdirectory(row_operations)
add_subdirectory(serializer)
add_subdirectory(sort)
add_subdirectory(types)
add_subdirectory(util)
add_subdirectory(value_operations)
add_subdirectory(vector)
add_subdirectory(vector_operations)

if(DEBUG_STACKTRACE)
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DDUCKDB_DEBUG_STACKTRACE")
endif()

# Keep membership explicit so unrelated groups retain their cached objects.
set(COMMON_DIAGNOSTICS
    assert.cpp
    exception.cpp
    exception_format_value.cpp
    memory_safety.cpp
    error_data.cpp
    stacktrace.cpp
    symbols.cpp
    windows_util.cpp)
set_source_files_properties(${COMMON_DIAGNOSTICS} PROPERTIES UNITY_GROUP
                                                             diagnostics)
if(WIN32)
  # Keep the using directive in symbols.cpp out of Windows SDK headers.
  set_source_files_properties(symbols.cpp PROPERTIES SKIP_UNITY_BUILD_INCLUSION
                                                     ON)
endif()

set(COMMON_RENDERING
    box_renderer.cpp
    box_renderer_context.cpp
    client_box_renderer_context.cpp
    column_data_collection_render_interface.cpp
    csv_writer.cpp
    printer.cpp
    render_tree.cpp
    tree_renderer.cpp)
set_source_files_properties(${COMMON_RENDERING} PROPERTIES UNITY_GROUP
                                                           rendering)

set(COMMON_FILE_SYSTEMS base_file_system.cpp pipe_file_system.cpp
                        file_system.cpp virtual_file_system.cpp)
set_source_files_properties(${COMMON_FILE_SYSTEMS} PROPERTIES UNITY_GROUP
                                                              file_systems)

set(COMMON_FILE_ACCESS
    file_buffer.cpp filename_pattern.cpp path.cpp hive_partitioning.cpp
    memory_mapped_file.cpp open_file_info.cpp)
set_source_files_properties(${COMMON_FILE_ACCESS} PROPERTIES UNITY_GROUP
                                                             file_access)

set(COMMON_TYPE_UTILITIES
    bind_helpers.cpp
    column_index.cpp
    constants.cpp
    logical_type_info.cpp
    identifier.cpp
    optional_idx.cpp
    bignum.cpp)
set_source_files_properties(${COMMON_TYPE_UTILITIES} PROPERTIES UNITY_GROUP
                                                                type_utilities)

set(COMMON_ENCODING
    checksum.cpp
    crc.cpp
    fsst.cpp
    hash_functions.cpp
    json_document.cpp
    re2_regex.cpp
    string_util.cpp)
set_source_files_properties(${COMMON_ENCODING} PROPERTIES UNITY_GROUP encoding)

set(COMMON_ENCRYPTION encryption_functions.cpp encryption_key_manager.cpp
                      encryption_state.cpp encryption_types.cpp)
set_source_files_properties(${COMMON_ENCRYPTION} PROPERTIES UNITY_GROUP
                                                            encryption)

set(COMMON_RUNTIME
    cgroups.cpp
    process_util.cpp
    partition_selection.cpp
    radix_partitioning.cpp
    random_engine.cpp
    storage_compatibility.cpp
    thread_util.cpp
    time_point.cpp
    clustered_aggregate.cpp)
set_source_files_properties(${COMMON_RUNTIME} PROPERTIES UNITY_GROUP runtime)

set_source_files_properties(local_file_system.cpp types.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_common
  OBJECT
  ${COMMON_DIAGNOSTICS}
  ${COMMON_RENDERING}
  ${COMMON_FILE_SYSTEMS}
  ${COMMON_FILE_ACCESS}
  ${COMMON_TYPE_UTILITIES}
  ${COMMON_ENCODING}
  ${COMMON_ENCRYPTION}
  ${COMMON_RUNTIME}
  local_file_system.cpp
  types.cpp)
target_sources(duckdb_common PRIVATE enum_util.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common>
    PARENT_SCOPE)
