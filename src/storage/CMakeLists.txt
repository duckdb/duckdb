add_subdirectory(buffer)
add_subdirectory(checkpoint)
add_subdirectory(compression)
add_subdirectory(external_file_cache)
add_subdirectory(metadata)
add_subdirectory(serialization)
add_subdirectory(statistics)
add_subdirectory(table)

# Keep membership explicit so unrelated groups retain their cached objects.
set(STORAGE_MEMORY
    arena_allocator.cpp buffer_manager.cpp temporary_memory_manager.cpp
    object_cache.cpp standard_buffer_manager.cpp temporary_file_manager.cpp)
set_source_files_properties(${STORAGE_MEMORY} PROPERTIES UNITY_GROUP memory)

set(STORAGE_BLOCKS
    block.cpp block_allocator/block_allocator.cpp data_pointer.cpp
    partial_block_manager.cpp single_file_block_manager.cpp)
set_source_files_properties(${STORAGE_BLOCKS} PROPERTIES UNITY_GROUP blocks)

set(STORAGE_DATABASE
    database_handle.cpp magic_bytes.cpp storage_manager.cpp
    open_file_storage_extension.cpp storage_info.cpp storage_lock.cpp)
set_source_files_properties(${STORAGE_DATABASE} PROPERTIES UNITY_GROUP database)

set(STORAGE_INDEXES index_entry.cpp index.cpp table_index_list.cpp
                    storage_index.cpp)
set_source_files_properties(${STORAGE_INDEXES} PROPERTIES UNITY_GROUP indexes)

set(STORAGE_DURABILITY checkpoint_manager.cpp write_ahead_log.cpp
                       optimistic_data_writer.cpp wal_replay.cpp)
set_source_files_properties(${STORAGE_DURABILITY} PROPERTIES UNITY_GROUP
                                                             durability)

set_source_files_properties(data_table.cpp local_storage.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_storage
  OBJECT
  ${STORAGE_MEMORY}
  ${STORAGE_BLOCKS}
  ${STORAGE_DATABASE}
  ${STORAGE_INDEXES}
  ${STORAGE_DURABILITY}
  data_table.cpp
  local_storage.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_storage>
    PARENT_SCOPE)
