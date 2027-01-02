add_subdirectory(variant)

# Keep membership explicit so unrelated groups retain their cached objects.
set(STORAGE_TABLE_COLUMN_SCAN
    column_data.cpp
    column_segment.cpp
    row_id_column_data.cpp
    row_number_column_data.cpp
    scan_state.cpp
    standard_column_data.cpp
    validity_column_data.cpp)
set_source_files_properties(${STORAGE_TABLE_COLUMN_SCAN} PROPERTIES UNITY_GROUP
                                                                    column_scan)

set(STORAGE_TABLE_NESTED_COLUMNS
    geo_column_data.cpp array_column_data.cpp list_column_data.cpp
    struct_column_data.cpp variant_column_data.cpp)
set_source_files_properties(${STORAGE_TABLE_NESTED_COLUMNS}
                            PROPERTIES UNITY_GROUP nested_columns)

set(STORAGE_TABLE_CHECKPOINT
    column_checkpoint_state.cpp column_data_checkpointer.cpp
    in_memory_checkpoint.cpp per_column_metadata_blocks.cpp
    persistent_table_data.cpp)
set_source_files_properties(${STORAGE_TABLE_CHECKPOINT} PROPERTIES UNITY_GROUP
                                                                   checkpoint)

set(STORAGE_TABLE_ROW_GROUPS chunk_info.cpp row_group_reorderer.cpp
                             row_version_manager.cpp table_statistics.cpp)
set_source_files_properties(${STORAGE_TABLE_ROW_GROUPS} PROPERTIES UNITY_GROUP
                                                                   row_groups)

set_source_files_properties(
  row_group.cpp row_group_collection.cpp update_segment.cpp
  PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_storage_table
  OBJECT
  ${STORAGE_TABLE_COLUMN_SCAN}
  ${STORAGE_TABLE_NESTED_COLUMNS}
  ${STORAGE_TABLE_CHECKPOINT}
  ${STORAGE_TABLE_ROW_GROUPS}
  row_group.cpp
  row_group_collection.cpp
  update_segment.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_storage_table>
    PARENT_SCOPE)
