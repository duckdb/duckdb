# Keep membership explicit so unrelated groups retain their cached objects.
set(PARSED_DATA_ALTER
    alter_info.cpp
    alter_scalar_function_info.cpp
    alter_table_function_info.cpp
    alter_table_info.cpp
    alter_database_info.cpp
    alter_macro_info.cpp
    alter_schema_info.cpp
    comment_on_column_info.cpp)
set_source_files_properties(${PARSED_DATA_ALTER} PROPERTIES UNITY_GROUP alter)

set(PARSED_DATA_CREATE_FUNCTIONS
    create_function_info.cpp
    create_aggregate_function_info.cpp
    create_copy_function_info.cpp
    create_macro_info.cpp
    create_pragma_function_info.cpp
    create_scalar_function_info.cpp
    create_table_function_info.cpp
    create_window_function_info.cpp)
set_source_files_properties(${PARSED_DATA_CREATE_FUNCTIONS}
                            PROPERTIES UNITY_GROUP create_functions)

set(PARSED_DATA_CREATE_OBJECTS
    create_info.cpp
    create_index_info.cpp
    create_coordinate_system_info.cpp
    create_secret_info.cpp
    create_sequence_info.cpp
    create_trigger_info.cpp
    create_schema_info.cpp
    create_table_info.cpp
    create_type_info.cpp
    create_view_info.cpp)
set_source_files_properties(${PARSED_DATA_CREATE_OBJECTS}
                            PROPERTIES UNITY_GROUP create_objects)

set(PARSED_DATA_DATABASE
    attach_info.cpp connect_info.cpp external_resource_options.cpp
    detach_info.cpp disconnect_info.cpp transaction_info.cpp)
set_source_files_properties(${PARSED_DATA_DATABASE} PROPERTIES UNITY_GROUP
                                                               database)

set(PARSED_DATA_STATEMENTS
    copy_info.cpp
    drop_info.cpp
    exported_table_data.cpp
    extra_drop_info.cpp
    load_info.cpp
    sample_options.cpp
    parse_info.cpp
    pragma_info.cpp
    vacuum_info.cpp)
set_source_files_properties(${PARSED_DATA_STATEMENTS} PROPERTIES UNITY_GROUP
                                                                 statements)

add_library_unity(
  duckdb_parsed_data
  OBJECT
  ${PARSED_DATA_ALTER}
  ${PARSED_DATA_CREATE_FUNCTIONS}
  ${PARSED_DATA_CREATE_OBJECTS}
  ${PARSED_DATA_DATABASE}
  ${PARSED_DATA_STATEMENTS})
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_parsed_data>
    PARENT_SCOPE)
