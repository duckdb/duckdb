# Keep membership explicit so unrelated groups retain their cached objects.
set(TABLE_SYSTEM_CATALOG
    duckdb_columns.cpp
    duckdb_constraints.cpp
    duckdb_databases.cpp
    duckdb_dependencies.cpp
    duckdb_indexes.cpp
    duckdb_schemas.cpp
    duckdb_sequences.cpp
    duckdb_triggers.cpp
    duckdb_tables.cpp
    duckdb_views.cpp)
set_source_files_properties(${TABLE_SYSTEM_CATALOG} PROPERTIES UNITY_GROUP
                                                               catalog)

set(TABLE_SYSTEM_FUNCTIONS
    duckdb_coordinate_systems.cpp
    duckdb_dialects.cpp
    duckdb_grammar_extensions.cpp
    duckdb_functions.cpp
    duckdb_keywords.cpp
    duckdb_index_types.cpp
    system_catalog_scanner.cpp
    duckdb_types.cpp)
set_source_files_properties(${TABLE_SYSTEM_FUNCTIONS} PROPERTIES UNITY_GROUP
                                                                 functions)

set(TABLE_SYSTEM_EXTENSIONS
    duckdb_extension_repositories.cpp duckdb_extensions.cpp
    duckdb_file_systems.cpp duckdb_storage_extensions.cpp
    duckdb_replacement_scans.cpp)
set_source_files_properties(${TABLE_SYSTEM_EXTENSIONS} PROPERTIES UNITY_GROUP
                                                                  extensions)

set(TABLE_SYSTEM_RESOURCES
    create_external_resource.cpp
    external_resource_types.cpp
    external_resources.cpp
    duckdb_secrets.cpp
    duckdb_which_secret.cpp
    duckdb_secret_type_parameters.cpp
    duckdb_secret_types.cpp)
set_source_files_properties(${TABLE_SYSTEM_RESOURCES} PROPERTIES UNITY_GROUP
                                                                 resources)

set(TABLE_SYSTEM_MONITORING
    duckdb_connection_count.cpp
    duckdb_approx_database_count.cpp
    duckdb_external_file_cache.cpp
    duckdb_live_query_metrics.cpp
    duckdb_memory.cpp
    duckdb_eviction_queues.cpp
    duckdb_metrics.cpp
    duckdb_temporary_files.cpp)
set_source_files_properties(${TABLE_SYSTEM_MONITORING} PROPERTIES UNITY_GROUP
                                                                  monitoring)

set(TABLE_SYSTEM_SETTINGS_LOGGING
    duckdb_log.cpp
    duckdb_log_contexts.cpp
    duckdb_log_sink_types.cpp
    duckdb_log_types.cpp
    duckdb_optimizers.cpp
    duckdb_prepared_statements.cpp
    duckdb_settings.cpp
    duckdb_variables.cpp
    enable_profiling.cpp
    logging_utils.cpp)
set_source_files_properties(${TABLE_SYSTEM_SETTINGS_LOGGING}
                            PROPERTIES UNITY_GROUP settings_logging)

set(TABLE_SYSTEM_PRAGMAS
    pragma_collations.cpp
    pragma_database_size.cpp
    pragma_metadata_info.cpp
    pragma_storage_info.cpp
    pragma_table_info.cpp
    pragma_table_sample.cpp
    pragma_user_agent.cpp
    test_all_types.cpp
    test_vector_types.cpp)
set_source_files_properties(${TABLE_SYSTEM_PRAGMAS} PROPERTIES UNITY_GROUP
                                                               pragmas)

add_library_unity(
  duckdb_table_func_system
  OBJECT
  ${TABLE_SYSTEM_CATALOG}
  ${TABLE_SYSTEM_FUNCTIONS}
  ${TABLE_SYSTEM_EXTENSIONS}
  ${TABLE_SYSTEM_RESOURCES}
  ${TABLE_SYSTEM_MONITORING}
  ${TABLE_SYSTEM_SETTINGS_LOGGING}
  ${TABLE_SYSTEM_PRAGMAS})
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_table_func_system>
    PARENT_SCOPE)
