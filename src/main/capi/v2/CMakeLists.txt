# Keep membership explicit so unrelated groups retain their cached objects.
set(CAPI_V2_CORE
    capi_v2.cpp
    capi_v2_stubs.cpp
    capi_v2_arena.cpp
    capi_v2_environment.cpp
    capi_v2_error.cpp
    capi_v2_factory.cpp
    capi_v2_identifier.cpp
    capi_v2_qname.cpp
    capi_v2_tokenizer.cpp
    capi_v2_utf8.cpp)
set_source_files_properties(${CAPI_V2_CORE} PROPERTIES UNITY_GROUP core)

set(CAPI_V2_CONNECTIONS
    capi_v2_config.cpp
    capi_v2_connection.cpp
    capi_v2_custom_option.cpp
    capi_v2_instance.cpp
    capi_v2_log_sink.cpp
    capi_v2_logging.cpp
    capi_v2_option.cpp
    capi_v2_query_metrics.cpp
    capi_v2_object_cache.cpp
    capi_v2_context_state.cpp)
set_source_files_properties(${CAPI_V2_CONNECTIONS} PROPERTIES UNITY_GROUP
                                                              connections)

set(CAPI_V2_QUERIES capi_v2_prepared_statement.cpp capi_v2_replacement_scan.cpp
                    capi_v2_result.cpp capi_v2_statement.cpp capi_v2_stats.cpp)
set_source_files_properties(${CAPI_V2_QUERIES} PROPERTIES UNITY_GROUP queries)

set(CAPI_V2_VALUES
    capi_v2_arrow.cpp
    capi_v2_expression.cpp
    capi_v2_column_data_collection.cpp
    capi_v2_custom_type.cpp
    capi_v2_data_chunk.cpp
    capi_v2_logical_type.cpp
    capi_v2_value.cpp
    capi_v2_vector.cpp)
set_source_files_properties(${CAPI_V2_VALUES} PROPERTIES UNITY_GROUP values)

set(CAPI_V2_CATALOG
    capi_v2_catalog.cpp capi_v2_extension.cpp capi_v2_index_type.cpp
    capi_v2_schema.cpp capi_v2_secret.cpp capi_v2_vcatalog.cpp)
set_source_files_properties(${CAPI_V2_CATALOG} PROPERTIES UNITY_GROUP catalog)

set(CAPI_V2_IO
    capi_v2_crypto.cpp capi_v2_data_source.cpp capi_v2_file_system.cpp
    capi_v2_operator.cpp capi_v2_virtual_file_system.cpp)
set_source_files_properties(${CAPI_V2_IO} PROPERTIES UNITY_GROUP io)

set(CAPI_V2_FUNCTION_METADATA
    capi_v2_func.cpp capi_v2_func_docs.cpp capi_v2_func_macro.cpp
    capi_v2_func_pragma.cpp capi_v2_func_properties.cpp
    capi_v2_func_signature.cpp)
set_source_files_properties(${CAPI_V2_FUNCTION_METADATA}
                            PROPERTIES UNITY_GROUP function_metadata)

set(CAPI_V2_FUNCTION_CALLBACKS capi_v2_func_aggregate.cpp capi_v2_func_cast.cpp
                               capi_v2_func_copy.cpp capi_v2_func_scalar.cpp)
set_source_files_properties(${CAPI_V2_FUNCTION_CALLBACKS}
                            PROPERTIES UNITY_GROUP function_callbacks)

set_source_files_properties(capi_v2_func_table.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

set_source_files_properties(capi_v2_compression.cpp PROPERTIES UNITY_GROUP
                                                               compression)

set_source_files_properties(capi_v2_memory.cpp PROPERTIES UNITY_GROUP memory)

add_library_unity(
  duckdb_main_capi_v2
  OBJECT
  ${CAPI_V2_CORE}
  ${CAPI_V2_CONNECTIONS}
  ${CAPI_V2_QUERIES}
  ${CAPI_V2_VALUES}
  ${CAPI_V2_CATALOG}
  ${CAPI_V2_IO}
  ${CAPI_V2_FUNCTION_METADATA}
  ${CAPI_V2_FUNCTION_CALLBACKS}
  capi_v2_compression.cpp
  capi_v2_memory.cpp
  capi_v2_func_table.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_main_capi_v2>
    PARENT_SCOPE)
