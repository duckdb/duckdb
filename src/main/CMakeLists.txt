if(NOT CLANG_TIDY)
  add_subdirectory(capi)
endif()
add_subdirectory(extension)
add_subdirectory(http)
add_subdirectory(profiler)
add_subdirectory(secret)
add_subdirectory(settings)
add_subdirectory(buffered_data)

if(FORCE_QUERY_LOG)
  add_definitions(-DDUCKDB_FORCE_QUERY_LOG="\""${FORCE_QUERY_LOG}"\"")
endif()

# Keep membership explicit so unrelated groups retain their cached objects.
set(MAIN_DATABASE_SETUP
    attached_database.cpp database_file_path_manager.cpp
    database_path_and_type.cpp database_manager.cpp db_instance_cache.cpp
    valid_checker.cpp)
set_source_files_properties(${MAIN_DATABASE_SETUP} PROPERTIES UNITY_GROUP
                                                              database_setup)

set(MAIN_CONNECTION appender.cpp client_data.cpp client_verify.cpp
                    connection_manager.cpp connection.cpp)
set_source_files_properties(${MAIN_CONNECTION} PROPERTIES UNITY_GROUP
                                                          connection)

set(MAIN_SETTINGS client_config.cpp config.cpp error_manager.cpp context.cpp
                  os_util.cpp user_settings.cpp)
set_source_files_properties(${MAIN_SETTINGS} PROPERTIES UNITY_GROUP settings)

set(MAIN_STATEMENTS
    parse_iterator.cpp parser_context.cpp statement_iterator.cpp
    prepared_statement.cpp prepared_statement_data.cpp)
set_source_files_properties(${MAIN_STATEMENTS} PROPERTIES UNITY_GROUP
                                                          statements)

set(MAIN_EXTENSIONS
    external_resource_type_registry.cpp external_resources_manager.cpp
    extension.cpp extension_callback_manager.cpp extension_install_info.cpp
    extension_manager.cpp)
set_source_files_properties(${MAIN_EXTENSIONS} PROPERTIES UNITY_GROUP
                                                          extensions)

set(MAIN_RESULTS
    query_profiler.cpp
    query_result.cpp
    query_result_stream.cpp
    result_format.cpp
    result_set_manager.cpp
    result_unit.cpp
    retained_result_collection.cpp)
set_source_files_properties(${MAIN_RESULTS} PROPERTIES UNITY_GROUP results)

set_source_files_properties(
  client_context.cpp client_context_execution.cpp database.cpp
  PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_main
  OBJECT
  ${MAIN_DATABASE_SETUP}
  ${MAIN_CONNECTION}
  ${MAIN_SETTINGS}
  ${MAIN_STATEMENTS}
  ${MAIN_EXTENSIONS}
  ${MAIN_RESULTS}
  client_context.cpp
  client_context_execution.cpp
  database.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_main>
    PARENT_SCOPE)
