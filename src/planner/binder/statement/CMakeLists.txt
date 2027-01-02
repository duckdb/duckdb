# Keep membership explicit so unrelated groups retain their cached objects.
set(BIND_STATEMENT_DDL bind_alter.cpp bind_create_table.cpp bind_drop.cpp
                       bind_vacuum.cpp)
set_source_files_properties(${BIND_STATEMENT_DDL} PROPERTIES UNITY_GROUP ddl)

set(BIND_STATEMENT_DML bind_delete.cpp bind_insert.cpp bind_merge_into.cpp
                       bind_update.cpp)
set_source_files_properties(${BIND_STATEMENT_DML} PROPERTIES UNITY_GROUP dml)

set(BIND_STATEMENT_DATABASE
    bind_attach.cpp bind_connect.cpp bind_external_resource.cpp bind_detach.cpp
    bind_transaction.cpp)
set_source_files_properties(${BIND_STATEMENT_DATABASE} PROPERTIES UNITY_GROUP
                                                                  database)

set(BIND_STATEMENT_IO bind_copy_database.cpp bind_export.cpp bind_extension.cpp
                      bind_load.cpp bind_update_extensions.cpp)
set_source_files_properties(${BIND_STATEMENT_IO} PROPERTIES UNITY_GROUP io)

set(BIND_STATEMENT_QUERY
    bind_call.cpp
    bind_execute.cpp
    bind_explain.cpp
    bind_logical_plan.cpp
    bind_pragma.cpp
    bind_prepare.cpp
    bind_select.cpp
    bind_set.cpp
    bind_summarize.cpp
    legacy_case.cpp)
set_source_files_properties(${BIND_STATEMENT_QUERY} PROPERTIES UNITY_GROUP
                                                               query)

set(BIND_STATEMENT_REMOTE bind_remote.cpp remote_bind_analyzer.cpp)
set_source_files_properties(${BIND_STATEMENT_REMOTE} PROPERTIES UNITY_GROUP
                                                                remote)

set_source_files_properties(bind_copy.cpp bind_create.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_bind_statement
  OBJECT
  ${BIND_STATEMENT_DDL}
  ${BIND_STATEMENT_DML}
  ${BIND_STATEMENT_DATABASE}
  ${BIND_STATEMENT_IO}
  ${BIND_STATEMENT_QUERY}
  ${BIND_STATEMENT_REMOTE}
  bind_copy.cpp
  bind_create.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_bind_statement>
    PARENT_SCOPE)
