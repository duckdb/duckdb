# Keep membership explicit so unrelated groups retain their cached objects.
set(PARSER_PEG_TRANSFORMER_DISPATCH
    peg_transformer.cpp peg_transformer_factory.cpp transform_frame_plan.cpp
    transform_common.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_DISPATCH}
                            PROPERTIES UNITY_GROUP dispatch)

set(PARSER_PEG_TRANSFORMER_DDL
    transform_alter.cpp
    transform_comment.cpp
    transform_create_index.cpp
    transform_create_schema.cpp
    transform_create_sequence.cpp
    transform_create_table.cpp
    transform_create_trigger.cpp
    transform_create_view.cpp
    transform_drop.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_DDL} PROPERTIES UNITY_GROUP
                                                                     ddl)

set(PARSER_PEG_TRANSFORMER_DML
    transform_delete.cpp transform_insert.cpp transform_merge_into.cpp
    transform_match_recognize.cpp transform_pivot.cpp transform_update.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_DML} PROPERTIES UNITY_GROUP
                                                                     dml)

set(PARSER_PEG_TRANSFORMER_CATALOG_OBJECTS
    transform_create_macro.cpp transform_create_secret.cpp
    transform_create_type.cpp transform_describe.cpp transform_use.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_CATALOG_OBJECTS}
                            PROPERTIES UNITY_GROUP catalog_objects)

set(PARSER_PEG_TRANSFORMER_DATABASE
    transform_analyze.cpp
    transform_attach.cpp
    transform_checkpoint.cpp
    transform_connect.cpp
    transform_external_resource.cpp
    transform_external_resource_source.cpp
    transform_detach.cpp
    transform_transaction.cpp
    transform_vacuum.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_DATABASE}
                            PROPERTIES UNITY_GROUP database)

set(PARSER_PEG_TRANSFORMER_STATEMENTS
    transform_call.cpp
    transform_deallocate.cpp
    transform_execute.cpp
    transform_explain.cpp
    transform_pragma.cpp
    transform_prepare.cpp
    transform_set.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_STATEMENTS}
                            PROPERTIES UNITY_GROUP statements)

set(PARSER_PEG_TRANSFORMER_IO
    transform_copy.cpp transform_export.cpp transform_generic_copy_option.cpp
    transform_load.cpp)
set_source_files_properties(${PARSER_PEG_TRANSFORMER_IO} PROPERTIES UNITY_GROUP
                                                                    io)

set_source_files_properties(
  transform_generated_trampoline.cpp transform_expression.cpp
  transform_select.cpp PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_parser_peg_transformer
  OBJECT
  ${PARSER_PEG_TRANSFORMER_DISPATCH}
  ${PARSER_PEG_TRANSFORMER_DDL}
  ${PARSER_PEG_TRANSFORMER_DML}
  ${PARSER_PEG_TRANSFORMER_CATALOG_OBJECTS}
  ${PARSER_PEG_TRANSFORMER_DATABASE}
  ${PARSER_PEG_TRANSFORMER_STATEMENTS}
  ${PARSER_PEG_TRANSFORMER_IO}
  transform_generated_trampoline.cpp
  transform_expression.cpp
  transform_select.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_parser_peg_transformer>
    PARENT_SCOPE)
