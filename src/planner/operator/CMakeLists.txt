# Keep membership explicit so unrelated groups retain their cached objects.
set(PLANNER_OPERATOR_JOINS
    logical_any_join.cpp
    logical_comparison_join.cpp
    logical_cross_product.cpp
    logical_delim_get.cpp
    logical_dependent_join.cpp
    logical_join.cpp
    logical_nearest_join.cpp
    logical_positional_join.cpp
    logical_unconditional_join.cpp)
set_source_files_properties(${PLANNER_OPERATOR_JOINS} PROPERTIES UNITY_GROUP
                                                                 joins)

set(PLANNER_OPERATOR_SCANS
    logical_column_data_get.cpp
    logical_dummy_scan.cpp
    logical_empty_result.cpp
    logical_expression_get.cpp
    logical_extension_operator.cpp
    logical_get.cpp
    logical_unnest.cpp)
set_source_files_properties(${PLANNER_OPERATOR_SCANS} PROPERTIES UNITY_GROUP
                                                                 scans)

set(PLANNER_OPERATOR_PROJECTIONS
    logical_aggregate.cpp logical_distinct.cpp logical_filter.cpp
    logical_pivot.cpp logical_projection.cpp logical_window.cpp)
set_source_files_properties(${PLANNER_OPERATOR_PROJECTIONS}
                            PROPERTIES UNITY_GROUP projections)

set(PLANNER_OPERATOR_ORDERING
    logical_limit.cpp logical_order.cpp logical_sample.cpp
    logical_set_operation.cpp logical_top_key_filter.cpp logical_top_n.cpp)
set_source_files_properties(${PLANNER_OPERATOR_ORDERING} PROPERTIES UNITY_GROUP
                                                                    ordering)

set(PLANNER_OPERATOR_CTES
    logical_cteref.cpp logical_explain.cpp logical_prepare.cpp
    logical_recursive_cte.cpp logical_materialized_cte.cpp
    logical_secure_view.cpp)
set_source_files_properties(${PLANNER_OPERATOR_CTES} PROPERTIES UNITY_GROUP
                                                                ctes)

set(PLANNER_OPERATOR_MODIFICATIONS
    logical_copy_to_file.cpp
    logical_copy_database.cpp
    logical_create_index.cpp
    logical_create_table.cpp
    logical_delete.cpp
    logical_insert.cpp
    logical_merge_into.cpp
    logical_update.cpp)
set_source_files_properties(${PLANNER_OPERATOR_MODIFICATIONS}
                            PROPERTIES UNITY_GROUP modifications)

set(PLANNER_OPERATOR_CATALOG
    logical_create.cpp
    logical_export.cpp
    logical_alter.cpp
    logical_drop.cpp
    logical_load.cpp
    logical_update_extensions.cpp
    logical_trigger.cpp
    logical_vacuum.cpp)
set_source_files_properties(${PLANNER_OPERATOR_CATALOG} PROPERTIES UNITY_GROUP
                                                                   catalog)

set(PLANNER_OPERATOR_SESSION
    logical_pragma.cpp
    logical_set.cpp
    logical_reset.cpp
    logical_attach.cpp
    logical_connect.cpp
    logical_external_resource.cpp
    logical_detach.cpp
    logical_disconnect.cpp
    logical_transaction.cpp)
set_source_files_properties(${PLANNER_OPERATOR_SESSION} PROPERTIES UNITY_GROUP
                                                                   session)

add_library_unity(
  duckdb_planner_operator
  OBJECT
  ${PLANNER_OPERATOR_JOINS}
  ${PLANNER_OPERATOR_SCANS}
  ${PLANNER_OPERATOR_PROJECTIONS}
  ${PLANNER_OPERATOR_ORDERING}
  ${PLANNER_OPERATOR_CTES}
  ${PLANNER_OPERATOR_MODIFICATIONS}
  ${PLANNER_OPERATOR_CATALOG}
  ${PLANNER_OPERATOR_SESSION})
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_planner_operator>
    PARENT_SCOPE)
