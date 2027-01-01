# Keep membership explicit so unrelated groups retain their cached objects.
set(PHYSICAL_PLAN_JOINS
    plan_any_join.cpp
    plan_asof_join.cpp
    plan_comparison_join.cpp
    plan_cross_product.cpp
    plan_delim_get.cpp
    plan_delim_join.cpp
    plan_nearest_join.cpp
    plan_positional_join.cpp)
set_source_files_properties(${PHYSICAL_PLAN_JOINS} PROPERTIES UNITY_GROUP joins)

set(PHYSICAL_PLAN_SCANS
    plan_column_data_get.cpp
    plan_dummy_scan.cpp
    plan_empty_result.cpp
    plan_filter.cpp
    plan_get.cpp
    plan_unnest.cpp
    plan_expression_get.cpp)
set_source_files_properties(${PHYSICAL_PLAN_SCANS} PROPERTIES UNITY_GROUP scans)

set(PHYSICAL_PLAN_PROJECTIONS plan_aggregate.cpp plan_distinct.cpp
                              plan_pivot.cpp plan_projection.cpp)
set_source_files_properties(${PHYSICAL_PLAN_PROJECTIONS} PROPERTIES UNITY_GROUP
                                                                    projections)

set(PHYSICAL_PLAN_ORDERING
    plan_limit.cpp plan_order.cpp plan_set_operation.cpp plan_sample.cpp
    plan_top_key_filter.cpp plan_top_n.cpp)
set_source_files_properties(${PHYSICAL_PLAN_ORDERING} PROPERTIES UNITY_GROUP
                                                                 ordering)

set(PHYSICAL_PLAN_CTES plan_explain.cpp plan_prepare.cpp plan_secure_view.cpp
                       plan_recursive_cte.cpp plan_cte.cpp)
set_source_files_properties(${PHYSICAL_PLAN_CTES} PROPERTIES UNITY_GROUP ctes)

set(PHYSICAL_PLAN_MODIFICATIONS
    plan_copy_database.cpp
    plan_copy_to_file.cpp
    plan_create_index.cpp
    plan_create_table.cpp
    plan_delete.cpp
    plan_insert.cpp
    plan_merge_into.cpp
    plan_update.cpp)
set_source_files_properties(${PHYSICAL_PLAN_MODIFICATIONS}
                            PROPERTIES UNITY_GROUP modifications)

set(PHYSICAL_PLAN_CATALOG
    plan_create.cpp
    plan_create_secret.cpp
    plan_export.cpp
    plan_alter.cpp
    plan_drop.cpp
    plan_load.cpp
    plan_update_extensions.cpp
    plan_vacuum.cpp)
set_source_files_properties(${PHYSICAL_PLAN_CATALOG} PROPERTIES UNITY_GROUP
                                                                catalog)

set(PHYSICAL_PLAN_SESSION
    plan_pragma.cpp
    plan_set.cpp
    plan_reset.cpp
    plan_attach.cpp
    plan_connect.cpp
    plan_external_resource.cpp
    plan_detach.cpp
    plan_disconnect.cpp
    plan_transaction.cpp)
set_source_files_properties(${PHYSICAL_PLAN_SESSION} PROPERTIES UNITY_GROUP
                                                                session)

set_source_files_properties(plan_window.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_physical_plan
  OBJECT
  ${PHYSICAL_PLAN_JOINS}
  ${PHYSICAL_PLAN_SCANS}
  ${PHYSICAL_PLAN_PROJECTIONS}
  ${PHYSICAL_PLAN_ORDERING}
  ${PHYSICAL_PLAN_CTES}
  ${PHYSICAL_PLAN_MODIFICATIONS}
  ${PHYSICAL_PLAN_CATALOG}
  ${PHYSICAL_PLAN_SESSION}
  plan_window.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_physical_plan>
    PARENT_SCOPE)
