add_subdirectory(compressed_materialization)
add_subdirectory(duplicate_eliminated_domain)
add_subdirectory(join_order)
add_subdirectory(matcher)
add_subdirectory(pullup)
add_subdirectory(pushdown)
add_subdirectory(relation_statistics)
add_subdirectory(rule)
add_subdirectory(statistics)

# Keep membership explicit so unrelated groups retain their cached objects.
set(OPTIMIZER_AGGREGATE_REWRITES
    aggregate_filter_extractor.cpp
    aggregate_rewrite.cpp
    aggregate_function_rewriter.cpp
    aggregate_reuse.cpp
    common_aggregate_optimizer.cpp
    grouping_sets_optimizer.cpp
    aggregate_rewrite_helper.cpp
    remove_duplicate_groups.cpp)
set_source_files_properties(${OPTIMIZER_AGGREGATE_REWRITES}
                            PROPERTIES UNITY_GROUP aggregate_rewrites)

set(OPTIMIZER_AGGREGATE_PLACEMENT
    apply_functional_dependencies.cpp
    group_by_top_key.cpp
    materialized_aggregate_reuse.cpp
    multi_stage_aggregate_rewriter.cpp
    partial_aggregate_pushdown.cpp
    scalar_aggregate_merger.cpp
    self_join_aggregate.cpp
    set_operation_aggregate.cpp)
set_source_files_properties(${OPTIMIZER_AGGREGATE_PLACEMENT}
                            PROPERTIES UNITY_GROUP aggregate_placement)

set(OPTIMIZER_JOIN_REWRITES
    build_probe_side_optimizer.cpp
    deliminator.cpp
    mark_join_simplifier.cpp
    nearest_join_ranking.cpp
    nearest_join_top_n.cpp
    join_simplification.cpp
    join_elimination.cpp
    join_to_semi_join.cpp
    join_build_properties.cpp
    recursive_join_planning.cpp
    disjunctive_join_rewriter.cpp
    runtime_filter_cast.cpp)
set_source_files_properties(${OPTIMIZER_JOIN_REWRITES} PROPERTIES UNITY_GROUP
                                                                  join_rewrites)

set(OPTIMIZER_CTE
    common_subplan_optimizer.cpp
    cte_filter_helpers.cpp
    cte_definition_scope.cpp
    cte_join_filter_collector.cpp
    cte_join_filter_pusher.cpp
    cte_runtime_filter_pushdown.cpp
    cte_inlining.cpp)
set_source_files_properties(${OPTIMIZER_CTE} PROPERTIES UNITY_GROUP cte)

set(OPTIMIZER_FILTERS
    constant_or_null_simplification.cpp
    constant_propagation.cpp
    empty_result_pullup.cpp
    filter_statistics.cpp
    filter_combiner.cpp
    filter_pullup.cpp
    filter_pushdown.cpp
    filter_pushdown_guarantees.cpp
    in_clause_rewriter.cpp
    regex_range_filter.cpp)
set_source_files_properties(${OPTIMIZER_FILTERS} PROPERTIES UNITY_GROUP filters)

set(OPTIMIZER_COLUMNS
    column_binding_replacer.cpp
    column_lifetime_analyzer.cpp
    column_origin.cpp
    relation_properties.cpp
    relation_properties_aliases.cpp
    remove_unused_columns.cpp
    removed_subtree_effects.cpp
    projection_pullup.cpp
    projection_placement.cpp)
set_source_files_properties(${OPTIMIZER_COLUMNS} PROPERTIES UNITY_GROUP columns)

set(OPTIMIZER_EXPRESSIONS
    compressed_materialization.cpp
    cse_optimizer.cpp
    expression_heuristics.cpp
    expression_rewriter.cpp
    type_pushdown.cpp
    scalar_fn_pushdown.cpp
    unnest_rewriter.cpp)
set_source_files_properties(${OPTIMIZER_EXPRESSIONS} PROPERTIES UNITY_GROUP
                                                                expressions)

set(OPTIMIZER_ORDERING
    remove_redundant_distinct.cpp
    remove_redundant_order.cpp
    remove_redundant_order_keys.cpp
    limit_pushdown.cpp
    topn_optimizer.cpp
    topn_window_elimination.cpp
    sampling_pushdown.cpp)
set_source_files_properties(${OPTIMIZER_ORDERING} PROPERTIES UNITY_GROUP
                                                             ordering)

set(OPTIMIZER_WINDOW_REWRITES window_fusion.cpp window_join_pushdown.cpp
                              window_self_join.cpp row_number_rewriter.cpp)
set_source_files_properties(${OPTIMIZER_WINDOW_REWRITES}
                            PROPERTIES UNITY_GROUP window_rewrites)

set(OPTIMIZER_MATERIALIZATION_STATISTICS
    late_materialization.cpp late_materialization_helper.cpp
    partition_filter_statistics.cpp partitioned_execution.cpp
    row_group_pruner.cpp statistics_propagator.cpp)
set_source_files_properties(${OPTIMIZER_MATERIALIZATION_STATISTICS}
                            PROPERTIES UNITY_GROUP materialization_statistics)

set_source_files_properties(optimizer.cpp join_filter_pushdown_optimizer.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_optimizer
  OBJECT
  ${OPTIMIZER_AGGREGATE_REWRITES}
  ${OPTIMIZER_AGGREGATE_PLACEMENT}
  ${OPTIMIZER_JOIN_REWRITES}
  ${OPTIMIZER_CTE}
  ${OPTIMIZER_FILTERS}
  ${OPTIMIZER_COLUMNS}
  ${OPTIMIZER_EXPRESSIONS}
  ${OPTIMIZER_ORDERING}
  ${OPTIMIZER_WINDOW_REWRITES}
  ${OPTIMIZER_MATERIALIZATION_STATISTICS}
  optimizer.cpp
  join_filter_pushdown_optimizer.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_optimizer>
    PARENT_SCOPE)
