# Group by subsystem so a test edit only rebuilds related tests.
set(TEST_COMMON_MEMORY
    test_arena_allocator.cpp
    test_column_data_allocator.cpp
    test_buffer_ptr.cpp
    test_file_buffer_handle_group.cpp
    test_allocator_debug_info.cpp
    test_buffer_pool_reservation.cpp
    test_jemalloc_tcache.cpp
    test_temporary_memory_manager.cpp
    test_tuple_data_allocation.cpp)
set_source_files_properties(${TEST_COMMON_MEMORY} PROPERTIES UNITY_GROUP memory)

set(TEST_COMMON_CONTAINERS
    test_cow_ptr.cpp
    test_lru_cache.cpp
    test_minmax_n_heap.cpp
    test_optional_idx.cpp
    test_shared_ptr.cpp
    test_checked_integer.cpp
    test_random_engine.cpp
    test_reservoir_sample.cpp)
set_source_files_properties(${TEST_COMMON_CONTAINERS} PROPERTIES UNITY_GROUP
                                                                 containers)

set(TEST_COMMON_FILES
    caching_test_utils.cpp
    test_async_file_writer.cpp
    test_file_system.cpp
    test_external_file_cache.cpp
    test_csv_error_handler.cpp
    test_csv_value_parser.cpp
    test_parse_memory_limit_slurm.cpp
    test_storage_fuzz.cpp)
set_source_files_properties(${TEST_COMMON_FILES} PROPERTIES UNITY_GROUP files)

set(TEST_COMMON_HTTP
    test_http_patch_request.cpp test_http_transport_manager.cpp
    test_http_retry_budget.cpp test_httplib_download.cpp
    test_httplib_header_length.cpp test_httplib_sigpipe.cpp)
set_source_files_properties(${TEST_COMMON_HTTP} PROPERTIES UNITY_GROUP http)

set(TEST_COMMON_ENCODING
    test_bitpacking.cpp
    test_bloom_filter.cpp
    test_checksum.cpp
    test_count_zeros.cpp
    test_crc.cpp
    test_fsst.cpp
    test_deflate.cpp
    test_hyperlog.cpp
    test_hugeint_constexpr.cpp
    test_numeric_utils.cpp
    test_swar.cpp
    test_aggregate_hll.cpp)
set_source_files_properties(${TEST_COMMON_ENCODING} PROPERTIES UNITY_GROUP
                                                               encoding)

set(TEST_COMMON_PARSER
    test_columnref_expression.cpp
    test_literal.cpp
    test_parse_expression.cpp
    test_parse_load_statement.cpp
    test_parse_external_resource_source.cpp
    test_parse_logical_type.cpp
    test_parser_statement.cpp
    test_table_binding.cpp
    test_sorted_keys.cpp
    test_value_to_expression.cpp)
set_source_files_properties(${TEST_COMMON_PARSER} PROPERTIES UNITY_GROUP parser)

set(TEST_COMMON_VALUES
    test_cast.cpp
    test_geometry_extent.cpp
    test_list_stats.cpp
    test_map_value.cpp
    test_map_value_entries.cpp
    test_string_stats.cpp
    test_logical_type_is_complete.cpp
    test_logical_type_immutable.cpp
    test_type_visitor.cpp
    test_value_to_sql_string.cpp
    test_wide_decimal_cast.cpp)
set_source_files_properties(${TEST_COMMON_VALUES} PROPERTIES UNITY_GROUP values)

set(TEST_COMMON_VECTORS
    test_dictionary_hash_cache.cpp
    test_vector_hash.cpp
    test_column_data_append.cpp
    test_column_data_compact.cpp
    test_shared_child_vector.cpp
    test_validity_mask_slice_in_place.cpp
    test_vector_buffer_validity.cpp
    test_vector_to_string.cpp
    test_lazy_vector.cpp)
set_source_files_properties(${TEST_COMMON_VECTORS} PROPERTIES UNITY_GROUP
                                                              vectors)

set(TEST_COMMON_STRINGS
    test_encode_truncated_utf8.cpp
    test_glob_invalid_utf8.cpp
    test_string_comparison.cpp
    test_utf.cpp
    test_strftime.cpp
    test_string_util.cpp
    test_substring_oob.cpp
    test_utf8_codepoint_oob.cpp)
set_source_files_properties(${TEST_COMMON_STRINGS} PROPERTIES UNITY_GROUP
                                                              strings)

set(TEST_COMMON_VARIANTS test_variant_cast.cpp test_variant_normalize.cpp
                         test_variant_size.cpp test_variant_writer.cpp)
set_source_files_properties(${TEST_COMMON_VARIANTS} PROPERTIES UNITY_GROUP
                                                               variants)

set(TEST_COMMON_EXECUTION
    test_managed_async_task_queue.cpp
    test_hashed_sort.cpp
    test_expression_executor.cpp
    test_scalar_executor.cpp
    test_time_point.cpp
    test_test_runner.cpp
    test_pipeline_broadcast_exchange.cpp
    test_recursive_cte_metrics.cpp
    test_scan_affinity.cpp
    test_versioning_utils.cpp
    test_thread_stack_size.cpp)
set_source_files_properties(${TEST_COMMON_EXECUTION} PROPERTIES UNITY_GROUP
                                                                execution)

set_source_files_properties(
  test_radix_ht_sink.cpp test_caching_file_system_wrapper.cpp
  PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  test_common
  OBJECT
  ${TEST_COMMON_MEMORY}
  ${TEST_COMMON_CONTAINERS}
  ${TEST_COMMON_FILES}
  ${TEST_COMMON_HTTP}
  ${TEST_COMMON_ENCODING}
  ${TEST_COMMON_PARSER}
  ${TEST_COMMON_VALUES}
  ${TEST_COMMON_VECTORS}
  ${TEST_COMMON_STRINGS}
  ${TEST_COMMON_VARIANTS}
  ${TEST_COMMON_EXECUTION}
  test_radix_ht_sink.cpp
  test_caching_file_system_wrapper.cpp)

# Keep platform semaphore headers separate from DuckDB using-directives.
target_sources(test_common PRIVATE test_concurrentqueue.cpp)

# Host-bound tests use binder symbols that a static shell with no SQL callers
# can omit.
if(TARGET duckdb_sorted_storage)
  list(APPEND UNITTEST_OBJECT_FILES $<TARGET_OBJECTS:duckdb_sorted_storage>)
else()
  target_sources(
    test_common PRIVATE "${PROJECT_SOURCE_DIR}/src/storage/sorted/sort_key.cpp")
endif()

set(UNITTEST_OBJECT_FILES
    ${UNITTEST_OBJECT_FILES} $<TARGET_OBJECTS:test_common>
    PARENT_SCOPE)
