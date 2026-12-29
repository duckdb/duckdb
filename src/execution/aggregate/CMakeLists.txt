add_library_unity(
  duckdb_aggregate
  OBJECT
  aggregate_data.cpp
  aggregate_hashtable.cpp
  aggregate_state_spilling.cpp
  base_aggregate_hashtable.cpp
  perfect_aggregate_hashtable.cpp
  radix_ht_adaptivity.cpp
  radix_ht_config.cpp
  radix_ht_contribution.cpp
  radix_ht_repartition.cpp
  radix_ht_sink.cpp
  radix_ht_source.cpp
  radix_partitioned_hashtable.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_aggregate>
    PARENT_SCOPE)
