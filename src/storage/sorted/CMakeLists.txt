add_library_unity(
  duckdb_sorted_storage
  OBJECT
  sort_key.cpp
  sort_metadata.cpp
  sort_maintenance.cpp
  sort_observation.cpp
  vacuum_sort.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_sorted_storage>
    PARENT_SCOPE)
