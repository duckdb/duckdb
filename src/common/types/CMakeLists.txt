add_subdirectory(column)
add_subdirectory(row)
add_subdirectory(variant)

# Keep membership explicit so unrelated groups retain their cached objects.
set(COMMON_TYPES_NUMERIC decimal.cpp hugeint.cpp uhugeint.cpp uuid.cpp
                         bignum.cpp bignum_decimal.cpp)
set_source_files_properties(${COMMON_TYPES_NUMERIC} PROPERTIES UNITY_GROUP
                                                               numeric)

set(COMMON_TYPES_TEMPORAL date.cpp interval.cpp timestamp.cpp time.cpp)
set_source_files_properties(${COMMON_TYPES_TEMPORAL} PROPERTIES UNITY_GROUP
                                                                temporal)

set(COMMON_TYPES_ENCODING
    bit.cpp
    blob.cpp
    cast_helpers.cpp
    hash.cpp
    hyperloglog.cpp
    string_heap.cpp
    string_type.cpp)
set_source_files_properties(${COMMON_TYPES_ENCODING} PROPERTIES UNITY_GROUP
                                                                encoding)

set(COMMON_TYPES_VECTOR_STORAGE
    batched_data_collection.cpp
    data_chunk.cpp
    list_segment.cpp
    selection_vector.cpp
    validity_mask.cpp
    vector_cache.cpp
    vector_constants.cpp)
set_source_files_properties(${COMMON_TYPES_VECTOR_STORAGE}
                            PROPERTIES UNITY_GROUP vector_storage)

set(COMMON_TYPES_TYPE_METADATA conflict_manager.cpp conflict_info.cpp
                               type_manager.cpp geometry.cpp geometry_crs.cpp)
set_source_files_properties(${COMMON_TYPES_TYPE_METADATA}
                            PROPERTIES UNITY_GROUP type_metadata)

set_source_files_properties(value.cpp vector.cpp vector_buffer.cpp
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

add_library_unity(
  duckdb_common_types
  OBJECT
  ${COMMON_TYPES_NUMERIC}
  ${COMMON_TYPES_TEMPORAL}
  ${COMMON_TYPES_ENCODING}
  ${COMMON_TYPES_VECTOR_STORAGE}
  ${COMMON_TYPES_TYPE_METADATA}
  value.cpp
  vector.cpp
  vector_buffer.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common_types>
    PARENT_SCOPE)
