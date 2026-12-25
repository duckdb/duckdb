add_library_unity(
  duckdb_parquet_writers
  OBJECT
  array_column_writer.cpp
  boolean_column_writer.cpp
  decimal_column_writer.cpp
  enum_column_writer.cpp
  list_column_writer.cpp
  parquet_cdc.cpp
  parquet_cdc_chunker.cpp
  parquet_cdc_config.cpp
  parquet_cdc_gear_tables.cpp
  primitive_column_writer.cpp
  struct_column_writer.cpp
  variant_column_writer.cpp)

add_subdirectory(variant)

set(PARQUET_EXTENSION_FILES
    ${PARQUET_EXTENSION_FILES} $<TARGET_OBJECTS:duckdb_parquet_writers>
    PARENT_SCOPE)
