add_library_unity(
  test_appender
  OBJECT
  test_appender_abort.cpp
  test_appender_nested_schema.cpp
  test_appender.cpp
  test_appender_query.cpp
  test_concurrent_append.cpp
  test_appender_transactions.cpp
  test_nested_appender.cpp)
set(UNITTEST_OBJECT_FILES
    ${UNITTEST_OBJECT_FILES} $<TARGET_OBJECTS:test_appender>
    PARENT_SCOPE)
