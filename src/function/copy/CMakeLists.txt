add_library(
  iceberg_function_copy OBJECT
  iceberg_copy_function.cpp iceberg_manifest_functions.cpp
  iceberg_delete_manifest_function.cpp iceberg_prepare_metadata_function.cpp
  iceberg_copy_options_function.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_copy>
    PARENT_SCOPE)
