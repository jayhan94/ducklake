add_library(
  ducklake_common OBJECT
  ducklake_branch_chain.cpp
  ducklake_data_file.cpp
  ducklake_file_scanner.cpp
  ducklake_name_map.cpp
  ducklake_snapshot.cpp
  ducklake_types.cpp
  ducklake_util.cpp
  ducklake_version.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:ducklake_common>
    PARENT_SCOPE)
