aux_source_directory(${CMAKE_CURRENT_LIST_DIR} UTILS_TESTS_LIST)
set(UTILS_TEST_TARGET utilstest)
add_library(${UTILS_TEST_TARGET} ${UTILS_TESTS_LIST})

add_library(udf_signature_fixture SHARED ../fixtures/udf_signatures.cpp)
add_library(invalid_udf_signature_fixture SHARED ../fixtures/udf_signatures.cpp)
target_compile_definitions(invalid_udf_signature_fixture PRIVATE INVALID_UDF_FIXTURE)
foreach(fixture udf_signature_fixture invalid_udf_signature_fixture)
    target_include_directories(${fixture} PRIVATE ${CMAKE_SOURCE_DIR}/src)
endforeach()
target_compile_definitions(${UTILS_TEST_TARGET} PRIVATE
    UDF_SIGNATURE_FIXTURE="$<TARGET_FILE:udf_signature_fixture>"
    INVALID_UDF_SIGNATURE_FIXTURE="$<TARGET_FILE:invalid_udf_signature_fixture>")
add_dependencies(${UTILS_TEST_TARGET} udf_signature_fixture invalid_udf_signature_fixture)
target_include_directories(${UTILS_TEST_TARGET} PUBLIC ${CMAKE_BINARY_DIR}/src)
target_include_directories(${UTILS_TEST_TARGET} PUBLIC $ENV{JAVA_HOME}/include)
target_include_directories(${UTILS_TEST_TARGET} PUBLIC $ENV{JAVA_HOME}/include/linux)
