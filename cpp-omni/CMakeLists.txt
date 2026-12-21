# required cmake version
cmake_minimum_required(VERSION 3.10)

# project name
project(spark-thestral-plugin)

# configure cmake
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_COMPILER "g++")

set(root_directory ${PROJECT_BINARY_DIR})

set(CMAKE_CXX_FLAGS_DEBUG "-pipe -g -Wall -fPIC -fno-common -fno-stack-protector -Werror=return-type -fpermissive")
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=armv8-a+crc -pipe -Wall -Wtrampolines -D_FORTIFY_SOURCE=2 -fPIC -finline-functions -fstack-protector-strong -s -Wl,-z,noexecstack -Wl,-z,relro,-z,now -Werror=return-type -fpermissive")
# NO RPATH
set(CMAKE_SKIP_RPATH ON)
set(CMAKE_SKIP_BUILD_RPATH ON)
set(CMAKE_SKIP_INSTALL_RPATH ON)
set(CMAKE_INSTALL_RPATH "")
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH OFF)

get_filename_component(GLUTEN_HOME ${CMAKE_SOURCE_DIR} DIRECTORY)

# OmniOperator library version. Override with -DOMNI_RUNTIME_VERSION=...
if(NOT OMNI_RUNTIME_VERSION AND DEFINED ENV{OMNI_RUNTIME_VERSION} AND NOT "$ENV{OMNI_RUNTIME_VERSION}" STREQUAL "")
    set(OMNI_RUNTIME_VERSION "$ENV{OMNI_RUNTIME_VERSION}")
endif()
if(NOT OMNI_RUNTIME_VERSION)
    set(_omni_version_ini "${GLUTEN_HOME}/build.ini")
    if(NOT EXISTS "${_omni_version_ini}")
        message(FATAL_ERROR "build.ini not found: ${_omni_version_ini}")
    endif()
    file(STRINGS "${_omni_version_ini}" _omni_version_lines)
    set(_in_build FALSE)
    foreach(_line IN LISTS _omni_version_lines)
        if(_line MATCHES "^[ \t]*\\[build\\][ \t]*$")
            set(_in_build TRUE)
        elseif(_line MATCHES "^[ \t]*\\[")
            set(_in_build FALSE)
        elseif(_in_build AND _line MATCHES "^[ \t]*OmniOperatorJIT_Version[ \t]*=[ \t]*\"?([^\"#]+)\"?")
            string(STRIP "${CMAKE_MATCH_1}" OMNI_RUNTIME_VERSION)
        endif()
    endforeach()
endif()
if(NOT OMNI_RUNTIME_VERSION)
    message(FATAL_ERROR "OmniOperatorJIT_Version missing in ${GLUTEN_HOME}/build.ini")
endif()
message(STATUS "OMNI_RUNTIME_VERSION ${OMNI_RUNTIME_VERSION}")

if (DEFINED COVERAGE)
    if(${COVERAGE} STREQUAL "ON")
        set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -ftest-coverage -fprofile-arcs")
    endif()
endif()
# configure file
configure_file(
    "${PROJECT_SOURCE_DIR}/config.h.in"
    "${PROJECT_SOURCE_DIR}/config.h"
)

aux_source_directory(${CMAKE_CURRENT_LIST_DIR} ROOT_SRCS)
# for header searching
include_directories(SYSTEM src)

# compile library
add_subdirectory(src)

message(STATUS "Build by ${CMAKE_BUILD_TYPE}")

message(STATUS "Option BUILD_CPP_TESTS: ${BUILD_CPP_TESTS}")
if(${BUILD_CPP_TESTS})
    enable_testing()
    add_subdirectory(test)
endif ()

# options
option(DEBUG_RUNTIME "Debug" OFF)
message(STATUS "Option DEBUG: ${DEBUG_RUNTIME}")

option(TRACE_RUNTIME "Trace" OFF)
message(STATUS "Option TRACE: ${TRACE_RUNTIME}")
