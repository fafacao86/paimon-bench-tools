cmake_minimum_required(VERSION 3.16)

project(paimon_bench_tools LANGUAGES CXX)

option(PAIMON_BENCH_BUILD_CPP "Build the paimon-cpp benchmark runner" ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

if(PAIMON_BENCH_BUILD_CPP)
    if(NOT EXISTS "${CMAKE_SOURCE_DIR}/external/paimon-cpp/CMakeLists.txt")
        message(FATAL_ERROR "Missing external/paimon-cpp. Clone the repository first.")
    endif()

    set(PAIMON_BUILD_STATIC OFF CACHE BOOL "" FORCE)
    set(PAIMON_BUILD_SHARED ON CACHE BOOL "" FORCE)
    set(PAIMON_BUILD_TESTS OFF CACHE BOOL "" FORCE)

    add_subdirectory(external/paimon-cpp EXCLUDE_FROM_ALL)
    add_subdirectory(cpp-bench/pk/upsert)
endif()
