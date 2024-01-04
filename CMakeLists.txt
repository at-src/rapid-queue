cmake_minimum_required(VERSION 3.28)

project(rapidqueue
    VERSION 1.2.0
    DESCRIPTION "high-performance queue library with tests and benchmarks"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(FetchContent)

FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
)

FetchContent_Declare(
  googlebenchmark
  URL https://github.com/google/benchmark/archive/refs/tags/v1.8.3.tar.gz
)

add_library(rapidqueue_core_types INTERFACE)
target_include_directories(rapidqueue_core_types
  INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

add_library(rapidqueue_spsc INTERFACE)
target_link_libraries(rapidqueue_spsc INTERFACE rapidqueue_core_types)

enable_testing()