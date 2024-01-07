cmake_minimum_required(VERSION 3.28)

project(rapidqueue
    VERSION 1.2.0
    DESCRIPTION "high-performance queue library with tests and benchmarks"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(RAPIDQUEUE_BUILD_EXAMPLES "build example programs" ON)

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

add_library(rapidqueue_mpsc INTERFACE)
target_link_libraries(rapidqueue_mpsc INTERFACE rapidqueue_core_types)

add_library(rapidqueue_mpmc INTERFACE)
target_link_libraries(rapidqueue_mpmc INTERFACE rapidqueue_core_types)

add_library(rapidqueue_blocking INTERFACE)
target_link_libraries(rapidqueue_blocking INTERFACE rapidqueue_core_types)

add_library(rapidqueue_runtime INTERFACE)
target_link_libraries(rapidqueue_runtime
  INTERFACE
    rapidqueue_mpmc
    rapidqueue_mpsc
    rapidqueue_blocking
)

add_library(rapidqueue_executor INTERFACE)
target_link_libraries(rapidqueue_executor
  INTERFACE
    rapidqueue_runtime
)

add_library(rapidqueue_scheduled INTERFACE)
target_link_libraries(rapidqueue_scheduled
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_retry INTERFACE)
target_link_libraries(rapidqueue_retry
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_batch INTERFACE)
target_link_libraries(rapidqueue_batch
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_throttled INTERFACE)
target_link_libraries(rapidqueue_throttled
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_keyed INTERFACE)
target_link_libraries(rapidqueue_keyed
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_guarded INTERFACE)
target_link_libraries(rapidqueue_guarded
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_parallel INTERFACE)
target_link_libraries(rapidqueue_parallel
  INTERFACE
    rapidqueue_executor
)

add_library(rapidqueue_observed INTERFACE)
target_link_libraries(rapidqueue_observed
  INTERFACE
    rapidqueue_executor
)

enable_testing()

FetchContent_MakeAvailable(googletest)
include(GoogleTest)

add_executable(rapidqueue_tests
  tests/queue_basic_tests.cpp
  tests/queue_bulk_tests.cpp
  tests/queue_mpmc_processor_tests.cpp
  tests/blocking_queue_tests.cpp
  tests/task_executor_tests.cpp
  tests/scheduled_executor_tests.cpp
  tests/retry_executor_tests.cpp
  tests/batch_processor_tests.cpp
  tests/throttled_executor_tests.cpp
  tests/keyed_executor_tests.cpp
  tests/guarded_executor_tests.cpp
  tests/parallel_for_tests.cpp
  tests/observed_executor_tests.cpp
)

target_link_libraries(rapidqueue_tests
  PRIVATE
    GTest::gtest_main
    rapidqueue_spsc
    rapidqueue_mpsc
    rapidqueue_mpmc
    rapidqueue_blocking
    rapidqueue_runtime
    rapidqueue_executor
    rapidqueue_scheduled
    rapidqueue_retry
    rapidqueue_batch
    rapidqueue_throttled
    rapidqueue_keyed
    rapidqueue_guarded
    rapidqueue_parallel
    rapidqueue_observed
)

gtest_discover_tests(rapidqueue_tests DISCOVERY_MODE PRE_TEST)

FetchContent_MakeAvailable(googlebenchmark)

add_executable(rapidqueue_bench
  bench/queue_bench.cpp
)

target_link_libraries(rapidqueue_bench
  PRIVATE
    benchmark::benchmark
    rapidqueue_spsc
    rapidqueue_mpsc
    rapidqueue_mpmc
)

if(RAPIDQUEUE_BUILD_EXAMPLES)
  add_executable(rapidqueue_example_pipeline examples/pipeline_example.cpp)
  target_link_libraries(rapidqueue_example_pipeline PRIVATE rapidqueue_runtime)

  add_executable(rapidqueue_example_fan_in examples/fan_in_example.cpp)
  target_link_libraries(rapidqueue_example_fan_in PRIVATE rapidqueue_mpsc)

  add_executable(rapidqueue_example_request_reply examples/request_reply_example.cpp)
  target_link_libraries(rapidqueue_example_request_reply PRIVATE rapidqueue_runtime)

  add_executable(rapidqueue_example_executor examples/task_executor_example.cpp)
  target_link_libraries(rapidqueue_example_executor PRIVATE rapidqueue_executor)

  add_executable(rapidqueue_example_scheduled examples/scheduled_executor_example.cpp)
  target_link_libraries(rapidqueue_example_scheduled PRIVATE rapidqueue_scheduled)

  add_executable(rapidqueue_example_retry examples/retry_executor_example.cpp)
  target_link_libraries(rapidqueue_example_retry PRIVATE rapidqueue_retry)

  add_executable(rapidqueue_example_batch examples/batch_processor_example.cpp)
  target_link_libraries(rapidqueue_example_batch PRIVATE rapidqueue_batch)

  add_executable(rapidqueue_example_throttled examples/throttled_executor_example.cpp)
  target_link_libraries(rapidqueue_example_throttled PRIVATE rapidqueue_throttled)

  add_executable(rapidqueue_example_keyed examples/keyed_executor_example.cpp)
  target_link_libraries(rapidqueue_example_keyed PRIVATE rapidqueue_keyed)

  add_executable(rapidqueue_example_guarded examples/guarded_executor_example.cpp)
  target_link_libraries(rapidqueue_example_guarded PRIVATE rapidqueue_guarded)

  add_executable(rapidqueue_example_parallel examples/parallel_for_example.cpp)
  target_link_libraries(rapidqueue_example_parallel PRIVATE rapidqueue_parallel)

  add_executable(rapidqueue_example_observed examples/observed_executor_example.cpp)
  target_link_libraries(rapidqueue_example_observed PRIVATE rapidqueue_observed)
endif()
