cmake_minimum_required(VERSION 3.20)
project(PulseFlow
    VERSION 1.0.0
    DESCRIPTION "Zero-Allocation Lock-Free Telemetry & DAG Stream Processing Engine"
    LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(PULSEFLOW_BUILD_TESTS "Build unit and concurrency tests" ON)
option(PULSEFLOW_BUILD_BENCHMARKS "Build microbenchmark suite" ON)
option(PULSEFLOW_ENABLE_ASAN "Enable AddressSanitizer + UBSan" OFF)
option(PULSEFLOW_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

find_package(Threads REQUIRED)

add_library(pulseflow_core STATIC
    src/wal.cpp
    src/dag_pipeline.cpp
)

target_include_directories(pulseflow_core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

target_link_libraries(pulseflow_core
    PUBLIC
        Threads::Threads
)

if(MSVC)
    target_compile_options(pulseflow_core PUBLIC /W4 /permissive- /EHsc)
else()
    target_compile_options(pulseflow_core PUBLIC -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
    if(PULSEFLOW_ENABLE_ASAN)
        target_compile_options(pulseflow_core PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(pulseflow_core PUBLIC -fsanitize=address,undefined)
    elseif(PULSEFLOW_ENABLE_TSAN)
        target_compile_options(pulseflow_core PUBLIC -fsanitize=thread)
        target_link_options(pulseflow_core PUBLIC -fsanitize=thread)
    endif()
endif()

add_executable(pulseflow_cli
    src/main.cpp
)
target_link_libraries(pulseflow_cli PRIVATE pulseflow_core)

if(PULSEFLOW_BUILD_TESTS)
    enable_testing()

    set(PULSEFLOW_TEST_TARGETS
        test_slab_allocator
        test_lockfree_ring
        test_wal
        test_dag_pipeline
    )

    foreach(test_name IN LISTS PULSEFLOW_TEST_TARGETS)
        add_executable(${test_name} tests/${test_name}.cpp)
        target_link_libraries(${test_name} PRIVATE pulseflow_core)
        add_test(NAME ${test_name} COMMAND ${test_name})
    endforeach()
endif()

if(PULSEFLOW_BUILD_BENCHMARKS)
    add_executable(pulseflow_bench
        benchmarks/benchmark_suite.cpp
    )
    target_link_libraries(pulseflow_bench PRIVATE pulseflow_core)
endif()
