cmake_minimum_required(VERSION 3.20)

project(storage_lab LANGUAGES CXX)

find_package(Threads REQUIRED)

add_library(storage_engine
    src/format.cpp
    src/engine.cpp
)

target_include_directories(storage_engine
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_features(storage_engine PUBLIC cxx_std_20)

target_compile_options(storage_engine
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wshadow
)

add_executable(storage_tests
    tests/test_main.cpp
)

target_link_libraries(storage_tests
    PRIVATE
        storage_engine
        Threads::Threads
)

target_compile_options(storage_tests
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wshadow
)

enable_testing()
add_test(NAME storage_tests COMMAND storage_tests)

