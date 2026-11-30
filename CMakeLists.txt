cmake_minimum_required(VERSION 3.20)
project(FlashDB VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(FLASHDB_BUILD_TESTS "Build FlashDB tests" ON)
option(FLASHDB_ENABLE_TSAN "Build with ThreadSanitizer" OFF)
option(FLASHDB_ENABLE_ASAN_UBSAN "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

if(FLASHDB_ENABLE_TSAN)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        message(FATAL_ERROR "FLASHDB_ENABLE_TSAN requires GCC or Clang")
    endif()
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=thread)
endif()
if(FLASHDB_ENABLE_ASAN_UBSAN)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        message(FATAL_ERROR "FLASHDB_ENABLE_ASAN_UBSAN requires GCC or Clang")
    endif()
    if(FLASHDB_ENABLE_TSAN)
        message(FATAL_ERROR "ThreadSanitizer cannot be combined with ASan/UBSan")
    endif()
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=address,undefined)
endif()

find_package(Threads REQUIRED)

add_library(flashdb_core
    src/protocol/resp.cpp
    src/storage/database.cpp
    src/commands/command_dispatcher.cpp
    src/concurrency/thread_pool.cpp
    src/persistence/persistence_manager.cpp
    src/replication/replication_client.cpp
)
target_include_directories(flashdb_core PUBLIC include)
target_link_libraries(flashdb_core PUBLIC Threads::Threads)
target_compile_options(flashdb_core PRIVATE -Wall -Wextra -Wpedantic -Wconversion)

add_executable(flashdb-server
    src/main.cpp
    src/networking/tcp_server.cpp
)
target_link_libraries(flashdb-server PRIVATE flashdb_core)
target_compile_options(flashdb-server PRIVATE -Wall -Wextra -Wpedantic -Wconversion)

if(FLASHDB_BUILD_TESTS)
    enable_testing()
    find_package(Python3 COMPONENTS Interpreter REQUIRED)
    add_executable(flashdb-resp-tests tests/unit/resp_test.cpp)
    target_link_libraries(flashdb-resp-tests PRIVATE flashdb_core)
    target_compile_options(flashdb-resp-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME resp-parser COMMAND flashdb-resp-tests)
    add_executable(flashdb-hash-table-tests tests/unit/hash_table_test.cpp)
    target_include_directories(flashdb-hash-table-tests PRIVATE include)
    target_compile_options(flashdb-hash-table-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME hash-table COMMAND flashdb-hash-table-tests)
    add_executable(flashdb-skip-list-tests tests/unit/skip_list_test.cpp)
    target_include_directories(flashdb-skip-list-tests PRIVATE include)
    target_compile_options(flashdb-skip-list-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME skip-list COMMAND flashdb-skip-list-tests)
    add_executable(flashdb-command-tests tests/unit/command_dispatcher_test.cpp)
    target_link_libraries(flashdb-command-tests PRIVATE flashdb_core)
    target_compile_options(flashdb-command-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME command-dispatcher COMMAND flashdb-command-tests)
    add_executable(flashdb-concurrency-tests tests/unit/concurrency_test.cpp)
    target_link_libraries(flashdb-concurrency-tests PRIVATE flashdb_core)
    target_compile_options(flashdb-concurrency-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME concurrency COMMAND flashdb-concurrency-tests)
    add_executable(flashdb-persistence-tests tests/unit/persistence_test.cpp)
    target_link_libraries(flashdb-persistence-tests PRIVATE flashdb_core)
    target_compile_options(flashdb-persistence-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME persistence COMMAND flashdb-persistence-tests)
    add_executable(flashdb-ttl-eviction-tests tests/unit/ttl_eviction_test.cpp)
    target_link_libraries(flashdb-ttl-eviction-tests PRIVATE flashdb_core)
    target_compile_options(flashdb-ttl-eviction-tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
    add_test(NAME ttl-eviction COMMAND flashdb-ttl-eviction-tests)
    add_test(NAME server-smoke
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/server_smoke.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME commands-integration
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/commands_integration.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME concurrency-integration
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/concurrency_integration.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME persistence-integration
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/persistence_integration.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME replication-integration
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/replication_integration.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME stress-integration
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/stress_integration.py
                $<TARGET_FILE:flashdb-server>)
    add_test(NAME benchmark-cli
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/benchmark.py --help)
    add_test(NAME benchmark-unit
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/unit/benchmark_test.py)
endif()
