cmake_minimum_required(VERSION 3.25)
project(workflow_engine VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(PkgConfig REQUIRED)
pkg_check_modules(PQXX REQUIRED IMPORTED_TARGET libpqxx)
find_package(Threads REQUIRED)
find_package(httplib QUIET)
if(TARGET httplib::httplib)
    set(HTTPLIB_TARGET httplib::httplib)
else()
    pkg_check_modules(CPP_HTTPLIB QUIET IMPORTED_TARGET cpp-httplib)
    if(TARGET PkgConfig::CPP_HTTPLIB)
        set(HTTPLIB_TARGET PkgConfig::CPP_HTTPLIB)
    else()
        find_library(HTTPLIB_LIB NAMES cpp-httplib httplib REQUIRED)
        set(HTTPLIB_TARGET ${HTTPLIB_LIB})
    endif()
endif()

add_library(workflow_core STATIC
    src/core/config.cpp
    src/core/digest.cpp
    src/core/failpoint.cpp
    src/core/uuid.cpp
    src/core/types.cpp
    src/database/connection.cpp
    src/database/migrator.cpp
    src/engine/state_machine.cpp
    src/engine/definition_registry.cpp
    src/engine/orchestrator.cpp
    src/events/event_store.cpp
    src/replay/replay_engine.cpp
    src/scheduler/retry_policy.cpp
    src/scheduler/task_queue.cpp
    src/activities/activity_registry.cpp
    src/recovery/recovery_manager.cpp
    src/worker/worker_node.cpp
    src/metrics/metrics_collector.cpp
    src/api/api_server.cpp
)

target_include_directories(workflow_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(workflow_core PUBLIC
    PkgConfig::PQXX
    ${HTTPLIB_TARGET}
    Threads::Threads
)

target_compile_options(workflow_core PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)

add_executable(workflow-worker
    app/worker.cpp
)
target_link_libraries(workflow-worker PRIVATE workflow_core)
target_compile_options(workflow-worker PRIVATE -Wall -Wextra -Wpedantic)

add_executable(workflow-server
    app/server.cpp
)
target_link_libraries(workflow-server PRIVATE workflow_core)
target_compile_definitions(workflow-server PRIVATE
    WORKFLOW_FRONTEND_DIR="${CMAKE_CURRENT_SOURCE_DIR}/frontend"
)
target_compile_options(workflow-server PRIVATE -Wall -Wextra -Wpedantic)

add_executable(workflow-cli
    app/cli.cpp
)
target_link_libraries(workflow-cli PRIVATE workflow_core)
target_compile_definitions(workflow-cli PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
)
target_compile_options(workflow-cli PRIVATE -Wall -Wextra -Wpedantic)

add_executable(workflow-bench
    benchmarks/run_benchmarks.cpp
)
target_link_libraries(workflow-bench PRIVATE workflow_core)
target_compile_definitions(workflow-bench PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
    WORKFLOW_SAMPLE_DEF="${CMAKE_CURRENT_SOURCE_DIR}/workflows/novapay_settlement_v1.json"
    WORKFLOW_WORKER_BIN="$<TARGET_FILE:workflow-worker>"
)
target_compile_options(workflow-bench PRIVATE -Wall -Wextra -Wpedantic)

enable_testing()

add_executable(test_db_foundation
    tests/integration/test_db_foundation.cpp
)
target_link_libraries(test_db_foundation PRIVATE workflow_core)
target_compile_definitions(test_db_foundation PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
)
target_compile_options(test_db_foundation PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME db_foundation COMMAND test_db_foundation)
set_tests_properties(db_foundation PROPERTIES TIMEOUT 30)

add_executable(test_phase2_unit
    tests/unit/test_phase2_unit.cpp
)
target_link_libraries(test_phase2_unit PRIVATE workflow_core)
target_compile_options(test_phase2_unit PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME phase2_unit COMMAND test_phase2_unit)
set_tests_properties(phase2_unit PROPERTIES TIMEOUT 15)

add_executable(test_phase2_integration
    tests/integration/test_phase2_integration.cpp
)
target_link_libraries(test_phase2_integration PRIVATE workflow_core)
target_compile_definitions(test_phase2_integration PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
    WORKFLOW_SAMPLE_DEF="${CMAKE_CURRENT_SOURCE_DIR}/workflows/novapay_settlement_v1.json"
)
target_compile_options(test_phase2_integration PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME phase2_integration COMMAND test_phase2_integration)
set_tests_properties(phase2_integration PROPERTIES TIMEOUT 30)

add_executable(test_phase3_worker
    tests/integration/test_phase3_worker.cpp
)
target_link_libraries(test_phase3_worker PRIVATE workflow_core)
target_compile_definitions(test_phase3_worker PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
    WORKFLOW_SAMPLE_DEF="${CMAKE_CURRENT_SOURCE_DIR}/workflows/novapay_settlement_v1.json"
)
target_compile_options(test_phase3_worker PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME phase3_worker COMMAND test_phase3_worker)
set_tests_properties(phase3_worker PROPERTIES TIMEOUT 30)

add_executable(test_phase4_recovery
    tests/integration/test_phase4_recovery.cpp
)
target_link_libraries(test_phase4_recovery PRIVATE workflow_core)
target_compile_definitions(test_phase4_recovery PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
    WORKFLOW_SAMPLE_DEF="${CMAKE_CURRENT_SOURCE_DIR}/workflows/novapay_settlement_v1.json"
)
target_compile_options(test_phase4_recovery PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME phase4_recovery COMMAND test_phase4_recovery)
set_tests_properties(phase4_recovery PROPERTIES TIMEOUT 30)

add_executable(test_phase5_api
    tests/integration/test_phase5_api.cpp
)
target_link_libraries(test_phase5_api PRIVATE workflow_core)
target_compile_definitions(test_phase5_api PRIVATE
    WORKFLOW_MIGRATIONS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/migrations"
    WORKFLOW_SAMPLE_DEF="${CMAKE_CURRENT_SOURCE_DIR}/workflows/novapay_settlement_v1.json"
    WORKFLOW_FRONTEND_DIR="${CMAKE_CURRENT_SOURCE_DIR}/frontend"
)
target_compile_options(test_phase5_api PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME phase5_api COMMAND test_phase5_api)
set_tests_properties(phase5_api PROPERTIES TIMEOUT 30)
