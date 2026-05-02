cmake_minimum_required(VERSION 3.20)

project(hdbpp_ts_ingest VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(TS_INGEST_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" OFF)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

find_package(Tango REQUIRED)
find_package(libhdbpp 2 REQUIRED)
find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(
    concurrentqueue
    GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
    GIT_TAG        v1.0.4
)
FetchContent_MakeAvailable(concurrentqueue)

if(NOT DEFINED BACKEND_TARGET_SHARED)
    set(BACKEND_TARGET_SHARED libhdbpp::libhdbpp_shared_library)
endif()

add_executable(hdbpp-ts-ingest
    src/main.cpp
    src/AppConfig.cpp
    src/PullIngestor.cpp
    src/TimescaleWriter.cpp)

target_include_directories(hdbpp-ts-ingest
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src)

target_link_libraries(hdbpp-ts-ingest
    PRIVATE
        Tango::Tango
        ${BACKEND_TARGET_SHARED}
        Threads::Threads
        concurrentqueue)

target_compile_options(hdbpp-ts-ingest
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic)

if(TS_INGEST_WARNINGS_AS_ERRORS)
    target_compile_options(hdbpp-ts-ingest PRIVATE -Werror)
endif()

install(TARGETS hdbpp-ts-ingest RUNTIME DESTINATION bin)
