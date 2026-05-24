cmake_minimum_required(VERSION 3.20)

project(TinyMqBroker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(GTest REQUIRED)
find_package(benchmark QUIET)

find_program(FLATC_EXECUTABLE NAMES flatc REQUIRED)
find_path(FLATBUFFERS_INCLUDE_DIR flatbuffers/flatbuffers.h REQUIRED)

option(TINYMQ_ENABLE_ASAN "Build with AddressSanitizer" OFF)
option(TINYMQ_ENABLE_TSAN "Build with ThreadSanitizer" OFF)

if(TINYMQ_ENABLE_ASAN AND TINYMQ_ENABLE_TSAN)
    message(FATAL_ERROR "TINYMQ_ENABLE_ASAN and TINYMQ_ENABLE_TSAN cannot be enabled together")
endif()

function(tinymq_apply_sanitizers target)
    if(TINYMQ_ENABLE_ASAN)
        target_compile_options(${target} PRIVATE -fsanitize=address -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=address -fno-omit-frame-pointer)
    endif()

    if(TINYMQ_ENABLE_TSAN)
        target_compile_options(${target} PRIVATE -fsanitize=thread -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=thread -fno-omit-frame-pointer)
    endif()
endfunction()

add_library(tinymq_net STATIC
    src/net/Acceptor.cpp
    src/net/Buffer.cpp
    src/net/Channel.cpp
    src/net/EventLoop.cpp
    src/net/EventLoopThread.cpp
    src/net/EventLoopThreadPool.cpp
    src/net/InetAddress.cpp
    src/net/Socket.cpp
    src/net/TcpConnection.cpp
    src/net/TcpServer.cpp
)

target_include_directories(tinymq_net PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(tinymq_net PUBLIC Threads::Threads)

target_compile_options(tinymq_net PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Wconversion
)
tinymq_apply_sanitizers(tinymq_net)

set(TINYMQ_PROTOCOL_SCHEMA ${CMAKE_CURRENT_SOURCE_DIR}/schema/broker_protocol.fbs)
set(TINYMQ_GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
set(TINYMQ_GENERATED_PROTOCOL_HEADER
    ${TINYMQ_GENERATED_DIR}/broker_protocol_generated.h
)

add_custom_command(
    OUTPUT ${TINYMQ_GENERATED_PROTOCOL_HEADER}
    COMMAND ${CMAKE_COMMAND} -E make_directory ${TINYMQ_GENERATED_DIR}
    COMMAND ${FLATC_EXECUTABLE} --cpp -o ${TINYMQ_GENERATED_DIR} ${TINYMQ_PROTOCOL_SCHEMA}
    DEPENDS ${TINYMQ_PROTOCOL_SCHEMA}
    COMMENT "Generating FlatBuffers protocol headers"
    VERBATIM
)

add_custom_target(generate_protocol
    DEPENDS ${TINYMQ_GENERATED_PROTOCOL_HEADER}
)

add_library(tinymq_protocol STATIC
    src/protocol/Codec.cpp
    ${TINYMQ_GENERATED_PROTOCOL_HEADER}
)
add_dependencies(tinymq_protocol generate_protocol)
target_include_directories(tinymq_protocol PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${TINYMQ_GENERATED_DIR}
    ${FLATBUFFERS_INCLUDE_DIR}
)
target_link_libraries(tinymq_protocol PUBLIC tinymq_net)
target_compile_options(tinymq_protocol PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Wconversion
)
tinymq_apply_sanitizers(tinymq_protocol)

add_library(tinymq_storage STATIC
    src/storage/LogSegment.cpp
    src/storage/Partition.cpp
)
add_dependencies(tinymq_storage generate_protocol)
target_include_directories(tinymq_storage PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(tinymq_storage PRIVATE tinymq_protocol)
target_compile_options(tinymq_storage PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Wconversion
)
tinymq_apply_sanitizers(tinymq_storage)

add_library(tinymq_broker STATIC
    src/broker/Broker.cpp
    src/broker/BrokerHandler.cpp
)
add_dependencies(tinymq_broker generate_protocol)
target_include_directories(tinymq_broker PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(tinymq_broker PUBLIC tinymq_storage tinymq_protocol)
target_compile_options(tinymq_broker PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Wconversion
)
tinymq_apply_sanitizers(tinymq_broker)

add_executable(echo_server examples/echo_server.cpp)
target_link_libraries(echo_server PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_server)

add_executable(echo_client examples/echo_client.cpp)
target_link_libraries(echo_client PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_client)

add_executable(echo_bench examples/echo_bench.cpp)
target_link_libraries(echo_bench PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_bench)

add_executable(broker_server examples/broker_server.cpp)
target_link_libraries(broker_server PRIVATE tinymq_broker)
tinymq_apply_sanitizers(broker_server)

add_executable(buffer_test tests/buffer_test.cpp)
target_link_libraries(buffer_test PRIVATE tinymq_net GTest::gtest_main)
tinymq_apply_sanitizers(buffer_test)

add_executable(codec_test tests/codec_test.cpp)
target_link_libraries(codec_test PRIVATE tinymq_protocol GTest::gtest_main)
tinymq_apply_sanitizers(codec_test)

add_executable(storage_test tests/storage_test.cpp)
target_link_libraries(storage_test PRIVATE tinymq_storage GTest::gtest_main)
tinymq_apply_sanitizers(storage_test)

add_executable(broker_test tests/broker_test.cpp)
target_link_libraries(broker_test PRIVATE tinymq_broker GTest::gtest_main)
tinymq_apply_sanitizers(broker_test)

if(benchmark_FOUND)
    add_executable(codec_bench benchmarks/codec_bench.cpp)
    target_link_libraries(codec_bench PRIVATE tinymq_protocol benchmark::benchmark_main)
    tinymq_apply_sanitizers(codec_bench)

    add_executable(storage_bench benchmarks/storage_bench.cpp)
    target_link_libraries(storage_bench PRIVATE tinymq_storage benchmark::benchmark_main)
    tinymq_apply_sanitizers(storage_bench)

    add_executable(broker_bench benchmarks/broker_bench.cpp)
    target_link_libraries(broker_bench PRIVATE tinymq_broker benchmark::benchmark_main)
    tinymq_apply_sanitizers(broker_bench)
else()
    message(STATUS "Google Benchmark not found; benchmark targets will not be built")
endif()

enable_testing()
add_test(NAME buffer_test COMMAND buffer_test)
add_test(NAME codec_test COMMAND codec_test)
add_test(NAME storage_test COMMAND storage_test)
add_test(NAME broker_test COMMAND broker_test)
