cmake_minimum_required(VERSION 3.20)

project(TinyMqBroker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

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

add_executable(echo_server examples/echo_server.cpp)
target_link_libraries(echo_server PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_server)

add_executable(echo_client examples/echo_client.cpp)
target_link_libraries(echo_client PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_client)

add_executable(echo_bench examples/echo_bench.cpp)
target_link_libraries(echo_bench PRIVATE tinymq_net)
tinymq_apply_sanitizers(echo_bench)

add_executable(buffer_test tests/buffer_test.cpp)
target_link_libraries(buffer_test PRIVATE tinymq_net)
tinymq_apply_sanitizers(buffer_test)

enable_testing()
add_test(NAME buffer_test COMMAND buffer_test)
