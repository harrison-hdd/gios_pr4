cmake_minimum_required(VERSION 3.16)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(server_test server_test.cpp
    ../proto-src/dfs-service.pb.cc
    ../proto-src/dfs-service.grpc.pb.cc
    ../dfslib-shared-p2.cpp)

target_include_directories(server_test PRIVATE ..)

target_link_libraries(server_test
    PRIVATE
        GTest::gtest_main
        gRPC::grpc++
        protobuf::libprotobuf
)

add_executable(server_test_streaming
    server_test_streaming.cpp
    ../proto-src/dfs-service.pb.cc
    ../proto-src/dfs-service.grpc.pb.cc
    ../dfslib-shared-p2.cpp)

target_include_directories(server_test_streaming PRIVATE ..)

target_link_libraries(
    server_test_streaming
    PRIVATE
        GTest::gtest_main
        gRPC::grpc++
        protobuf::libprotobuf
)

add_executable(client_test
    client_test.cpp
    ../proto-src/dfs-service.pb.cc
    ../proto-src/dfs-service.grpc.pb.cc
    ../dfslib-shared-p2.cpp
    ../src/dfslibx-clientnode-p2.cpp)

target_include_directories(client_test PRIVATE ..)

target_link_libraries(
    client_test
    PRIVATE
        GTest::gtest_main
        gRPC::grpc++
        protobuf::libprotobuf
)

include(GoogleTest)
gtest_discover_tests(server_test)