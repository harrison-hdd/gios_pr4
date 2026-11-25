cmake_minimum_required(VERSION 3.16)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(server_test server_test.cpp)

target_include_directories(server_test PRIVATE ..)

target_link_libraries(server_test
    PRIVATE
        GTest::gtest_main
)

include(GoogleTest)
gtest_discover_tests(server_test)