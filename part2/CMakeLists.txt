cmake_minimum_required(VERSION 3.16)
project(DFService LANGUAGES CXX)

set(CMAKE_BUILD_TYPE Debug CACHE STRING "Choose the type of build." FORCE)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(Protobuf_DIR "/usr/local/lib/cmake/protobuf")
set(gRPC_DIR "/usr/local/lib/cmake/grpc")

include(CTest)
find_package(GTest REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)


add_subdirectory(tests)
