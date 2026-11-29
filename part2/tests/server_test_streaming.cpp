/**
 * Test suite for streaming methods Fetch() and Store()
 */

#define IN_UNIT_TEST 1

#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "dfslib-servernode-p2.cpp"

const std::string server_mount_path = "test_mount/server/";
const std::string server_address = "localhost:0";

class DFSServerTestStreaming : public ::testing::Test{
protected:
    DFSServiceImpl service;
    std::unique_ptr<::grpc::Server> server;
    std::unique_ptr<dfs_service::DFSService::Stub> stub;

    DFSServerTestStreaming() :
        service(server_mount_path, server_address, 4){}

    void SetUp() override;
    void TearDown() override;
};

void DFSServerTestStreaming::SetUp()
{
    std::filesystem::create_directories(server_mount_path);
    
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort(
        server_address,
        grpc::InsecureServerCredentials(),
        &port
    );

    builder.RegisterService(&(this->service));

    this->server = builder.BuildAndStart();

    std::shared_ptr<grpc::Channel> channel =
        grpc::CreateChannel(
            "localhost:" + std::to_string(port),
            grpc::InsecureChannelCredentials()
        );
    
    this->stub = dfs_service::DFSService::NewStub(channel);
}

void DFSServerTestStreaming::TearDown(){
    std::filesystem::remove_all(server_mount_path);
}
