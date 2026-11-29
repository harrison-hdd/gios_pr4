#define IN_UNIT_TEST 1

#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "dfslib-servernode-p2.cpp"

class DFSServerTest : public ::testing::Test{
protected:
    DFSServiceImpl server;

    DFSServerTest() :
        server("test_mount/server/", "localhost:12345", 8) {}
};

TEST_F(DFSServerTest, TestLockingFile){
    ::grpc::ServerContext context;
    ::dfs_service::WriteAccessRequest request;
    ::google::protobuf::Empty response;

    // scenario: client locking an unlocked file
    const std::string file_1 = "file_1";
    const std::string client_1 = "client_1";
    request.set_client_id(client_1);
    request.set_filename(file_1);
    ::grpc::Status status = this->server.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // scenario: client locking a file it already holds the lock for
    request.set_client_id(client_1); // same client
    request.set_filename(file_1); // same file
    status = this->server.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // scenario: client locking a file locked by another client
    const std::string client_2 = "client_2";
    request.set_client_id(client_2);
    request.set_filename(file_1); // client_1 still holds the lock for file_1
    status = this->server.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");
    // client_2 tries to lock another file (file_2). should succeed
    const std::string file_2 = "file_2";
    request.set_client_id(client_2);
    request.set_filename(file_2);
    status = this->server.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_TRUE(status.ok());
}
