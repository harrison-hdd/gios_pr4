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

TEST_F(DFSServerTest, TestReleasingFileLock){
    ::grpc::ServerContext context;
    ::dfs_service::ReleaseWriteAccessRequest unlock_request;
    ::dfs_service::WriteAccessRequest lock_request;
    ::google::protobuf::Empty response;

    const std::string client_1 = "client_1";
    const std::string client_2 = "client_2";
    const std::string file_1 = "file_1";
    const std::string file_2 = "file_2";

    // SCENARIO: unlocking an unlocked file. should succeed
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(file_1);
    ::grpc::Status status = this->server.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: client unlocking a file it holds the lock for. should succeed
    // lock the file first
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->server.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    // make sure the lock request succeeded
    EXPECT_TRUE(status.ok());
    // now client_1 unlocks file_1. should succeed
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(file_1);
    status = this->server.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: client unlocking a file another client holds the lock for. should fail
    // client 1 locks the file first
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->server.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    // make sure the lock request succeeded
    EXPECT_TRUE(status.ok());
    // client 2 tries to unlock the same file. should fail
    unlock_request.set_client_id(client_2);
    unlock_request.set_filename(file_1);
    status = this->server.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::PERMISSION_DENIED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");
    
    // client 2 should be able to lock another file (file 2)
    unlock_request.set_client_id(client_2);
    unlock_request.set_filename(file_2);
    status = this->server.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
}

TEST_F(DFSServerTest, TestReleasingAllFileLocks){
    ::grpc::ServerContext context;
    ::dfs_service::WriteAccessRequest lock_request;
    ::dfs_service::ReleaseAllFileLocksRequest unlock_all_files_request;
    ::google::protobuf::Empty response;
    ::grpc::Status status;

    const std::string client_1 = "client_1";
    const std::string client_2 = "client_2";
    const std::string file_1 = "file_1";
    const std::string file_2 = "file_2";

    // client 1 locks both files. should succeed
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->server.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_2);
    status = this->server.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // client 2 tries to lock either file. should fail
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_1);
    status = this->server.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_2);
    status = this->server.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");

    // client 1 releases all the locks it holds. should succeed
    unlock_all_files_request.set_client_id(client_1);
    status = this->server.ReleaseAllFileLocks(
        &context,
        &unlock_all_files_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // client 2 should be able to lock both file, since client 1 released all locks
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_1);
    status = this->server.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_2);
    status = this->server.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
}