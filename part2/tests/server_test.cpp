#define IN_UNIT_TEST 1

// this test suite only tests the logic in
// DFSServiceImpl without spinning up a real
// grpc::Server instance. So calling
// Shutdown() in destructor ~DFSServiceImpl
// will cause a segmentation error. Therefor
// we want this flag to conditionally avoid
// calling Shutdown() within unit test context
#define DO_NOT_SHUTDOWN_GRPC_SERVER 1

#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "dfslib-servernode-p2.cpp"

const std::string server_mount_path = "test_mount/server/";

class DFSServerTest : public ::testing::Test{
protected:
    DFSServiceImpl service;

    DFSServerTest() :
        service(server_mount_path, "localhost:12345", 8)
    {
        std::filesystem::create_directories(server_mount_path);
    }

    ~DFSServerTest() {
        std::filesystem::remove_all(server_mount_path);
    }

    // helper to write random data to file
    void __write_to_file(const std::string &filename, const std::string &data);

    // helper to check deletion record
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        __get_deletion(const std::string &filename);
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
    ::grpc::Status status = this->service.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // scenario: client locking a file it already holds the lock for
    request.set_client_id(client_1); // same client
    request.set_filename(file_1); // same file
    status = this->service.RequestWriteAccess(
        &context,
        &request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // scenario: client locking a file locked by another client
    const std::string client_2 = "client_2";
    request.set_client_id(client_2);
    request.set_filename(file_1); // client_1 still holds the lock for file_1
    status = this->service.RequestWriteAccess(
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
    status = this->service.RequestWriteAccess(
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
    ::grpc::Status status = this->service.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: client unlocking a file it holds the lock for. should succeed
    // lock the file first
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    // make sure the lock request succeeded
    EXPECT_TRUE(status.ok());
    // now client_1 unlocks file_1. should succeed
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(file_1);
    status = this->service.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: client unlocking a file another client holds the lock for. should fail
    // client 1 locks the file first
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    // make sure the lock request succeeded
    EXPECT_TRUE(status.ok());
    // client 2 tries to unlock the same file. should fail
    unlock_request.set_client_id(client_2);
    unlock_request.set_filename(file_1);
    status = this->service.ReleaseWriteAccess(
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
    status = this->service.ReleaseWriteAccess(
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
    status = this->service.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_2);
    status = this->service.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // client 2 tries to lock either file. should fail
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_1);
    status = this->service.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_2);
    status = this->service.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Lock is held by another client");

    // client 1 releases all the locks it holds. should succeed
    unlock_all_files_request.set_client_id(client_1);
    status = this->service.ReleaseAllFileLocks(
        &context,
        &unlock_all_files_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // client 2 should be able to lock both file, since client 1 released all locks
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_1);
    status = this->service.RequestWriteAccess( // lock file_1
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_2);
    status = this->service.RequestWriteAccess( // lock file_2
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
}

TEST_F(DFSServerTest, TestDelete){
    ::grpc::ServerContext context;
    ::google::protobuf::Empty response;
    ::dfs_service::WriteAccessRequest lock_request;
    ::dfs_service::ReleaseWriteAccessRequest unlock_request;
    ::dfs_service::DeleteRequest delete_request;
    ::grpc::Status status;

    const std::string client_1 = "client_1";
    const std::string client_2 = "client_2";
    const std::string file_1 = "file_1";
    const std::string file_2 = "file_2";
    const std::string file_1_path = server_mount_path + file_1;
    const std::string file_2_path = server_mount_path + file_2;
    this->__write_to_file(file_1, "file_1_data");
    this->__write_to_file(file_2, "file_2_data");

    std::int64_t t_reference = what_time_is_it();
    std::int64_t last_modified_time = t_reference; // control the modified time to test timestamp logic later
    set_modified_time(file_1_path, last_modified_time);
    set_modified_time(file_2_path, last_modified_time);
    EXPECT_EQ(nanosecond_timestamp(file_1_path), last_modified_time);
    EXPECT_EQ(nanosecond_timestamp(file_2_path), last_modified_time);

    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator deletion;
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        no_deletion_found =
        std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator(nullptr);

    // SCENARIO: Empty filename. Should fail
    delete_request.set_client_id(client_1);
    delete_request.set_filename("");
    delete_request.set_deletion_time(what_time_is_it());
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_EQ(status.error_message(), "Got empty file name.");

    // SCENARIO: Delete without locking file. Should fail
    delete_request.set_client_id(client_1);
    delete_request.set_filename(file_1);
    delete_request.set_deletion_time(what_time_is_it());
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Must lock file before deleting");
    EXPECT_TRUE(std::filesystem::exists(file_1_path));
    deletion = this->__get_deletion(file_1);
    EXPECT_EQ(deletion, no_deletion_found);

    // SCENARIO: Delete a non-existent file. Should fail.
    // setup: lock file first
    const std::string non_existent_file = "does_not_exist";
    lock_request.set_client_id(client_1);
    lock_request.set_filename(non_existent_file);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    // now try deleting a non-existent file
    delete_request.set_client_id(client_1);
    delete_request.set_filename(non_existent_file);
    delete_request.set_deletion_time(what_time_is_it());
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
    EXPECT_EQ(status.error_message(), "Can't find " + non_existent_file);
    deletion = this->__get_deletion(non_existent_file);
    EXPECT_EQ(deletion, no_deletion_found);
    // now unlock the lock to cleanup
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(non_existent_file);
    status = this->service.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: deletion event is stale. That is, a newer modify event
    // happens after the deletion. Should fail because the latest event wins
    // setup: lock file_1 for deletion
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_1);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    std::int64_t deletion_time = last_modified_time - 1; // deletion happened 1 ns before the last modification
    delete_request.set_client_id(client_1);
    delete_request.set_filename(file_1);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
    EXPECT_EQ(status.error_message(), "Stale deletion event");
    EXPECT_TRUE(std::filesystem::exists(file_1_path));
    deletion = this->__get_deletion(file_1);
    EXPECT_EQ(deletion, no_deletion_found);

    // SCENARIO: deletion event happens at the same exact nanosecond as the
    // lastest modify event. Should fail because the the latest modify event
    // takes precedence over deletion
    // set up: at this point client_1 still has lock on file_1 from the
    // scenario above. no need to reacquire
    deletion_time = last_modified_time;
    delete_request.set_client_id(client_1);
    delete_request.set_filename(file_1);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
    EXPECT_EQ(status.error_message(), "Stale deletion event");
    EXPECT_TRUE(std::filesystem::exists(file_1_path));
    deletion = this->__get_deletion(file_1);
    EXPECT_EQ(deletion, no_deletion_found);

    // SCENARIO: deletion event is the newest event. Should succeed
    deletion_time = last_modified_time + 1; // 1 nanosecond after the last modify event
    delete_request.set_client_id(client_1);
    delete_request.set_filename(file_1);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    EXPECT_FALSE(std::filesystem::exists(file_1_path));
    deletion = this->__get_deletion(file_1);
    EXPECT_NE(deletion, no_deletion_found);
    EXPECT_EQ(deletion->first, file_1);
    EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);
    // now unlock to cleanup
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(file_1);
    status = this->service.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());

    // SCENARIO: client_1 has the lock on file_2. client_2 can't delete the file
    // setup: client_1 acquires lock on file_2
    lock_request.set_client_id(client_1);
    lock_request.set_filename(file_2);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    // client_2 tries to delete file_2
    delete_request.set_client_id(client_2);
    delete_request.set_filename(file_2);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Must lock file before deleting");
    deletion = this->__get_deletion(file_2);
    EXPECT_EQ(deletion, no_deletion_found);
    // client_1 releases the lock, client_2 still can't delete because it
    // hasn't explicitly acquired the lock
    unlock_request.set_client_id(client_1);
    unlock_request.set_filename(file_2);
    status = this->service.ReleaseWriteAccess(
        &context,
        &unlock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    delete_request.set_client_id(client_2);
    delete_request.set_filename(file_2);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
    EXPECT_EQ(status.error_message(), "Must lock file before deleting");
    deletion = this->__get_deletion(file_2);
    EXPECT_EQ(deletion, no_deletion_found);
    // client_2 explicitly acquires the lock and successfully deletes the file
    lock_request.set_client_id(client_2);
    lock_request.set_filename(file_2);
    status = this->service.RequestWriteAccess(
        &context,
        &lock_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    delete_request.set_client_id(client_2);
    delete_request.set_filename(file_2);
    delete_request.set_deletion_time(deletion_time);
    status = this->service.Delete(
        &context,
        &delete_request,
        &response
    );
    EXPECT_TRUE(status.ok());
    EXPECT_FALSE(std::filesystem::exists(file_2_path));
    deletion = this->__get_deletion(file_2);
    EXPECT_NE(deletion, no_deletion_found);
    EXPECT_EQ(deletion->first, file_2);
    EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);
}

void DFSServerTest::__write_to_file(const std::string &filename, const std::string &data){
    std::fstream fs;
    const std::string filepath = server_mount_path + filename;
    fs.open(filepath, std::fstream::out);
    if(!fs.is_open()){
        std::cerr << "ERROR: __write_to_file(): " << strerror(errno) << std::endl;
        return;
    }
    fs << data;
    fs.close();
}

std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
    DFSServerTest::__get_deletion(const std::string &filename)
{
    return this->service.deletions.find(filename);
}
