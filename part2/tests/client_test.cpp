#define IN_UNIT_TEST 1

// this test suite only tests the logic in
// DFSServiceImpl without spinning up a real
// grpc::Server instance. So calling
// Shutdown() in destructor ~DFSServiceImpl
// will cause a segmentation error. Therefor
// we want this flag to conditionally avoid
// calling Shutdown() within unit test context
#define DO_NOT_SHUTDOWN_GRPC_SERVER 1

#define DO_NOT_CALL_RELEASE_ALL_CLIENT_LOCKS 1

#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "dfslib-servernode-p2.cpp"
#include "dfslib-clientnode-p2.cpp"

const std::string server_mount_path = "test_mount/server/";
const std::string client_mount_path = "test_mount/client/";
const std::string server_address = "localhost:0";

std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
    no_deletion_found =
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator(nullptr);

class DFSClientTest : public ::testing::Test{
protected:
    DFSServiceImpl service;
    std::unique_ptr<::grpc::Server> server;
    DFSClientNodeP2 client_node;
    // std::unique_ptr<dfs_service::DFSService::Stub> stub;
    CRC::Table<std::uint32_t, 32> crc_table;

    DFSClientTest() :
        service(server_mount_path, server_address, 4),
        crc_table(CRC::CRC_32())
    {}

    void SetUp() override;
    void TearDown() override;

    // helper to write random data to file
    void __write_to_file(const std::string &filepath, const std::string &data);

    std::string __get_file_data(const std::string& filepath);

    // helper to check deletion record
    bool __client_has_lock(const std::string &filename, const std::string &client_id);

    // helper to simulate locking a file
    bool __simulate_file_lock(const std::string &filename, const std::string &client_id);

    // helper to remove a file lock record
    bool __remove_file_lock(const std::string &filename);

    // helper to simulate a deletion record
    bool __simulate_deletion(const std::string &filename, const std::int64_t deletion_time);

    // helper to remove a deletion_record
    bool __remove_deletion(const std::string &filename);

    // helper to find deletion record
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        __get_deletion(const std::string &filename);
};

void DFSClientTest::SetUp()
{
    std::filesystem::create_directories(server_mount_path);
    std::filesystem::create_directories(client_mount_path);
    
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
    
    this->client_node.CreateStub(channel);
    this->client_node.SetMountPath(client_mount_path);
    this->client_node.SetDeadlineTimeout(12000);
}

void DFSClientTest::TearDown()
{
    std::filesystem::remove_all(server_mount_path);
    std::filesystem::remove_all(client_mount_path);
    this->server->Shutdown();
}

TEST_F(DFSClientTest, TestFetch){
    ::grpc::StatusCode status_code;

    size_t content_len = 10000;
    std::string file_content(content_len, 0);
    for(char &c: file_content){
        c = rand() % 256;
    }
    const std::string file_1 = "file_1";
    const std::string server_file_1_path = server_mount_path + file_1;
    this->__write_to_file(server_file_1_path, file_content);
    EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);

    const std::string empty_file = "empty_file";
    const std::string server_empty_file_path = server_mount_path + empty_file;
    this->__write_to_file(server_empty_file_path, "");
    EXPECT_EQ(this->__get_file_data(server_empty_file_path), "");

    // SCENARIO: fetching empty filename. Should fail
    {
        status_code = this->client_node.Fetch("");
        EXPECT_EQ(status_code, ::grpc::StatusCode::INVALID_ARGUMENT);
    }

    // SCENARIO: fetching non-existent file. Should fail
    {
        const std::string non_existent_file = "does_not_exist";
        const std::string non_existent_file_path = client_mount_path + non_existent_file;

        status_code = this->client_node.Fetch(non_existent_file);
        EXPECT_EQ(status_code, ::grpc::StatusCode::NOT_FOUND);
        EXPECT_FALSE(std::filesystem::exists(non_existent_file_path));
    }

    // SCENARIO: fetch file_1. Should succeed
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_TRUE(std::filesystem::exists(client_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), server_timestamp);
    }

    // SCENARIO: fetch file_1 again. content and timestamp unchanged. request should fail.
    // client file's content and timestamp should stay the same
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::string client_content_before = this->__get_file_data(client_file_1_path);
        const std::int64_t client_timestamp_before = nanosecond_timestamp(client_file_1_path);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_TRUE(std::filesystem::exists(client_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), client_content_before);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), client_timestamp_before);
    }

    // SCENARIO: change file_1 timestamp to 1ns after the current timestamp, but keep the content the samel
    // request should fail.
    // client file content and timestamp should stay the same
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);
        const std::int64_t newer_client_timestamp = server_timestamp + 1;
        set_modified_time(client_file_1_path, newer_client_timestamp);

        const std::string client_content_before = this->__get_file_data(client_file_1_path);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_TRUE(std::filesystem::exists(client_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), client_content_before);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), newer_client_timestamp);
    }

    // SCENARIO: client writes some new data to file 1, with newer timestamp than server
    // request should fail with FAILED_PRECONDITION, and nothing changes on the client's copy
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);
        const std::string updated_file_content = "new client content";
        const std::int64_t newer_client_timestamp = server_timestamp + 1;
        this->__write_to_file(client_file_1_path, updated_file_content);
        set_modified_time(client_file_1_path, newer_client_timestamp);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_TRUE(std::filesystem::exists(client_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), updated_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), newer_client_timestamp);
    }

    // SCENARIO: client writes some new data to file 1, with older time stamp than server.
    // request should succeed and client content and timestamp should match server
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);
        const std::int64_t older_client_timestamp = server_timestamp - 1;
        const std::string outdated_file_content = "outdated client content";
        this->__write_to_file(client_file_1_path, outdated_file_content);
        set_modified_time(client_file_1_path, older_client_timestamp);

        EXPECT_EQ(this->__get_file_data(client_file_1_path), outdated_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), older_client_timestamp);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), server_timestamp);
    }

    // SCENARIO: client has file_1 with up-to-date content, but older timestamp.
    // fetch should fail with ALREADY_EXISTS, but client timestamp is updated to server's timestamp
    {
        const std::string client_file_1_path = client_mount_path + file_1;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);
        const std::int64_t older_client_timestamp = server_timestamp - 1;
        this->__write_to_file(client_file_1_path, file_content);
        set_modified_time(client_file_1_path, older_client_timestamp);

        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), older_client_timestamp);

        status_code = this->client_node.Fetch(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), server_timestamp);
    }

    // SCENARIO: client doesn't have the empty file. fetch the file from server
    // . should succeed
    {
        const std::string client_empty_file_path = client_mount_path + empty_file;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_empty_file_path);

        EXPECT_FALSE(std::filesystem::exists(client_empty_file_path));

        status_code = this->client_node.Fetch(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_TRUE(std::filesystem::exists(client_empty_file_path));
        EXPECT_EQ(this->__get_file_data(client_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), server_timestamp);
    }

    // SCENARIO: client has the empty file with timestamp older than the server's.
    // fetch should fail with ALREADY_EXISTS, but client timestamp is updated to server's timestamp
    {
        const std::string client_empty_file_path = client_mount_path + empty_file;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_empty_file_path);
        const std::int64_t older_client_timestamp = server_timestamp - 1;
        set_modified_time(client_empty_file_path, older_client_timestamp);

        EXPECT_TRUE(std::filesystem::exists(client_empty_file_path));
        EXPECT_EQ(this->__get_file_data(client_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), older_client_timestamp);

        status_code = this->client_node.Fetch(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(client_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), server_timestamp);
    }

    // SCENARIO: client writes something in the empty file, timestamp is newer than server's
    // fetch should fail with FAILED_PRECONDITION and the empty file's content and timestamp stay
    {
        const std::string client_empty_file_path = client_mount_path + empty_file;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_empty_file_path);
        const std::int64_t newer_client_timestamp = server_timestamp + 1;
        const std::string client_file_content = "client data";
        this->__write_to_file(client_empty_file_path, client_file_content);
        set_modified_time(client_empty_file_path, newer_client_timestamp);

        status_code = this->client_node.Fetch(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_TRUE(std::filesystem::exists(client_empty_file_path));
        EXPECT_EQ(this->__get_file_data(client_empty_file_path), client_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), newer_client_timestamp);
    }

    // SCENARIO: clients write something in the empty file, timestamp is older than server's.
    // fetch should succeed, file content should be empty again and timestamp should be the server's timestamp
    {
        const std::string client_empty_file_path = client_mount_path + empty_file;
        const std::int64_t server_timestamp = nanosecond_timestamp(server_empty_file_path);
        const std::int64_t older_client_timestamp = server_timestamp - 1;
        this->__write_to_file(client_empty_file_path, "client data");
        set_modified_time(client_empty_file_path, older_client_timestamp);

        EXPECT_EQ(this->__get_file_data(client_empty_file_path), "client data");
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), older_client_timestamp);

        status_code = this->client_node.Fetch(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_TRUE(std::filesystem::exists(client_empty_file_path));
        EXPECT_EQ(this->__get_file_data(client_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(client_empty_file_path), server_timestamp);
    }
}

TEST_F(DFSClientTest, TestStore){
    ::grpc::StatusCode status_code;

    size_t content_len = 10000;
    std::string file_content(content_len, 0);
    for(char &c: file_content){
        c = rand() % 256;
    }
    const std::string file_1 = "file_1";
    const std::string server_file_1_path = server_mount_path + file_1;
    const std::string client_file_1_path = client_mount_path + file_1;
    this->__write_to_file(client_file_1_path, file_content);
    EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);

    const std::string empty_file = "empty_file";
    const std::string server_empty_file_path = server_mount_path + empty_file;
    const std::string client_empty_file_path = client_mount_path + empty_file;
    this->__write_to_file(client_empty_file_path, "");
    EXPECT_EQ(this->__get_file_data(client_empty_file_path), "");

    // SCENARIO: pass in an empty filename. should fail
    {
        status_code = this->client_node.Store("");
        EXPECT_EQ(status_code, ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_FALSE(this->__client_has_lock("", this->client_node.ClientId()));
    }

    // SCENARIO: pass in a non-existent file. should fail
    {
        const std::string non_existent_file = "does_not_exist";
        const std::string client_file_path = client_mount_path + non_existent_file;
        const std::string server_file_path = server_mount_path + non_existent_file;

        EXPECT_FALSE(std::filesystem::exists(client_file_path));

        const ::grpc::StatusCode status_code = this->client_node.Store(non_existent_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_FALSE(std::filesystem::exists(server_file_path));
        EXPECT_FALSE(this->__client_has_lock(non_existent_file, this->client_node.ClientId()));
    }

    // SCENARIO: client passes in file_1. should succeed.
    // server should have the same data and timestamp
    {
        const std::int64_t client_timestamp = nanosecond_timestamp(client_file_1_path);

        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_TRUE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: another client locks on file_1. should fail with RESOURCE_EXHAUSTED
    {
        const std::string other_client_id = "another_client";
        const std::string server_content_before = this->__get_file_data(server_file_1_path);
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);

        EXPECT_TRUE(this->__simulate_file_lock(file_1, other_client_id));

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::RESOURCE_EXHAUSTED);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), server_content_before);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_TRUE(this->__client_has_lock(file_1, other_client_id));
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));

        EXPECT_TRUE(this->__remove_file_lock(file_1));
        EXPECT_FALSE(this->__client_has_lock(file_1, other_client_id));
    }

    // SCENARIO: client passes in file_1 again. should fail with already exists
    // server content and timestamp stay
    {
        const std::string server_content_before = this->__get_file_data(server_file_1_path);
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), server_content_before);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: update client file_1 timestamp to newer than server, but keep content the same.
    // request should fail with ALREADY_EXISTS but server's timestamp is updated the client's
    {
        const std::int64_t server_timestamp = nanosecond_timestamp(server_file_1_path);
        const std::int64_t newer_client_timestamp = server_timestamp + 1;
        set_modified_time(client_file_1_path, newer_client_timestamp);

        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), newer_client_timestamp);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), newer_client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: update client file_1 timestamp to older than server, but keep content the same.
    // request should fail with ALREADY_EXISTS and server's timestamp is unchanged
    {
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);
        const std::int64_t older_client_timestamp = server_timestamp_before - 1;
        set_modified_time(client_file_1_path, older_client_timestamp);

        EXPECT_EQ(this->__get_file_data(client_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), older_client_timestamp);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), older_client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: update client file_1 timestamp to be older than server, and also give it
    // new content. request should fail with FAILED_PRECONDITION
    {
        const std::string server_content_before = this->__get_file_data(server_file_1_path);
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);
        const std::string updated_file_content = "old client content";
        const std::int64_t older_client_timestamp = server_timestamp_before - 1;
        this->__write_to_file(client_file_1_path, updated_file_content);
        set_modified_time(client_file_1_path, older_client_timestamp);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), server_content_before);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_EQ(this->__get_file_data(client_file_1_path), updated_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), older_client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: update client file_1 timestamp to be exactly the same as
    // server and also give it new
    // content. request should fail with FAILED_PRECONDITION. when timestamp is
    // the same, server takes precedence
    {
        const std::string server_content_before = this->__get_file_data(server_file_1_path);
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);
        const std::string updated_file_content = "client content with matching timestamp";
        this->__write_to_file(client_file_1_path, updated_file_content);
        set_modified_time(client_file_1_path, server_timestamp_before);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), server_content_before);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_EQ(this->__get_file_data(client_file_1_path), updated_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), server_timestamp_before);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: update client file_1 timestamp to be newer than
    // server and also give it new
    // content. request should succeed
    {
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);
        const std::int64_t newer_client_timestamp = server_timestamp_before + 1;
        const std::string updated_file_content = "newer client content";
        this->__write_to_file(client_file_1_path, updated_file_content);
        set_modified_time(client_file_1_path, newer_client_timestamp);

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_EQ(this->__get_file_data(server_file_1_path), updated_file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), newer_client_timestamp);
        EXPECT_EQ(this->__get_file_data(client_file_1_path), updated_file_content);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), newer_client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
    }

    // SCENARIO: upload an empty file to server. should succeed
    {
        const std::int64_t client_timestamp = nanosecond_timestamp(client_empty_file_path);

        EXPECT_FALSE(std::filesystem::exists(server_empty_file_path));

        status_code = this->client_node.Store(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_TRUE(std::filesystem::exists(server_empty_file_path));
        EXPECT_EQ(this->__get_file_data(server_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(server_empty_file_path), client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(empty_file, this->client_node.ClientId()));
    }

    // SCENARIO: upload an empty file with a newer timestamp than server. should
    // fail with ALREADY_EXISTS, but server timestamp is updated to client timestamp
    {
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_empty_file_path);
        const std::int64_t newer_client_timestamp = server_timestamp_before + 1;
        set_modified_time(client_empty_file_path, newer_client_timestamp);

        status_code = this->client_node.Store(empty_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(this->__get_file_data(server_empty_file_path), "");
        EXPECT_EQ(nanosecond_timestamp(server_empty_file_path), newer_client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(empty_file, this->client_node.ClientId()));
    }

    // SCENARIO: upload a file_1 when there's a deletion timestamp newer than
    // the file's timestamp. Should fail with FAILED_PRECONDITION. Server should
    // have no file, and the deletion record stays
    {
        const std::string client_content_before = this->__get_file_data(client_file_1_path);
        const std::int64_t client_timestamp_before = nanosecond_timestamp(client_file_1_path);
        const std::int64_t deletion_time = client_timestamp_before + 1;

        ASSERT_TRUE(std::filesystem::remove(server_file_1_path));
        ASSERT_TRUE(this->__simulate_deletion(file_1, deletion_time));

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), client_content_before);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), client_timestamp_before);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));

        const auto deletion = this->__get_deletion(file_1);
        ASSERT_NE(deletion, no_deletion_found);
        EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);
        EXPECT_TRUE(deletion->second.is_deleted());

        EXPECT_TRUE(this->__remove_deletion(file_1));
    }

    // SCENARIO: upload a file_1 when there's a deletion timestamp the same as
    // the file's timestamp. Should fail with FAILED_PRECONDITION. Server should
    // have no file, and the deletion record stays
    {
        const std::string client_content_before = this->__get_file_data(client_file_1_path);
        const std::int64_t client_timestamp_before = nanosecond_timestamp(client_file_1_path);
        const std::int64_t deletion_time = client_timestamp_before;
        this->__simulate_deletion(file_1, deletion_time);

        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));
        EXPECT_TRUE(status_code = this->client_node.Store(file_1));

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(client_file_1_path), client_content_before);
        EXPECT_EQ(nanosecond_timestamp(client_file_1_path), client_timestamp_before);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));


        const auto deletion = this->__get_deletion(file_1);
        EXPECT_NE(deletion, no_deletion_found);
        EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);
        EXPECT_TRUE(deletion->second.is_deleted());

        EXPECT_TRUE(this->__remove_deletion(file_1));
    }

    // SCENARIO: upload a file_1 when there's a deletion timestamp older than
    // the file's timestamp. Should succeed. Server should
    // have the file, and the deletion record is removed
    {
        const std::string client_content = this->__get_file_data(client_file_1_path);
        const std::int64_t client_timestamp = nanosecond_timestamp(client_file_1_path);
        const std::int64_t deletion_time = client_timestamp - 1;

        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));
        ASSERT_TRUE(this->__simulate_deletion(file_1, deletion_time));

        status_code = this->client_node.Store(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_TRUE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(server_file_1_path), client_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), client_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));

        std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
            deletion = this->__get_deletion(file_1);
        EXPECT_EQ(deletion, no_deletion_found);
    }
}

TEST_F(DFSClientTest, TestDelete){
    ::grpc::StatusCode status_code;

    size_t content_len = 10000;
    std::string file_content(content_len, 0);
    for(char &c: file_content){
        c = rand() % 256;
    }
    const std::string file_1 = "file_1";
    const std::string server_file_1_path = server_mount_path + file_1;
    const std::string client_file_1_path = client_mount_path + file_1;
    this->__write_to_file(server_file_1_path, file_content);
    EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);

    // SCENARIO: pass in an empty filename. should fail
    {
        status_code = this->client_node.Delete("");

        EXPECT_EQ(status_code, ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_TRUE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_FALSE(this->__client_has_lock("", this->client_node.ClientId()));
        EXPECT_EQ(this->__get_deletion(""), no_deletion_found);
    }

    // SCENARIO: another client holds the lock. should fail
    {
        const std::string other_client_id = "another_client";
        const std::int64_t server_timestamp_before = nanosecond_timestamp(server_file_1_path);

        EXPECT_TRUE(this->__simulate_file_lock(file_1, other_client_id));

        status_code = this->client_node.Delete(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::RESOURCE_EXHAUSTED);
        EXPECT_TRUE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), server_timestamp_before);
        EXPECT_TRUE(this->__client_has_lock(file_1, other_client_id));
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
        EXPECT_EQ(this->__get_deletion(file_1), no_deletion_found);

        EXPECT_TRUE(this->__remove_file_lock(file_1));
        EXPECT_FALSE(this->__client_has_lock(file_1, other_client_id));
    }

    // SCENARIO: deleting a non-existent file. should fail
    {
        const std::string non_existent_file = "does_not_exist";
        const std::string server_file_path = server_mount_path + non_existent_file;

        EXPECT_FALSE(std::filesystem::exists(server_file_path));

        status_code = this->client_node.Delete(non_existent_file);

        EXPECT_EQ(status_code, ::grpc::StatusCode::NOT_FOUND);
        EXPECT_FALSE(this->__client_has_lock(non_existent_file, this->client_node.ClientId()));
        EXPECT_EQ(this->__get_deletion(non_existent_file), no_deletion_found);
    }

    // SCENARIO: client tries to delete file_1 but the deletion timestamp is older than the
    // file's timestamp. should fail with FAILED_PRECONDITION
    {
        const std::int64_t future_timestamp =
            what_time_is_it() + 10 * NANOSECONDS_PER_SECOND;
        set_modified_time(server_file_1_path, future_timestamp);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), future_timestamp);

        status_code = this->client_node.Delete(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_TRUE(std::filesystem::exists(server_file_1_path));
        EXPECT_EQ(this->__get_file_data(server_file_1_path), file_content);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), future_timestamp);
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));
        EXPECT_EQ(this->__get_deletion(file_1), no_deletion_found);
    }

    // SCENARIO: client tries to delete file_1 but the deletion timestamp is newer than the
    // file's timestamp. should succeed
    {
        const std::int64_t past_timestamp =
            what_time_is_it() - 10 * NANOSECONDS_PER_SECOND;
        set_modified_time(server_file_1_path, past_timestamp);
        EXPECT_EQ(nanosecond_timestamp(server_file_1_path), past_timestamp);

        status_code = this->client_node.Delete(file_1);

        EXPECT_EQ(status_code, ::grpc::StatusCode::OK);
        EXPECT_FALSE(std::filesystem::exists(server_file_1_path));
        EXPECT_FALSE(this->__client_has_lock(file_1, this->client_node.ClientId()));

        const auto deletion = this->__get_deletion(file_1);
        ASSERT_NE(deletion, no_deletion_found);
        EXPECT_TRUE(deletion->second.is_deleted());
        EXPECT_GT(deletion->second.last_modified_time(), past_timestamp);
    }
}

void DFSClientTest::__write_to_file(const std::string &filepath, const std::string &data)
{
    std::fstream fs;
    fs.open(filepath, std::fstream::out);
    if(!fs.is_open()){
        std::cerr << "ERROR: __write_to_file(): " << strerror(errno) << std::endl;
        return;
    }
    fs << data;
    fs.close();
}

std::string DFSClientTest::__get_file_data(const std::string &filepath)
{
    std::ifstream f(filepath);
    if(!f.is_open()){
        std::cerr << "ERROR: __get_file_data(): " << strerror(errno) << std::endl;
        return "";
    }
    std::stringstream file_data_buf;
    file_data_buf << f.rdbuf();
    return file_data_buf.str();
}

bool DFSClientTest::__client_has_lock(const std::string &filename, const std::string &client_id)
{
    std::lock_guard g(this->service.write_locks_mutex);
    return this->service.__client_has_lock(filename, client_id);
}

bool DFSClientTest::__simulate_file_lock(const std::string &filename, const std::string &client_id)
{
    std::lock_guard g(this->service.write_locks_mutex);
    return this->service.write_locks.emplace(filename, client_id).second;
}

bool DFSClientTest::__remove_file_lock(const std::string &filename)
{
    std::lock_guard g(this->service.write_locks_mutex);
    return this->service.write_locks.erase(filename);
}

bool DFSClientTest::__simulate_deletion(const std::string &filename, const std::int64_t deletion_time)
{
    std::lock_guard g(this->service.deletions_mutex);
    return this->service.deletions.emplace(
        filename,
        build_deleted_file_attribute(deletion_time)
    ).second;
}

bool DFSClientTest::__remove_deletion(const std::string &filename){
    return this->service.deletions.erase(filename);
}

std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
DFSClientTest::__get_deletion(const std::string &filename)
{
    std::lock_guard g(this->service.deletions_mutex);
    return this->service.deletions.find(filename);
}
