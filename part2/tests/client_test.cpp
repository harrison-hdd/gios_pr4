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
