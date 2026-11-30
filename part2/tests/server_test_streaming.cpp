/**
 * Test suite for streaming methods Fetch() and Store()
 */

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
const std::string server_address = "localhost:0";

class DFSServerTestStreaming : public ::testing::Test{
protected:
    DFSServiceImpl service;
    std::unique_ptr<::grpc::Server> server;
    std::unique_ptr<dfs_service::DFSService::Stub> stub;
    CRC::Table<std::uint32_t, 32> crc_table;

    DFSServerTestStreaming() :
        service(server_mount_path, server_address, 4),
        crc_table(CRC::CRC_32())
    {}

    void SetUp() override;
    void TearDown() override;

    std::string __get_file_data(const std::string& filepath);

    // helper to check deletion record
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        __get_deletion(const std::string &filename);


    // helper to write random data to file
    void __write_to_file(const std::string &filename, const std::string &data);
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
    server->Shutdown();
}

TEST_F(DFSServerTestStreaming, TestStore){
    google::protobuf::Empty response;
    dfs_service::StoreRequestPacket payload;
    ::grpc::Status status;
    std::unique_ptr<grpc::ClientWriter<dfs_service::StoreRequestPacket>> writer;
    ::dfs_service::WriteAccessRequest lock_request;
    ::dfs_service::DeleteRequest delete_request;

    const std::string client_1 = "client_1";
    const std::string file_1 = "file_1";
    const std::string file_2 = "file_2";
    const std::string file_1_path = server_mount_path + file_1;
    const std::string file_2_path = server_mount_path + file_2;

    const std::int64_t t_reference = what_time_is_it();
    std::int64_t last_modified_time = t_reference;

    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator deletion;
    std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        no_deletion_found =
        std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator(nullptr);

    std::uint64_t deletion_time;

    // SCENARIO: the first package is not file attribute. should fail.
    {
        ::grpc::ClientContext context;
        writer = this->stub->Store(&context, &response);
        payload.set_data("file_data");
        EXPECT_TRUE(writer->Write(payload)); // sending should be successful
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_EQ(status.error_message(), "The first payload must be the file attribute.");
    }

    // SCENARIO: filename is empty. should fail
    {
        ::grpc::ClientContext context;
        writer = this->stub->Store(&context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename("");
        EXPECT_TRUE(writer->Write(payload)); // sending should be successful
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_EQ(status.error_message(), "Got empty file name.");
    }

    // SCENARIO: client doesn't lock before writing. Should fail
    {
        ::grpc::ClientContext context;
        writer = this->stub->Store(&context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(0); // just a dummy checksum
        payload.mutable_file_attribute()->set_last_modified_time(what_time_is_it());
        EXPECT_TRUE(writer->Write(payload)); // sending should be successful
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::RESOURCE_EXHAUSTED);
        EXPECT_EQ(status.error_message(), "Must lock file before writing");
        EXPECT_FALSE(std::filesystem::exists(file_1_path));
    }

    // SCENARIO: client uploads a newfile after acquiring lock. should succeed
    {
        //lock the file first
        ::grpc::ServerContext server_context;
        lock_request.set_client_id(client_1);
        lock_request.set_filename(file_1);
        status = this->service.RequestWriteAccess(
            &server_context,
            &lock_request,
            &response
        );
        EXPECT_TRUE(status.ok());
        // now store the file to server
        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        // send filemeta data
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        // just a dummy checksum because the file doesn't exist on the server yet
        // so it won't trigger the checksum comparison
        payload.mutable_file_attribute()->set_checksum(0);
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        // send file data in 2 rounds
        payload.set_data("abc");
        EXPECT_TRUE(writer->Write(payload));
        payload.set_data("def");
        EXPECT_TRUE(writer->Write(payload));
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_TRUE(status.ok());
        EXPECT_TRUE(std::filesystem::exists(file_1_path));
        EXPECT_EQ(this->__get_file_data(file_1_path), "abcdef");
        EXPECT_EQ(nanosecond_timestamp(file_1_path), last_modified_time);
    }

    // SCENARIO: client uploads an existing file (file_1) and the content hasn't changed
    // (checksum matches server's checksum)
    {
        // client_1 still has the lock from the previous scenario. no need to lock
        // setup: get the checksum from server and use the exact checksum in the request
        std::uint32_t checksum = dfs_file_checksum(file_1_path, &(this->crc_table));
        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        // send filemeta data
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(checksum);
        // send a new last modified time (last_modified_time + 1). this should not be used on the existing file
        // instead it should retain the old modify timestamp (last_modified_time)
        std::int64_t new_modified_time = last_modified_time + 1;
        payload.mutable_file_attribute()->set_last_modified_time(new_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_message(), "File content already up-to-date");
        EXPECT_EQ(nanosecond_timestamp(file_1_path), new_modified_time); // timestamp should be updated to the lastest
        EXPECT_EQ(
            dfs_file_checksum(file_1_path, &(this->crc_table)),
            checksum
        ); // content unchanged
    }

    // SCENARIO: client uploads a file with a different content but older than
    // the server file. Should fail
    {
        // client_1 still has the lock from the previous scenario. no need to lock
        // setup: get the checksum from server and use a different checksum (checksum + 1)
        // for the request to get past the checksum check
        std::uint32_t server_checksum = dfs_file_checksum(file_1_path, &(this->crc_table));
        std::uint32_t client_checksum = server_checksum + 1;
        std::string server_file_data = this->__get_file_data(file_1_path);
        last_modified_time = nanosecond_timestamp(file_1_path);

        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(client_checksum);
        // timestamp of client file is 1ns older than the server's
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time - 1);
        EXPECT_TRUE(writer->Write(payload));
        payload.set_data(server_file_data + "xyz");
        // server should reject any additional payload after seeing
        // the client timestamp is older
        writer->Write(payload);
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_message(), "Client file is older than server file");
        EXPECT_EQ(nanosecond_timestamp(file_1_path), last_modified_time); // timestamp should be unchanged
        EXPECT_EQ(
            dfs_file_checksum(file_1_path, &(this->crc_table)),
            server_checksum
        ); // content unchanged
        EXPECT_EQ(
            this->__get_file_data(file_1_path),
            server_file_data
        ); // content unchanged
    }

    // SCENARIO: client uploads a file with a different content but has the exact nanosecond
    // timestamp as the server. Should fail because the server takes precedence
    {
        // client_1 still has the lock from the previous scenario. no need to lock
        // setup: get the checksum from server and use a different checksum (checksum + 1)
        // for the request to get past the checksum check
        std::uint32_t server_checksum = dfs_file_checksum(file_1_path, &(this->crc_table));
        std::uint32_t client_checksum = server_checksum + 1;
        std::string server_file_data = this->__get_file_data(file_1_path);

        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(client_checksum);
        // timestamp of client file is the same the server's
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        payload.set_data(server_file_data + "xyz");
        // server should reject any additional payload after seeing
        // the client timestamp is the same
        writer->Write(payload);
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_message(), "Client file is older than server file");
        EXPECT_EQ(nanosecond_timestamp(file_1_path), last_modified_time); // timestamp should be unchanged
        EXPECT_EQ(
            dfs_file_checksum(file_1_path, &(this->crc_table)),
            server_checksum
        ); // content unchanged
        EXPECT_EQ(
            this->__get_file_data(file_1_path),
            server_file_data
        ); // content unchanged
    }

    // SCENARIO: client uploads a file with a different content and has the nanosecond
    // timestamp newer than that of the server. should succeed
    {
        // client_1 still has the lock from the previous scenario. no need to lock
        // setup: get the checksum from server and use a different checksum (checksum + 1)
        // for the request to get past the checksum check
        std::uint32_t server_checksum = dfs_file_checksum(file_1_path, &(this->crc_table));
        std::uint32_t client_checksum = server_checksum + 1;
        std::string server_file_data = this->__get_file_data(file_1_path);
        std::string client_file_data = server_file_data + "xyz";

        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(client_checksum);
        // timestamp of client file is 1ns newer than the server's
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time + 1);
        EXPECT_TRUE(writer->Write(payload));
        payload.set_data(client_file_data);
        writer->Write(payload);
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(nanosecond_timestamp(file_1_path), last_modified_time + 1); // timestamp should be unchanged
        EXPECT_NE(
            dfs_file_checksum(file_1_path, &(this->crc_table)),
            server_checksum
        ); // checksum changed
        EXPECT_EQ(
            this->__get_file_data(file_1_path),
            client_file_data
        );
    }

    // SCENARIO: there's a delete that's newer than the client last modified timestamp.
    // Should fail
    {
        // client_1 still has the lock from the previous scenario. no need to lock
        // setup: delete the file from the server with a newer timestamp
        ::grpc::ServerContext server_context;
        deletion_time = nanosecond_timestamp(file_1_path) + 1;
        delete_request.set_client_id(client_1);
        delete_request.set_filename(file_1);
        delete_request.set_deletion_time(deletion_time);
        status = this->service.Delete(
            &server_context,
            &delete_request,
            &response
        );
        EXPECT_TRUE(status.ok());
        EXPECT_FALSE(std::filesystem::exists(file_1_path));
        deletion = this->__get_deletion(file_1);
        EXPECT_NE(deletion, no_deletion_found);
        EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);

        last_modified_time = deletion_time - 1; //older than deletion time
        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(123); // just a dummy checksum
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_message(), "File has been deleted");
        EXPECT_FALSE(std::filesystem::exists(file_1_path));
    }

    // SCENARIO: there's a delete that's older than the client last modified timestamp.
    // Should succeed and also clear out the deletion record
    {
        // sanity check: the deletion should still be there from the previous scenario
        deletion = this->__get_deletion(file_1);
        EXPECT_NE(deletion, no_deletion_found);
        EXPECT_EQ(deletion->second.last_modified_time(), deletion_time);

        last_modified_time = deletion_time + 1; //newer than deletion time
        ::grpc::ClientContext client_context;
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_1);
        payload.mutable_file_attribute()->set_checksum(123); // just a dummy checksum
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        std::string client_data = "123456";
        payload.set_data(client_data);
        EXPECT_TRUE(writer->Write(payload));
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_TRUE(status.ok());
        EXPECT_TRUE(std::filesystem::exists(file_1_path));
        EXPECT_EQ(
            this->__get_file_data(file_1_path),
            client_data
        );
        
        // deletion record is removed
        deletion = this->__get_deletion(file_1);
        EXPECT_EQ(deletion, no_deletion_found);
    }

    // SCENARIO: client store an empty file. should succeed
    {
        //lock file_2 for writing

        //lock the file first
        ::grpc::ServerContext server_context;
        lock_request.set_client_id(client_1);
        lock_request.set_filename(file_2);
        status = this->service.RequestWriteAccess(
            &server_context,
            &lock_request,
            &response
        );
        EXPECT_TRUE(status.ok());

        // write an empty file_2
        ::grpc::ClientContext client_context;
        last_modified_time = what_time_is_it();
        writer = this->stub->Store(&client_context, &response);
        payload.mutable_file_attribute()->set_client_id(client_1);
        payload.mutable_file_attribute()->set_filename(file_2);
        payload.mutable_file_attribute()->set_checksum(0);
        payload.mutable_file_attribute()->set_last_modified_time(last_modified_time);
        EXPECT_TRUE(writer->Write(payload));
        payload.set_data("");
        EXPECT_TRUE(writer->Write(payload));
        writer->WritesDone();
        status = writer->Finish();
        EXPECT_TRUE(std::filesystem::exists(file_2_path));
        EXPECT_EQ(
            this->__get_file_data(file_2_path),
            ""
        );
    }
}

TEST_F(DFSServerTestStreaming, TestFetch){
    dfs_service::FetchRequest request;
    ::grpc::Status status;
    std::unique_ptr<grpc::ClientReader<dfs_service::FetchResponsePacket>> reader;

    // generate some random file data
    size_t content_len = 10000;
    std::string file_content(content_len, 0);
    for(char &c: file_content){
        c = rand() % 256;
    }
    const std::string file_1 = "file_1";
    const std::string file_1_path = server_mount_path + file_1;
    this->__write_to_file(file_1, file_content);
    EXPECT_EQ(this->__get_file_data(file_1_path), file_content);

    // SCENARIO: filename is empty. should fail
    {
        ::grpc::ClientContext context;
        request.set_filename("");
        request.set_checksum(123);// dummy checksum
        reader = this->stub->Fetch(&context, request);
        status = reader->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_EQ(status.error_message(), "Got empty file name.");
    }

    // SCENARIO: request non-existent file. should fail
    {
        const std::string filename = "non_existent_file";
        ::grpc::ClientContext context;
        request.set_filename(filename);
        request.set_checksum(123); // dummy checksum
        reader = this->stub->Fetch(&context, request);
        status = reader->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
        EXPECT_EQ(status.error_message(), "Can't find " + filename);
    }

    // SCENARIO: request with same checksum. should fail.
    // the first packet should contain the server timestamp
    {
        ::grpc::ClientContext context;
        dfs_service::FetchResponsePacket packet;
        request.set_filename(file_1);
        request.set_checksum(dfs_file_checksum(file_1_path, &this->crc_table));

        reader = this->stub->Fetch(&context, request);
        ASSERT_TRUE(reader->Read(&packet));
        EXPECT_TRUE(packet.has_last_modified_time());
        EXPECT_EQ(packet.last_modified_time(), nanosecond_timestamp(file_1_path));

        status = reader->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::ALREADY_EXISTS);
        EXPECT_EQ(status.error_message(), "File content already up-to-date");
    }

    // SCENARIO: request with different checksum, but client timestamp is newer.
    // should fail
    {
        ::grpc::ClientContext context;
        dfs_service::FetchResponsePacket packet;
        const std::int64_t server_timestamp = nanosecond_timestamp(file_1_path);
        const std::uint32_t server_checksum =
            dfs_file_checksum(file_1_path, &this->crc_table);
        request.set_filename(file_1);
        request.set_checksum(server_checksum + 1);
        request.set_last_modified_time(server_timestamp + 1);

        reader = this->stub->Fetch(&context, request);
        ASSERT_TRUE(reader->Read(&packet));
        EXPECT_TRUE(packet.has_last_modified_time());
        EXPECT_EQ(packet.last_modified_time(), server_timestamp);

        status = reader->Finish();
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.error_code(), ::grpc::StatusCode::FAILED_PRECONDITION);
        EXPECT_EQ(status.error_message(), "Client has newer file. Store instead");
    }

    // SCENARIO: request with different checksum, and client timestamp is older.
    // should succeed. 
    {
        ::grpc::ClientContext context;
        dfs_service::FetchResponsePacket packet;
        const std::int64_t server_timestamp = nanosecond_timestamp(file_1_path);
        const std::uint32_t server_checksum =
            dfs_file_checksum(file_1_path, &this->crc_table);
        std::string received_data;
        request.set_filename(file_1);
        request.set_checksum(server_checksum + 1);
        request.set_last_modified_time(server_timestamp - 1);

        reader = this->stub->Fetch(&context, request);
        ASSERT_TRUE(reader->Read(&packet));
        EXPECT_TRUE(packet.has_last_modified_time());
        EXPECT_EQ(packet.last_modified_time(), server_timestamp);
        while(reader->Read(&packet)){
            if(packet.has_data()){
                received_data.append(packet.data());
            }
        }

        status = reader->Finish();
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(received_data, file_content);
    }

    // SCENARIO: request with different checksum, and client timestamp is exactly the same.
    // should succeed (server takes precedent in the case of same timestamp)
    {
        ::grpc::ClientContext context;
        dfs_service::FetchResponsePacket packet;
        const std::int64_t server_timestamp = nanosecond_timestamp(file_1_path);
        const std::uint32_t server_checksum =
            dfs_file_checksum(file_1_path, &this->crc_table);
        std::string received_data;
        request.set_filename(file_1);
        request.set_checksum(server_checksum + 1);
        request.set_last_modified_time(server_timestamp);

        reader = this->stub->Fetch(&context, request);
        ASSERT_TRUE(reader->Read(&packet));
        EXPECT_TRUE(packet.has_last_modified_time());
        EXPECT_EQ(packet.last_modified_time(), server_timestamp);
        while(reader->Read(&packet)){
            if(packet.has_data()){
                received_data.append(packet.data());
            }
        }

        status = reader->Finish();
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(received_data, file_content);
    }
}

std::string DFSServerTestStreaming::__get_file_data(const std::string &filepath){
    std::ifstream f(filepath);
    if(!f.is_open()){
        std::cerr << "ERROR: __get_file_data(): " << strerror(errno) << std::endl;
        return "";
    }
    std::stringstream file_data_buf;
    file_data_buf << f.rdbuf();
    return file_data_buf.str();
}

std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator DFSServerTestStreaming::__get_deletion(const std::string &filename){
    return this->service.deletions.find(filename);
}

void DFSServerTestStreaming::__write_to_file(const std::string &filename, const std::string &data)
{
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
