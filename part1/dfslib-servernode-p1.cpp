#include <map>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <errno.h>
#include <iostream>
#include <fstream>
#include <getopt.h>
#include <dirent.h>
#include <sys/stat.h>
#include <grpcpp/grpcpp.h>

#include "src/dfs-utils.h"
#include "dfslib-shared-p1.h"
#include "dfslib-servernode-p1.h"
#include "proto-src/dfs-service.grpc.pb.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReader;
using grpc::ServerWriter;
using grpc::Status;
using grpc::StatusCode;

using dfs_service::DFSService;

//
// STUDENT INSTRUCTION:
//
// DFSServiceImpl is the implementation service for the rpc methods
// and message types you defined in the `dfs-service.proto` file.
//
// You should add your definition overrides here for the specific
// methods that you created for your GRPC service protocol. The
// gRPC tutorial described in the readme is a good place to get started
// when trying to understand how to implement this class.
//
// The method signatures generated can be found in `proto-src/dfs-service.grpc.pb.h` file.
//
// Look for the following section:
//
//      class Service : public ::grpc::Service {
//
// The methods returning grpc::Status are the methods you'll want to override.
//
// In C++, you'll want to use the `override` directive as well. For example,
// if you have a service method named MyMethod that takes a MyMessageType
// and a ServerWriter, you'll want to override it similar to the following:
//
//      Status MyMethod(ServerContext* context,
//                      const MyMessageType* request,
//                      ServerWriter<MySegmentType> *writer) override {
//
//          /** code implementation here **/
//      }
//
class DFSServiceImpl final : public DFSService::Service
{

private:
    /** The mount path for the server **/
    std::string mount_path;

    /**
     * Prepend the mount path to the filename.
     *
     * @param filepath
     * @return
     */
    const std::string WrapPath(const std::string &filepath)
    {
        return this->mount_path + filepath;
    }

public:
    DFSServiceImpl(const std::string &mount_path) : mount_path(mount_path)
    {
    }

    ~DFSServiceImpl() {}

    //
    // STUDENT INSTRUCTION:
    //
    // Add your additional code here, including
    // implementations of your protocol service methods
    //

    ::grpc::Status Store(
        ::grpc::ServerContext *context,
        ::grpc::ServerReader<::dfs_service::StoreRequestPacket> *reader,
        ::dfs_service::StoreResponse *response
    ) override;

    ::grpc::Status Fetch(
        ::grpc::ServerContext* context,
        const ::dfs_service::FetchRequest* request,
        ::grpc::ServerWriter< ::dfs_service::FetchResponsePacket>* writer
    ) override;

    ::grpc::Status Delete(
        ::grpc::ServerContext* context,
        const ::dfs_service::DeleteRequest* request,
        ::google::protobuf::Empty* response
    ) override;

    ::grpc::Status List(
        ::grpc::ServerContext* context,
        const ::google::protobuf::Empty* request,
        ::dfs_service::ListResponse* response
    ) override;

    ::grpc::Status Stat(
        ::grpc::ServerContext* context,
        const ::dfs_service::StatRequest* request,
        ::dfs_service::StatResponse* response
    ) override;
};

//
// STUDENT INSTRUCTION:
//
// The following three methods are part of the basic DFSServerNode
// structure. You may add additional methods or change these slightly,
// but be aware that the testing environment is expecting these three
// methods as-is.
//
/**
 * The main server node constructor
 *
 * @param server_address
 * @param mount_path
 */
DFSServerNode::DFSServerNode(const std::string &server_address,
                             const std::string &mount_path,
                             std::function<void()> callback) : server_address(server_address), mount_path(mount_path), grader_callback(callback) {}

/**
 * Server shutdown
 */
DFSServerNode::~DFSServerNode() noexcept
{
    dfs_log(LL_SYSINFO) << "DFSServerNode shutting down";
    this->server->Shutdown();
}

/** Server start **/
void DFSServerNode::Start()
{
    DFSServiceImpl service(this->mount_path);
    ServerBuilder builder;
    builder.AddListeningPort(this->server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    this->server = builder.BuildAndStart();
    dfs_log(LL_SYSINFO) << "DFSServerNode server listening on " << this->server_address;
    this->server->Wait();
}

//
// STUDENT INSTRUCTION:
//
// Add your additional DFSServerNode definitions here
//

::grpc::Status DFSServiceImpl::Store(
    ::grpc::ServerContext *context,
    ::grpc::ServerReader<::dfs_service::StoreRequestPacket> *reader,
    ::dfs_service::StoreResponse *response){

    ::dfs_service::StoreRequestPacket payload;

    // the first payload must have the filename
    reader->Read(&payload);
    if (!payload.has_filename()){
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "The first payload must be the file name.");
    }
    const std::string &filename = payload.filename();
    if (filename.empty()){
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::fstream file;
    std::string filepath = this->mount_path + filename;
    file.open(filepath, std::fstream::out);
    if (!file.is_open()){
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "Fail to open file: " + std::string(strerror(errno)));
    }

    // now read subsequent payloads (should be type data) and write to file
    while (reader->Read(&payload)){
        file << payload.data();
    }

    file.close();
    return Status::OK;
}

::grpc::Status DFSServiceImpl::Fetch(
    ::grpc::ServerContext *context,
    const ::dfs_service::FetchRequest *request,
    ::grpc::ServerWriter<::dfs_service::FetchResponsePacket> *writer){
    
    const std::string &filename = request->filename();
    if (filename.empty()){
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::string filepath = this->mount_path + filename;
    if(!std::filesystem::exists(filepath)){
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename); 
    }

    std::fstream file;
    file.open(filepath, std::fstream::in);
    if (!file.is_open()){
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "Fail to open file: " + std::string(strerror(errno)));
    }

    char file_buf[BUFFER_CAPACITY];
    ::dfs_service::FetchResponsePacket payload;
    while(1){
        file.read(file_buf, BUFFER_CAPACITY);
        size_t bytes_read = file.gcount();
        payload.set_data(file_buf, bytes_read);
        writer->Write(payload);
        if(file.eof()){break;}
    }

    file.close();
    return Status::OK;
}

::grpc::Status DFSServiceImpl::Delete(
    ::grpc::ServerContext *context,
    const ::dfs_service::DeleteRequest *request,
    ::google::protobuf::Empty *response){
    
 
    const std::string &filename = request->filename();
    if (filename.empty()){
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::string filepath = this->mount_path + filename;
    if(!std::filesystem::exists(filepath)){
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename); 
    }

    std::error_code error;
    if(!std::filesystem::remove(filepath, error)){
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            error.message()
        );
    }
    
    return Status::OK;
}

::grpc::Status DFSServiceImpl::List(
    ::grpc::ServerContext *context,
    const ::google::protobuf::Empty *request,
    ::dfs_service::ListResponse *response){

    std::filesystem::directory_iterator dir_iter{this->mount_path};

    for(const std::filesystem::directory_entry &entry: dir_iter){
        if(!std::filesystem::is_regular_file(entry.path())){
            continue;
        }

        struct stat st;
        if(stat(entry.path().c_str(), &st) < 0){
            return ::grpc::Status(
                ::grpc::StatusCode::INTERNAL,
                "List() error" + std::string(strerror(errno))
            );
        }
        int64_t last_modified_time = st.st_mtim.tv_sec;

        response->mutable_file_stats()->emplace(
            entry.path().filename().c_str(),
            last_modified_time
        );
    }

    return Status::OK;
}

::grpc::Status DFSServiceImpl::Stat(
    ::grpc::ServerContext *context,
    const ::dfs_service::StatRequest *request,
    ::dfs_service::StatResponse *response){

    const std::string &filename = request->filename();
    if(filename.empty()){
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::string filepath = this->mount_path + filename;
    if(!std::filesystem::exists(filepath)){
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename); 
    }

    struct stat st;
    if(stat(filepath.c_str(), &st) < 0){
        return ::grpc::Status(
                ::grpc::StatusCode::INTERNAL,
                "Stat() error" + std::string(strerror(errno))
            );
    }

    response->set_size(st.st_size);
    response->set_last_modified_time(st.st_mtim.tv_sec);

    return Status::OK;
}
