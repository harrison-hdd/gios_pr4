#include <regex>
#include <vector>
#include <string>
#include <thread>
#include <cstdio>
#include <chrono>
#include <errno.h>
#include <csignal>
#include <iostream>
#include <sstream>
#include <fstream>
#include <iomanip>
#include <getopt.h>
#include <unistd.h>
#include <limits.h>
#include <sys/inotify.h>
#include <grpcpp/grpcpp.h>

#include "dfslib-shared-p1.h"
#include "dfslib-clientnode-p1.h"
#include "proto-src/dfs-service.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientWriter;
using grpc::Status;
using grpc::StatusCode;

//
// STUDENT INSTRUCTION:
//
// You may want to add aliases to your namespaced service methods here.
// All of the methods will be under the `dfs_service` namespace.
//
// For example, if you have a method named MyMethod, add
// the following:
//
//      using dfs_service::MyMethod
//

DFSClientNodeP1::DFSClientNodeP1() : DFSClientNode() {}

DFSClientNodeP1::~DFSClientNodeP1() noexcept {}

StatusCode DFSClientNodeP1::Store(const std::string &filename){

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to store a file here. This method should
    // connect to your gRPC service implementation method
    // that can accept and store a file.
    //
    // When working with files in gRPC you'll need to stream
    // the file contents, so consider the use of gRPC's ClientWriter.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::NOT_FOUND - if the file cannot be found on the client
    // StatusCode::CANCELLED otherwise
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    dfs_service::StoreResponse response;

    std::unique_ptr<grpc::ClientWriter<dfs_service::StoreRequestPacket>> writer =
        this->service_stub->Store(context.get(), &response);

    std::fstream file;
    std::string filepath = this->mount_path + filename;
    file.open(filepath, std::fstream::in);
    if (!file.is_open())
    {
        std::cerr << "Store() - Failed to open file: " << strerror(errno) << std::endl;
        return StatusCode::INVALID_ARGUMENT;
    }

    dfs_service::StoreRequestPacket payload;
    payload.set_filename(filename);
    writer->Write(payload);

    char file_buf[BUFFER_CAPACITY];
    
    while(1){
        file.read(file_buf, BUFFER_CAPACITY);
        size_t bytes_read = file.gcount();
        payload.set_data(file_buf, bytes_read);
        writer->Write(payload);
        if (file.eof()){ break; }
    }
    file.close();
    writer->WritesDone();

    ::grpc::Status status = writer->Finish();

    if (!status.ok())
    {
        std::cerr << "Store() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

StatusCode DFSClientNodeP1::Fetch(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to fetch a file here. This method should
    // connect to your gRPC service implementation method
    // that can accept a file request and return the contents
    // of a file from the service.
    //
    // As with the store function, you'll need to stream the
    // contents, so consider the use of gRPC's ClientReader.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::NOT_FOUND - if the file cannot be found on the server
    // StatusCode::CANCELLED otherwise
    //
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    if(filename.empty()){ return StatusCode::INVALID_ARGUMENT; }

    ::dfs_service::FetchRequest request;
    request.set_filename(filename);

    std::unique_ptr< ::grpc::ClientReader< ::dfs_service::FetchResponsePacket>> reader =
        this->service_stub->Fetch(context.get(), request);
    
    std::fstream file;
    std::string filepath = this->mount_path + filename;
    file.open(filepath, std::fstream::out);
    if(!file.is_open()){
        std::cerr << "Failed to open for write: " + filepath << std::endl;
        return StatusCode::INTERNAL;
    }

    ::dfs_service::FetchResponsePacket payload;
    while(reader->Read(&payload)){
        file << payload.data();
    }
    file.close();

    grpc::Status status = reader->Finish();

    if(!status.ok()){
        std::cerr << "Fetch() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

StatusCode DFSClientNodeP1::Delete(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to delete a file here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::NOT_FOUND - if the file cannot be found on the server
    // StatusCode::CANCELLED otherwise
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    if(filename.empty()){ return StatusCode::INVALID_ARGUMENT; }

    ::dfs_service::DeleteRequest request;
    request.set_filename(filename);

    google::protobuf::Empty response;

    grpc::Status status = this->service_stub->Delete(context.get(), request, &response);

    if(!status.ok()){
        std::cerr << "Delete() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

StatusCode DFSClientNodeP1::List(std::map<std::string, int> *file_map, bool display)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to list all files here. This method
    // should connect to your service's list method and return
    // a list of files using the message type you created.
    //
    // The file_map parameter is a simple map of files. You should fill
    // the file_map with the list of files you receive with keys as the
    // file name and values as the modified time (mtime) of the file
    // received from the server.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::CANCELLED otherwise
    //
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();
    google::protobuf::Empty request;
    dfs_service::ListResponse response;

    grpc::Status status = this->service_stub->List(context.get(), request, &response);

    if(!status.ok()){
        std::cerr << "List() error: " << status.error_message() << std::endl;
        return status.error_code();
    }

    for(const auto &[filename, last_modified_time]: response.file_stats()){
        file_map->emplace(filename, last_modified_time);
        if(display){
            std::cout << filename << " " << last_modified_time << std::endl;
        }
    }

    return StatusCode::OK;
}

StatusCode DFSClientNodeP1::Stat(const std::string &filename, void *file_status)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to get the status of a file here. This method should
    // retrieve the status of a file on the server. Note that you won't be
    // tested on this method, but you will most likely find that you need
    // a way to get the status of a file in order to synchronize later.
    //
    // The status might include data such as name, size, mtime, crc, etc.
    //
    // The file_status is left as a void* so that you can use it to pass
    // a message type that you defined. For instance, may want to use that message
    // type after calling Stat from another method.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::NOT_FOUND - if the file cannot be found on the server
    // StatusCode::CANCELLED otherwise
    //
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    ::dfs_service::StatRequest request;
    request.set_filename(filename);

    ::dfs_service::StatResponse response;
   
    ::grpc::Status status = this->service_stub->Stat(context.get(), request, &response);
    if(!status.ok()){
        std::cerr << "Stat() error: " << status.error_message() << std::endl;
        return status.error_code();
    }

    // USE RESULT HERE

    return StatusCode::OK;
}

std::unique_ptr<::grpc::ClientContext> DFSClientNodeP1::__make_context(){
    std::unique_ptr<::grpc::ClientContext> context = std::make_unique<::grpc::ClientContext>();
    context->set_deadline(
         std::chrono::system_clock::now() + std::chrono::milliseconds(this->deadline_timeout)
    );
    return context;
}

//
// STUDENT INSTRUCTION:
//
// Add your additional code here, including
// implementations of your client methods
//
