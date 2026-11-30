#include <regex>
#include <mutex>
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
#include <utime.h>

#include "src/dfs-utils.h"
#include "src/dfslibx-clientnode-p2.h"
#include "dfslib-shared-p2.h"
#include "dfslib-clientnode-p2.h"
#include "proto-src/dfs-service.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientWriter;
using grpc::Status;
using grpc::StatusCode;

extern dfs_log_level_e DFS_LOG_LEVEL;



DFSClientNodeP2::DFSClientNodeP2() : DFSClientNode() {}
DFSClientNodeP2::~DFSClientNodeP2() {
    dfs_log(LL_DEBUG3) << "DESTRUCTOR DFSClientNodeP2::~DFSClientNodeP2() called";

    #ifndef DO_NOT_CALL_RELEASE_ALL_CLIENT_LOCKS // flag from unit test
    int attempts = 100;
    while(
        this->ReleaseAllFileLocks() != grpc::StatusCode::OK &&
        attempts-->0
    ){
        sleep(3);
    }
    #endif
}

grpc::StatusCode DFSClientNodeP2::RequestWriteAccess(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to obtain a write lock here when trying to store a file.
    // This method should request a write lock for the given file at the server,
    // so that the current client becomes the sole creator/writer. If the server
    // responds with a RESOURCE_EXHAUSTED response, the client should cancel
    // the current file storage
    //
    // The StatusCode response should be:
    //
    // OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot be obtained
    // StatusCode::CANCELLED otherwise
    //
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();
    dfs_service::WriteAccessRequest request;
    request.set_filename(filename);
    request.set_client_id(this->client_id);

    google::protobuf::Empty response;

    grpc::Status status = this->service_stub->RequestWriteAccess(context.get(), request, &response);

    if (!status.ok())
    {
        std::cerr << "RequestWriteAccess() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

grpc::StatusCode DFSClientNodeP2::ReleaseWriteAccess(const std::string &filename)
{
    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();
    dfs_service::ReleaseWriteAccessRequest request;
    request.set_filename(filename);
    request.set_client_id(this->client_id);

    google::protobuf::Empty response;

    grpc::Status status = this->service_stub->ReleaseWriteAccess(context.get(), request, &response);

    if (!status.ok())
    {
        std::cerr << "ReleaseWriteAccess() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

grpc::StatusCode DFSClientNodeP2::ReleaseAllFileLocks(){
    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();
    dfs_service::ReleaseAllFileLocksRequest request;
    request.set_client_id(this->client_id);
    google::protobuf::Empty response;
    
    grpc::Status status = this->service_stub->ReleaseAllFileLocks(context.get(), request, &response);
    if(!status.ok()){
        std::cerr << "ReleaseAllFileLocks() error: " << status.error_message() << std::endl;
    }

    return status.error_code();
}

grpc::StatusCode DFSClientNodeP2::Store(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to store a file here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // You can start with your Part 1 implementation. However, you will
    // need to adjust this method to recognize when a file trying to be
    // stored is the same on the server (i.e. the ALREADY_EXISTS gRPC response).
    //
    // You will also need to add a request for a write lock before attempting to store.
    //
    // If the write lock request fails, you should return a status of RESOURCE_EXHAUSTED
    // and cancel the current operation.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::ALREADY_EXISTS - if the local cached file has not changed from the server version
    // StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot be obtained
    // StatusCode::CANCELLED otherwise
    //
    //

    // if(this->current_thread == CurrentThread::INOTITY){ //hdo_todo
    //     // if inotify thread called Store() successfully, it's possible the stored file
    //     // is in the deletions list. Remove it
    //     std::lock_guard deletions_mutex_guard(this->deletions_mutex);
    //     if(this->deletions.find(filename) != this->deletions.end()){
    //         this->deletions.erase(filename);
    //         //HDO_TODO: delete debug statements
    //         std::cerr << "inot Store() erase = " << 1 << std::endl;
    //         //HDO_TODO: -----delete debug statements
    //     }
    // }

    grpc::StatusCode request_lock_status_code = this->RequestWriteAccess(filename);
    if(request_lock_status_code != grpc::StatusCode::OK){
        return request_lock_status_code;
    }

    grpc::StatusCode result;

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    google::protobuf::Empty response;

    dfs_service::StoreRequestPacket payload;

    ::grpc::Status status;


    std::unique_ptr<grpc::ClientWriter<dfs_service::StoreRequestPacket>> writer =
        this->service_stub->Store(context.get(), &response);

    std::fstream file;
    std::string filepath = this->mount_path + filename;
    file.open(filepath, std::fstream::in);
    if (!file.is_open())
    {
        std::cerr << "Store() - Failed to open file: " << strerror(errno) << std::endl;
        result = StatusCode::INVALID_ARGUMENT;
        goto cleanup;
    }


    payload.mutable_file_attribute()->set_filename(filename);
    payload.mutable_file_attribute()->set_checksum(
        dfs_file_checksum(filepath, &(this->crc_table))
    );

    struct stat st;
    if(stat(filepath.c_str(), &st) < 0){
        std::cerr << "Store() stat(): " << strerror(errno) << std::endl;
        return ::grpc::StatusCode::CANCELLED;
    }
    payload.mutable_file_attribute()->set_last_modified_time(nanosecond_timestamp(st));
    payload.mutable_file_attribute()->set_client_id(this->client_id);
    writer->Write(payload);

    char file_buf[BUFFER_CAPACITY];

    while (1)
    {
        file.read(file_buf, BUFFER_CAPACITY);
        size_t bytes_read = file.gcount();
        payload.set_data(file_buf, bytes_read);
        bool write_ok = writer->Write(payload);
        if (!write_ok || file.eof())
        {
            break;
        }
    }
    file.close();
    writer->WritesDone();

    status = writer->Finish();

    if (!status.ok())
    {
        std::cerr << "Store() error: " << status.error_message() << std::endl;
    }

    result = status.error_code();
    goto cleanup;

cleanup:
    this->ReleaseWriteAccess(filename);
    return result;
}

grpc::StatusCode DFSClientNodeP2::Fetch(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to fetch a file here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // You can start with your Part 1 implementation. However, you will
    // need to adjust this method to recognize when a file trying to be
    // fetched is the same on the client (i.e. the files do not differ
    // between the client and server and a fetch would be unnecessary.
    //
    // The StatusCode response should be:
    //
    // OK - if all went well
    // DEADLINE_EXCEEDED - if the deadline timeout occurs
    // NOT_FOUND - if the file cannot be found on the server
    // ALREADY_EXISTS - if the local cached file has not changed from the server version
    // CANCELLED otherwise
    //
    // Hint: You may want to match the mtime on local files to the server's mtime
    //

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    if (filename.empty())
    {
        return StatusCode::INVALID_ARGUMENT;
    }

    ::dfs_service::FetchRequest request;
    request.set_filename(filename);
    std::string filepath = this->WrapPath(filename);
    std::uint32_t checksum = dfs_file_checksum(filepath, &(this->crc_table));
    request.set_checksum(checksum);
    if(std::filesystem::exists(filepath)){
        request.set_last_modified_time(nanosecond_timestamp(filepath));
    } else {
        request.set_last_modified_time(-1);
    }

    std::unique_ptr<::grpc::ClientReader<::dfs_service::FetchResponsePacket>> reader =
        this->service_stub->Fetch(context.get(), request);

    std::fstream file;
    ::dfs_service::FetchResponsePacket payload;
    std::int64_t last_modified_time = -1;
    // read the timestamp first
    if(!reader->Read(&payload) || !payload.has_last_modified_time()){
        goto cleanup;
    }
    last_modified_time = payload.last_modified_time();

    while (reader->Read(&payload)){
        if(!file.is_open()){ // don't open file till we get the first data payload
            file.open(filepath, std::fstream::out);
            if (!file.is_open()){
                std::cerr << "Failed to open for write: " + filepath << std::endl;
                return StatusCode::INTERNAL;
            }
        }
        file << payload.data();
    }

cleanup:
    if(file.is_open()){ file.close(); } 

    grpc::Status status = reader->Finish();

    if (status.ok())
    {
        if(last_modified_time > 0){set_modified_time(filepath, last_modified_time);}
    } else {
        std::cerr << "Fetch() error: " << status.error_message() << std::endl;
        if( // ALREADY EXISTS but server has the newer timestamp. use that
            status.error_code() == ::grpc::StatusCode::ALREADY_EXISTS &&
            last_modified_time > nanosecond_timestamp(filepath)
        ){
            if(checksum == 0 && !std::filesystem::exists(filepath)){
                // dfs_file_check sum returns 0 for both empty file and non-existent file
                // empty file exists on server but not on client
                // create an empty file
                std::ofstream empty_f; empty_f.open(filepath); empty_f.close();
            }
            // update the timestamp on client
            if(last_modified_time > 0){set_modified_time(filepath, last_modified_time);}
        }
    }

    return status.error_code();
}

grpc::StatusCode DFSClientNodeP2::Delete(const std::string &filename)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to delete a file here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // You will also need to add a request for a write lock before attempting to delete.
    //
    // If the write lock request fails, you should return a status of RESOURCE_EXHAUSTED
    // and cancel the current operation.
    //
    // The StatusCode response should be:
    //
    // StatusCode::OK - if all went well
    // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
    // StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot be obtained
    // StatusCode::CANCELLED otherwise
    //
    //

    // if(this->current_thread == CurrentThread::INOTITY){
    //     // if this is called in the inotify thread, push it to the deletions list.
    //     dfs_service::FileAttribute deletion_attr = build_deleted_file_attribute(what_time_is_it());
    //     std::lock_guard deletions_mutex_guard(this->deletions_mutex);
    //     this->deletions.emplace(filename, deletion_attr);
    //     return grpc::StatusCode::OK;
    // }

    ::dfs_service::DeleteRequest request;
    request.set_deletion_time(what_time_is_it());
    request.set_filename(filename);
    request.set_client_id(client_id);

    std::unique_ptr<::grpc::ClientContext> context = this->__make_context();

    if (filename.empty())
    {
        return StatusCode::INVALID_ARGUMENT;
    }

    grpc::StatusCode request_lock_status_code = this->RequestWriteAccess(filename);
    if(request_lock_status_code != grpc::StatusCode::OK){
        return request_lock_status_code;
    }

    grpc::StatusCode result;

    google::protobuf::Empty response;

    grpc::Status status = this->service_stub->Delete(context.get(), request, &response);

    if (!status.ok())
    {
        std::cerr << "Delete() error: " << status.error_message() << std::endl;
    }

    result = status.error_code();

cleanup:
    this->ReleaseWriteAccess(filename);
    return result;
}

grpc::StatusCode DFSClientNodeP2::List(std::map<std::string, int> *file_map, bool display)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to list files here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // You can start with your Part 1 implementation and add any additional
    // listing details that would be useful to your solution to the list response.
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

    if (!status.ok())
    {
        std::cerr << "List() error: " << status.error_message() << std::endl;
        return status.error_code();
    }

    for (const auto &[filename, last_modified_time] : response.file_stats())
    {
        file_map->emplace(filename, last_modified_time);
        if (display)
        {
            std::cout << filename << " " << last_modified_time << std::endl;
        }
    }

    return StatusCode::OK;
}

grpc::StatusCode DFSClientNodeP2::Stat(const std::string &filename, void *file_status)
{

    //
    // STUDENT INSTRUCTION:
    //
    // Add your request to get the status of a file here. Refer to the Part 1
    // student instruction for details on the basics.
    //
    // You can start with your Part 1 implementation and add any additional
    // status details that would be useful to your solution.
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
    if (!status.ok())
    {
        std::cerr << "Stat() error: " << status.error_message() << std::endl;
        return status.error_code();
    }

    // USE RESULT HERE

    return StatusCode::OK;
}

void DFSClientNodeP2::InotifyWatcherCallback(std::function<void()> callback)
{

    //
    // STUDENT INSTRUCTION:
    //
    // This method gets called each time inotify signals a change
    // to a file on the file system. That is every time a file is
    // modified or created.
    //
    // You may want to consider how this section will affect
    // concurrent actions between the inotify watcher and the
    // asynchronous callbacks associated with the server.
    //
    // The callback method shown must be called here, but you may surround it with
    // whatever structures you feel are necessary to ensure proper coordination
    // between the async and watcher threads.
    //
    // Hint: how can you prevent race conditions between this thread and
    // the async thread when a file event has been signaled?
    //

    std::lock_guard<std::mutex> dir_mutex_guard(this->dir_mutex);
    this->current_thread = CurrentThread::INOTITY;

    callback();
}

//
// STUDENT INSTRUCTION:
//
// This method handles the gRPC asynchronous callbacks from the server.
// We've provided the base structure for you, but you should review
// the hints provided in the STUDENT INSTRUCTION sections below
// in order to complete this method.
//
void DFSClientNodeP2::HandleCallbackList()
{

    void *tag;

    bool ok = false;

    //
    // STUDENT INSTRUCTION:
    //
    // Add your file list synchronization code here.
    //
    // When the server responds to an asynchronous request for the CallbackList,
    // this method is called. You should then synchronize the
    // files between the server and the client based on the goals
    // described in the readme.
    //
    // In addition to synchronizing the files, you'll also need to ensure
    // that the async thread and the file watcher thread are cooperating. These
    // two threads could easily get into a race condition where both are trying
    // to write or fetch over top of each other. So, you'll need to determine
    // what type of locking/guarding is necessary to ensure the threads are
    // properly coordinated.
    //

    // Block until the next result is available in the completion queue.
    while (completion_queue.Next(&tag, &ok))
    {
        {
            //
            // STUDENT INSTRUCTION:
            //
            // Consider adding a critical section or RAII style lock here
            //

            std::lock_guard<std::mutex> dir_mutex_guard(this->dir_mutex);
            this->current_thread = CurrentThread::CALLBACK_LIST;

            // The tag is the memory location of the call_data object
            AsyncClientData<FileListResponseType> *call_data = static_cast<AsyncClientData<FileListResponseType> *>(tag);

            dfs_log(LL_DEBUG2) << "Received completion queue callback";

            // Verify that the request was completed successfully. Note that "ok"
            // corresponds solely to the request for updates introduced by Finish().
            // GPR_ASSERT(ok);
            if (!ok)
            {
                dfs_log(LL_ERROR) << "Completion queue callback not ok.";
            }

            if (ok && call_data->status.ok())
            {

                dfs_log(LL_DEBUG3) << "Handling async callback ";

                //
                // STUDENT INSTRUCTION:
                //
                // Add your handling of the asynchronous event calls here.
                // For example, based on the file listing returned from the server,
                // how should the client respond to this updated information?
                // Should it retrieve an updated version of the file?
                // Send an update to the server?
                // Do nothing?
                //

                for (const auto &[filename, file_attr] : call_data->reply.data())
                { //hdo_todo
                    dfs_log(LL_DEBUG3) << to_string(filename, file_attr);
                }

                this->__reconcile(call_data->reply);
            }
            else
            {
                dfs_log(LL_ERROR) << "Status was not ok. Will try again in " << DFS_RESET_TIMEOUT << " milliseconds.";
                dfs_log(LL_ERROR) << call_data->status.error_message();
                std::this_thread::sleep_for(std::chrono::milliseconds(DFS_RESET_TIMEOUT));
            }

            // Once we're complete, deallocate the call_data object.
            delete call_data;

            //
            // STUDENT INSTRUCTION:
            //
            // Add any additional syncing/locking mechanisms you may need here
        }

        // Start the process over and wait for the next callback response
        dfs_log(LL_DEBUG3) << "Calling InitCallbackList";
        InitCallbackList();
    }
}

/**
 * This method will start the callback request to the server, requesting
 * an update whenever the server sees that files have been modified.
 *
 * We're making use of a template function here, so that we can keep some
 * of the more intricate workings of the async process out of the way, and
 * give you a chance to focus more on the project's requirements.
 */
void DFSClientNodeP2::InitCallbackList()
{
    CallbackList<FileRequestType, FileListResponseType>();
}

//
// STUDENT INSTRUCTION:
//
// Add any additional code you need to here
//

std::unique_ptr<::grpc::ClientContext> DFSClientNodeP2::__make_context()
{
    std::unique_ptr<::grpc::ClientContext> context = std::make_unique<::grpc::ClientContext>();
    context->set_deadline(
        std::chrono::system_clock::now() + std::chrono::milliseconds(this->deadline_timeout));
    return context;
}

void DFSClientNodeP2::__reconcile(const FileListResponseType &server_dir_list){

    // sleep(10); //hdo_todo

    if(this->current_thread != CurrentThread::CALLBACK_LIST){
        // just a sanity check
        std::cerr << "WARNING: __reconcile() must be called in the CallbackList thread" << std::endl;
        sleep(10);
    }

    std::filesystem::directory_iterator local_dir_iter{this->mount_path};

    std::unordered_map<std::string, ::dfs_service::FileAttribute> local_dir_list;

    // handle deletions list
    std::lock_guard deletions_mutex_guard(this->deletions_mutex);
    for (const auto &[deleted_filename, deleted_file_attr]: this->deletions){
        //HDO_TODO: delete debug statements
        std::cerr << to_string(deleted_filename, deleted_file_attr) << std::endl;
        //HDO_TODO: -----delete debug statements

        const std::string &filepath = this->WrapPath(deleted_filename);

        // if(std::filesystem::exists(filepath)){ --> hdo_todo: dealt with elsewhere
        //     // must have been added or restored after deletion
        //     this->Store(deleted_filename); //HDO_TODO: add check here
        //     continue;
        // }
        
        const
        google::protobuf::Map<std::string, dfs_service::FileAttribute>::const_iterator
        &server_file_entry = server_dir_list.data().find(deleted_filename);

        // file doesn't exist on server
        if(server_file_entry == server_dir_list.data().end()){
            continue;
        }

        const dfs_service::FileAttribute &server_file_attr = server_file_entry->second;
        // if file is also on server deletions list, do nothing
        if(server_file_attr.is_deleted()){
            continue;
        }

        if(deleted_file_attr.last_modified_time() > server_file_attr.last_modified_time()){
            this->Delete(deleted_filename); //HDO_TODO: add check here
        }else{
            this->Fetch(deleted_filename); //HDO_TODO: add check here
        }
    }
    deletions.clear();

    // add present files to the list
    for (const std::filesystem::directory_entry &entry : local_dir_iter){
        const std::string &filename = entry.path().filename();

        struct stat st;
        if(stat(entry.path().c_str(), &st) < 0){
            std::cerr << "__reconcile() stat(): " << strerror(errno) << std::endl;
        }
        ::dfs_service::FileAttribute file_attr;
        file_attr.set_size(st.st_size);
        file_attr.set_last_modified_time(nanosecond_timestamp(st));
        file_attr.set_checksum(
            dfs_file_checksum(entry.path().c_str(), &(this->crc_table))
        );
        //HDO_TODO: delete debug statements
        std::cerr << to_string(filename, file_attr) << std::endl;
        //HDO_TODO: -----delete debug statements
    
        local_dir_list.emplace(filename, file_attr);
    }

    // file that are on serverside, but not on clientside. 
    for (const auto &[server_filename, server_file_attr]: server_dir_list.data()){
        if(server_file_attr.is_deleted()){
            // we're not dealing with deleted files in server here. this is dealt with elsewhere
            continue;
        }

        const
        std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
        &local_file_entry = local_dir_list.find(server_filename);

        if(local_file_entry == local_dir_list.end()){
            // file is on server but is not on client (including deletions).
            // existing file in server wins
            this->Fetch(server_filename);
            continue;
        }

        // // file is on local deletions list. compare time stamps. the newer one wins
        // const dfs_service::FileAttribute &local_file_attr = local_file_entry->second;
        // if(local_file_attr.is_deleted()){
        //     if(local_file_attr.last_modified_time() > server_file_attr.last_modified_time()){
        //         this->Delete(server_filename);
        //     } else {
        //         this->Fetch(server_filename);
        //     }
        //     continue;
        // }

        // if we get here it means the file exists on both client and server. don't do anything.
        // this scenario will be dealt with later
    }

    // file on clientside, but not on serverside
    for (const auto &[local_filename, local_file_attr]: local_dir_list){
        // if(local_file_attr.is_deleted()){
        //     // we're not dealing with deleted files in local cache here. this will be dealt with later
        //     continue;
        // }

        const
        google::protobuf::Map<std::string, dfs_service::FileAttribute>::const_iterator
        &server_file_entry = server_dir_list.data().find(local_filename);

        if(server_file_entry == server_dir_list.data().end()){
            // file is present in client but not in server list.
            // existing file in local cache wins
            this->Store(local_filename);
            continue;
        }

        const dfs_service::FileAttribute &server_file_attr = server_file_entry->second;
        // if file is on server deletions list. compare timestamps. newer one wins
        if(server_file_attr.is_deleted()){
            if(local_file_attr.last_modified_time() > server_file_attr.last_modified_time()){
                this->Store(local_filename);
            }else{
                std::filesystem::remove(this->WrapPath(local_filename));
            }
            continue;
        }

        // if we get here, it means the file exists on both server and client. don't do anything.
        // this scenario will be dealt with later
    }

    // file on both clientside and serverside.
    // compare checksum. if different, fetch or store depending on timestamp
    for (const auto &[local_filename, local_file_attr]: local_dir_list){
        if(local_file_attr.is_deleted()){
            // we're not dealing with deleted files here. this shouldve been dealt with earlier
            continue;
        }

        const google::protobuf::Map<std::string, dfs_service::FileAttribute>::const_iterator
            &server_file_entry = server_dir_list.data().find(local_filename);
    
        if(server_file_entry == server_dir_list.data().end()){
            // no such file on server (including deletions). this shouldve been dealt with ealier
            continue;
        }

        const dfs_service::FileAttribute& server_file_attr = server_file_entry->second;
        if(server_file_attr.is_deleted()){
            // file was deleted on server. this shouldve been dealth with earlier
            continue;
        }

        // at this point, the file is present on both client and server.
        // compare the checksums
        if(local_file_attr.checksum() == server_file_attr.checksum()){
            // checksums match. no updated needed
            continue;
        }

        std::int64_t local_timestamp = local_file_attr.last_modified_time();
        std::int64_t server_timestamp = server_file_attr.last_modified_time();
        if(local_timestamp > server_timestamp){
            // local has newer file. store
            this->Store(local_filename);
        }else{
            // server has newer file. fetch
            this->Fetch(local_filename);
        }
    }
}
