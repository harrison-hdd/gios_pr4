#include <map>
#include <mutex>
#include <condition_variable>
#include <shared_mutex>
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

#include "proto-src/dfs-service.grpc.pb.h"
#include "src/dfslibx-call-data.h"
#include "src/dfslibx-service-runner.h"
#include "dfslib-shared-p2.h"
#include "dfslib-servernode-p2.h"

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
// Change these "using" aliases to the specific
// message types you are using in your `dfs-service.proto` file
// to indicate a file request and a listing of files from the server
//
using FileRequestType = ::dfs_service::CallbackListRequest;
using FileListResponseType = ::dfs_service::CallbackListResponse;

extern dfs_log_level_e DFS_LOG_LEVEL;

//
// STUDENT INSTRUCTION:
//
// As with Part 1, the DFSServiceImpl is the implementation service for the rpc methods
// and message types you defined in your `dfs-service.proto` file.
//
// You may start with your Part 1 implementations of each service method.
//
// Elements to consider for Part 2:
//
// - How will you implement the write lock at the server level?
// - How will you keep track of which client has a write lock for a file?
//      - Note that we've provided a preset client_id in DFSClientNode that generates
//        a client id for you. You can pass that to the server to identify the current client.
// - How will you release the write lock?
// - How will you handle a store request for a client that doesn't have a write lock?
// - When matching files to determine similarity, you should use the `file_checksum` method we've provided.
//      - Both the client and server have a pre-made `crc_table` variable to speed things up.
//      - Use the `file_checksum` method to compare two files, similar to the following:
//
//          std::uint32_t server_crc = dfs_file_checksum(filepath, &this->crc_table);
//
//      - Hint: as the crc checksum is a simple integer, you can pass it around inside your message types.
//
class DFSServiceImpl final : public DFSService::WithAsyncMethod_CallbackList<DFSService::Service>,
                             public DFSCallDataManager<FileRequestType, FileListResponseType>
{

private:
    /** The runner service used to start the service and manage asynchronicity **/
    DFSServiceRunner<FileRequestType, FileListResponseType> runner;

    /** The mount path for the server **/
    std::string mount_path;

    /** Mutex for managing the queue requests **/
    std::mutex queue_mutex;

    std::condition_variable queue_pop_cond;

    /** The vector of queued tags used to manage asynchronous requests **/
    std::vector<QueueRequest<FileRequestType, FileListResponseType>> queued_tags;

    /** Mutex for managing write locks */
    std::mutex write_locks_mutex;

    /** filename -> client_id. tracks which clients hold which files */
    std::unordered_map<std::string, std::string> write_locks;

    /** mutex for managing deletions */
    std::mutex deletions_mutex;

    /** filename -> FileAttribute{size = 0, last_modify_time = deletion_time, is_deleted = true} */
    std::unordered_map<std::string, dfs_service::FileAttribute> deletions;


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

    // NOT thread safe. caller is responsible for synchronization
    const bool __client_has_lock (const std::string& filename, const std::string& client_id) const;

    /** CRC Table kept in memory for faster calculations **/
    CRC::Table<std::uint32_t, 32> crc_table;

#ifdef IN_UNIT_TEST
    friend class DFSServerTest;
    friend class DFSServerTestStreaming;
    friend class DFSClientTest;
#endif

public:
    DFSServiceImpl(const std::string &mount_path, const std::string &server_address, int num_async_threads) : mount_path(mount_path), crc_table(CRC::CRC_32())
    {

        this->runner.SetService(this);
        this->runner.SetAddress(server_address);
        this->runner.SetNumThreads(num_async_threads);
        this->runner.SetQueuedRequestsCallback([&]
                                               { this->ProcessQueuedRequests(); });
    }

    ~DFSServiceImpl()
    {
    #ifndef DO_NOT_SHUTDOWN_GRPC_SERVER
        this->runner.Shutdown();
    #endif
    }

    void Run()
    {
        this->runner.Run();
    }

    /**
     * Request callback for asynchronous requests
     *
     * This method is called by the DFSCallData class during
     * an asynchronous request call from the client.
     *
     * Students should not need to adjust this.
     *
     * @param context
     * @param request
     * @param response
     * @param cq
     * @param tag
     */
    void RequestCallback(grpc::ServerContext *context,
                         FileRequestType *request,
                         grpc::ServerAsyncResponseWriter<FileListResponseType> *response,
                         grpc::ServerCompletionQueue *cq,
                         void *tag)
    {

        std::lock_guard<std::mutex> lock(queue_mutex);
        this->queued_tags.emplace_back(context, request, response, cq, tag);
        queue_pop_cond.notify_one();
    }

    /**
     * Process a callback request
     *
     * This method is called by the DFSCallData class when
     * a requested callback can be processed. You should use this method
     * to manage the CallbackList RPC call and respond as needed.
     *
     * See the STUDENT INSTRUCTION for more details.
     *
     * @param context
     * @param request
     * @param response
     */
    void ProcessCallback(ServerContext *context, FileRequestType *request, FileListResponseType *response)
    {

        //
        // STUDENT INSTRUCTION:
        //
        // You should add your code here to respond to any CallbackList requests from a client.
        // This function is called each time an asynchronous request is made from the client.
        //
        // The client should receive a list of files or modifications that represent the changes this service
        // is aware of. The client will then need to make the appropriate calls based on those changes.
        //

        std::filesystem::directory_iterator dir_iter{this->mount_path};

        // add from the deletions list
        std::lock_guard deletions_lock_guard(this->deletions_mutex);
        for (const auto &[deleted_filename, deleted_file_attr]: this->deletions){
            response->mutable_data()->emplace(
                deleted_filename,
                deleted_file_attr
            );
        }

        for (const std::filesystem::directory_entry &entry : dir_iter)
        {
            if (!std::filesystem::is_regular_file(entry.path()))
            {
                continue;
            }

            struct stat st;
            if (stat(entry.path().c_str(), &st) < 0)
            {
                std::cerr << "ProcessCallback() stat() error: " << strerror(errno) << std::endl;
                continue;
            }

            dfs_service::FileAttribute file_attr;
            file_attr.set_size(st.st_size);
            file_attr.set_last_modified_time(nanosecond_timestamp(st));
            file_attr.set_checksum(
                dfs_file_checksum(entry.path().c_str(), &(this->crc_table))
            );
            file_attr.set_is_deleted(false);
            response->mutable_data()->emplace(
                entry.path().filename().c_str(),
                file_attr
            );
        }
    }

    /**
     * Processes the queued requests in the queue thread
     */
    void ProcessQueuedRequests()
    {
        while (true)
        {

            //
            // STUDENT INSTRUCTION:
            //
            // You should add any synchronization mechanisms you may need here in
            // addition to the queue management. For example, modified files checks.
            //
            // Note: you will need to leave the basic queue structure as-is, but you
            // may add any additional code you feel is necessary.
            //

            // Guarded section for queue
            {
                dfs_log(LL_DEBUG2) << "Waiting for queue guard";
                std::unique_lock<std::mutex> lock(queue_mutex);
                queue_pop_cond.wait(lock, [this]
                                    { return !(this->queued_tags.empty()); });

                for (QueueRequest<FileRequestType, FileListResponseType> &queue_request : this->queued_tags)
                {
                    this->RequestCallbackList(queue_request.context, queue_request.request,
                                              queue_request.response, queue_request.cq, queue_request.cq, queue_request.tag);
                    queue_request.finished = true;
                }

                // any finished tags first
                this->queued_tags.erase(std::remove_if(
                                            this->queued_tags.begin(),
                                            this->queued_tags.end(),
                                            [](QueueRequest<FileRequestType, FileListResponseType> &queue_request)
                                            { return queue_request.finished; }),
                                        this->queued_tags.end());
            }
        }
    }

    //
    // STUDENT INSTRUCTION:
    //
    // Add your additional code here, including
    // the implementations of your rpc protocol methods.
    //

    ::grpc::Status Store(
        ::grpc::ServerContext *context,
        ::grpc::ServerReader<::dfs_service::StoreRequestPacket> *reader,
        ::google::protobuf::Empty *response) override;

    ::grpc::Status Fetch(
        ::grpc::ServerContext *context,
        const ::dfs_service::FetchRequest *request,
        ::grpc::ServerWriter<::dfs_service::FetchResponsePacket> *writer) override;

    ::grpc::Status Delete(
        ::grpc::ServerContext *context,
        const ::dfs_service::DeleteRequest *request,
        ::google::protobuf::Empty *response) override;

    ::grpc::Status List(
        ::grpc::ServerContext *context,
        const ::google::protobuf::Empty *request,
        ::dfs_service::ListResponse *response) override;

    ::grpc::Status Stat(
        ::grpc::ServerContext *context,
        const ::dfs_service::StatRequest *request,
        ::dfs_service::StatResponse *response) override;

    ::grpc::Status RequestWriteAccess(
        ::grpc::ServerContext *context,
        const ::dfs_service::WriteAccessRequest *request,
        ::google::protobuf::Empty *response) override;

    ::grpc::Status ReleaseWriteAccess(
        ::grpc::ServerContext* context,
        const ::dfs_service::ReleaseWriteAccessRequest* request,
        ::google::protobuf::Empty* response
    ) override;

    virtual ::grpc::Status ReleaseAllFileLocks(
        ::grpc::ServerContext* context,
        const ::dfs_service::ReleaseAllFileLocksRequest* request,
        ::google::protobuf::Empty* response
    ) override;
};

//
// STUDENT INSTRUCTION:
//
// The following three methods are part of the basic DFSServerNode
// structure. You may add additional methods or change these slightly
// to add additional startup/shutdown routines inside, but be aware that
// the basic structure should stay the same as the testing environment
// will be expected this structure.
//
/**
 * The main server node constructor
 *
 * @param mount_path
 */
DFSServerNode::DFSServerNode(const std::string &server_address,
                             const std::string &mount_path,
                             int num_async_threads,
                             std::function<void()> callback) : server_address(server_address),
                                                               mount_path(mount_path),
                                                               num_async_threads(num_async_threads),
                                                               grader_callback(callback) {}
/**
 * Server shutdown
 */
DFSServerNode::~DFSServerNode() noexcept
{
    dfs_log(LL_SYSINFO) << "DFSServerNode shutting down";
}

/**
 * Start the DFSServerNode server
 */
void DFSServerNode::Start()
{
    DFSServiceImpl service(this->mount_path, this->server_address, this->num_async_threads);

    dfs_log(LL_SYSINFO) << "DFSServerNode server listening on " << this->server_address;
    service.Run();
}

//
// STUDENT INSTRUCTION:
//
// Add your additional definitions here
//

::grpc::Status DFSServiceImpl::Store(
    ::grpc::ServerContext *context,
    ::grpc::ServerReader<::dfs_service::StoreRequestPacket> *reader,
    ::google::protobuf::Empty *response)
{

    ::dfs_service::StoreRequestPacket payload;

    // the first payload must have the file attribute
    reader->Read(&payload);
    if (!payload.has_file_attribute())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "The first payload must be the file attribute.");
    }
    const std::string filename(payload.file_attribute().filename());
    if (filename.empty())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    const std::string client_id(payload.file_attribute().client_id());
    {
        std::lock_guard write_locks_mutex_guard(this->write_locks_mutex);
        const bool client_has_lock = this->__client_has_lock(
            filename,
            client_id
        );
        if(!client_has_lock){
            return ::grpc::Status(
                ::grpc::StatusCode::RESOURCE_EXHAUSTED,
                "Must lock file before writing"
            );
        }
    }

    const std::string filepath = this->WrapPath(filename);
    const std::int64_t client_timestamp = payload.file_attribute().last_modified_time();
    if(std::filesystem::exists(filepath)){
        const std::uint32_t checksum = payload.file_attribute().checksum();
        const std::int64_t server_timestamp = nanosecond_timestamp(filepath);
        if(checksum == dfs_file_checksum(filepath, &(this->crc_table))){
            if(client_timestamp > server_timestamp){
                set_modified_time(filepath, client_timestamp);
            }
            return ::grpc::Status(
                ::grpc::StatusCode::ALREADY_EXISTS,
                "File content already up-to-date"
            );
        }
        if(!(client_timestamp > server_timestamp)){
            return ::grpc::Status(
                ::grpc::StatusCode::FAILED_PRECONDITION,
                "Client file is older than server file"
            );
        }
    }
    
    { // now check against deletions to see if file is stale
        std::lock_guard deletions_lock_guard(this->deletions_mutex);
        std::unordered_map<std::string, dfs_service::FileAttribute>::const_iterator
            deletion = this->deletions.find(filename);
        if(
            deletion != this->deletions.end() &&
            !(client_timestamp > deletion->second.last_modified_time()) /*deletion time*/
        ){
            // if there is a deletion whose timestamp is more recent
            // the the client timestamp, the deletion wins. Client
            // should delete the cached file
            return ::grpc::Status(
                ::grpc::StatusCode::FAILED_PRECONDITION,
                "File has been deleted"
            );
        }
    }

    std::fstream file;
    file.open(filepath, std::fstream::out);
    if (!file.is_open())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "Fail to open file: " + std::string(strerror(errno)));
    }

    // now read subsequent payloads (should be type data) and write to file
    while (reader->Read(&payload))
    {
        file << payload.data();
    }

    file.close();

    // make sure to sync timestamp after saving file
    set_modified_time(filepath, client_timestamp);

    // in the possible event where a file was previously deleted and now created, remove
    // that file from the deletions list
    {
        std::lock_guard deletions_mutex_guard(this->deletions_mutex);
        if(this->deletions.find(filename) != this->deletions.end()){
            this->deletions.erase(filename);
        }
    }

    return Status::OK;
}

::grpc::Status DFSServiceImpl::Fetch(
    ::grpc::ServerContext *context,
    const ::dfs_service::FetchRequest *request,
    ::grpc::ServerWriter<::dfs_service::FetchResponsePacket> *writer)
{

    const std::string &filename = request->filename();
    if (filename.empty())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::string filepath = this->WrapPath(filename);
    if (!std::filesystem::exists(filepath))
    {
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename);
    }

    std::uint32_t checksum = request->checksum();

    // send the timestamp first
    ::dfs_service::FetchResponsePacket payload;
    std::uint64_t timestamp = nanosecond_timestamp(filepath);
    payload.set_last_modified_time(timestamp);
    writer->Write(payload);

    if(checksum == dfs_file_checksum(filepath, &(this->crc_table))){
        return ::grpc::Status(
            ::grpc::StatusCode::ALREADY_EXISTS,
            "File content already up-to-date"
        );
    }

    if(
        request->last_modified_time() > 0 &&
        request->last_modified_time() > nanosecond_timestamp(filepath)
    ){
        return ::grpc::Status(
            ::grpc::StatusCode::FAILED_PRECONDITION,
            "Client has newer file. Store instead"
        );
    }

    std::fstream file;
    file.open(filepath, std::fstream::in);
    if (!file.is_open())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "Fail to open file: " + std::string(strerror(errno)));
    }

    char file_buf[BUFFER_CAPACITY];
    while (1)
    {
        file.read(file_buf, BUFFER_CAPACITY);
        size_t bytes_read = file.gcount();
        payload.set_data(file_buf, bytes_read);
        writer->Write(payload);
        if (file.eof())
        {
            break;
        }
    }

    file.close();
    return Status::OK;
}

::grpc::Status DFSServiceImpl::Delete(
    ::grpc::ServerContext *context,
    const ::dfs_service::DeleteRequest *request,
    ::google::protobuf::Empty *response)
{

    const std::string &filename = request->filename();
    if (filename.empty())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    const std::string client_id = request->client_id();
    {
        std::lock_guard write_locks_mutex_guard(this->write_locks_mutex);
        const bool client_has_lock = this->__client_has_lock(
            filename,
            client_id
        );
        if(!client_has_lock){
            return ::grpc::Status(
                ::grpc::StatusCode::RESOURCE_EXHAUSTED,
                "Must lock file before deleting"
            );
        }
    }

    std::string filepath = this->WrapPath(filename);
    if (!std::filesystem::exists(filepath))
    {
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename);
    }

    const std::int64_t client_deletion_time = request->deletion_time();
    const std::int64_t last_modified_time = nanosecond_timestamp(filepath);
    if(last_modified_time < 0){
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "nanosecond_timestamp() error"
        );
    }
    if(!(client_deletion_time > last_modified_time)){
        return ::grpc::Status(
            ::grpc::StatusCode::FAILED_PRECONDITION,
            "Stale deletion event"
        );
    }

    std::error_code error;
    if (!std::filesystem::remove(filepath, error))
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            error.message());
    }

    // add to deletions
    dfs_service::FileAttribute deletion_attr = build_deleted_file_attribute(client_deletion_time);
    std::lock_guard deletions_lock_guard(this->deletions_mutex);
    this->deletions.emplace(filename, deletion_attr);

    return Status::OK;
}

::grpc::Status DFSServiceImpl::List(
    ::grpc::ServerContext *context,
    const ::google::protobuf::Empty *request,
    ::dfs_service::ListResponse *response)
{

    std::filesystem::directory_iterator dir_iter{this->mount_path};

    for (const std::filesystem::directory_entry &entry : dir_iter)
    {
        if (!std::filesystem::is_regular_file(entry.path()))
        {
            continue;
        }

        struct stat st;
        if (stat(entry.path().c_str(), &st) < 0)
        {
            return ::grpc::Status(
                ::grpc::StatusCode::INTERNAL,
                "List() error" + std::string(strerror(errno)));
        }
        int64_t last_modified_time = st.st_mtim.tv_sec;

        response->mutable_file_stats()->emplace(
            entry.path().filename().c_str(),
            last_modified_time);
    }

    return Status::OK;
}

::grpc::Status DFSServiceImpl::Stat(
    ::grpc::ServerContext *context,
    const ::dfs_service::StatRequest *request,
    ::dfs_service::StatResponse *response)
{

    const std::string &filename = request->filename();
    if (filename.empty())
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            "Got empty file name.");
    }

    std::string filepath = this->mount_path + filename;
    if (!std::filesystem::exists(filepath))
    {
        return ::grpc::Status(
            ::grpc::StatusCode::NOT_FOUND,
            "Can't find " + filename);
    }

    struct stat st;
    if (stat(filepath.c_str(), &st) < 0)
    {
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "Stat() error" + std::string(strerror(errno)));
    }

    response->set_size(st.st_size);
    response->set_last_modified_time(st.st_mtim.tv_sec);

    return Status::OK;
}

::grpc::Status DFSServiceImpl::RequestWriteAccess(
    ::grpc::ServerContext *context,
    const ::dfs_service::WriteAccessRequest *request,
    ::google::protobuf::Empty *response)
{

    std::lock_guard<std::mutex> lock(this->write_locks_mutex);
    const std::string &filename = request->filename();
    const std::string &client_id = request->client_id();

    std::unordered_map<std::string, std::string>::iterator iter =
        write_locks.find(filename);

    if (iter == write_locks.end())
    {
        // nobody's holding the lock. give it to the client
        write_locks.emplace(filename, client_id);
        return ::grpc::Status::OK;
    }

    // someone's holding the lock
    const std::string &lock_holder_id = iter->second;

    if (lock_holder_id == client_id)
    {
        // the lock is held be the same client. return OK
        return ::grpc::Status::OK;
    }

    // lock is held by someone else. return a RESOURCE_EXHAUSTED error
    return ::grpc::Status(
        ::grpc::StatusCode::RESOURCE_EXHAUSTED,
        "Lock is held by another client");
}

::grpc::Status DFSServiceImpl::ReleaseWriteAccess(
    ::grpc::ServerContext *context,
    const ::dfs_service::ReleaseWriteAccessRequest *request,
    ::google::protobuf::Empty *response)
{
    std::lock_guard<std::mutex> lock(this->write_locks_mutex);

    const std::string &filename = request->filename();
    const std::string &client_id = request->client_id();

    std::unordered_map<std::string, std::string>::iterator iter =
        write_locks.find(filename);

    if (iter == write_locks.end()){
        // nobody's holding the lock. just return OK
        return ::grpc::Status::OK;
    }

    // someone's holding the lock
    const std::string &lock_holder_id = iter->second;

    if (lock_holder_id == client_id)
    {
        // the client holds the lock, release it
        write_locks.erase(filename);
        return ::grpc::Status::OK;
    }

    // someone else is holding the lock. don't release it. return PERMISSION_DENIED
    return ::grpc::Status(
        ::grpc::StatusCode::PERMISSION_DENIED,
        "Lock is held by another client"
    );
}

::grpc::Status DFSServiceImpl::ReleaseAllFileLocks(
    ::grpc::ServerContext *context,
    const ::dfs_service::ReleaseAllFileLocksRequest *request,
    ::google::protobuf::Empty *response)
{
    const std::string client_id = request->client_id();
    std::lock_guard write_locks_mutex_guard(this->write_locks_mutex);

    std::vector<std::string> files_to_release;
    for(const auto &[locked_filename, lock_owner_id]: this->write_locks){
        if(lock_owner_id == client_id){
            files_to_release.emplace_back(locked_filename);
        }
    }
    for(const std::string &filename: files_to_release){
        this->write_locks.erase(filename);
    }

    return ::grpc::Status::OK;
}


const bool DFSServiceImpl::__client_has_lock(const std::string &filename, const std::string &client_id) const{
    std::unordered_map<std::string, std::string>::const_iterator lock_entry =
        this->write_locks.find(filename);
    if(lock_entry == this->write_locks.end()){
        return false; // nobody has locked the file
    }

    if(lock_entry->second != client_id){
        return false; // lock belongs to someone else
    }

    return true; // lock belongs to client
}