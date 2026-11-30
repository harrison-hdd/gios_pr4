#ifndef PR4_DFSLIB_SHARED_H
#define PR4_DFSLIB_SHARED_H

#include <algorithm>
#include <cctype>
#include <locale>
#include <cstddef>
#include <iostream>
#include <sstream>
#include <fstream>
#include <string>
#include <thread>
#include <sys/stat.h>
#include <unordered_map>

#include "src/dfs-utils.h"
#include "proto-src/dfs-service.grpc.pb.h"


//
// STUDENT INSTRUCTION
//
// The following defines and methods must be left as-is for the
// structural components provided to work.
//
#define DFS_RESET_TIMEOUT 3000
#define DFS_I_EVENT_SIZE (sizeof(struct inotify_event))
#define DFS_I_BUFFER_SIZE (1024 * (DFS_I_EVENT_SIZE + 16))

#define NANOSECONDS_PER_SECOND 1'000'000'000L

#define BUFFER_CAPACITY 4096

/** A file descriptor type **/
typedef int FileDescriptor;

/** A watch descriptor type **/
typedef int WatchDescriptor;

/** An inotify callback method **/
typedef void (*InotifyCallback)(uint, const std::string&, void*);

/** The expected struct for the inotify setup in this project **/
struct NotifyStruct {
    FileDescriptor fd;
    WatchDescriptor wd;
    uint event_type;
    std::thread * thread;
    InotifyCallback callback;
};

/** The expected event type for the event method in this project **/
struct EventStruct {
    void* event;
    void* instance;
};

//
// STUDENT INSTRUCTION:
//
// Add any additional shared code here
//


std::int64_t nanosecond_timestamp (const struct stat &st);
std::int64_t nanosecond_timestamp(const std::string& filepath);

std::int64_t what_time_is_it();

void deconstruct_nanosecond_timestamp(const std::int64_t in, std::int64_t &out_sec, std::int64_t &out_nsec);

void set_modified_time(const std::string& filepath, const std::int64_t timestamp);

/** this does not check if the file is actually deleted. caller must make sure of that */
dfs_service::FileAttribute build_deleted_file_attribute(const std::int64_t deletion_time);


std::string to_string(const std::string& filename, const dfs_service::FileAttribute& file_attr);
#endif

