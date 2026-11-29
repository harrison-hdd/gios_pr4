#include <string>
#include <iostream>
#include <fstream>
#include <cstddef>
#include <sys/stat.h>
#include <sstream>
#include <time.h>
#include <fcntl.h>

#include "dfslib-shared-p2.h"
#include "proto-src/dfs-service.grpc.pb.h"

// Global log level used throughout the system
// Note: this may be adjusted from the CLI in
// both the client and server executables.
// This shouldn't be changed at the file level.
dfs_log_level_e DFS_LOG_LEVEL = LL_ERROR;

//
// STUDENT INSTRUCTION:
//
// Add your additional code here. You may use
// the shared files for anything you need to add outside
// of the main structure, but you don't have to use them.
//
// Just be aware they are always submitted, so they should
// be compilable.
//

std::int64_t nanosecond_timestamp(const struct stat &st){
    return (st.st_mtim.tv_sec * NANOSECONDS_PER_SECOND) + st.st_mtim.tv_nsec;
}

std::int64_t nanosecond_timestamp(const std::string &filepath){
    struct stat st;
    if(stat(filepath.c_str(), &st) < 0){
        perror("stat:");
        return -1;
    }
    return nanosecond_timestamp(st);
}

std::int64_t what_time_is_it(){
    return std::chrono::nanoseconds(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
}

void deconstruct_nanosecond_timestamp(const std::int64_t in, std::int64_t &out_sec, std::int64_t &out_nsec){
    out_sec = in / NANOSECONDS_PER_SECOND;
    out_nsec = in % NANOSECONDS_PER_SECOND;
}

void set_modified_time(const std::string &filepath, const std::int64_t timestamp){
    int64_t sec, nsec;
    deconstruct_nanosecond_timestamp(timestamp, sec, nsec);
    struct timespec times[2];
    times[0].tv_nsec = UTIME_OMIT;
    times[1].tv_sec = (time_t)sec;
    times[1].tv_nsec = (long)nsec;
    if (utimensat(AT_FDCWD, filepath.c_str(), times, 0) == -1) {
        perror("utimensat");
    }
}

void set_modified_time(const std::string &filepath){

}

dfs_service::FileAttribute build_deleted_file_attribute(const std::int64_t deletion_time){
    dfs_service::FileAttribute deletion_attr;

    deletion_attr.set_size(0); // no file. just a dummy value
    deletion_attr.set_last_modified_time(deletion_time);
    deletion_attr.set_checksum(0); // no file to check. just a dummy value
    deletion_attr.set_is_deleted(true);
    
    return deletion_attr;
}

std::string to_string(const std::string& filename, const dfs_service::FileAttribute& file_attr){
    std::ostringstream oss;

    oss << "filename=" << filename
        << "    "
        << "size=" << file_attr.size()
        << "    "
        << "last_modified_time=" << file_attr.last_modified_time()
        << "    "
        << "checksum=" << file_attr.checksum()
        << "    "
        << "is_deleted=" << file_attr.is_deleted();

    return oss.str();
}
