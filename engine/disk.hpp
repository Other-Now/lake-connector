// DiskManager: fixed-size pages in one file, read/written with pread/pwrite.
#pragma once
#include <atomic>
#include <string>

#include "common.hpp"

namespace nrdb {

class DiskManager {
public:
    // Creates (truncates) the file. With unlink=true the file is removed from the
    // directory right away and disappears when the process exits.
    explicit DiskManager(const std::string& path, bool unlink = true);
    ~DiskManager();
    DiskManager(const DiskManager&) = delete;
    DiskManager& operator=(const DiskManager&) = delete;

    void read(page_id_t id, char* buf);         // never-written pages read as zeros
    void write(page_id_t id, const char* buf);
    page_id_t allocate() { return next_.fetch_add(1); }
    page_id_t num_pages() const { return next_.load(); }

    uint64_t reads() const { return reads_.load(); }
    uint64_t writes() const { return writes_.load(); }

private:
    int fd_ = -1;
    std::atomic<page_id_t> next_{0};
    std::atomic<uint64_t> reads_{0}, writes_{0};
};

}  // namespace nrdb
