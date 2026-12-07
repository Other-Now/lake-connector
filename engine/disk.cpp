#include "disk.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace nrdb {

DiskManager::DiskManager(const std::string& path, bool unlink) {
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd_ < 0) throw DbError("open " + path + ": " + std::strerror(errno));
    if (unlink) ::unlink(path.c_str());
}

DiskManager::~DiskManager() {
    if (fd_ >= 0) ::close(fd_);
}

void DiskManager::read(page_id_t id, char* buf) {
    reads_.fetch_add(1, std::memory_order_relaxed);
    ssize_t n = ::pread(fd_, buf, kPageSize, off_t(id) * kPageSize);
    if (n < 0) throw DbError(std::string("pread: ") + std::strerror(errno));
    if (size_t(n) < kPageSize) std::memset(buf + n, 0, kPageSize - n);  // past EOF
}

void DiskManager::write(page_id_t id, const char* buf) {
    writes_.fetch_add(1, std::memory_order_relaxed);
    ssize_t n = ::pwrite(fd_, buf, kPageSize, off_t(id) * kPageSize);
    if (n != ssize_t(kPageSize)) throw DbError(std::string("pwrite: ") + std::strerror(errno));
}

}  // namespace nrdb
