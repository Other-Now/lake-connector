// Small shared helpers: errors, file I/O, timing.
#pragma once
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>

namespace lake {

struct LakeError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

inline std::string read_file(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw LakeError("cannot open " + path);
    std::ostringstream ss;
    ss << f.rdbuf();
    return ss.str();
}

// Writes to path.tmp, fsyncs nothing (local test warehouse), then renames into place, so a reader never
// sees a half-written file. Data/manifest files have unique names, so the rename never replaces anything.
void write_file_atomic(const std::string& path, const std::string& data);

// "file:/x/y" and "file:///x/y" -> "/x/y". Other schemes are rejected: only local storage is supported.
std::string local_path(const std::string& uri);

inline int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}
inline double mono_ms() {
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

}  // namespace lake
