// Shared basic types: page ids, record ids, SQL values.
#pragma once
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

namespace nrdb {

constexpr size_t kPageSize = 8192;
using page_id_t = uint32_t;
constexpr page_id_t kInvalidPage = UINT32_MAX;

// Record id: which page, which slot on that page.
struct Rid {
    page_id_t page = kInvalidPage;
    uint16_t slot = 0;
    uint64_t pack() const { return (uint64_t(page) << 16) | slot; }
    static Rid unpack(uint64_t v) { return {page_id_t(v >> 16), uint16_t(v & 0xffff)}; }
    bool operator==(const Rid&) const = default;
};

struct DbError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// SQL values: only INT (64-bit) and TEXT. No NULLs.
enum class Type : uint8_t { Int, Text };
using Value = std::variant<int64_t, std::string>;
using Row = std::vector<Value>;

inline uint64_t mix64(uint64_t x) {  // splitmix64 finalizer
    x ^= x >> 30; x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27; x *= 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}
inline uint64_t hash_value(const Value& v) {
    if (auto* i = std::get_if<int64_t>(&v)) return mix64(uint64_t(*i));
    return std::hash<std::string>{}(std::get<std::string>(v));
}
inline std::string to_string(const Value& v) {
    if (auto* i = std::get_if<int64_t>(&v)) return std::to_string(*i);
    return std::get<std::string>(v);
}

}  // namespace nrdb
