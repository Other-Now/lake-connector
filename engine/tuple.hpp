// Row <-> bytes. INT = 8 bytes, TEXT = u16 length + bytes.
#pragma once
#include <cstring>
#include <string>
#include <string_view>

#include "common.hpp"

namespace nrdb {

struct Column {
    std::string name;
    Type type;
};
using Schema = std::vector<Column>;

inline std::string encode_row(const Schema& s, const Row& r) {
    std::string out;
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i].type == Type::Int) {
            int64_t v = std::get<int64_t>(r[i]);
            out.append(reinterpret_cast<const char*>(&v), 8);
        } else {
            const std::string& t = std::get<std::string>(r[i]);
            if (t.size() > 4000) throw DbError("TEXT value too long");
            uint16_t n = uint16_t(t.size());
            out.append(reinterpret_cast<const char*>(&n), 2);
            out += t;
        }
    }
    return out;
}

// Decodes into out[offset .. offset + s.size()).
inline void decode_row(const Schema& s, std::string_view b, Row& out, size_t offset = 0) {
    size_t p = 0;
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i].type == Type::Int) {
            int64_t v;
            std::memcpy(&v, b.data() + p, 8);
            p += 8;
            out[offset + i] = v;
        } else {
            uint16_t n;
            std::memcpy(&n, b.data() + p, 2);
            p += 2;
            out[offset + i] = std::string(b.data() + p, n);
            p += n;
        }
    }
}

}  // namespace nrdb
