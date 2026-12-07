#include "avro.hpp"

#include <zlib.h>

#include <cstring>
#include <random>
#include <stdexcept>

#include "util.hpp"

namespace lake {
namespace {

struct Reader {
    const uint8_t* p;
    const uint8_t* end;

    void need(size_t n) const {
        if (size_t(end - p) < n) throw LakeError("avro: truncated input");
    }
    int64_t vlong() {
        uint64_t v = 0;
        int shift = 0;
        while (true) {
            need(1);
            uint8_t b = *p++;
            v |= uint64_t(b & 0x7f) << shift;
            if (!(b & 0x80)) break;
            shift += 7;
            if (shift > 63) throw LakeError("avro: varint too long");
        }
        return int64_t(v >> 1) ^ -int64_t(v & 1);   // zigzag
    }
    std::string bytes() {
        int64_t n = vlong();
        if (n < 0) throw LakeError("avro: negative length");
        need(size_t(n));
        std::string s(reinterpret_cast<const char*>(p), size_t(n));
        p += n;
        return s;
    }
    template <class T>
    T raw() {
        need(sizeof(T));
        T v;
        std::memcpy(&v, p, sizeof(T));
        p += sizeof(T);
        return v;
    }
};

void put_vlong(std::string& out, int64_t v) {
    uint64_t z = (uint64_t(v) << 1) ^ uint64_t(v >> 63);
    while (z & ~0x7fULL) {
        out.push_back(char((z & 0x7f) | 0x80));
        z >>= 7;
    }
    out.push_back(char(z));
}
void put_bytes(std::string& out, const std::string& s) {
    put_vlong(out, int64_t(s.size()));
    out += s;
}

// Named types (records, enums, fixed) can be referenced by name later in the schema.
struct Names {
    std::map<std::string, const json*> by_name;
    void collect(const json& s, const std::string& ns) {
        if (s.is_array()) {
            for (auto& b : s) collect(b, ns);
        } else if (s.is_object()) {
            std::string t = s.value("type", "");
            std::string n = s.value("namespace", ns);
            if (t == "record" || t == "error" || t == "enum" || t == "fixed") {
                std::string name = s.at("name").get<std::string>();
                by_name[name] = &s;
                if (!n.empty() && name.find('.') == std::string::npos) by_name[n + "." + name] = &s;
            }
            if (t == "record" || t == "error")
                for (auto& f : s.at("fields")) collect(f.at("type"), n);
            else if (t == "array")
                collect(s.at("items"), n);
            else if (t == "map")
                collect(s.at("values"), n);
            else if (s.contains("type") && !s["type"].is_string())
                collect(s["type"], n);
        }
    }
    const json& resolve(const json& s) const {
        if (s.is_string()) {
            auto it = by_name.find(s.get<std::string>());
            if (it != by_name.end()) return *it->second;
        }
        return s;
    }
};

std::string type_of(const json& s) {
    if (s.is_string()) return s.get<std::string>();
    if (s.is_array()) return "union";
    const json& t = s.at("type");
    if (t.is_string()) return t.get<std::string>();
    return type_of(t);   // {"type": {...}} wrapper
}

json decode(Reader& r, const json& schema_in, const Names& names) {
    const json& s = names.resolve(schema_in);
    if (s.is_object() && s.contains("type") && !s["type"].is_string()) return decode(r, s["type"], names);
    std::string t = type_of(s);
    if (t == "null") return nullptr;
    if (t == "boolean") { r.need(1); return bool(*r.p++); }
    if (t == "int" || t == "long") return r.vlong();
    if (t == "float") return double(r.raw<float>());
    if (t == "double") return r.raw<double>();
    if (t == "string") return r.bytes();
    if (t == "bytes") {
        std::string b = r.bytes();
        return json::binary(std::vector<uint8_t>(b.begin(), b.end()));
    }
    if (t == "fixed") {
        size_t n = s.at("size").get<size_t>();
        r.need(n);
        std::vector<uint8_t> b(r.p, r.p + n);
        r.p += n;
        return json::binary(std::move(b));
    }
    if (t == "enum") return s.at("symbols").at(size_t(r.vlong()));
    if (t == "union") {
        int64_t i = r.vlong();
        if (i < 0 || size_t(i) >= s.size()) throw LakeError("avro: bad union branch");
        return decode(r, s[size_t(i)], names);
    }
    if (t == "record" || t == "error") {
        json o = json::object();
        for (auto& f : s.at("fields")) o[f.at("name").get<std::string>()] = decode(r, f.at("type"), names);
        return o;
    }
    if (t == "array" || t == "map") {
        json out = t == "array" ? json::array() : json::object();
        while (true) {
            int64_t n = r.vlong();
            if (n == 0) break;
            if (n < 0) {   // negative count: block size follows
                n = -n;
                r.vlong();
            }
            for (int64_t k = 0; k < n; ++k) {
                if (t == "array") {
                    out.push_back(decode(r, s.at("items"), names));
                } else {
                    std::string key = r.bytes();
                    out[key] = decode(r, s.at("values"), names);
                }
            }
        }
        return out;
    }
    throw LakeError("avro: unsupported type " + t);
}

bool branch_matches(const json& branch, const json& v, const Names& names) {
    std::string t = type_of(names.resolve(branch));
    if (v.is_null()) return t == "null";
    if (v.is_boolean()) return t == "boolean";
    if (v.is_number_integer()) return t == "int" || t == "long" || t == "float" || t == "double";
    if (v.is_number_float()) return t == "float" || t == "double";
    if (v.is_string()) return t == "string" || t == "enum";
    if (v.is_binary()) return t == "bytes" || t == "fixed";
    if (v.is_array()) return t == "array";
    if (v.is_object()) return t == "record" || t == "map";
    return false;
}

void encode(std::string& out, const json& v, const json& schema_in, const Names& names) {
    const json& s = names.resolve(schema_in);
    if (s.is_object() && s.contains("type") && !s["type"].is_string()) return encode(out, v, s["type"], names);
    std::string t = type_of(s);
    if (t == "null") return;
    if (t == "boolean") { out.push_back(v.get<bool>() ? 1 : 0); return; }
    if (t == "int" || t == "long") { put_vlong(out, v.get<int64_t>()); return; }
    if (t == "float") { float f = v.get<float>(); out.append(reinterpret_cast<char*>(&f), 4); return; }
    if (t == "double") { double d = v.get<double>(); out.append(reinterpret_cast<char*>(&d), 8); return; }
    if (t == "string") { put_bytes(out, v.get<std::string>()); return; }
    if (t == "bytes" || t == "fixed") {
        const auto& b = v.get_binary();
        if (t == "bytes") put_vlong(out, int64_t(b.size()));
        out.append(reinterpret_cast<const char*>(b.data()), b.size());
        return;
    }
    if (t == "enum") {
        auto& syms = s.at("symbols");
        for (size_t i = 0; i < syms.size(); ++i)
            if (syms[i] == v) { put_vlong(out, int64_t(i)); return; }
        throw LakeError("avro: bad enum symbol");
    }
    if (t == "union") {
        for (size_t i = 0; i < s.size(); ++i)
            if (branch_matches(s[i], v, names)) {
                put_vlong(out, int64_t(i));
                encode(out, v, s[i], names);
                return;
            }
        throw LakeError("avro: no union branch for value " + v.dump().substr(0, 80));
    }
    if (t == "record" || t == "error") {
        for (auto& f : s.at("fields")) {
            const std::string& name = f.at("name").get_ref<const std::string&>();
            encode(out, v.contains(name) ? v.at(name) : json(nullptr), f.at("type"), names);
        }
        return;
    }
    if (t == "array") {
        if (!v.empty()) {
            put_vlong(out, int64_t(v.size()));
            for (auto& x : v) encode(out, x, s.at("items"), names);
        }
        put_vlong(out, 0);
        return;
    }
    if (t == "map") {
        if (!v.empty()) {
            put_vlong(out, int64_t(v.size()));
            for (auto& [k, x] : v.items()) {
                put_bytes(out, k);
                encode(out, x, s.at("values"), names);
            }
        }
        put_vlong(out, 0);
        return;
    }
    throw LakeError("avro: cannot encode type " + t);
}

std::string inflate_raw(const std::string& in) {
    z_stream zs{};
    if (inflateInit2(&zs, -15) != Z_OK) throw LakeError("avro: inflateInit2");
    std::string out;
    char buf[1 << 16];
    zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(in.data()));
    zs.avail_in = uInt(in.size());
    int rc;
    do {
        zs.next_out = reinterpret_cast<Bytef*>(buf);
        zs.avail_out = sizeof buf;
        rc = inflate(&zs, Z_NO_FLUSH);
        if (rc != Z_OK && rc != Z_STREAM_END && rc != Z_BUF_ERROR) {
            inflateEnd(&zs);
            throw LakeError("avro: inflate failed");
        }
        out.append(buf, sizeof buf - zs.avail_out);
        if (rc == Z_BUF_ERROR && zs.avail_in == 0) break;
    } while (rc != Z_STREAM_END);
    inflateEnd(&zs);
    return out;
}

std::string deflate_raw(const std::string& in) {
    z_stream zs{};
    if (deflateInit2(&zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY) != Z_OK)
        throw LakeError("avro: deflateInit2");
    std::string out(deflateBound(&zs, uLong(in.size())), '\0');
    zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(in.data()));
    zs.avail_in = uInt(in.size());
    zs.next_out = reinterpret_cast<Bytef*>(out.data());
    zs.avail_out = uInt(out.size());
    if (deflate(&zs, Z_FINISH) != Z_STREAM_END) {
        deflateEnd(&zs);
        throw LakeError("avro: deflate failed");
    }
    out.resize(zs.total_out);
    deflateEnd(&zs);
    return out;
}

}  // namespace

AvroFile avro_read(const std::string& bytes) {
    Reader r{reinterpret_cast<const uint8_t*>(bytes.data()), reinterpret_cast<const uint8_t*>(bytes.data()) + bytes.size()};
    r.need(4);
    if (std::memcmp(r.p, "Obj\x01", 4) != 0) throw LakeError("avro: bad magic");
    r.p += 4;
    AvroFile f;
    while (true) {   // header metadata: map<string, bytes>
        int64_t n = r.vlong();
        if (n == 0) break;
        if (n < 0) { n = -n; r.vlong(); }
        for (int64_t i = 0; i < n; ++i) {
            std::string k = r.bytes();
            f.meta[k] = r.bytes();
        }
    }
    r.need(16);
    std::string sync(reinterpret_cast<const char*>(r.p), 16);
    r.p += 16;
    f.schema = json::parse(f.meta.at("avro.schema"));
    std::string codec = f.meta.count("avro.codec") ? f.meta["avro.codec"] : "null";
    if (codec != "null" && codec != "deflate") throw LakeError("avro: unsupported codec " + codec);
    Names names;
    names.collect(f.schema, "");
    while (r.p < r.end) {
        int64_t count = r.vlong();
        std::string block = r.bytes();
        r.need(16);
        if (std::memcmp(r.p, sync.data(), 16) != 0) throw LakeError("avro: sync marker mismatch");
        r.p += 16;
        if (codec == "deflate") block = inflate_raw(block);
        Reader br{reinterpret_cast<const uint8_t*>(block.data()),
                  reinterpret_cast<const uint8_t*>(block.data()) + block.size()};
        for (int64_t i = 0; i < count; ++i) f.records.push_back(decode(br, f.schema, names));
    }
    return f;
}

AvroFile avro_read_file(const std::string& path) { return avro_read(read_file(path)); }

std::string avro_write(const json& schema, const std::vector<json>& records,
                       const std::map<std::string, std::string>& meta_in, const std::string& codec) {
    Names names;
    names.collect(schema, "");
    std::string out = "Obj\x01";
    std::map<std::string, std::string> meta = meta_in;
    meta["avro.schema"] = schema.dump();
    meta["avro.codec"] = codec;
    put_vlong(out, int64_t(meta.size()));
    for (auto& [k, v] : meta) {
        put_bytes(out, k);
        put_bytes(out, v);
    }
    put_vlong(out, 0);
    std::string sync(16, '\0');
    std::random_device rd;
    for (auto& c : sync) c = char(rd());
    out += sync;
    if (!records.empty()) {   // one block holds everything; manifests are small
        std::string block;
        for (auto& rec : records) encode(block, rec, schema, names);
        if (codec == "deflate") block = deflate_raw(block);
        put_vlong(out, int64_t(records.size()));
        put_bytes(out, block);
        out += sync;
    }
    return out;
}

}  // namespace lake
