// Iceberg read path: metadata.json -> snapshot -> manifest list (Avro) -> manifests (Avro) -> data files.
#include <algorithm>
#include <cstring>
#include <filesystem>

#include "avro.hpp"
#include "http.hpp"
#include "lake.hpp"

namespace lake {
namespace fs = std::filesystem;

static LType parse_type(const json& t) {
    if (!t.is_string()) return LType::Other;   // struct / list / map
    std::string s = t.get<std::string>();
    if (s == "boolean") return LType::Bool;
    if (s == "int") return LType::Int;
    if (s == "long") return LType::Long;
    if (s == "float") return LType::Float;
    if (s == "double") return LType::Double;
    if (s == "string") return LType::String;
    if (s == "date") return LType::Date;
    if (s == "timestamp" || s == "timestamptz") return LType::Timestamp;
    return LType::Other;
}

LSchema iceberg_schema(const json& meta) {
    const json* sch = nullptr;
    if (meta.contains("schemas")) {
        int64_t cur = meta.value("current-schema-id", 0);
        for (auto& s : meta["schemas"])
            if (s.value("schema-id", 0) == cur) sch = &s;
    }
    if (!sch) sch = &meta.at("schema");
    LSchema out;
    for (auto& f : sch->at("fields"))
        out.push_back({f.at("id").get<int>(), f.at("name").get<std::string>(), parse_type(f.at("type")),
                       f.value("required", false)});
    return out;
}

LValue iceberg_decode_bound(LType t, const std::vector<uint8_t>& b) {
    auto le = [&](size_t n) {
        uint64_t v = 0;
        for (size_t i = 0; i < n && i < b.size(); ++i) v |= uint64_t(b[i]) << (8 * i);
        return v;
    };
    switch (t) {
        case LType::Bool: return b.empty() ? LValue{} : LValue{bool(b[0])};
        case LType::Int:
        case LType::Date: return b.size() < 4 ? LValue{} : LValue{int64_t(int32_t(uint32_t(le(4))))};
        case LType::Long:
        case LType::Timestamp: return b.size() < 8 ? LValue{} : LValue{int64_t(le(8))};
        case LType::Float: {
            if (b.size() < 4) return {};
            uint32_t u = uint32_t(le(4));
            float f;
            std::memcpy(&f, &u, 4);
            return double(f);
        }
        case LType::Double: {
            if (b.size() < 8) return {};
            uint64_t u = le(8);
            double d;
            std::memcpy(&d, &u, 8);
            return d;
        }
        case LType::String: return std::string(b.begin(), b.end());
        default: return {};
    }
}

std::vector<uint8_t> iceberg_encode_bound(LType t, const LValue& v) {
    std::vector<uint8_t> out;
    auto put = [&](uint64_t x, size_t n) {
        for (size_t i = 0; i < n; ++i) out.push_back(uint8_t(x >> (8 * i)));
    };
    switch (t) {
        case LType::Bool: out.push_back(std::get<bool>(v)); break;
        case LType::Int:
        case LType::Date: put(uint32_t(int32_t(std::get<int64_t>(v))), 4); break;
        case LType::Long:
        case LType::Timestamp: put(uint64_t(std::get<int64_t>(v)), 8); break;
        case LType::Double: {
            double d = std::get<double>(v);
            uint64_t u;
            std::memcpy(&u, &d, 8);
            put(u, 8);
            break;
        }
        case LType::Float: {
            float f = float(std::get<double>(v));
            uint32_t u;
            std::memcpy(&u, &f, 4);
            put(u, 4);
            break;
        }
        case LType::String: {
            const auto& s = std::get<std::string>(v);
            out.assign(s.begin(), s.end());
            break;
        }
        default: break;
    }
    return out;
}

// The newest metadata file in <table>/metadata: version-hint.text if present, else the highest numeric
// prefix ("00012-<uuid>.metadata.json" or "v12.metadata.json").
static std::string newest_metadata(const std::string& dir) {
    fs::path md = fs::path(dir) / "metadata";
    if (fs::exists(md / "version-hint.text")) {
        std::string v = read_file((md / "version-hint.text").string());
        v.erase(std::remove_if(v.begin(), v.end(), ::isspace), v.end());
        fs::path p = md / ("v" + v + ".metadata.json");
        if (fs::exists(p)) return p.string();
    }
    std::string best;
    long long best_v = -1;
    for (auto& e : fs::directory_iterator(md)) {
        std::string n = e.path().filename().string();
        if (n.size() < 14 || n.substr(n.size() - 14) != ".metadata.json") continue;
        std::string digits;
        for (char c : n.substr(n[0] == 'v' ? 1 : 0))
            if (isdigit(static_cast<unsigned char>(c))) digits += c; else break;
        if (digits.empty()) continue;
        long long v = std::stoll(digits);
        if (v > best_v) { best_v = v; best = e.path().string(); }
    }
    if (best.empty()) throw LakeError("no metadata files under " + md.string());
    return best;
}

IcebergTable iceberg_load(const std::string& location) {
    IcebergTable t;
    if (location.rfind("rest:", 0) == 0) {
        // rest:http://host:port/ns.table
        std::string url = location.substr(5);
        size_t slash = url.find('/', 7);
        std::string base = url.substr(0, slash), ident = url.substr(slash + 1);
        size_t dot = ident.rfind('.');
        HttpResponse r = http_request("GET", base + "/v1/namespaces/" + ident.substr(0, dot) + "/tables/" + ident.substr(dot + 1));
        if (r.status != 200) throw LakeError("REST loadTable " + std::to_string(r.status) + ": " + r.body.substr(0, 300));
        json j = json::parse(r.body);
        t.metadata_path = local_path(j.at("metadata-location").get<std::string>());
        t.meta = j.at("metadata");
    } else {
        t.metadata_path = fs::is_directory(location) ? newest_metadata(location) : location;
        t.meta = json::parse(read_file(t.metadata_path));
    }
    if (t.meta.value("format-version", 1) > 2) throw LakeError("format-version > 2 not supported");
    t.schema = iceberg_schema(t.meta);
    return t;
}

static int64_t pick_snapshot(const json& meta, const IcebergOptions& opt) {
    if (opt.snapshot_id) return *opt.snapshot_id;
    if (opt.as_of_ms) {
        int64_t best = -1;
        // snapshot-log is the history of the main branch; fall back to all snapshots for old tables
        const json& log = meta.contains("snapshot-log") && !meta["snapshot-log"].empty() ? meta["snapshot-log"] : meta.at("snapshots");
        int64_t best_ts = INT64_MIN;
        for (auto& e : log) {
            int64_t ts = e.at("timestamp-ms").get<int64_t>();
            if (ts <= *opt.as_of_ms && ts >= best_ts) { best_ts = ts; best = e.at("snapshot-id").get<int64_t>(); }
        }
        if (best < 0) throw LakeError("no snapshot at or before " + std::to_string(*opt.as_of_ms));
        return best;
    }
    if (meta.contains("refs") && meta["refs"].contains("main")) return meta["refs"]["main"].at("snapshot-id").get<int64_t>();
    return meta.value("current-snapshot-id", int64_t(-1));
}

// lower_bounds etc. are Avro "maps" with int keys, encoded as arrays of {key, value} records.
static void read_bounds(const json& m, const std::map<int, size_t>& by_id, const LSchema& schema, std::vector<LValue>& out) {
    if (!m.is_array()) return;
    for (auto& kv : m) {
        auto it = by_id.find(kv.at("key").get<int>());
        if (it == by_id.end() || !kv.at("value").is_binary()) continue;
        out[it->second] = iceberg_decode_bound(schema[it->second].type, kv["value"].get_binary());
    }
}

ScanPlan iceberg_plan(const std::string& location, const PredBinder& bind, const IcebergOptions& opt) {
    double t0 = mono_ms();
    IcebergTable t = iceberg_load(location);
    ScanPlan plan;
    plan.format = Format::Iceberg;
    plan.schema = t.schema;
    std::vector<Pred> preds = bind(plan.schema);
    int64_t sid = pick_snapshot(t.meta, opt);
    plan.snapshot_id = sid;
    if (sid < 0) { plan.plan_ms = mono_ms() - t0; return plan; }   // empty table

    const json* snap = nullptr;
    for (auto& s : t.meta.at("snapshots"))
        if (s.at("snapshot-id").get<int64_t>() == sid) snap = &s;
    if (!snap) throw LakeError("snapshot " + std::to_string(sid) + " not found");
    // A snapshot's schema-id says which schema its files were written with; we read with the current
    // schema and resolve columns by field id, which is how Iceberg handles schema evolution.
    std::map<int, size_t> by_id;
    for (size_t i = 0; i < plan.schema.size(); ++i) by_id[plan.schema[i].id] = i;

    AvroFile mlist = avro_read_file(local_path(snap->at("manifest-list").get<std::string>()));
    for (auto& mf : mlist.records) {
        int64_t content = mf.contains("content") && mf["content"].is_number() ? mf["content"].get<int64_t>() : 0;
        AvroFile man = avro_read_file(local_path(mf.at("manifest_path").get<std::string>()));
        ++plan.manifests_read;
        for (auto& e : man.records) {
            if (e.at("status").get<int64_t>() == 2) continue;   // DELETED entry
            const json& df = e.at("data_file");
            int64_t fc = df.contains("content") && df["content"].is_number() ? df["content"].get<int64_t>() : 0;
            if (content != 0 || fc != 0) throw LakeError("delete files (merge-on-read) are not supported");
            std::string fmt = df.at("file_format").get<std::string>();
            if (fmt != "PARQUET" && fmt != "parquet") throw LakeError("only Parquet data files: " + fmt);
            DataFile f;
            f.path = local_path(df.at("file_path").get<std::string>());
            f.records = df.at("record_count").get<int64_t>();
            f.size = df.at("file_size_in_bytes").get<int64_t>();
            f.lower.assign(plan.schema.size(), LValue{});
            f.upper.assign(plan.schema.size(), LValue{});
            if (df.contains("lower_bounds")) read_bounds(df["lower_bounds"], by_id, plan.schema, f.lower);
            if (df.contains("upper_bounds")) read_bounds(df["upper_bounds"], by_id, plan.schema, f.upper);
            ++plan.files_total;
            plan.records_total += f.records;
            if (!opt.prune || may_match(f, preds)) plan.files.push_back(std::move(f));
        }
    }
    plan.plan_ms = mono_ms() - t0;
    return plan;
}

}  // namespace lake
