#include "iceberg_write.hpp"

#include <optional>
#include <random>
#include <unistd.h>

#include "avro.hpp"
#include "http.hpp"
#include "parquet_io.hpp"

namespace lake {
namespace {

// Avro schemas from the Iceberg spec (format v2), with the field ids readers resolve by.
const char* kManifestEntrySchema = R"({
 "type":"record","name":"manifest_entry","fields":[
  {"name":"status","type":"int","field-id":0},
  {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
  {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
  {"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
  {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
   {"name":"content","type":"int","field-id":134},
   {"name":"file_path","type":"string","field-id":100},
   {"name":"file_format","type":"string","field-id":101},
   {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[]}},
   {"name":"record_count","type":"long","field-id":103},
   {"name":"file_size_in_bytes","type":"long","field-id":104},
   {"name":"column_sizes","default":null,"field-id":108,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]}}]},
   {"name":"value_counts","default":null,"field-id":109,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}]},
   {"name":"null_value_counts","default":null,"field-id":110,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}]},
   {"name":"nan_value_counts","default":null,"field-id":137,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]}}]},
   {"name":"lower_bounds","default":null,"field-id":125,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}]},
   {"name":"upper_bounds","default":null,"field-id":128,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}]},
   {"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},
   {"name":"split_offsets","default":null,"field-id":132,"type":["null",{"type":"array","items":"long","element-id":133}]},
   {"name":"equality_ids","default":null,"field-id":135,"type":["null",{"type":"array","items":"int","element-id":136}]},
   {"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}
  ]}}
 ]})";

const char* kManifestFileSchema = R"({
 "type":"record","name":"manifest_file","fields":[
  {"name":"manifest_path","type":"string","field-id":500},
  {"name":"manifest_length","type":"long","field-id":501},
  {"name":"partition_spec_id","type":"int","field-id":502},
  {"name":"content","type":"int","field-id":517},
  {"name":"sequence_number","type":"long","field-id":515},
  {"name":"min_sequence_number","type":"long","field-id":516},
  {"name":"added_snapshot_id","type":"long","field-id":503},
  {"name":"added_files_count","type":"int","field-id":504},
  {"name":"existing_files_count","type":"int","field-id":505},
  {"name":"deleted_files_count","type":"int","field-id":506},
  {"name":"added_rows_count","type":"long","field-id":512},
  {"name":"existing_rows_count","type":"long","field-id":513},
  {"name":"deleted_rows_count","type":"long","field-id":514},
  {"name":"partitions","default":null,"field-id":507,"type":["null",{"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":[
    {"name":"contains_null","type":"boolean","field-id":509},
    {"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},
    {"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},
    {"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]}}]},
  {"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519}
 ]})";

std::mt19937_64& rng() {
    static thread_local std::mt19937_64 g{std::random_device{}() ^ (uint64_t(::getpid()) << 32)};
    return g;
}
std::string uuid4() {
    uint64_t a = rng()(), b = rng()();
    a = (a & 0xffffffffffff0fffULL) | 0x4000ULL;
    b = (b & 0x3fffffffffffffffULL) | 0x8000000000000000ULL;
    char buf[40];
    std::snprintf(buf, sizeof buf, "%08x-%04x-%04x-%04x-%012llx", unsigned(a >> 32), unsigned((a >> 16) & 0xffff),
                  unsigned(a & 0xffff), unsigned(b >> 48), (unsigned long long)(b & 0xffffffffffffULL));
    return buf;
}

json kv_list(const std::map<int, int64_t>& m) {
    json a = json::array();
    for (auto& [k, v] : m) a.push_back({{"key", k}, {"value", v}});
    return a;
}

// A parent's manifest_file record (written by us, PyIceberg or Java; v1 or v2 names) in our v2 shape.
json normalize_manifest_file(const json& r) {
    auto num = [&](std::initializer_list<const char*> names, int64_t dflt) -> int64_t {
        for (auto* n : names)
            if (r.contains(n) && r[n].is_number()) return r[n].get<int64_t>();
        return dflt;
    };
    json o;
    o["manifest_path"] = r.at("manifest_path");
    o["manifest_length"] = num({"manifest_length"}, 0);
    o["partition_spec_id"] = num({"partition_spec_id"}, 0);
    o["content"] = num({"content"}, 0);
    o["sequence_number"] = num({"sequence_number"}, 0);
    o["min_sequence_number"] = num({"min_sequence_number"}, 0);
    o["added_snapshot_id"] = num({"added_snapshot_id"}, 0);
    o["added_files_count"] = num({"added_files_count", "added_data_files_count"}, 0);
    o["existing_files_count"] = num({"existing_files_count", "existing_data_files_count"}, 0);
    o["deleted_files_count"] = num({"deleted_files_count", "deleted_data_files_count"}, 0);
    o["added_rows_count"] = num({"added_rows_count"}, 0);
    o["existing_rows_count"] = num({"existing_rows_count"}, 0);
    o["deleted_rows_count"] = num({"deleted_rows_count"}, 0);
    o["partitions"] = r.contains("partitions") ? r["partitions"] : json(nullptr);
    o["key_metadata"] = r.contains("key_metadata") ? r["key_metadata"] : json(nullptr);
    return o;
}

struct TableHead {
    json meta;
    int64_t parent = -1;                  // main's snapshot id, -1 = no snapshot yet
    int64_t last_seq = 0;
    std::vector<json> parent_manifests;   // normalized manifest_file records of the parent
};

// Walks main's ancestry looking for a snapshot whose summary carries this commit id.
std::optional<int64_t> find_commit(const json& meta, int64_t head, const std::string& id) {
    if (id.empty()) return std::nullopt;
    std::map<int64_t, const json*> by_id;
    if (!meta.contains("snapshots")) return std::nullopt;
    // (iterate the member itself: json::value() would return a temporary copy and leave these pointers dangling)
    for (auto& s : meta["snapshots"]) by_id[s.at("snapshot-id").get<int64_t>()] = &s;
    for (int64_t cur = head; cur >= 0;) {
        auto it = by_id.find(cur);
        if (it == by_id.end()) break;
        const json& s = *it->second;
        if (s.contains("summary") && s["summary"].value("lakecat.commit-id", "") == id) return cur;
        cur = s.value("parent-snapshot-id", int64_t(-1));
    }
    return std::nullopt;
}

TableHead read_head(const std::string& catalog, const std::string& ns, const std::string& table) {
    TableHead h;
    h.meta = rest_load_table(catalog, ns, table).at("metadata");
    if (h.meta.value("format-version", 1) != 2) throw LakeError("writer supports format-version 2 only");
    h.last_seq = h.meta.value("last-sequence-number", int64_t(0));
    if (h.meta.contains("refs") && h.meta["refs"].contains("main")) h.parent = h.meta["refs"]["main"].at("snapshot-id").get<int64_t>();
    if (h.parent >= 0) {
        for (auto& s : h.meta.at("snapshots"))
            if (s.at("snapshot-id").get<int64_t>() == h.parent) {
                AvroFile ml = avro_read_file(local_path(s.at("manifest-list").get<std::string>()));
                for (auto& r : ml.records) h.parent_manifests.push_back(normalize_manifest_file(r));
            }
    }
    return h;
}

}  // namespace

json rest_load_table(const std::string& catalog, const std::string& ns, const std::string& table) {
    HttpResponse r = http_request("GET", catalog + "/v1/namespaces/" + ns + "/tables/" + table);
    if (r.status != 200) throw LakeError("loadTable " + std::to_string(r.status) + ": " + r.body.substr(0, 300));
    return json::parse(r.body);
}

AppendResult iceberg_append(const AppendOptions& opt, const std::vector<LRow>& rows) {
    double t0 = mono_ms();
    TableHead head = read_head(opt.catalog, opt.ns, opt.table);
    AppendResult res;
    if (auto sid = find_commit(head.meta, head.parent, opt.commit_id)) {
        res.snapshot_id = *sid;
        res.already_committed = true;
        res.ms = mono_ms() - t0;
        return res;
    }
    const json& meta = head.meta;
    for (auto& spec : meta.at("partition-specs"))
        if (spec.value("spec-id", 0) == meta.value("default-spec-id", 0) && !spec.at("fields").empty())
            throw LakeError("writer supports unpartitioned tables only");
    LSchema schema = iceberg_schema(meta);
    int64_t schema_id = meta.value("current-schema-id", int64_t(0));
    json schema_json;
    for (auto& s : meta.at("schemas"))
        if (s.value("schema-id", 0) == schema_id) schema_json = s;
    std::string loc = meta.at("location").get<std::string>();
    while (!loc.empty() && loc.back() == '/') loc.pop_back();

    res.snapshot_id = int64_t(rng()() >> 1);

    // 1. data file + its column metrics
    res.data_file = loc + "/data/" + uuid4() + ".parquet";
    int64_t size = write_parquet(local_path(res.data_file), schema, rows);
    std::map<int, int64_t> values, nulls;
    json lower = json::array(), upper = json::array();
    for (size_t c = 0; c < schema.size(); ++c) {
        LValue lo, hi;
        int64_t nn = 0;
        for (auto& r : rows) {
            if (std::holds_alternative<std::monostate>(r[c])) { ++nn; continue; }
            if (std::holds_alternative<std::monostate>(lo) || compare(r[c], lo) < 0) lo = r[c];
            if (std::holds_alternative<std::monostate>(hi) || compare(r[c], hi) > 0) hi = r[c];
        }
        values[schema[c].id] = int64_t(rows.size());
        nulls[schema[c].id] = nn;
        if (!std::holds_alternative<std::monostate>(lo) && schema[c].type != LType::Other) {
            lower.push_back({{"key", schema[c].id}, {"value", json::binary(iceberg_encode_bound(schema[c].type, lo))}});
            upper.push_back({{"key", schema[c].id}, {"value", json::binary(iceberg_encode_bound(schema[c].type, hi))}});
        }
    }
    // 2. manifest (sequence numbers left null: inherited from the manifest list entry at commit)
    json entry = {{"status", 1}, {"snapshot_id", res.snapshot_id}, {"sequence_number", nullptr}, {"file_sequence_number", nullptr},
                  {"data_file", {{"content", 0}, {"file_path", res.data_file}, {"file_format", "PARQUET"},
                                 {"partition", json::object()}, {"record_count", int64_t(rows.size())}, {"file_size_in_bytes", size},
                                 {"column_sizes", nullptr}, {"value_counts", kv_list(values)}, {"null_value_counts", kv_list(nulls)},
                                 {"nan_value_counts", nullptr}, {"lower_bounds", lower}, {"upper_bounds", upper},
                                 {"key_metadata", nullptr}, {"split_offsets", nullptr}, {"equality_ids", nullptr}, {"sort_order_id", nullptr}}}};
    std::string manifest_path = loc + "/metadata/" + uuid4() + "-m0.avro";
    std::string man = avro_write(json::parse(kManifestEntrySchema), {entry},
                                 {{"schema", schema_json.dump()}, {"schema-id", std::to_string(schema_id)},
                                  {"partition-spec", "[]"}, {"partition-spec-id", "0"}, {"format-version", "2"}, {"content", "data"}});
    write_file_atomic(local_path(manifest_path), man);

    std::vector<json> base = head.parent_manifests;   // the manifests our snapshot keeps
    std::string uuid = meta.at("table-uuid").get<std::string>();
    for (int attempt = 1; attempt <= opt.max_attempts; ++attempt) {
        res.attempts = attempt;
        res.sequence_number = head.last_seq + 1;
        // 3. manifest list: our manifest first, then the parent's
        json mine = {{"manifest_path", manifest_path}, {"manifest_length", int64_t(man.size())}, {"partition_spec_id", 0},
                     {"content", 0}, {"sequence_number", res.sequence_number}, {"min_sequence_number", res.sequence_number},
                     {"added_snapshot_id", res.snapshot_id}, {"added_files_count", 1}, {"existing_files_count", 0},
                     {"deleted_files_count", 0}, {"added_rows_count", int64_t(rows.size())}, {"existing_rows_count", 0},
                     {"deleted_rows_count", 0}, {"partitions", json::array()}, {"key_metadata", nullptr}};
        std::vector<json> list{mine};
        list.insert(list.end(), base.begin(), base.end());
        std::map<std::string, std::string> lmeta{{"snapshot-id", std::to_string(res.snapshot_id)},
                                                 {"sequence-number", std::to_string(res.sequence_number)}, {"format-version", "2"}};
        if (head.parent >= 0) lmeta["parent-snapshot-id"] = std::to_string(head.parent);
        std::string list_path = loc + "/metadata/snap-" + std::to_string(res.snapshot_id) + "-" + std::to_string(attempt) + "-" + uuid4() + ".avro";
        write_file_atomic(local_path(list_path), avro_write(json::parse(kManifestFileSchema), list, lmeta));

        // 4. commit (CAS on main)
        json snap = {{"snapshot-id", res.snapshot_id}, {"sequence-number", res.sequence_number}, {"timestamp-ms", now_ms()},
                     {"manifest-list", list_path}, {"schema-id", schema_id},
                     {"summary", {{"operation", "append"}, {"added-data-files", "1"}, {"added-records", std::to_string(rows.size())},
                                  {"added-files-size", std::to_string(size)}}}};
        if (head.parent >= 0) snap["parent-snapshot-id"] = head.parent;
        if (!opt.commit_id.empty()) snap["summary"]["lakecat.commit-id"] = opt.commit_id;
        json req = {{"identifier", {{"namespace", json::array({opt.ns})}, {"name", opt.table}}},
                    {"requirements", json::array({{{"type", "assert-table-uuid"}, {"uuid", uuid}},
                                                  {{"type", "assert-ref-snapshot-id"}, {"ref", "main"},
                                                   {"snapshot-id", head.parent >= 0 ? json(head.parent) : json(nullptr)}}})},
                    {"updates", json::array({{{"action", "add-snapshot"}, {"snapshot", snap}},
                                             {{"action", "set-snapshot-ref"}, {"ref-name", "main"}, {"type", "branch"},
                                              {"snapshot-id", res.snapshot_id}}})}};
        HttpResponse r = http_request("POST", opt.catalog + "/v1/namespaces/" + opt.ns + "/tables/" + opt.table, req.dump());
        if (r.status == 200) {
            res.ms = mono_ms() - t0;
            return res;
        }
        if (r.status != 409) throw LakeError("commit failed " + std::to_string(r.status) + ": " + r.body.substr(0, 400));
        // 409: someone else moved main. Re-read and try again on top of their snapshot.
        head = read_head(opt.catalog, opt.ns, opt.table);
        // The commit that moved main may be our own: a previous run of this append that was killed after
        // sending its POST can still be applied by the catalog after this run read the table. Its CAS and
        // ours can't both succeed, so re-checking the token after every 409 closes that window.
        if (auto sid = find_commit(head.meta, head.parent, opt.commit_id)) {
            res.snapshot_id = *sid;
            res.already_committed = true;
            res.ms = mono_ms() - t0;
            return res;
        }
        if (opt.rebase == Rebase::Correct) base = head.parent_manifests;
        // Rebase::Stale keeps `base` from the first parent: the bug being demonstrated.
    }
    throw LakeError("commit: gave up after " + std::to_string(opt.max_attempts) + " attempts");
}

}  // namespace lake
