// Delta Lake read path: _delta_log replay.
//
// The table state at version V is: start from the newest checkpoint <= V (a Parquet file holding every
// live `add` at that version, plus metaData/protocol), then apply each JSON commit after it in order.
// `add` inserts or replaces a file by path, `remove` deletes it. Without a checkpoint, every commit from
// 0 is replayed -- which is what the checkpoint benchmark compares against.
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>

#include <functional>
#include <set>

#include <algorithm>
#include <filesystem>
#include <sstream>
#include <unordered_map>

#include "lake.hpp"

namespace lake {
namespace fs = std::filesystem;

namespace {

struct AddInfo {
    int64_t size = 0;
    std::map<std::string, std::string> part;
    std::string stats;   // JSON text, may be empty
};

struct State {
    json metadata;           // metaData action
    std::unordered_map<std::string, AddInfo> files;
    size_t log_files = 0;
};

std::string pct_decode(const std::string& s) {
    std::string out;
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '%' && i + 2 < s.size()) {
            out += char(std::stoi(s.substr(i + 1, 2), nullptr, 16));
            i += 2;
        } else {
            out += s[i];
        }
    }
    return out;
}

void check_features(const json& a) {
    if (a.contains("deletionVector") && !a["deletionVector"].is_null())
        throw LakeError("Delta deletion vectors are not supported");
}

void apply_json_commit(const std::string& path, State& st) {
    std::istringstream in(read_file(path));
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        json j = json::parse(line);
        if (j.contains("add")) {
            const json& a = j["add"];
            check_features(a);
            AddInfo info;
            info.size = a.value("size", int64_t(0));
            if (a.contains("partitionValues") && a["partitionValues"].is_object())
                for (auto& [k, v] : a["partitionValues"].items())
                    if (!v.is_null()) info.part[k] = v.get<std::string>();
            if (a.contains("stats") && a["stats"].is_string()) info.stats = a["stats"].get<std::string>();
            st.files[a.at("path").get<std::string>()] = std::move(info);
        } else if (j.contains("remove")) {
            st.files.erase(j["remove"].at("path").get<std::string>());
        } else if (j.contains("metaData")) {
            st.metadata = j["metaData"];
        } else if (j.contains("protocol")) {
            const json& p = j["protocol"];
            if (p.value("minReaderVersion", 1) > 1) {
                for (auto& f : p.value("readerFeatures", json::array()))
                    if (f != "timestampNtz") throw LakeError("unsupported Delta reader feature: " + f.dump());
            }
        }
    }
    ++st.log_files;
}

// Reads a (single- or multi-part) checkpoint with Arrow; each row holds one non-null action struct.
void apply_checkpoint(const std::vector<std::string>& parts, State& st, bool project) {
    for (auto& path : parts) {
        auto file = arrow::io::ReadableFile::Open(path).ValueOrDie();
        std::unique_ptr<parquet::arrow::FileReader> reader;
        if (!parquet::arrow::OpenFile(file, arrow::default_memory_pool(), &reader).ok()) throw LakeError("checkpoint open " + path);
        std::shared_ptr<arrow::Schema> schema;
        if (!reader->GetSchema(&schema).ok()) throw LakeError("checkpoint schema");
        std::vector<int> cols;
        for (const char* n : {"add", "metaData"}) {
            int i = schema->GetFieldIndex(n);
            if (i >= 0) cols.push_back(i);
        }
        std::shared_ptr<arrow::Table> t;
        // ReadTable(indices) takes Parquet *leaf* column indices; these are nested structs, so select
        // top-level fields through the schema manifest instead.
        // With projection, only the sub-fields the replay uses are decoded; add.stats_parsed, add.tags,
        // metaData.configuration ... are skipped (47 leaf columns -> 9 in a delta-rs checkpoint).
        static const std::set<std::string> keep = {"path", "size", "stats", "partitionValues", "deletionVector",
                                                   "schemaString", "partitionColumns"};
        std::vector<int> leaves;
        for (int c : cols) {
            const auto& m = reader->manifest();
            std::function<void(const parquet::arrow::SchemaField&, int)> walk = [&](const parquet::arrow::SchemaField& sf, int depth) {
                if (depth == 1 && project && !keep.count(sf.field->name())) return;
                if (sf.column_index >= 0) leaves.push_back(sf.column_index);
                for (auto& ch : sf.children) {
                    walk(ch, depth + 1);
                    if (project && depth >= 1 && sf.field->name() == "deletionVector") break;   // one leaf shows null-ness
                }
            };
            walk(m.schema_fields[size_t(c)], 0);
        }
        if (!reader->ReadTable(leaves, &t).ok()) throw LakeError("checkpoint read " + path);
        if (auto col = t->GetColumnByName("add")) {
            for (auto& chunk : col->chunks()) {
                auto& s = static_cast<const arrow::StructArray&>(*chunk);
                auto path_a = std::static_pointer_cast<arrow::StringArray>(s.GetFieldByName("path"));
                auto size_a = std::static_pointer_cast<arrow::Int64Array>(s.GetFieldByName("size"));
                auto stats_a = std::dynamic_pointer_cast<arrow::StringArray>(s.GetFieldByName("stats"));
                auto part_a = std::dynamic_pointer_cast<arrow::MapArray>(s.GetFieldByName("partitionValues"));
                auto dv_a = s.GetFieldByName("deletionVector");
                for (int64_t i = 0; i < s.length(); ++i) {
                    if (s.IsNull(i)) continue;
                    if (dv_a && !dv_a->IsNull(i)) throw LakeError("Delta deletion vectors are not supported");
                    AddInfo info;
                    info.size = size_a->Value(i);
                    if (stats_a && !stats_a->IsNull(i)) info.stats = std::string(stats_a->GetView(i));
                    if (part_a && !part_a->IsNull(i)) {
                        auto keys = std::static_pointer_cast<arrow::StringArray>(part_a->keys());
                        auto vals = std::static_pointer_cast<arrow::StringArray>(part_a->items());
                        for (int64_t k = part_a->value_offset(i); k < part_a->value_offset(i + 1); ++k)
                            if (!vals->IsNull(k)) info.part[std::string(keys->GetView(k))] = std::string(vals->GetView(k));
                    }
                    st.files[std::string(path_a->GetView(i))] = std::move(info);
                }
            }
        }
        if (auto col = t->GetColumnByName("metaData")) {
            for (auto& chunk : col->chunks()) {
                auto& s = static_cast<const arrow::StructArray&>(*chunk);
                auto schema_a = std::static_pointer_cast<arrow::StringArray>(s.GetFieldByName("schemaString"));
                auto pc = std::dynamic_pointer_cast<arrow::ListArray>(s.GetFieldByName("partitionColumns"));
                for (int64_t i = 0; i < s.length(); ++i) {
                    if (s.IsNull(i)) continue;
                    st.metadata = json::object();
                    st.metadata["schemaString"] = std::string(schema_a->GetView(i));
                    json cols_j = json::array();
                    if (pc && !pc->IsNull(i)) {
                        auto v = std::static_pointer_cast<arrow::StringArray>(pc->values());
                        for (int64_t k = pc->value_offset(i); k < pc->value_offset(i + 1); ++k) cols_j.push_back(std::string(v->GetView(k)));
                    }
                    st.metadata["partitionColumns"] = cols_j;
                }
            }
        }
        ++st.log_files;
    }
}

LType delta_type(const json& t) {
    if (!t.is_string()) return LType::Other;
    std::string s = t.get<std::string>();
    if (s == "long") return LType::Long;
    if (s == "integer" || s == "short" || s == "byte") return LType::Int;
    if (s == "string") return LType::String;
    if (s == "double") return LType::Double;
    if (s == "float") return LType::Float;
    if (s == "boolean") return LType::Bool;
    if (s == "date") return LType::Date;
    if (s == "timestamp" || s == "timestamp_ntz") return LType::Timestamp;
    return LType::Other;
}

LValue stat_value(const json& v, LType t, bool is_max) {
    switch (t) {
        case LType::Long: case LType::Int: return v.is_number_integer() ? LValue{v.get<int64_t>()} : LValue{};
        case LType::Double: case LType::Float: return v.is_number() ? LValue{v.get<double>()} : LValue{};
        case LType::Date: {
            if (!v.is_string()) return {};
            std::string s = v.get<std::string>();
            return days_from_civil(std::stoi(s.substr(0, 4)), unsigned(std::stoi(s.substr(5, 2))), unsigned(std::stoi(s.substr(8, 2))));
        }
        case LType::String: {
            if (!v.is_string()) return {};
            std::string s = v.get<std::string>();
            // Writers may truncate long string stats; a truncated max is not an upper bound. Don't trust it.
            if (is_max && s.size() >= 32) return {};
            return s;
        }
        default: return {};   // timestamps: string form, skipped (no pruning on them)
    }
}

}  // namespace

ScanPlan delta_plan(const std::string& table_dir, const PredBinder& bind, const DeltaOptions& opt) {
    double t0 = mono_ms();
    fs::path log = fs::path(table_dir) / "_delta_log";
    std::map<int64_t, std::string> commits;
    std::map<int64_t, std::vector<std::string>> checkpoints;
    for (auto& e : fs::directory_iterator(log)) {
        std::string n = e.path().filename().string();
        if (n.size() < 20 || !std::all_of(n.begin(), n.begin() + 20, ::isdigit)) continue;
        int64_t v = std::stoll(n.substr(0, 20));
        if (n.substr(20) == ".json") commits[v] = e.path().string();
        else if (n.find(".checkpoint") == 20 && n.size() > 8 && n.substr(n.size() - 8) == ".parquet") checkpoints[v].push_back(e.path().string());
    }
    if (commits.empty() && checkpoints.empty()) throw LakeError("no Delta log under " + log.string());
    int64_t target = opt.version ? *opt.version : std::max(commits.empty() ? -1 : commits.rbegin()->first,
                                                           checkpoints.empty() ? -1 : checkpoints.rbegin()->first);
    State st;
    int64_t from = 0;
    if (opt.use_checkpoint) {
        auto it = checkpoints.upper_bound(target);
        if (it != checkpoints.begin()) {
            --it;
            auto parts = it->second;
            std::sort(parts.begin(), parts.end());
            apply_checkpoint(parts, st, opt.project_checkpoint);
            from = it->first + 1;
        }
    }
    for (int64_t v = from; v <= target; ++v) {
        auto it = commits.find(v);
        if (it == commits.end()) throw LakeError("missing Delta commit " + std::to_string(v) + " (log cleaned up? use the checkpoint)");
        apply_json_commit(it->second, st);
    }
    if (st.metadata.is_null()) throw LakeError("Delta log has no metaData action");

    ScanPlan plan;
    plan.format = Format::Delta;
    plan.snapshot_id = target;
    plan.manifests_read = st.log_files;
    json schema = json::parse(st.metadata.at("schemaString").get<std::string>());
    int id = 1;
    for (auto& f : schema.at("fields")) plan.schema.push_back({id++, f.at("name").get<std::string>(), delta_type(f.at("type")), !f.value("nullable", true)});
    std::vector<Pred> preds = bind(plan.schema);

    std::vector<std::string> paths;
    for (auto& [p, _] : st.files) paths.push_back(p);
    std::sort(paths.begin(), paths.end());   // deterministic order
    for (auto& p : paths) {
        const AddInfo& a = st.files[p];
        DataFile f;
        std::string dec = pct_decode(p);
        f.path = dec.find("://") != std::string::npos ? local_path(dec) : (fs::path(table_dir) / dec).string();
        f.size = a.size;
        f.partition_values = a.part;
        f.lower.assign(plan.schema.size(), LValue{});
        f.upper.assign(plan.schema.size(), LValue{});
        if (!a.stats.empty()) {
            json s = json::parse(a.stats);
            f.records = s.value("numRecords", int64_t(0));
            for (size_t c = 0; c < plan.schema.size(); ++c) {
                const std::string& n = plan.schema[c].name;
                if (s.contains("minValues") && s["minValues"].contains(n)) f.lower[c] = stat_value(s["minValues"][n], plan.schema[c].type, false);
                if (s.contains("maxValues") && s["maxValues"].contains(n)) f.upper[c] = stat_value(s["maxValues"][n], plan.schema[c].type, true);
            }
        }
        for (size_t c = 0; c < plan.schema.size(); ++c) {   // a partition column has one value per file
            auto it = f.partition_values.find(plan.schema[c].name);
            if (it == f.partition_values.end()) continue;
            LType t = plan.schema[c].type;
            if (t == LType::String) f.lower[c] = f.upper[c] = it->second;
            else if (t == LType::Long || t == LType::Int) f.lower[c] = f.upper[c] = int64_t(std::stoll(it->second));
        }
        ++plan.files_total;
        plan.records_total += f.records;
        if (!opt.prune || may_match(f, preds)) plan.files.push_back(std::move(f));
    }
    plan.plan_ms = mono_ms() - t0;
    return plan;
}

}  // namespace lake
