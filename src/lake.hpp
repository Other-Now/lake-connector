// Table model shared by the Iceberg and Delta readers.
//
// Loading a table produces a ScanPlan: the schema plus the list of data files that make up one snapshot
// (Iceberg) or version (Delta), each with the per-column min/max the table format stores for it.
// Pruning drops files whose min/max prove that no row can satisfy the predicates; scan_rows() then
// reads the survivors with Arrow's Parquet reader and filters rows exactly.
#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "json.hpp"
#include "util.hpp"

namespace lake {

using json = nlohmann::json;

enum class LType { Bool, Int, Long, Float, Double, String, Date, Timestamp, Other };
const char* type_name(LType t);

struct LField {
    int id = 0;               // Iceberg field id; Delta: position + 1
    std::string name;
    LType type = LType::Other;
    bool required = false;
};
using LSchema = std::vector<LField>;

// Values: date = days since epoch, timestamp = microseconds since epoch, int/long = int64.
using LValue = std::variant<std::monostate, bool, int64_t, double, std::string>;
using LRow = std::vector<LValue>;
std::string to_text(const LValue& v);
int compare(const LValue& a, const LValue& b);   // both non-null, same family; <0, 0, >0

enum class Op { Eq, Ne, Lt, Le, Gt, Ge };
struct Pred {
    int col = -1;             // index into the table schema
    Op op = Op::Eq;
    LValue lit;
};
// "a = 5 and b >= 'x' and d < '2024-01-01'" -> bound predicates (literal converted to the column type)
std::vector<Pred> parse_preds(const std::string& text, const LSchema& schema);
bool eval(const Pred& p, const LValue& v);

struct DataFile {
    std::string path;                       // local filesystem path
    int64_t records = 0;
    int64_t size = 0;
    std::vector<LValue> lower, upper;       // per schema column; monostate = unknown
    std::map<std::string, std::string> partition_values;   // Delta only: columns not stored in the file
};

// Could any row in the file satisfy every predicate? (false = safe to skip)
bool may_match(const DataFile& f, const std::vector<Pred>& preds);

enum class Format { Iceberg, Delta };

struct ScanPlan {
    Format format = Format::Iceberg;
    LSchema schema;
    std::vector<DataFile> files;            // after pruning
    int64_t snapshot_id = -1;               // Iceberg snapshot id / Delta version
    size_t files_total = 0;                 // before pruning
    size_t manifests_read = 0;              // Iceberg manifests / Delta log files read
    double plan_ms = 0;                     // metadata + manifest (or log) reading and pruning
    int64_t records_total = 0;              // sum over files_total
};

struct IcebergOptions {
    std::optional<int64_t> snapshot_id;
    std::optional<int64_t> as_of_ms;        // latest snapshot committed at or before this time
    bool prune = true;
};
// location: a metadata.json file, a table directory (newest metadata file wins), or
// "rest:http://host:port/namespace.table" (asks a REST catalog for the current metadata file).
// The binder turns the predicates into bound Preds once the table's schema is known.
using PredBinder = std::function<std::vector<Pred>(const LSchema&)>;
ScanPlan iceberg_plan(const std::string& location, const PredBinder& bind, const IcebergOptions& opt);
inline ScanPlan iceberg_plan(const std::string& location, const std::string& where, const IcebergOptions& opt) {
    return iceberg_plan(location, [&](const LSchema& s) { return parse_preds(where, s); }, opt);
}

// Iceberg metadata access shared with the writer.
struct IcebergTable {
    std::string metadata_path;              // local path of the metadata.json that was read
    nlohmann::json meta;
    LSchema schema;                         // current schema
};
IcebergTable iceberg_load(const std::string& location);
LSchema iceberg_schema(const nlohmann::json& meta);
// Decodes an Iceberg single-value binary bound (lower_bounds / upper_bounds) for a column type.
LValue iceberg_decode_bound(LType t, const std::vector<uint8_t>& b);
std::vector<uint8_t> iceberg_encode_bound(LType t, const LValue& v);

struct DeltaOptions {
    bool use_checkpoint = true;
    bool project_checkpoint = true;         // decode only the checkpoint columns the replay needs
    std::optional<int64_t> version;
    bool prune = true;
};
ScanPlan delta_plan(const std::string& table_dir, const PredBinder& bind, const DeltaOptions& opt);
inline ScanPlan delta_plan(const std::string& table_dir, const std::string& where, const DeltaOptions& opt) {
    return delta_plan(table_dir, [&](const LSchema& s) { return parse_preds(where, s); }, opt);
}

// Reads every file of the plan, projecting `cols` (schema indices), keeping rows that pass `filter`.
struct ScanStats { int64_t rows_read = 0, rows_out = 0; double read_ms = 0; };
ScanStats scan_rows(const ScanPlan& plan, const std::vector<int>& cols, const std::vector<Pred>& filter,
                    const std::function<void(const LRow&)>& cb);

int64_t days_from_civil(int y, unsigned m, unsigned d);
std::string civil_from_days(int64_t z);

}  // namespace lake
