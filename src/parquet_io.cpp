// Parquet through Arrow C++ (the libraries bundled in the pyarrow wheel; see CMakeLists.txt).
#include "parquet_io.hpp"

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include <algorithm>
#include <unordered_map>

namespace lake {
namespace {

void check(const arrow::Status& s, const std::string& what) {
    if (!s.ok()) throw LakeError(what + ": " + s.ToString());
}
template <class T>
T unwrap(arrow::Result<T> r, const std::string& what) {
    if (!r.ok()) throw LakeError(what + ": " + r.status().ToString());
    return std::move(r).ValueUnsafe();
}

int64_t ts_to_micros(int64_t v, arrow::TimeUnit::type u) {
    switch (u) {
        case arrow::TimeUnit::SECOND: return v * 1000000;
        case arrow::TimeUnit::MILLI: return v * 1000;
        case arrow::TimeUnit::MICRO: return v;
        default: return v / 1000;
    }
}

// Appends one Arrow chunk's values to `out`.
void convert(const arrow::Array& a, std::vector<LValue>& out) {
    int64_t n = a.length();
    out.reserve(out.size() + size_t(n));
    auto nul = [&](int64_t i) { return a.IsNull(i); };
    switch (a.type_id()) {
        case arrow::Type::BOOL: {
            auto& x = static_cast<const arrow::BooleanArray&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{x.Value(i)});
            break;
        }
        case arrow::Type::INT8: case arrow::Type::INT16: case arrow::Type::INT32: case arrow::Type::DATE32: {
            for (int64_t i = 0; i < n; ++i) {
                if (nul(i)) { out.emplace_back(); continue; }
                int64_t v = a.type_id() == arrow::Type::INT8 ? static_cast<const arrow::Int8Array&>(a).Value(i)
                          : a.type_id() == arrow::Type::INT16 ? static_cast<const arrow::Int16Array&>(a).Value(i)
                          : a.type_id() == arrow::Type::INT32 ? static_cast<const arrow::Int32Array&>(a).Value(i)
                          : static_cast<const arrow::Date32Array&>(a).Value(i);
                out.push_back(v);
            }
            break;
        }
        case arrow::Type::INT64: {
            auto& x = static_cast<const arrow::Int64Array&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{int64_t(x.Value(i))});
            break;
        }
        case arrow::Type::TIMESTAMP: {
            auto& x = static_cast<const arrow::TimestampArray&>(a);
            auto unit = static_cast<const arrow::TimestampType&>(*a.type()).unit();
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{ts_to_micros(x.Value(i), unit)});
            break;
        }
        case arrow::Type::FLOAT: {
            auto& x = static_cast<const arrow::FloatArray&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{double(x.Value(i))});
            break;
        }
        case arrow::Type::DOUBLE: {
            auto& x = static_cast<const arrow::DoubleArray&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{x.Value(i)});
            break;
        }
        case arrow::Type::STRING: {
            auto& x = static_cast<const arrow::StringArray&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{std::string(x.GetView(i))});
            break;
        }
        case arrow::Type::LARGE_STRING: {
            auto& x = static_cast<const arrow::LargeStringArray&>(a);
            for (int64_t i = 0; i < n; ++i) out.push_back(nul(i) ? LValue{} : LValue{std::string(x.GetView(i))});
            break;
        }
        default: throw LakeError("unsupported Arrow type " + a.type()->ToString());
    }
}

// A partition value stored as text in the Delta log, converted to the column type.
LValue from_text(const std::string& s, LType t) {
    switch (t) {
        case LType::String: return s;
        case LType::Bool: return s == "true";
        case LType::Float: case LType::Double: return std::stod(s);
        case LType::Date:
            return days_from_civil(std::stoi(s.substr(0, 4)), unsigned(std::stoi(s.substr(5, 2))), unsigned(std::stoi(s.substr(8, 2))));
        default: return int64_t(std::stoll(s));
    }
}

}  // namespace

ScanStats scan_rows(const ScanPlan& plan, const std::vector<int>& cols, const std::vector<Pred>& filter,
                    const std::function<void(const LRow&)>& cb) {
    double t0 = mono_ms();
    ScanStats st;
    // columns to read = projection + predicate columns
    std::vector<int> need = cols;
    for (auto& p : filter)
        if (std::find(need.begin(), need.end(), p.col) == need.end()) need.push_back(p.col);
    LRow full(plan.schema.size()), out(cols.size());
    for (auto& f : plan.files) {
        auto file = unwrap(arrow::io::ReadableFile::Open(f.path), "open " + f.path);
        std::unique_ptr<parquet::arrow::FileReader> reader;
        check(parquet::arrow::OpenFile(file, arrow::default_memory_pool(), &reader), "parquet open " + f.path);
        std::shared_ptr<arrow::Schema> as;
        check(reader->GetSchema(&as), "schema");
        // map schema column -> Arrow column (by Iceberg field id when present, else by name)
        std::vector<int> indices;
        std::vector<int> arrow_of(plan.schema.size(), -1);
        for (int c : need) {
            const LField& lf = plan.schema[size_t(c)];
            int idx = -1;
            for (int i = 0; i < as->num_fields(); ++i) {
                auto md = as->field(i)->metadata();
                if (plan.format == Format::Iceberg && md && md->Contains("PARQUET:field_id")) {
                    if (std::stoi(md->Get("PARQUET:field_id").ValueOrDie()) == lf.id) idx = i;
                } else if (as->field(i)->name() == lf.name) {
                    idx = i;
                }
            }
            if (idx >= 0) {
                arrow_of[size_t(c)] = int(indices.size());
                indices.push_back(idx);
            }
        }
        std::shared_ptr<arrow::Table> table;
        // ReadTable takes leaf-column indices; map each top-level field to its (single) leaf.
        std::vector<int> leaves;
        for (int i : indices) {
            const auto& sf = reader->manifest().schema_fields[size_t(i)];
            if (sf.column_index < 0) throw LakeError("nested column not supported: " + sf.field->name());
            leaves.push_back(sf.column_index);
        }
        check(reader->ReadTable(leaves, &table), "read " + f.path);
        int64_t n = table->num_rows();
        std::vector<std::vector<LValue>> colvals(plan.schema.size());
        for (int c : need) {
            auto& v = colvals[size_t(c)];
            if (arrow_of[size_t(c)] >= 0) {
                for (auto& chunk : table->column(arrow_of[size_t(c)])->chunks()) convert(*chunk, v);
            } else {
                auto it = f.partition_values.find(plan.schema[size_t(c)].name);
                LValue k = it == f.partition_values.end() ? LValue{} : from_text(it->second, plan.schema[size_t(c)].type);
                v.assign(size_t(n), k);   // partition column, or a column added after this file was written
            }
        }
        for (int64_t r = 0; r < n; ++r) {
            for (int c : need) full[size_t(c)] = std::move(colvals[size_t(c)][size_t(r)]);
            bool keep = true;
            for (auto& p : filter)
                if (!eval(p, full[size_t(p.col)])) { keep = false; break; }
            ++st.rows_read;
            if (!keep) continue;
            for (size_t i = 0; i < cols.size(); ++i) out[i] = full[size_t(cols[i])];
            ++st.rows_out;
            cb(out);
        }
    }
    st.read_ms = mono_ms() - t0;
    return st;
}

int64_t write_parquet(const std::string& path, const LSchema& schema, const std::vector<LRow>& rows) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (size_t c = 0; c < schema.size(); ++c) {
        const LField& f = schema[c];
        std::shared_ptr<arrow::DataType> dt;
        std::shared_ptr<arrow::Array> arr;
        auto md = arrow::key_value_metadata({"PARQUET:field_id"}, {std::to_string(f.id)});
        auto fin = [&](auto& b) {
            check(b.Finish(&arr), "finish");
        };
        switch (f.type) {
            case LType::Long: case LType::Timestamp: case LType::Int: case LType::Date: {
                if (f.type == LType::Long) {
                    arrow::Int64Builder b;
                    for (auto& r : rows) std::holds_alternative<int64_t>(r[c]) ? (void)b.Append(std::get<int64_t>(r[c])) : (void)b.AppendNull();
                    fin(b); dt = arrow::int64();
                } else if (f.type == LType::Int) {
                    arrow::Int32Builder b;
                    for (auto& r : rows) std::holds_alternative<int64_t>(r[c]) ? (void)b.Append(int32_t(std::get<int64_t>(r[c]))) : (void)b.AppendNull();
                    fin(b); dt = arrow::int32();
                } else if (f.type == LType::Date) {
                    arrow::Date32Builder b;
                    for (auto& r : rows) std::holds_alternative<int64_t>(r[c]) ? (void)b.Append(int32_t(std::get<int64_t>(r[c]))) : (void)b.AppendNull();
                    fin(b); dt = arrow::date32();
                } else {
                    arrow::TimestampBuilder b(arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool());
                    for (auto& r : rows) std::holds_alternative<int64_t>(r[c]) ? (void)b.Append(std::get<int64_t>(r[c])) : (void)b.AppendNull();
                    fin(b); dt = arrow::timestamp(arrow::TimeUnit::MICRO);
                }
                break;
            }
            case LType::Double: {
                arrow::DoubleBuilder b;
                for (auto& r : rows) std::holds_alternative<double>(r[c]) ? (void)b.Append(std::get<double>(r[c])) : (void)b.AppendNull();
                fin(b); dt = arrow::float64();
                break;
            }
            case LType::String: {
                arrow::StringBuilder b;
                for (auto& r : rows) std::holds_alternative<std::string>(r[c]) ? (void)b.Append(std::get<std::string>(r[c])) : (void)b.AppendNull();
                fin(b); dt = arrow::utf8();
                break;
            }
            case LType::Bool: {
                arrow::BooleanBuilder b;
                for (auto& r : rows) std::holds_alternative<bool>(r[c]) ? (void)b.Append(std::get<bool>(r[c])) : (void)b.AppendNull();
                fin(b); dt = arrow::boolean();
                break;
            }
            default: throw LakeError("writer: unsupported column type for " + f.name);
        }
        fields.push_back(arrow::field(f.name, dt, !f.required, md));
        arrays.push_back(arr);
    }
    auto table = arrow::Table::Make(arrow::schema(fields), arrays, int64_t(rows.size()));
    std::string tmp = path + ".tmp";
    std::filesystem::create_directories(std::filesystem::path(path).parent_path());
    auto out = unwrap(arrow::io::FileOutputStream::Open(tmp), "create " + tmp);
    auto props = parquet::WriterProperties::Builder().compression(parquet::Compression::ZSTD)->build();
    check(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 1 << 20, props), "write parquet");
    check(out->Close(), "close");
    std::filesystem::rename(tmp, path);
    return int64_t(std::filesystem::file_size(path));
}

}  // namespace lake
