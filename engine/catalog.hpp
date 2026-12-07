// Catalog: tables, their indexes and their optimizer statistics (in memory).
#pragma once
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "btree.hpp"
#include "table_heap.hpp"
#include "tuple.hpp"

namespace nrdb {

// Filled in by ANALYZE. Without it the optimizer falls back to defaults.
struct ColumnStats {
    int64_t ndv = 0;             // number of distinct values
    int64_t min = 0, max = 0;    // INT columns only
    bool sorted = false;         // values never decrease in heap (insertion) order
};

// A table whose rows live outside the engine (lake-connector: Iceberg / Delta). The planner asks it
// for a scan operator instead of reading the heap; one-table predicates are handed over for pushdown.
struct Operator;
struct Expr;
struct ExternalSource {
    virtual ~ExternalSource() = default;
    virtual std::unique_ptr<Operator> make_scan(int offset, int width, const std::vector<std::shared_ptr<Expr>>& preds) = 0;
    virtual std::string explain(int offset, const std::vector<std::shared_ptr<Expr>>& preds) = 0;
    virtual size_t row_count() = 0;
};

struct IndexInfo {
    std::string name;
    int col;
    std::unique_ptr<BPlusTree> tree;
};

struct TableInfo {
    std::string name;
    Schema schema;
    std::unique_ptr<TableHeap> heap;
    size_t rows = 0;
    bool analyzed = false;
    std::vector<ColumnStats> stats;
    std::vector<std::unique_ptr<IndexInfo>> indexes;
    std::shared_ptr<ExternalSource> ext;    // set for CREATE EXTERNAL TABLE; heap is then null

    int col_index(const std::string& c) const {
        for (size_t i = 0; i < schema.size(); ++i)
            if (schema[i].name == c) return int(i);
        return -1;
    }
    IndexInfo* index_on(int col) const {
        for (auto& ix : indexes)
            if (ix->col == col) return ix.get();
        return nullptr;
    }
};

struct Catalog {
    std::map<std::string, std::unique_ptr<TableInfo>> tables;

    TableInfo* find(const std::string& name) const {
        auto it = tables.find(name);
        return it == tables.end() ? nullptr : it->second.get();
    }
    TableInfo& get(const std::string& name) const {
        TableInfo* t = find(name);
        if (!t) throw DbError("no such table: " + name);
        return *t;
    }
    bool index_exists(const std::string& name) const {
        for (auto& [_, t] : tables)
            for (auto& ix : t->indexes)
                if (ix->name == name) return true;
        return false;
    }
};

}  // namespace nrdb
