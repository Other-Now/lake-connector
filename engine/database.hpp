// Database: owns the storage stack and runs SQL statements.
#pragma once
#include <memory>
#include <string>
#include <vector>

#include "buffer_pool.hpp"
#include "catalog.hpp"
#include "disk.hpp"
#include "planner.hpp"

namespace nrdb {

struct DbOptions {
    size_t pool_frames = 16384;       // 128 MiB of 8 KiB frames
    std::string replacer = "clock";
    std::string path;                 // empty = a temp file, deleted on exit
};

struct Result {
    std::vector<std::string> columns;
    std::vector<Row> rows;
    std::string message;              // for statements that return no rows
};

class Database {
public:
    explicit Database(DbOptions opt = {});
    ~Database();

    std::vector<Result> execute(const std::string& sql);   // every statement in the text
    Result query(const std::string& sql);                  // last statement's result
    Result run(Stmt& st);                                  // one parsed statement

    // Fast path for benchmarks: insert rows without going through the parser.
    void bulk_insert(const std::string& table, const std::vector<Row>& rows);
    // Plan for a SELECT without running it.
    PlanPtr plan(const std::string& select_sql, std::vector<std::string>* explain_lines = nullptr);

    Settings settings;
    CostModel cost_model;
    size_t max_result_rows = 0;        // 0 = unlimited; otherwise a SELECT past it fails
    BufferPool& pool() { return *pool_; }
    Catalog& catalog() { return catalog_; }

private:
    void insert_row(TableInfo& t, const Row& r);
    void analyze(TableInfo& t);

    std::unique_ptr<DiskManager> disk_;
    std::unique_ptr<BufferPool> pool_;
    Catalog catalog_;
};

}  // namespace nrdb
