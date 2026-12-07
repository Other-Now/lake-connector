#include "database.hpp"
#include "lake_source.hpp"

#include <unistd.h>

#include <atomic>
#include <unordered_set>

namespace nrdb {

namespace {
std::string temp_path() {
    static std::atomic<int> n{0};
    const char* dir = std::getenv("TMPDIR");
    return std::string(dir ? dir : "/tmp") + "/nrdb-" + std::to_string(::getpid()) + "-" +
           std::to_string(n.fetch_add(1)) + ".db";
}
}  // namespace

Database::Database(DbOptions opt) {
    bool temp = opt.path.empty();
    disk_ = std::make_unique<DiskManager>(temp ? temp_path() : opt.path, temp);
    pool_ = std::make_unique<BufferPool>(opt.pool_frames, *disk_, make_replacer(opt.replacer, opt.pool_frames));
}

Database::~Database() {
    catalog_.tables.clear();   // trees and heaps reference the pool
}

std::vector<Result> Database::execute(const std::string& sql) {
    std::vector<Stmt> stmts = parse_sql(sql);
    std::vector<Result> out;
    for (auto& s : stmts) out.push_back(run(s));
    return out;
}

Result Database::query(const std::string& sql) {
    auto r = execute(sql);
    if (r.empty()) throw DbError("no statement");
    return std::move(r.back());
}

void Database::insert_row(TableInfo& t, const Row& r) {
    if (t.ext) throw DbError("external table " + t.name + " is read-only (append through the lake writer)");
    if (r.size() != t.schema.size())
        throw DbError("table " + t.name + " has " + std::to_string(t.schema.size()) + " columns");
    for (size_t i = 0; i < r.size(); ++i)
        if ((t.schema[i].type == Type::Int) != std::holds_alternative<int64_t>(r[i]))
            throw DbError("type mismatch for column " + t.schema[i].name);
    Rid rid = t.heap->insert(encode_row(t.schema, r));
    for (auto& ix : t.indexes) ix->tree->insert({std::get<int64_t>(r[ix->col]), rid.pack()});
    ++t.rows;
}

void Database::bulk_insert(const std::string& table, const std::vector<Row>& rows) {
    TableInfo& t = catalog_.get(table);
    for (auto& r : rows) insert_row(t, r);
}

void Database::analyze(TableInfo& t) {
    if (t.ext) {   // external: refresh the row count from the table format's metadata; no column stats
        t.rows = t.ext->row_count();
        return;
    }
    size_t nc = t.schema.size();
    std::vector<std::unordered_set<uint64_t>> distinct(nc);   // by hash: exact enough here
    std::vector<ColumnStats> st(nc);
    std::vector<Value> prev(nc);
    bool first = true;
    for (auto& s : st) s.sorted = true;
    Row r(nc);
    t.heap->scan([&](Rid, std::string_view rec) {
        decode_row(t.schema, rec, r);
        for (size_t c = 0; c < nc; ++c) {
            distinct[c].insert(hash_value(r[c]));
            if (auto* v = std::get_if<int64_t>(&r[c])) {
                if (first || *v < st[c].min) st[c].min = *v;
                if (first || *v > st[c].max) st[c].max = *v;
            }
            if (!first && r[c] < prev[c]) st[c].sorted = false;
            prev[c] = r[c];
        }
        first = false;
        return true;
    });
    for (size_t c = 0; c < nc; ++c) st[c].ndv = int64_t(distinct[c].size());
    t.stats = std::move(st);
    t.analyzed = true;
}

PlanPtr Database::plan(const std::string& sql, std::vector<std::string>* lines) {
    auto stmts = parse_sql(sql);
    if (stmts.size() != 1 || !std::holds_alternative<SelectStmt>(stmts[0])) throw DbError("plan(): need one SELECT");
    BoundQuery q = bind(std::get<SelectStmt>(stmts[0]), catalog_);
    PlanPtr p = optimize(q, settings, cost_model);
    if (lines) *lines = explain(p, q);
    return p;
}

Result Database::run(Stmt& st) {
    Result res;
    if (auto* c = std::get_if<CreateTableStmt>(&st)) {
        if (catalog_.find(c->name)) throw DbError("table exists: " + c->name);
        std::unordered_set<std::string> names;
        for (auto& col : c->cols)
            if (!names.insert(col.name).second) throw DbError("duplicate column: " + col.name);
        auto t = std::make_unique<TableInfo>();
        t->name = c->name;
        t->schema = c->cols;
        t->heap = std::make_unique<TableHeap>(*pool_);
        catalog_.tables[c->name] = std::move(t);
        res.message = "CREATE TABLE";
    } else if (auto* c = std::get_if<CreateExternalStmt>(&st)) {
        if (catalog_.find(c->name)) throw DbError("table exists: " + c->name);
        auto t = std::make_unique<TableInfo>();
        t->name = c->name;
        std::string note;
        t->ext = make_lake_source(c->format, c->location, t->schema, note);
        t->rows = t->ext->row_count();
        catalog_.tables[c->name] = std::move(t);
        res.message = "CREATE EXTERNAL TABLE" + note;
    } else if (auto* c = std::get_if<CreateIndexStmt>(&st)) {
        TableInfo& t = catalog_.get(c->table);
        if (t.ext) throw DbError("cannot index an external table");
        if (catalog_.index_exists(c->name)) throw DbError("index exists: " + c->name);
        int col = t.col_index(c->col);
        if (col < 0) throw DbError("no such column: " + c->col);
        if (t.schema[col].type != Type::Int) throw DbError("only INT columns can be indexed");
        auto ix = std::make_unique<IndexInfo>();
        ix->name = c->name;
        ix->col = col;
        ix->tree = std::make_unique<BPlusTree>(*pool_);
        Row r(t.schema.size());
        t.heap->scan([&](Rid rid, std::string_view rec) {
            decode_row(t.schema, rec, r);
            ix->tree->insert({std::get<int64_t>(r[col]), rid.pack()});
            return true;
        });
        t.indexes.push_back(std::move(ix));
        res.message = "CREATE INDEX";
    } else if (auto* ins = std::get_if<InsertStmt>(&st)) {
        TableInfo& t = catalog_.get(ins->table);
        for (auto& r : ins->rows) insert_row(t, r);
        res.message = "INSERT " + std::to_string(ins->rows.size());
    } else if (auto* a = std::get_if<AnalyzeStmt>(&st)) {
        if (a->table.empty())
            for (auto& [_, t] : catalog_.tables) analyze(*t);
        else
            analyze(catalog_.get(a->table));
        res.message = "ANALYZE";
    } else if (auto* s = std::get_if<SetStmt>(&st)) {
        if (s->name == "join_method") {
            if (s->value != "auto" && s->value != "nlj" && s->value != "hash" && s->value != "smj")
                throw DbError("join_method must be auto, nlj, hash or smj");
            settings.join_method = s->value;
        } else if (s->name == "join_order") {
            if (s->value != "auto" && s->value != "fixed") throw DbError("join_order must be auto or fixed");
            settings.fixed_order = s->value == "fixed";
        } else if (s->name == "lake_prune") {
            if (s->value != "on" && s->value != "off") throw DbError("lake_prune must be on or off");
            set_lake_prune(s->value == "on");
        } else if (s->name == "index_scan") {
            if (s->value != "on" && s->value != "off") throw DbError("index_scan must be on or off");
            settings.index_scan = s->value == "on";
        } else {
            throw DbError("unknown setting: " + s->name);
        }
        res.message = "SET";
    } else if (auto* sel = std::get_if<SelectStmt>(&st)) {
        BoundQuery q = bind(*sel, catalog_);
        PlanPtr p = optimize(q, settings, cost_model);
        if (sel->explain) {
            res.columns = {"plan"};
            for (auto& line : explain(p, q)) res.rows.push_back({Value(line)});
            return res;
        }
        OpPtr op = build_operators(p, q);
        op->open();
        Row r;
        while (op->next(r)) {
            if (max_result_rows && res.rows.size() >= max_result_rows)
                throw DbError("result exceeds " + std::to_string(max_result_rows) + " rows");
            res.rows.push_back(r);
        }
        res.columns = q.out_names;
    }
    return res;
}

}  // namespace nrdb
