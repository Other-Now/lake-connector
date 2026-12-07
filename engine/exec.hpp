// Volcano-style executor: every operator has open() and next(row).
//
// Rows flowing between operators are "wide": one slot for every column of every
// table in the FROM list, at a fixed offset per table. A scan fills its own
// table's slice; a join copies the other side's slices into the row. This keeps
// expression binding trivial (a column is always at the same slot), at the cost
// of carrying unused slots around.
#pragma once
#include <memory>
#include <utility>
#include <vector>

#include "catalog.hpp"
#include "sql.hpp"

namespace nrdb {

struct Operator {
    virtual ~Operator() = default;
    virtual void open() = 0;
    virtual bool next(Row& out) = 0;
};
using OpPtr = std::unique_ptr<Operator>;
using Slices = std::vector<std::pair<int, int>>;   // (offset, length) column ranges

bool eval(const Expr& e, const Row& r);
bool eval_all(const std::vector<ExprPtr>& preds, const Row& r);

OpPtr make_seq_scan(TableInfo& t, int offset, int width, std::vector<ExprPtr> preds);
OpPtr make_index_scan(TableInfo& t, IndexInfo& ix, int64_t lo, int64_t hi, int offset, int width,
                      std::vector<ExprPtr> preds);
// Inner side is materialised once; for every outer row, every inner row is tried.
OpPtr make_nl_join(OpPtr outer, OpPtr inner, std::vector<ExprPtr> preds, Slices inner_slices);
// Builds a hash table on `build`, streams `probe`. Output follows probe order.
OpPtr make_hash_join(OpPtr build, OpPtr probe, int build_key, int probe_key,
                     std::vector<ExprPtr> residual, Slices build_slices);
// Sorts each input that is not already sorted on its key, then merges.
OpPtr make_merge_join(OpPtr left, OpPtr right, int lkey, int rkey, bool sort_left, bool sort_right,
                      std::vector<ExprPtr> residual, Slices right_slices);
OpPtr make_sort(OpPtr child, std::vector<std::pair<int, bool>> keys);   // (slot, desc)
OpPtr make_limit(OpPtr child, int64_t n);
OpPtr make_project(OpPtr child, std::vector<int> slots);
OpPtr make_count(OpPtr child);
// Streams copies of an in-memory row vector (benchmarks / calibration).
OpPtr make_rows(const std::vector<Row>* rows);

}  // namespace nrdb
