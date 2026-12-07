// Binder + cost-based optimizer + plan -> operator tree.
//
// Optimizer, in order:
//  1. Split WHERE/ON into conjuncts. One-table conjuncts are pushed down to that
//     table's scan; multi-table conjuncts become join predicates.
//  2. Access path per table: sequential scan, or a B+ tree range scan if an
//     index matches `col op constant` and it is estimated cheaper.
//  3. Join order by dynamic programming over table subsets (Selinger style,
//     left-deep): best[S] = min over t in S of join(best[S - t], scan(t)).
//     Cross products are only used for a subset that has no connected split.
//  4. Join method per join: nested loop, hash (either side as build), or sort-
//     merge (skipping the sort for an input already sorted on its key).
// Estimates come from ANALYZE stats (row count, distinct values, min/max,
// "sorted in heap order"), with defaults when a table was never analyzed.
#pragma once
#include <memory>
#include <string>
#include <vector>

#include "catalog.hpp"
#include "exec.hpp"
#include "sql.hpp"

namespace nrdb {

struct Settings {
    std::string join_method = "auto";   // auto | nlj | hash | smj
    bool fixed_order = false;           // join in FROM order instead of searching
    bool index_scan = true;
};

// Per-row costs in nanoseconds, measured on the dev machine (i5-9300H, WSL2) by
// `join_regimes`' calibration step; see README. Only their ratios matter.
// The first version used hand-picked guesses (kept in bench/join_regimes.cpp as
// `initial_guesses()` for comparison).
struct CostModel {
    double scan = 69;         // read + decode one row in a sequential scan
    double pred = 22;         // evaluate one predicate
    double index_row = 870;   // fetch one row through the index (random heap access)
    double mat = 220;         // copy a row into a buffer (materialise)
    double nl_pair = 12;      // one inner-row attempt in a nested loop join
    double build = 150;       // insert one row into the hash table
    double probe = 19;        // probe with one row, build side fits in cache
    double probe_big = 530;   // probe with one row, build side does not
    double big_build = 50000; // rows at which the build side stops fitting
    double sort = 56;         // per row per log2(n) level of a sort
    double merge = 1.3;       // per input row of a merge
    double out = 77;          // produce one joined row
};

struct BoundQuery {
    std::vector<TableInfo*> tables;
    std::vector<std::string> aliases;
    std::vector<int> offset;            // first slot of each table in the wide row
    int width = 0;
    std::vector<ExprPtr> conjuncts;
    std::vector<uint32_t> conj_mask;    // which tables each conjunct touches
    bool count = false;
    std::vector<int> out_slots;
    std::vector<std::string> out_names;
    std::vector<std::pair<int, bool>> order;   // (slot, desc)
    int64_t limit = -1;
};

struct Plan;
using PlanPtr = std::shared_ptr<Plan>;
struct Plan {
    enum Kind { SeqScan, IndexScan, NLJoin, HashJoin, MergeJoin } kind;
    int table = -1;                     // scans
    IndexInfo* index = nullptr;
    int64_t lo = 0, hi = 0;
    std::vector<ExprPtr> preds;         // scan filter / NLJ condition / join residual
    ExprPtr key_pred;                   // hash & merge: the equi-join predicate used as key
    int lkey = -1, rkey = -1;
    bool build_left = false;            // hash: build on the left input
    bool swap = false;                  // merge: buffer equal-key runs of the left input
    bool sort_l = false, sort_r = false;
    PlanPtr left, right;
    uint32_t mask = 0;
    double rows = 0, cost = 0;
    std::vector<int> sorted;            // slots the output is sorted on (ascending)
};

BoundQuery bind(const SelectStmt& s, const Catalog& cat);
PlanPtr optimize(const BoundQuery& q, const Settings& st, const CostModel& cm = CostModel{});
OpPtr build_operators(const PlanPtr& p, const BoundQuery& q);
std::vector<std::string> explain(const PlanPtr& p, const BoundQuery& q);
const char* join_name(const Plan& p);

}  // namespace nrdb
