#include "planner.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdio>
#include <functional>
#include <limits>

namespace nrdb {

// ---------------------------------------------------------------- binding

namespace {

int resolve(const ColRef& c, const BoundQuery& q, Type* type) {
    int found = -1;
    for (size_t t = 0; t < q.tables.size(); ++t) {
        if (!c.table.empty() && c.table != q.aliases[t]) continue;
        int ci = q.tables[t]->col_index(c.col);
        if (ci < 0) continue;
        if (found >= 0) throw DbError("ambiguous column: " + c.col);
        found = q.offset[t] + ci;
        *type = q.tables[t]->schema[ci].type;
    }
    if (found < 0) throw DbError("no such column: " + (c.table.empty() ? "" : c.table + ".") + c.col);
    return found;
}

Type operand_type(Expr& e, const BoundQuery& q) {
    if (e.kind == Expr::Lit) return std::holds_alternative<int64_t>(e.lit) ? Type::Int : Type::Text;
    Type t;
    e.slot = resolve(e.col, q, &t);
    return t;
}

void bind_expr(Expr& e, const BoundQuery& q) {
    switch (e.kind) {
        case Expr::And:
        case Expr::Or: bind_expr(*e.l, q); bind_expr(*e.r, q); break;
        case Expr::Not: bind_expr(*e.l, q); break;
        case Expr::Cmp:
            if (operand_type(*e.l, q) != operand_type(*e.r, q)) throw DbError("type mismatch in comparison");
            break;
        default: throw DbError("expected a condition");
    }
}

int table_of(int slot, const BoundQuery& q) {
    for (size_t t = q.offset.size(); t-- > 0;)
        if (slot >= q.offset[t]) return int(t);
    return 0;
}

uint32_t expr_mask(const Expr& e, const BoundQuery& q) {
    if (e.kind == Expr::Col) return 1u << table_of(e.slot, q);
    if (e.kind == Expr::Lit) return 0;
    return (e.l ? expr_mask(*e.l, q) : 0) | (e.r ? expr_mask(*e.r, q) : 0);
}

void flatten_and(const ExprPtr& e, std::vector<ExprPtr>& out) {
    if (!e) return;
    if (e->kind == Expr::And) { flatten_and(e->l, out); flatten_and(e->r, out); }
    else out.push_back(e);
}

}  // namespace

BoundQuery bind(const SelectStmt& s, const Catalog& cat) {
    BoundQuery q;
    if (s.from.size() > 12) throw DbError("too many tables in FROM (max 12)");
    for (auto& tr : s.from) {
        for (auto& a : q.aliases)
            if (a == tr.alias) throw DbError("duplicate table alias: " + tr.alias);
        TableInfo& t = cat.get(tr.name);
        q.tables.push_back(&t);
        q.aliases.push_back(tr.alias);
        q.offset.push_back(q.width);
        q.width += int(t.schema.size());
    }
    if (s.where) bind_expr(*s.where, q);
    flatten_and(s.where, q.conjuncts);
    for (auto& c : q.conjuncts) q.conj_mask.push_back(expr_mask(*c, q));

    q.count = s.count;
    if (s.star) {
        for (size_t t = 0; t < q.tables.size(); ++t)
            for (size_t c = 0; c < q.tables[t]->schema.size(); ++c) {
                q.out_slots.push_back(q.offset[t] + int(c));
                q.out_names.push_back(q.tables[t]->schema[c].name);
            }
    } else if (s.count) {
        q.out_names.push_back("count");
    } else {
        for (auto& c : s.cols) {
            Type ty;
            q.out_slots.push_back(resolve(c, q, &ty));
            q.out_names.push_back(c.col);
        }
    }
    for (auto& o : s.order) {
        Type ty;
        q.order.push_back({resolve(o.col, q, &ty), o.desc});
    }
    q.limit = s.limit;
    return q;
}

// ---------------------------------------------------------------- estimation

namespace {

struct Estimator {
    const BoundQuery& q;

    const ColumnStats* stats(int slot) const {
        int t = table_of(slot, q);
        TableInfo* ti = q.tables[t];
        if (!ti->analyzed) return nullptr;
        return &ti->stats[slot - q.offset[t]];
    }
    double rows(int t) const { return std::max<double>(1.0, double(q.tables[t]->rows)); }
    double ndv(int slot) const {
        if (auto* s = stats(slot)) return std::max<double>(1.0, double(s->ndv));
        return std::min(rows(table_of(slot, q)), 200.0);     // like PostgreSQL's default
    }

    // Fraction of rows with value `op v`, assuming uniform values in [min, max].
    double range_sel(int slot, CmpOp op, int64_t v) const {
        const ColumnStats* s = stats(slot);
        if (!s) return 1.0 / 3;
        double lo = double(s->min), hi = double(s->max), span = hi - lo + 1;
        double x = double(v), f;
        switch (op) {
            case CmpOp::Lt: f = (x - lo) / span; break;
            case CmpOp::Le: f = (x - lo + 1) / span; break;
            case CmpOp::Gt: f = (hi - x) / span; break;
            case CmpOp::Ge: f = (hi - x + 1) / span; break;
            default: f = 1.0 / 3;
        }
        return std::clamp(f, 0.0, 1.0);
    }

    double sel(const Expr& e) const {
        switch (e.kind) {
            case Expr::And: return sel(*e.l) * sel(*e.r);
            case Expr::Or: { double a = sel(*e.l), b = sel(*e.r); return a + b - a * b; }
            case Expr::Not: return 1.0 - sel(*e.l);
            case Expr::Cmp: break;
            default: return 1.0;
        }
        const Expr *a = e.l.get(), *b = e.r.get();
        CmpOp op = e.op;
        if (a->kind == Expr::Lit && b->kind == Expr::Lit) return eval(e, Row{}) ? 1.0 : 0.0;
        if (a->kind == Expr::Lit) {          // normalise to  col op lit
            std::swap(a, b);
            op = op == CmpOp::Lt ? CmpOp::Gt : op == CmpOp::Gt ? CmpOp::Lt
               : op == CmpOp::Le ? CmpOp::Ge : op == CmpOp::Ge ? CmpOp::Le : op;
        }
        if (b->kind == Expr::Lit) {
            if (op == CmpOp::Eq) return 1.0 / ndv(a->slot);
            if (op == CmpOp::Ne) return 1.0 - 1.0 / ndv(a->slot);
            if (auto* i = std::get_if<int64_t>(&b->lit)) return range_sel(a->slot, op, *i);
            return 1.0 / 3;
        }
        if (op == CmpOp::Eq) return 1.0 / std::max(ndv(a->slot), ndv(b->slot));
        if (op == CmpOp::Ne) return 1.0 - 1.0 / std::max(ndv(a->slot), ndv(b->slot));
        return 1.0 / 3;
    }
};

bool has(const std::vector<int>& v, int x) { return std::find(v.begin(), v.end(), x) != v.end(); }

// col op INT-literal on this exact slot -> narrows [lo, hi]. Returns false if not usable.
bool index_bound(const Expr& e, int slot, int64_t& lo, int64_t& hi) {
    if (e.kind != Expr::Cmp) return false;
    const Expr *a = e.l.get(), *b = e.r.get();
    CmpOp op = e.op;
    if (a->kind == Expr::Lit) {
        std::swap(a, b);
        op = op == CmpOp::Lt ? CmpOp::Gt : op == CmpOp::Gt ? CmpOp::Lt
           : op == CmpOp::Le ? CmpOp::Ge : op == CmpOp::Ge ? CmpOp::Le : op;
    }
    if (a->kind != Expr::Col || a->slot != slot || b->kind != Expr::Lit) return false;
    auto* v = std::get_if<int64_t>(&b->lit);
    if (!v) return false;
    switch (op) {
        case CmpOp::Eq: lo = std::max(lo, *v); hi = std::min(hi, *v); return true;
        case CmpOp::Lt: if (*v == INT64_MIN) { hi = INT64_MIN; lo = INT64_MAX; } else hi = std::min(hi, *v - 1); return true;
        case CmpOp::Le: hi = std::min(hi, *v); return true;
        case CmpOp::Gt: if (*v == INT64_MAX) { lo = INT64_MAX; hi = INT64_MIN; } else lo = std::max(lo, *v + 1); return true;
        case CmpOp::Ge: lo = std::max(lo, *v); return true;
        default: return false;
    }
}

}  // namespace

// ---------------------------------------------------------------- optimizer

PlanPtr optimize(const BoundQuery& q, const Settings& st, const CostModel& cm) {
    Estimator est{q};
    const int n = int(q.tables.size());

    // 1. access paths
    std::vector<PlanPtr> base(n);
    for (int t = 0; t < n; ++t) {
        std::vector<ExprPtr> local;
        double sel = 1.0;
        for (size_t i = 0; i < q.conjuncts.size(); ++i) {
            uint32_t m = q.conj_mask[i];
            if (m == (1u << t) || (m == 0 && t == 0)) {
                local.push_back(q.conjuncts[i]);
                sel *= est.sel(*q.conjuncts[i]);
            }
        }
        TableInfo* ti = q.tables[t];
        double N = est.rows(t);
        auto seq = std::make_shared<Plan>();
        seq->kind = Plan::SeqScan;
        seq->table = t;
        seq->preds = local;
        seq->mask = 1u << t;
        seq->rows = std::max(1.0, N * sel);
        seq->cost = N * (cm.scan + cm.pred * double(local.size()));
        if (ti->analyzed)
            for (size_t c = 0; c < ti->schema.size(); ++c)
                if (ti->stats[c].sorted) seq->sorted.push_back(q.offset[t] + int(c));
        PlanPtr best = seq;

        if (st.index_scan) {
            for (auto& ix : ti->indexes) {
                int slot = q.offset[t] + ix->col;
                int64_t lo = INT64_MIN, hi = INT64_MAX;
                double isel = 1.0;
                std::vector<ExprPtr> rest;      // predicates the index range does not cover
                for (auto& p : local) {
                    if (index_bound(*p, slot, lo, hi)) isel *= est.sel(*p);
                    else rest.push_back(p);
                }
                if (rest.size() == local.size()) continue;
                auto ip = std::make_shared<Plan>();
                ip->kind = Plan::IndexScan;
                ip->table = t;
                ip->index = ix.get();
                ip->lo = lo;
                ip->hi = hi;
                ip->preds = rest;
                ip->mask = 1u << t;
                ip->rows = seq->rows;
                double fetched = std::max(1.0, N * isel);
                ip->cost = std::log2(N + 1) * cm.index_row + fetched * (cm.index_row + cm.pred * double(rest.size()));
                ip->sorted = {slot};
                if (ip->cost < best->cost) best = ip;
            }
        }
        base[t] = best;
    }
    if (n == 1) return base[0];

    // 2. join planning
    auto join_preds = [&](uint32_t lm, uint32_t rm) {
        std::vector<size_t> out;
        for (size_t i = 0; i < q.conjuncts.size(); ++i) {
            uint32_t m = q.conj_mask[i];
            if (std::popcount(m) < 2) continue;
            if ((m & ~(lm | rm)) == 0 && (m & ~lm) != 0 && (m & ~rm) != 0) out.push_back(i);
        }
        return out;
    };
    auto slot_in = [&](int slot, uint32_t m) { return (m >> table_of(slot, q)) & 1u; };

    auto join = [&](const PlanPtr& L, const PlanPtr& R, const std::vector<size_t>& preds) -> PlanPtr {
        double sel = 1.0;
        for (size_t i : preds) sel *= est.sel(*q.conjuncts[i]);
        double out_rows = std::max(1.0, L->rows * R->rows * sel);
        double inputs = L->cost + R->cost;

        // find an equi-join key  L.x = R.y
        int key = -1, lk = -1, rk = -1;
        for (size_t j = 0; j < preds.size() && key < 0; ++j) {
            const Expr& e = *q.conjuncts[preds[j]];
            if (e.kind != Expr::Cmp || e.op != CmpOp::Eq || e.l->kind != Expr::Col || e.r->kind != Expr::Col) continue;
            int a = e.l->slot, b = e.r->slot;
            if (slot_in(a, L->mask) && slot_in(b, R->mask)) { key = int(j); lk = a; rk = b; }
            else if (slot_in(b, L->mask) && slot_in(a, R->mask)) { key = int(j); lk = b; rk = a; }
        }
        std::vector<ExprPtr> all, residual;
        for (size_t j = 0; j < preds.size(); ++j) {
            all.push_back(q.conjuncts[preds[j]]);
            if (int(j) != key) residual.push_back(q.conjuncts[preds[j]]);
        }

        std::vector<PlanPtr> cands;
        auto mk = [&](Plan::Kind k) {
            auto p = std::make_shared<Plan>();
            p->kind = k;
            p->left = L;
            p->right = R;
            p->mask = L->mask | R->mask;
            p->rows = out_rows;
            return p;
        };
        const std::string& m = st.join_method;
        bool want_nl = m == "auto" || m == "nlj" || key < 0;
        bool want_hash = key >= 0 && (m == "auto" || m == "hash");
        bool want_merge = key >= 0 && (m == "auto" || m == "smj");
        if (want_nl) {
            auto p = mk(Plan::NLJoin);
            p->preds = all;
            p->cost = inputs + R->rows * cm.mat + L->rows * R->rows * cm.nl_pair + out_rows * cm.out;
            p->sorted = L->sorted;
            cands.push_back(p);
        }
        if (want_hash) {
            for (bool build_left : {false, true}) {
                const PlanPtr& B = build_left ? L : R;
                const PlanPtr& P = build_left ? R : L;
                auto p = mk(Plan::HashJoin);
                p->preds = residual;
                p->key_pred = q.conjuncts[preds[key]];
                p->lkey = lk;
                p->rkey = rk;
                p->build_left = build_left;
                double probe = B->rows > cm.big_build ? cm.probe_big : cm.probe;
                p->cost = inputs + B->rows * (cm.mat + cm.build) + P->rows * probe + out_rows * cm.out;
                p->sorted = P->sorted;
                cands.push_back(p);
            }
        }
        if (want_merge) {
            // The merge operator copies each run of equal keys from its second
            // input into a buffer, so try both orientations: buffering the side
            // with fewer matching rows is cheaper.
            for (bool swap : {false, true}) {
                auto p = mk(Plan::MergeJoin);
                p->preds = residual;
                p->key_pred = q.conjuncts[preds[key]];
                p->lkey = lk;
                p->rkey = rk;
                p->swap = swap;
                p->sort_l = !has(L->sorted, lk);
                p->sort_r = !has(R->sorted, rk);
                auto sort_cost = [&](double r) { return r * cm.mat + r * std::log2(std::max(2.0, r)) * cm.sort; };
                double buffered = std::min(swap ? L->rows : R->rows, out_rows);
                p->cost = inputs + (p->sort_l ? sort_cost(L->rows) : 0) + (p->sort_r ? sort_cost(R->rows) : 0) +
                          (L->rows + R->rows) * cm.merge + buffered * cm.mat + out_rows * cm.out;
                p->sorted = {lk, rk};
                cands.push_back(p);
            }
        }
        return *std::min_element(cands.begin(), cands.end(),
                                 [](const PlanPtr& a, const PlanPtr& b) { return a->cost < b->cost; });
    };

    if (st.fixed_order) {                    // left-deep in FROM order
        PlanPtr cur = base[0];
        for (int t = 1; t < n; ++t) cur = join(cur, base[t], join_preds(cur->mask, 1u << t));
        return cur;
    }

    std::vector<PlanPtr> best(size_t(1) << n);
    for (int t = 0; t < n; ++t) best[size_t(1) << t] = base[t];
    for (int size = 2; size <= n; ++size) {
        for (uint32_t mask = 1; mask < (1u << n); ++mask) {
            if (std::popcount(mask) != size) continue;
            for (int pass = 0; pass < 2 && !best[mask]; ++pass) {   // pass 1 allows cross products
                for (int t = 0; t < n; ++t) {
                    if (!((mask >> t) & 1u)) continue;
                    uint32_t rest = mask & ~(1u << t);
                    if (!best[rest]) continue;
                    auto preds = join_preds(rest, 1u << t);
                    if (pass == 0 && preds.empty()) continue;
                    PlanPtr p = join(best[rest], base[t], preds);
                    if (!best[mask] || p->cost < best[mask]->cost) best[mask] = p;
                }
            }
        }
    }
    return best[(1u << n) - 1];
}

// ---------------------------------------------------------------- operators

namespace {

Slices slices_of(uint32_t mask, const BoundQuery& q) {
    Slices s;
    for (size_t t = 0; t < q.tables.size(); ++t)
        if ((mask >> t) & 1u) s.push_back({q.offset[t], int(q.tables[t]->schema.size())});
    return s;
}

OpPtr build_plan(const PlanPtr& p, const BoundQuery& q) {
    switch (p->kind) {
        case Plan::SeqScan:
            if (q.tables[p->table]->ext) return q.tables[p->table]->ext->make_scan(q.offset[p->table], q.width, p->preds);
            return make_seq_scan(*q.tables[p->table], q.offset[p->table], q.width, p->preds);
        case Plan::IndexScan:
            return make_index_scan(*q.tables[p->table], *p->index, p->lo, p->hi, q.offset[p->table], q.width, p->preds);
        case Plan::NLJoin:
            return make_nl_join(build_plan(p->left, q), build_plan(p->right, q), p->preds, slices_of(p->right->mask, q));
        case Plan::HashJoin:
            if (p->build_left)
                return make_hash_join(build_plan(p->left, q), build_plan(p->right, q), p->lkey, p->rkey, p->preds,
                                      slices_of(p->left->mask, q));
            return make_hash_join(build_plan(p->right, q), build_plan(p->left, q), p->rkey, p->lkey, p->preds,
                                  slices_of(p->right->mask, q));
        case Plan::MergeJoin:
            if (p->swap)
                return make_merge_join(build_plan(p->right, q), build_plan(p->left, q), p->rkey, p->lkey, p->sort_r,
                                       p->sort_l, p->preds, slices_of(p->left->mask, q));
            return make_merge_join(build_plan(p->left, q), build_plan(p->right, q), p->lkey, p->rkey, p->sort_l,
                                   p->sort_r, p->preds, slices_of(p->right->mask, q));
    }
    throw DbError("bad plan");
}

}  // namespace

OpPtr build_operators(const PlanPtr& p, const BoundQuery& q) {
    OpPtr op = build_plan(p, q);
    if (!q.order.empty() && !q.count) op = make_sort(std::move(op), q.order);
    if (q.count) {
        op = make_count(std::move(op));
        if (q.limit >= 0) op = make_limit(std::move(op), q.limit);
        return op;
    }
    if (q.limit >= 0) op = make_limit(std::move(op), q.limit);
    return make_project(std::move(op), q.out_slots);
}

// ---------------------------------------------------------------- EXPLAIN

const char* join_name(const Plan& p) {
    switch (p.kind) {
        case Plan::NLJoin: return "NestedLoopJoin";
        case Plan::HashJoin: return "HashJoin";
        case Plan::MergeJoin: return "MergeJoin";
        case Plan::SeqScan: return "SeqScan";
        case Plan::IndexScan: return "IndexScan";
    }
    return "?";
}

namespace {

std::string slot_name(int slot, const BoundQuery& q) {
    int t = table_of(slot, q);
    return q.aliases[t] + "." + q.tables[t]->schema[slot - q.offset[t]].name;
}

std::string expr_str(const Expr& e, const BoundQuery& q) {
    static const char* ops[] = {"=", "<>", "<", "<=", ">", ">="};
    switch (e.kind) {
        case Expr::Lit:
            if (auto* i = std::get_if<int64_t>(&e.lit)) return std::to_string(*i);
            return "'" + std::get<std::string>(e.lit) + "'";
        case Expr::Col: return slot_name(e.slot, q);
        case Expr::Cmp: return expr_str(*e.l, q) + " " + ops[int(e.op)] + " " + expr_str(*e.r, q);
        case Expr::And: return "(" + expr_str(*e.l, q) + " AND " + expr_str(*e.r, q) + ")";
        case Expr::Or: return "(" + expr_str(*e.l, q) + " OR " + expr_str(*e.r, q) + ")";
        case Expr::Not: return "NOT " + expr_str(*e.l, q);
    }
    return "?";
}

std::string preds_str(const std::vector<ExprPtr>& ps, const BoundQuery& q) {
    std::string s;
    for (auto& p : ps) s += (s.empty() ? "" : " AND ") + expr_str(*p, q);
    return s;
}

void explain_rec(const PlanPtr& p, const BoundQuery& q, int depth, std::vector<std::string>& out) {
    char est[96];
    std::snprintf(est, sizeof est, "  (rows=%.0f cost=%.0f)", p->rows, p->cost);
    std::string line(size_t(depth) * 2, ' ');
    line += join_name(*p);
    switch (p->kind) {
        case Plan::SeqScan:
            if (q.tables[p->table]->ext) {
                line = std::string(size_t(depth) * 2, ' ') + "LakeScan " + q.aliases[p->table] + " " +
                       q.tables[p->table]->ext->explain(q.offset[p->table], p->preds);
            } else {
                line += " " + q.aliases[p->table];
            }
            break;
        case Plan::IndexScan:
            line += " " + q.aliases[p->table] + " using " + p->index->name + " [" +
                    (p->lo == INT64_MIN ? "-inf" : std::to_string(p->lo)) + ", " +
                    (p->hi == INT64_MAX ? "+inf" : std::to_string(p->hi)) + "]";
            break;
        case Plan::HashJoin:
            line += std::string(p->build_left ? " build=left" : " build=right") + " on " + expr_str(*p->key_pred, q);
            break;
        case Plan::MergeJoin:
            line += " on " + expr_str(*p->key_pred, q);
            if (p->sort_l || p->sort_r)
                line += std::string(" sort=") + (p->sort_l ? "left" : "") + (p->sort_l && p->sort_r ? "+" : "") +
                        (p->sort_r ? "right" : "");
            else
                line += " (inputs already sorted)";
            line += p->swap ? " buffer=left" : " buffer=right";
            break;
        case Plan::NLJoin: break;
    }
    if (!p->preds.empty())
        line += std::string(p->kind == Plan::SeqScan || p->kind == Plan::IndexScan ? " filter: " : " cond: ") +
                preds_str(p->preds, q);
    out.push_back(line + est);
    if (p->left) explain_rec(p->left, q, depth + 1, out);
    if (p->right) explain_rec(p->right, q, depth + 1, out);
}

}  // namespace

std::vector<std::string> explain(const PlanPtr& p, const BoundQuery& q) {
    std::vector<std::string> out;
    explain_rec(p, q, 0, out);
    return out;
}

}  // namespace nrdb
