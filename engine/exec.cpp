#include "exec.hpp"

#include <algorithm>

namespace nrdb {

namespace {

const Value& operand(const Expr& e, const Row& r) { return e.kind == Expr::Lit ? e.lit : r[e.slot]; }

void copy_slices(Row& dst, const Row& src, const Slices& sl) {
    for (auto [off, len] : sl)
        for (int i = off; i < off + len; ++i) dst[i] = src[i];
}

class SeqScan : public Operator {
public:
    SeqScan(TableInfo& t, int off, int width, std::vector<ExprPtr> p)
        : t_(t), off_(off), width_(width), preds_(std::move(p)) {}
    void open() override {
        page_ = t_.heap->first_page();
        buf_.clear();
        pos_ = 0;
    }
    bool next(Row& out) override {
        for (;;) {
            while (pos_ < buf_.size()) {
                out.resize(width_);
                decode_row(t_.schema, buf_[pos_++], out, off_);
                if (eval_all(preds_, out)) return true;
            }
            if (page_ == kInvalidPage) return false;
            // Copy one page's records out, then let go of the page latch.
            buf_.clear();
            pos_ = 0;
            page_ = t_.heap->read_page(page_, buf_);
        }
    }

private:
    TableInfo& t_;
    int off_, width_;
    std::vector<ExprPtr> preds_;
    page_id_t page_ = kInvalidPage;
    std::vector<std::string> buf_;
    size_t pos_ = 0;
};

class IndexScan : public Operator {
public:
    IndexScan(TableInfo& t, IndexInfo& ix, int64_t lo, int64_t hi, int off, int width, std::vector<ExprPtr> p)
        : t_(t), ix_(ix), lo_(lo), hi_(hi), off_(off), width_(width), preds_(std::move(p)) {}
    void open() override {
        rids_.clear();
        pos_ = 0;
        if (lo_ > hi_) return;
        ix_.tree->scan({lo_, 0}, {hi_, UINT64_MAX}, [&](const BKey& k) {
            rids_.push_back(k.rid);
            return true;
        });
    }
    bool next(Row& out) override {
        while (pos_ < rids_.size()) {
            std::string rec = t_.heap->get(Rid::unpack(rids_[pos_++]));
            out.resize(width_);
            decode_row(t_.schema, rec, out, off_);
            if (eval_all(preds_, out)) return true;
        }
        return false;
    }

private:
    TableInfo& t_;
    IndexInfo& ix_;
    int64_t lo_, hi_;
    int off_, width_;
    std::vector<ExprPtr> preds_;
    std::vector<uint64_t> rids_;
    size_t pos_ = 0;
};

class NLJoin : public Operator {
public:
    NLJoin(OpPtr o, OpPtr i, std::vector<ExprPtr> p, Slices s)
        : outer_(std::move(o)), inner_(std::move(i)), preds_(std::move(p)), slices_(std::move(s)) {}
    void open() override {
        outer_->open();
        inner_->open();
        rows_.clear();
        Row r;
        while (inner_->next(r)) rows_.push_back(r);
        have_outer_ = false;
    }
    bool next(Row& out) override {
        for (;;) {
            if (!have_outer_) {
                if (!outer_->next(cur_)) return false;
                have_outer_ = true;
                ipos_ = 0;
            }
            while (ipos_ < rows_.size()) {
                const Row& in = rows_[ipos_++];
                copy_slices(cur_, in, slices_);
                if (eval_all(preds_, cur_)) { out = cur_; return true; }
            }
            have_outer_ = false;
        }
    }

private:
    OpPtr outer_, inner_;
    std::vector<ExprPtr> preds_;
    Slices slices_;
    std::vector<Row> rows_;
    Row cur_;
    bool have_outer_ = false;
    size_t ipos_ = 0;
};

class HashJoin : public Operator {
public:
    HashJoin(OpPtr b, OpPtr p, int bk, int pk, std::vector<ExprPtr> res, Slices s)
        : build_(std::move(b)), probe_(std::move(p)), bkey_(bk), pkey_(pk), res_(std::move(res)),
          slices_(std::move(s)) {}
    void open() override {
        build_->open();
        probe_->open();
        rows_.clear();
        Row r;
        while (build_->next(r)) rows_.push_back(r);
        // Chained hash table in two flat arrays: head[bucket] -> row, next[row] -> row.
        size_t nb = 16;
        while (nb < rows_.size() * 2) nb <<= 1;
        mask_ = nb - 1;
        head_.assign(nb, -1);
        next_.assign(rows_.size(), -1);
        for (size_t i = 0; i < rows_.size(); ++i) {
            size_t b = hash_value(rows_[i][bkey_]) & mask_;
            next_[i] = head_[b];
            head_[b] = int32_t(i);
        }
        chain_ = -1;
    }
    bool next(Row& out) override {
        for (;;) {
            while (chain_ >= 0) {
                const Row& b = rows_[chain_];
                chain_ = next_[chain_];
                if (b[bkey_] != cur_[pkey_]) continue;
                copy_slices(cur_, b, slices_);
                if (eval_all(res_, cur_)) { out = cur_; return true; }
            }
            if (!probe_->next(cur_)) return false;
            chain_ = head_[hash_value(cur_[pkey_]) & mask_];
        }
    }

private:
    OpPtr build_, probe_;
    int bkey_, pkey_;
    std::vector<ExprPtr> res_;
    Slices slices_;
    std::vector<Row> rows_;
    std::vector<int32_t> head_, next_;
    size_t mask_ = 0;
    int32_t chain_ = -1;
    Row cur_;
};

class Sort : public Operator {
public:
    Sort(OpPtr c, std::vector<std::pair<int, bool>> k) : child_(std::move(c)), keys_(std::move(k)) {}
    void open() override {
        child_->open();
        rows_.clear();
        Row r;
        while (child_->next(r)) rows_.push_back(r);
        std::stable_sort(rows_.begin(), rows_.end(), [&](const Row& a, const Row& b) {
            for (auto [slot, desc] : keys_) {
                if (a[slot] == b[slot]) continue;
                return desc ? b[slot] < a[slot] : a[slot] < b[slot];
            }
            return false;
        });
        pos_ = 0;
    }
    bool next(Row& out) override {
        if (pos_ >= rows_.size()) return false;
        out = std::move(rows_[pos_++]);
        return true;
    }

private:
    OpPtr child_;
    std::vector<std::pair<int, bool>> keys_;
    std::vector<Row> rows_;
    size_t pos_ = 0;
};

// Merge join over two inputs sorted ascending on their keys. Equal-key runs on
// the right side are buffered so each left row can be paired with all of them.
class MergeJoin : public Operator {
public:
    MergeJoin(OpPtr l, OpPtr r, int lk, int rk, std::vector<ExprPtr> res, Slices s)
        : left_(std::move(l)), right_(std::move(r)), lk_(lk), rk_(rk), res_(std::move(res)),
          slices_(std::move(s)) {}
    void open() override {
        left_->open();
        right_->open();
        have_l_ = left_->next(l_);
        have_r_ = right_->next(r_);
        group_.clear();
        in_group_ = false;
    }
    bool next(Row& out) override {
        for (;;) {
            if (in_group_) {
                while (gi_ < group_.size()) {
                    copy_slices(l_, group_[gi_++], slices_);
                    if (eval_all(res_, l_)) { out = l_; return true; }
                }
                // Next left row: same key -> replay the group, else leave it.
                have_l_ = left_->next(l_);
                if (have_l_ && l_[lk_] == gkey_) { gi_ = 0; continue; }
                in_group_ = false;
            }
            if (!have_l_ || !have_r_) return false;
            if (l_[lk_] < r_[rk_]) { have_l_ = left_->next(l_); continue; }
            if (r_[rk_] < l_[lk_]) { have_r_ = right_->next(r_); continue; }
            gkey_ = r_[rk_];
            group_.clear();
            do {
                group_.push_back(r_);
                have_r_ = right_->next(r_);
            } while (have_r_ && r_[rk_] == gkey_);
            in_group_ = true;
            gi_ = 0;
        }
    }

private:
    OpPtr left_, right_;
    int lk_, rk_;
    std::vector<ExprPtr> res_;
    Slices slices_;
    Row l_, r_;
    bool have_l_ = false, have_r_ = false, in_group_ = false;
    std::vector<Row> group_;
    size_t gi_ = 0;
    Value gkey_;
};

class Limit : public Operator {
public:
    Limit(OpPtr c, int64_t n) : child_(std::move(c)), n_(n) {}
    void open() override { child_->open(); seen_ = 0; }
    bool next(Row& out) override { return seen_++ < n_ && child_->next(out); }

private:
    OpPtr child_;
    int64_t n_, seen_ = 0;
};

class Project : public Operator {
public:
    Project(OpPtr c, std::vector<int> s) : child_(std::move(c)), slots_(std::move(s)) {}
    void open() override { child_->open(); }
    bool next(Row& out) override {
        if (!child_->next(tmp_)) return false;
        out.resize(slots_.size());
        for (size_t i = 0; i < slots_.size(); ++i) out[i] = std::move(tmp_[slots_[i]]);
        return true;
    }

private:
    OpPtr child_;
    std::vector<int> slots_;
    Row tmp_;
};

class Count : public Operator {
public:
    explicit Count(OpPtr c) : child_(std::move(c)) {}
    void open() override { child_->open(); done_ = false; }
    bool next(Row& out) override {
        if (done_) return false;
        int64_t n = 0;
        Row r;
        while (child_->next(r)) ++n;
        out = {Value(n)};
        done_ = true;
        return true;
    }

private:
    OpPtr child_;
    bool done_ = false;
};

class Rows : public Operator {
public:
    explicit Rows(const std::vector<Row>* r) : rows_(r) {}
    void open() override { pos_ = 0; }
    bool next(Row& out) override {
        if (pos_ >= rows_->size()) return false;
        out = (*rows_)[pos_++];
        return true;
    }

private:
    const std::vector<Row>* rows_;
    size_t pos_ = 0;
};

}  // namespace

bool eval(const Expr& e, const Row& r) {
    switch (e.kind) {
        case Expr::And: return eval(*e.l, r) && eval(*e.r, r);
        case Expr::Or: return eval(*e.l, r) || eval(*e.r, r);
        case Expr::Not: return !eval(*e.l, r);
        case Expr::Cmp: {
            const Value& a = operand(*e.l, r);
            const Value& b = operand(*e.r, r);
            switch (e.op) {
                case CmpOp::Eq: return a == b;
                case CmpOp::Ne: return a != b;
                case CmpOp::Lt: return a < b;
                case CmpOp::Le: return a <= b;
                case CmpOp::Gt: return a > b;
                case CmpOp::Ge: return a >= b;
            }
            return false;
        }
        default: throw DbError("not a boolean expression");
    }
}

bool eval_all(const std::vector<ExprPtr>& preds, const Row& r) {
    for (auto& p : preds)
        if (!eval(*p, r)) return false;
    return true;
}

OpPtr make_seq_scan(TableInfo& t, int offset, int width, std::vector<ExprPtr> preds) {
    return std::make_unique<SeqScan>(t, offset, width, std::move(preds));
}
OpPtr make_index_scan(TableInfo& t, IndexInfo& ix, int64_t lo, int64_t hi, int offset, int width,
                      std::vector<ExprPtr> preds) {
    return std::make_unique<IndexScan>(t, ix, lo, hi, offset, width, std::move(preds));
}
OpPtr make_nl_join(OpPtr outer, OpPtr inner, std::vector<ExprPtr> preds, Slices s) {
    return std::make_unique<NLJoin>(std::move(outer), std::move(inner), std::move(preds), std::move(s));
}
OpPtr make_hash_join(OpPtr build, OpPtr probe, int bk, int pk, std::vector<ExprPtr> res, Slices s) {
    return std::make_unique<HashJoin>(std::move(build), std::move(probe), bk, pk, std::move(res), std::move(s));
}
OpPtr make_merge_join(OpPtr left, OpPtr right, int lk, int rk, bool sort_left, bool sort_right,
                      std::vector<ExprPtr> res, Slices s) {
    if (sort_left) left = make_sort(std::move(left), {{lk, false}});
    if (sort_right) right = make_sort(std::move(right), {{rk, false}});
    return std::make_unique<MergeJoin>(std::move(left), std::move(right), lk, rk, std::move(res), std::move(s));
}
OpPtr make_sort(OpPtr c, std::vector<std::pair<int, bool>> k) { return std::make_unique<Sort>(std::move(c), std::move(k)); }
OpPtr make_limit(OpPtr c, int64_t n) { return std::make_unique<Limit>(std::move(c), n); }
OpPtr make_project(OpPtr c, std::vector<int> s) { return std::make_unique<Project>(std::move(c), std::move(s)); }
OpPtr make_count(OpPtr c) { return std::make_unique<Count>(std::move(c)); }
OpPtr make_rows(const std::vector<Row>* rows) { return std::make_unique<Rows>(rows); }

}  // namespace nrdb
