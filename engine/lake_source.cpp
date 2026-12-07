#include "lake_source.hpp"

#include "exec.hpp"
#include "lake.hpp"

namespace nrdb {
namespace {

bool g_prune = true;

class LakeSource;

// Volcano operator: plans the scan at open() (metadata + manifests/log, pruning with the pushed
// predicates), then reads one data file at a time into a buffer.
class LakeScan : public Operator {
public:
    LakeScan(LakeSource& src, int offset, int width, std::vector<ExprPtr> preds)
        : src_(src), off_(offset), width_(width), preds_(std::move(preds)) {}
    void open() override;
    bool next(Row& out) override;

private:
    bool load_next_file();
    LakeSource& src_;
    int off_, width_;
    std::vector<ExprPtr> preds_;
    lake::ScanPlan plan_;
    std::vector<lake::Pred> pushed_;
    size_t file_ = 0;
    std::vector<Row> buf_;
    size_t pos_ = 0;
};

class LakeSource : public ExternalSource {
public:
    std::string format, location;
    lake::LSchema lschema;
    std::vector<int> lake_col;       // engine column -> lake schema index
    Schema schema;

    lake::ScanPlan plan(const std::vector<lake::Pred>& preds, bool prune) {
        auto bind = [&](const lake::LSchema&) { return preds; };
        if (format == "iceberg") {
            lake::IcebergOptions o;
            o.prune = prune;
            return lake::iceberg_plan(location, bind, o);
        }
        lake::DeltaOptions o;
        o.prune = prune;
        return lake::delta_plan(location, bind, o);
    }

    // One-table conjuncts of the form `col op literal` become lake predicates (file pruning + row filter).
    // Everything else is still evaluated by the engine on every row.
    std::vector<lake::Pred> pushdown(int offset, const std::vector<ExprPtr>& preds, std::string* text) {
        static const char* ops[] = {"=", "<>", "<", "<=", ">", ">="};
        std::vector<lake::Pred> out;
        for (auto& p : preds) {
            if (p->kind != Expr::Cmp) continue;
            const Expr* col = p->l.get();
            const Expr* lit = p->r.get();
            CmpOp op = p->op;
            if (col->kind == Expr::Lit && lit->kind == Expr::Col) {
                std::swap(col, lit);
                op = op == CmpOp::Lt ? CmpOp::Gt : op == CmpOp::Gt ? CmpOp::Lt
                   : op == CmpOp::Le ? CmpOp::Ge : op == CmpOp::Ge ? CmpOp::Le : op;
            }
            if (col->kind != Expr::Col || lit->kind != Expr::Lit) continue;
            int c = col->slot - offset;
            if (c < 0 || c >= int(schema.size())) continue;
            int lc = lake_col[size_t(c)];
            lake::LType t = lschema[size_t(lc)].type;
            if (t == lake::LType::Bool) continue;
            lake::Pred lp;
            lp.col = lc;
            lp.op = lake::Op(int(op));   // same order: Eq Ne Lt Le Gt Ge
            if (auto* i = std::get_if<int64_t>(&lit->lit)) {
                if (t == lake::LType::String) continue;
                lp.lit = *i;
            } else {
                if (t != lake::LType::String) continue;
                lp.lit = std::get<std::string>(lit->lit);
            }
            if (text) *text += (text->empty() ? "" : " AND ") + schema[size_t(c)].name + " " + ops[int(op)] + " " + lake::to_text(lp.lit);
            out.push_back(std::move(lp));
        }
        return out;
    }

    std::unique_ptr<Operator> make_scan(int offset, int width, const std::vector<ExprPtr>& preds) override {
        return std::make_unique<LakeScan>(*this, offset, width, preds);
    }
    std::string explain(int offset, const std::vector<ExprPtr>& preds) override {
        std::string pushed;
        auto lp = pushdown(offset, preds, &pushed);
        lake::ScanPlan p = plan(lp, g_prune);
        char buf[200];
        std::snprintf(buf, sizeof buf, "[%s] files %zu/%zu", format.c_str(), p.files.size(), p.files_total);
        return std::string(buf) + (pushed.empty() ? "" : " pushed: " + pushed);
    }
    size_t row_count() override { return size_t(plan({}, true).records_total); }
};

void LakeScan::open() {
    pushed_ = src_.pushdown(off_, preds_, nullptr);
    plan_ = src_.plan(pushed_, g_prune);
    file_ = 0;
    buf_.clear();
    pos_ = 0;
}

bool LakeScan::load_next_file() {
    buf_.clear();
    pos_ = 0;
    if (file_ >= plan_.files.size()) return false;
    lake::ScanPlan one = plan_;
    one.files = {plan_.files[file_++]};
    const auto& names = src_.schema;
    lake::scan_rows(one, src_.lake_col, pushed_, [&](const lake::LRow& r) {
        Row row(r.size());
        for (size_t i = 0; i < r.size(); ++i) {
            const lake::LValue& v = r[i];
            if (auto* x = std::get_if<int64_t>(&v)) row[i] = *x;
            else if (auto* s = std::get_if<std::string>(&v)) row[i] = *s;
            else if (auto* b = std::get_if<bool>(&v)) row[i] = int64_t(*b);
            else throw DbError("NULL in column " + names[i].name + ": the engine has no NULLs");
        }
        buf_.push_back(std::move(row));
    });
    return true;
}

bool LakeScan::next(Row& out) {
    for (;;) {
        while (pos_ < buf_.size()) {
            const Row& r = buf_[pos_++];
            out.resize(size_t(width_));
            for (size_t i = 0; i < r.size(); ++i) out[size_t(off_) + i] = r[i];
            if (eval_all(preds_, out)) return true;
        }
        if (!load_next_file()) return false;
    }
}

}  // namespace

void set_lake_prune(bool on) { g_prune = on; }

std::shared_ptr<ExternalSource> make_lake_source(const std::string& format, const std::string& location,
                                                 Schema& schema_out, std::string& note) {
    auto src = std::make_shared<LakeSource>();
    src->format = format;
    src->location = location;
    try {
        src->lschema = src->plan({}, true).schema;
    } catch (const std::exception& e) {
        throw DbError(std::string("cannot open ") + format + " table: " + e.what());
    }
    std::string skipped;
    for (size_t i = 0; i < src->lschema.size(); ++i) {
        const auto& f = src->lschema[i];
        switch (f.type) {
            case lake::LType::Int: case lake::LType::Long: case lake::LType::Date:
            case lake::LType::Timestamp: case lake::LType::Bool:
                src->schema.push_back({f.name, Type::Int});
                break;
            case lake::LType::String:
                src->schema.push_back({f.name, Type::Text});
                break;
            default:
                skipped += (skipped.empty() ? "" : ", ") + f.name + " (" + lake::type_name(f.type) + ")";
                continue;
        }
        src->lake_col.push_back(int(i));
    }
    if (src->schema.empty()) throw DbError("no columns of supported types");
    if (!skipped.empty()) note = " (columns not exposed: " + skipped + ")";
    schema_out = src->schema;
    return src;
}

}  // namespace nrdb
