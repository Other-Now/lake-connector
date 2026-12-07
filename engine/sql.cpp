#include "sql.hpp"

#include <cctype>

namespace nrdb {

namespace {

struct Tok {
    enum Kind { Ident, Int, Str, Sym, End } kind;
    std::string text;   // identifiers lower-cased
    size_t pos;
};

std::vector<Tok> lex(const std::string& s) {
    std::vector<Tok> out;
    size_t i = 0;
    while (i < s.size()) {
        char c = s[i];
        if (std::isspace(uint8_t(c))) { ++i; continue; }
        if (c == '-' && i + 1 < s.size() && s[i + 1] == '-') {          // -- comment
            while (i < s.size() && s[i] != '\n') ++i;
            continue;
        }
        size_t st = i;
        if (std::isalpha(uint8_t(c)) || c == '_') {
            std::string w;
            while (i < s.size() && (std::isalnum(uint8_t(s[i])) || s[i] == '_'))
                w += char(std::tolower(uint8_t(s[i++])));
            out.push_back({Tok::Ident, w, st});
        } else if (std::isdigit(uint8_t(c))) {
            std::string w;
            while (i < s.size() && std::isdigit(uint8_t(s[i]))) w += s[i++];
            out.push_back({Tok::Int, w, st});
        } else if (c == '\'') {
            std::string w;
            ++i;
            for (;;) {
                if (i >= s.size()) throw DbError("unterminated string literal");
                if (s[i] == '\'') {
                    if (i + 1 < s.size() && s[i + 1] == '\'') { w += '\''; i += 2; continue; }
                    ++i;
                    break;
                }
                w += s[i++];
            }
            out.push_back({Tok::Str, w, st});
        } else {
            std::string two = s.substr(i, 2);
            if (two == "<=" || two == ">=" || two == "<>" || two == "!=") {
                out.push_back({Tok::Sym, two, st});
                i += 2;
            } else if (std::string("(),;*.=<>-").find(c) != std::string::npos) {
                out.push_back({Tok::Sym, std::string(1, c), st});
                ++i;
            } else {
                throw DbError(std::string("unexpected character '") + c + "'");
            }
        }
    }
    out.push_back({Tok::End, "", s.size()});
    return out;
}

class Parser {
public:
    explicit Parser(std::vector<Tok> t) : t_(std::move(t)) {}

    std::vector<Stmt> script() {
        std::vector<Stmt> out;
        for (;;) {
            while (sym(";")) {}
            if (peek().kind == Tok::End) return out;
            out.push_back(statement());
            if (!sym(";") && peek().kind != Tok::End) fail("expected ';'");
        }
    }

private:
    const Tok& peek(size_t k = 0) const { return t_[std::min(p_ + k, t_.size() - 1)]; }
    [[noreturn]] void fail(const std::string& msg) const {
        const Tok& t = peek();
        throw DbError("parse error at " + std::to_string(t.pos) + " near '" + t.text + "': " + msg);
    }
    bool kw(const char* w) {
        if (peek().kind == Tok::Ident && peek().text == w) { ++p_; return true; }
        return false;
    }
    void expect_kw(const char* w) { if (!kw(w)) fail(std::string("expected ") + w); }
    bool sym(const char* s) {
        if (peek().kind == Tok::Sym && peek().text == s) { ++p_; return true; }
        return false;
    }
    void expect_sym(const char* s) { if (!sym(s)) fail(std::string("expected '") + s + "'"); }
    static bool reserved(const std::string& w) {
        static const char* r[] = {"select", "from", "where", "join", "inner", "on", "and", "or",
                                  "not", "order", "by", "limit", "asc", "desc", "count"};
        for (auto x : r) if (w == x) return true;
        return false;
    }
    std::string ident() {
        if (peek().kind != Tok::Ident || reserved(peek().text)) fail("expected identifier");
        return t_[p_++].text;
    }
    int64_t integer() {
        bool neg = sym("-");
        if (peek().kind != Tok::Int) fail("expected integer");
        int64_t v = std::stoll(t_[p_++].text);
        return neg ? -v : v;
    }
    Value literal() {
        if (peek().kind == Tok::Str) return t_[p_++].text;
        return integer();
    }

    Stmt statement() {
        if (kw("create")) {
            if (kw("table")) return create_table();
            if (kw("index")) return create_index();
            if (kw("external")) {
                expect_kw("table");
                CreateExternalStmt c;
                c.name = ident();
                expect_kw("using");
                c.format = ident();
                if (c.format != "iceberg" && c.format != "delta") fail("expected ICEBERG or DELTA");
                expect_kw("location");
                if (peek().kind != Tok::Str) fail("expected a quoted location");
                c.location = t_[p_++].text;
                return c;
            }
            fail("expected TABLE, INDEX or EXTERNAL TABLE");
        }
        if (kw("insert")) return insert();
        if (kw("explain")) {
            if (!kw("select")) fail("expected SELECT after EXPLAIN");
            SelectStmt s = select();
            s.explain = true;
            return s;
        }
        if (kw("select")) return select();
        if (kw("analyze")) {
            AnalyzeStmt a;
            if (peek().kind == Tok::Ident) a.table = ident();
            return a;
        }
        if (kw("set")) {
            SetStmt s;
            s.name = ident();
            expect_sym("=");
            if (peek().kind == Tok::Ident || peek().kind == Tok::Str) s.value = t_[p_++].text;
            else fail("expected a value");
            return s;
        }
        fail("unknown statement");
    }

    CreateTableStmt create_table() {
        CreateTableStmt c;
        c.name = ident();
        expect_sym("(");
        do {
            Column col;
            col.name = ident();
            std::string ty = ident();
            if (ty == "int" || ty == "integer" || ty == "bigint") col.type = Type::Int;
            else if (ty == "text" || ty == "varchar") {
                col.type = Type::Text;
                if (sym("(")) { integer(); expect_sym(")"); }   // VARCHAR(n): n ignored
            } else fail("unknown type " + ty);
            c.cols.push_back(col);
        } while (sym(","));
        expect_sym(")");
        return c;
    }

    CreateIndexStmt create_index() {
        CreateIndexStmt c;
        c.name = ident();
        expect_kw("on");
        c.table = ident();
        expect_sym("(");
        c.col = ident();
        expect_sym(")");
        return c;
    }

    InsertStmt insert() {
        InsertStmt s;
        expect_kw("into");
        s.table = ident();
        expect_kw("values");
        do {
            expect_sym("(");
            Row r;
            do r.push_back(literal()); while (sym(","));
            expect_sym(")");
            s.rows.push_back(std::move(r));
        } while (sym(","));
        return s;
    }

    ColRef colref() {
        ColRef c;
        c.col = ident();
        if (sym(".")) { c.table = c.col; c.col = ident(); }
        return c;
    }

    TableRef table_ref() {
        TableRef t;
        t.name = ident();
        if (kw("as")) t.alias = ident();
        else if (peek().kind == Tok::Ident && !reserved(peek().text)) t.alias = ident();
        else t.alias = t.name;
        return t;
    }

    static ExprPtr conj(ExprPtr a, ExprPtr b) {
        if (!a) return b;
        auto e = std::make_shared<Expr>();
        e->kind = Expr::And;
        e->l = std::move(a);
        e->r = std::move(b);
        return e;
    }

    SelectStmt select() {
        SelectStmt s;
        if (sym("*")) s.star = true;
        else if (kw("count")) { expect_sym("("); expect_sym("*"); expect_sym(")"); s.count = true; }
        else do s.cols.push_back(colref()); while (sym(","));
        expect_kw("from");
        s.from.push_back(table_ref());
        for (;;) {
            if (sym(",")) { s.from.push_back(table_ref()); continue; }
            bool inner = kw("inner");
            if (kw("join")) {
                s.from.push_back(table_ref());
                expect_kw("on");
                s.where = conj(s.where, expr());
                continue;
            }
            if (inner) fail("expected JOIN");
            break;
        }
        if (kw("where")) s.where = conj(s.where, expr());
        if (kw("order")) {
            expect_kw("by");
            do {
                OrderItem o;
                o.col = colref();
                if (kw("desc")) o.desc = true;
                else kw("asc");
                s.order.push_back(o);
            } while (sym(","));
        }
        if (kw("limit")) s.limit = integer();
        return s;
    }

    // expr := and_expr (OR and_expr)*
    ExprPtr expr() {
        ExprPtr l = and_expr();
        while (kw("or")) l = bin(Expr::Or, l, and_expr());
        return l;
    }
    ExprPtr and_expr() {
        ExprPtr l = not_expr();
        while (kw("and")) l = bin(Expr::And, l, not_expr());
        return l;
    }
    ExprPtr not_expr() {
        if (kw("not")) {
            auto e = std::make_shared<Expr>();
            e->kind = Expr::Not;
            e->l = not_expr();
            return e;
        }
        return comparison();
    }
    // A '(' here always opens a boolean expression: operands are only columns
    // and literals, so there is no ambiguity.
    ExprPtr comparison() {
        if (sym("(")) {
            ExprPtr e = expr();
            expect_sym(")");
            return e;
        }
        ExprPtr l = operand();
        CmpOp op;
        if (sym("=")) op = CmpOp::Eq;
        else if (sym("<>") || sym("!=")) op = CmpOp::Ne;
        else if (sym("<=")) op = CmpOp::Le;
        else if (sym(">=")) op = CmpOp::Ge;
        else if (sym("<")) op = CmpOp::Lt;
        else if (sym(">")) op = CmpOp::Gt;
        else fail("expected comparison operator");
        auto e = bin(Expr::Cmp, l, operand());
        e->op = op;
        return e;
    }
    ExprPtr operand() {
        auto e = std::make_shared<Expr>();
        if (peek().kind == Tok::Int || peek().kind == Tok::Str || (peek().kind == Tok::Sym && peek().text == "-")) {
            e->kind = Expr::Lit;
            e->lit = literal();
        } else {
            e->kind = Expr::Col;
            e->col = colref();
        }
        return e;
    }
    static ExprPtr bin(Expr::Kind k, ExprPtr l, ExprPtr r) {
        auto e = std::make_shared<Expr>();
        e->kind = k;
        e->l = std::move(l);
        e->r = std::move(r);
        return e;
    }

    std::vector<Tok> t_;
    size_t p_ = 0;
};

}  // namespace

std::vector<Stmt> parse_sql(const std::string& text) { return Parser(lex(text)).script(); }

}  // namespace nrdb
