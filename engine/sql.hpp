// SQL front end: lexer + recursive-descent parser producing a small AST.
//
// Supported:
//   CREATE TABLE t (a INT, b TEXT, ...)
//   CREATE INDEX i ON t (col)                  -- INT columns, B+ tree
//   CREATE EXTERNAL TABLE t USING ICEBERG|DELTA LOCATION 'path'   -- lake-connector
//   INSERT INTO t VALUES (1, 'x'), (2, 'y')
//   [EXPLAIN] SELECT * | COUNT(*) | col, ...
//       FROM t [alias] { , t2 [alias] | [INNER] JOIN t2 [alias] ON expr }
//       [WHERE expr] [ORDER BY col [ASC|DESC], ...] [LIMIT n]
//   ANALYZE [t]
//   SET join_method = auto|nlj|hash|smj ; SET join_order = auto|fixed ;
//   SET index_scan = on|off
// expr: comparisons (= <> != < <= > >=) of columns and literals, AND, OR, NOT, ( )
#pragma once
#include <memory>
#include <string>
#include <variant>
#include <vector>

#include "common.hpp"
#include "tuple.hpp"

namespace nrdb {

enum class CmpOp { Eq, Ne, Lt, Le, Gt, Ge };

struct ColRef {
    std::string table;   // may be empty
    std::string col;
};

struct Expr;
using ExprPtr = std::shared_ptr<Expr>;
struct Expr {
    enum Kind { Lit, Col, Cmp, And, Or, Not } kind;
    Value lit;
    ColRef col;
    CmpOp op = CmpOp::Eq;
    ExprPtr l, r;
    int slot = -1;       // set by the binder: position of the column in the row
};

struct CreateTableStmt { std::string name; Schema cols; };
struct CreateIndexStmt { std::string name, table, col; };
// CREATE EXTERNAL TABLE t USING ICEBERG|DELTA LOCATION '<path or rest:http://host:port/ns.table>'
struct CreateExternalStmt { std::string name, format, location; };
struct InsertStmt { std::string table; std::vector<Row> rows; };
struct TableRef { std::string name, alias; };
struct OrderItem { ColRef col; bool desc = false; };
struct SelectStmt {
    bool explain = false;
    bool star = false;
    bool count = false;
    std::vector<ColRef> cols;
    std::vector<TableRef> from;
    ExprPtr where;       // WHERE and all JOIN ... ON conditions, ANDed together
    std::vector<OrderItem> order;
    int64_t limit = -1;
};
struct AnalyzeStmt { std::string table; };   // empty = all tables
struct SetStmt { std::string name, value; };

using Stmt = std::variant<CreateTableStmt, CreateIndexStmt, InsertStmt, SelectStmt, AnalyzeStmt, SetStmt,
                          CreateExternalStmt>;

std::vector<Stmt> parse_sql(const std::string& text);   // throws DbError

}  // namespace nrdb
