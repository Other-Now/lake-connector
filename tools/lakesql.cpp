// lakesql: nano-rdbms's SQL shell (tools/nanodb.cpp) with lake tables available:
//   CREATE EXTERNAL TABLE t USING ICEBERG|DELTA LOCATION '...';  SELECT ... FROM t JOIN local_table ...
// Values are separated by '|'. --timing prints "-- <ms> ms" after each statement.
#include <chrono>
#include <fstream>
#include <iostream>
#include <sstream>

#include "database.hpp"

int main(int argc, char** argv) {
    bool marks = false, headers = false, timing = false;
    std::string file;
    nrdb::DbOptions opt;
    size_t max_rows = 0;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--marks") marks = true;
        else if (a == "--headers") headers = true;
        else if (a == "--timing") timing = true;
        else if (a == "--frames" && i + 1 < argc) opt.pool_frames = std::stoul(argv[++i]);
        else if (a == "--max-rows" && i + 1 < argc) max_rows = std::stoul(argv[++i]);
        else if (a == "--help") {
            std::cout << "usage: lakesql [--marks] [--headers] [--timing] [--frames N] [--max-rows N] [script.sql]   (stdin if no file)\n";
            return 0;
        } else file = a;
    }
    std::stringstream ss;
    if (file.empty()) ss << std::cin.rdbuf();
    else {
        std::ifstream f(file);
        if (!f) { std::cerr << "cannot open " << file << "\n"; return 1; }
        ss << f.rdbuf();
    }
    nrdb::Database db(opt);
    db.max_result_rows = max_rows;
    // Run statement by statement so an error in one does not hide the others.
    std::string text = ss.str();
    std::vector<nrdb::Stmt> stmts;
    try {
        stmts = nrdb::parse_sql(text);
    } catch (const std::exception& e) {
        std::cout << "ERROR: " << e.what() << "\n";
        return 1;
    }
    int rc = 0;
    std::string out;
    for (auto& s : stmts) {
        bool is_select = std::holds_alternative<nrdb::SelectStmt>(s);
        double ms = 0;
        try {
            auto t0 = std::chrono::steady_clock::now();
            nrdb::Result r = db.run(s);
            ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
            if (!is_select && !r.message.empty()) out += r.message + "\n";
            if (is_select) {
                if (headers) {
                    for (size_t i = 0; i < r.columns.size(); ++i) out += (i ? "|" : "") + r.columns[i];
                    out += "\n";
                }
                for (auto& row : r.rows) {
                    for (size_t i = 0; i < row.size(); ++i) out += (i ? "|" : "") + nrdb::to_string(row[i]);
                    out += "\n";
                }
            }
        } catch (const std::exception& e) {
            out += std::string("ERROR: ") + e.what() + "\n";
            rc = 1;
        }
        if (is_select && marks) out += "#\n";
        if (timing) out += "-- " + std::to_string(ms) + " ms\n";
    }
    std::cout << out;
    return rc;
}
