// lakecat: command-line front end for the lake library.
//
//   lakecat iceberg <metadata.json | table dir | rest:http://h:p/ns.t> [--where W] [--snapshot ID]
//                   [--as-of MS] [--no-prune] [--cols a,b] [--out rows|count|files]
//   lakecat delta <table dir> [--where W] [--version V] [--no-checkpoint] [--no-prune] [--cols a,b] [--out ...]
//   lakecat snapshots <iceberg location>
//   lakecat append --catalog http://h:p --table ns.t --rows N [--start K] [--tag S] [--stale-rebase] [--commit-id TOKEN]
//
// Rows go to stdout as TSV with a header line. A "PLAN {json}" line on stderr reports what was read.
#include <algorithm>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include "iceberg_write.hpp"
#include "lake.hpp"

using namespace lake;

namespace {

std::map<std::string, std::string> parse_flags(int argc, char** argv, int from, std::vector<std::string>& pos) {
    std::map<std::string, std::string> f;
    for (int i = from; i < argc; ++i) {
        std::string a = argv[i];
        if (a.rfind("--", 0) == 0) {
            std::string k = a.substr(2);
            bool boolean = k == "no-prune" || k == "no-checkpoint" || k == "stale-rebase" || k == "ckpt-all-columns";
            f[k] = boolean ? "1" : (i + 1 < argc ? argv[++i] : "");
        } else {
            pos.push_back(a);
        }
    }
    return f;
}

std::vector<int> pick_cols(const LSchema& s, const std::string& list) {
    std::vector<int> out;
    if (list.empty()) {
        for (size_t i = 0; i < s.size(); ++i) out.push_back(int(i));
        return out;
    }
    size_t p = 0;
    while (p <= list.size()) {
        size_t c = list.find(',', p);
        std::string n = list.substr(p, c == std::string::npos ? std::string::npos : c - p);
        int idx = -1;
        for (size_t i = 0; i < s.size(); ++i)
            if (s[i].name == n) idx = int(i);
        if (idx < 0) throw LakeError("unknown column " + n);
        out.push_back(idx);
        if (c == std::string::npos) break;
        p = c + 1;
    }
    return out;
}

int run_scan(const ScanPlan& plan, const std::map<std::string, std::string>& f) {
    std::string where = f.count("where") ? f.at("where") : "";
    std::string out = f.count("out") ? f.at("out") : "rows";
    auto cols = pick_cols(plan.schema, f.count("cols") ? f.at("cols") : "");
    if (out == "files") {
        for (auto& df : plan.files) std::printf("%s\t%lld\t%lld\n", df.path.c_str(), (long long)df.records, (long long)df.size);
    }
    ScanStats st;
    if (out == "rows") {
        for (size_t i = 0; i < cols.size(); ++i) std::printf("%s%s", i ? "\t" : "", plan.schema[size_t(cols[i])].name.c_str());
        std::printf("\n");
        std::string line;
        st = scan_rows(plan, cols, parse_preds(where, plan.schema), [&](const LRow& r) {
            line.clear();
            for (size_t i = 0; i < r.size(); ++i) {
                if (i) line += '\t';
                line += std::holds_alternative<std::monostate>(r[i]) ? "\\N" : to_text(r[i]);
            }
            line += '\n';
            std::fwrite(line.data(), 1, line.size(), stdout);
        });
    } else if (out == "count") {
        st = scan_rows(plan, {}, parse_preds(where, plan.schema), [](const LRow&) {});
        std::printf("%lld\n", (long long)st.rows_out);
    }
    json j = {{"format", plan.format == Format::Iceberg ? "iceberg" : "delta"}, {"snapshot", plan.snapshot_id},
              {"files_total", plan.files_total}, {"files_scanned", plan.files.size()},
              {"files_skipped", plan.files_total - plan.files.size()}, {"log_or_manifest_files_read", plan.manifests_read},
              {"records_total", plan.records_total}, {"plan_ms", plan.plan_ms}, {"read_ms", st.read_ms},
              {"rows_read", st.rows_read}, {"rows_out", st.rows_out}};
    std::fprintf(stderr, "PLAN %s\n", j.dump().c_str());
    return 0;
}

LRow gen_row(const LSchema& s, int64_t k, const std::string& tag) {
    LRow r;
    for (auto& f : s) {
        switch (f.type) {
            case LType::Long: case LType::Int: r.push_back(k); break;
            case LType::String: r.push_back(tag + "-" + std::to_string(k)); break;
            case LType::Double: case LType::Float: r.push_back(double(k) * 0.25); break;
            case LType::Date: r.push_back(int64_t(19000 + k % 1000)); break;
            case LType::Timestamp: r.push_back(int64_t(1700000000000000LL + k * 1000000LL)); break;
            case LType::Bool: r.push_back(k % 2 == 0); break;
            default: r.emplace_back(); break;
        }
    }
    return r;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: lakecat iceberg|delta|snapshots|append ...\n");
        return 2;
    }
    std::string cmd = argv[1];
    std::vector<std::string> pos;
    auto f = parse_flags(argc, argv, 2, pos);
    try {
        if (cmd == "iceberg") {
            IcebergOptions o;
            if (f.count("snapshot")) o.snapshot_id = std::stoll(f["snapshot"]);
            if (f.count("as-of")) o.as_of_ms = std::stoll(f["as-of"]);
            o.prune = !f.count("no-prune");
            return run_scan(iceberg_plan(pos.at(0), f.count("where") ? f["where"] : "", o), f);
        }
        if (cmd == "delta") {
            DeltaOptions o;
            if (f.count("version")) o.version = std::stoll(f["version"]);
            o.use_checkpoint = !f.count("no-checkpoint");
            o.project_checkpoint = !f.count("ckpt-all-columns");
            o.prune = !f.count("no-prune");
            // --repeat N: plan N times in this process and report the first (cold: includes Arrow's
            // one-time initialisation) and the median of the rest (warm).
            int rep = f.count("repeat") ? std::stoi(f["repeat"]) : 1;
            std::vector<double> ms;
            ScanPlan p;
            for (int i = 0; i < rep; ++i) {
                p = delta_plan(pos.at(0), f.count("where") ? f["where"] : "", o);
                ms.push_back(p.plan_ms);
            }
            if (rep > 1) {
                std::vector<double> warm(ms.begin() + 1, ms.end());
                std::sort(warm.begin(), warm.end());
                std::fprintf(stderr, "REPEAT {\"cold_ms\":%.3f,\"warm_median_ms\":%.3f}\n", ms[0], warm[warm.size() / 2]);
            }
            return run_scan(p, f);
        }
        if (cmd == "snapshots") {
            IcebergTable t = iceberg_load(pos.at(0));
            for (auto& s : t.meta.value("snapshots", json::array()))
                std::printf("%lld\t%lld\t%lld\t%lld\t%s\n", (long long)s.at("snapshot-id").get<int64_t>(),
                            (long long)s.value("parent-snapshot-id", int64_t(-1)), (long long)s.value("sequence-number", int64_t(0)),
                            (long long)s.at("timestamp-ms").get<int64_t>(), s["summary"].value("operation", "").c_str());
            return 0;
        }
        if (cmd == "append") {
            AppendOptions o;
            o.catalog = f.at("catalog");
            std::string t = f.at("table");
            o.ns = t.substr(0, t.rfind('.'));
            o.table = t.substr(t.rfind('.') + 1);
            if (f.count("stale-rebase")) o.rebase = Rebase::Stale;
            if (f.count("commit-id")) o.commit_id = f["commit-id"];
            int64_t n = std::stoll(f.at("rows")), start = f.count("start") ? std::stoll(f["start"]) : 0;
            std::string tag = f.count("tag") ? f["tag"] : "w";
            LSchema schema = iceberg_schema(rest_load_table(o.catalog, o.ns, o.table).at("metadata"));
            std::vector<LRow> rows;
            for (int64_t k = start; k < start + n; ++k) rows.push_back(gen_row(schema, k, tag));
            AppendResult r = iceberg_append(o, rows);
            // ACK is printed only after the catalog accepted the commit: the crash harness trusts it.
            std::printf("ACK snapshot=%lld seq=%lld attempts=%d start=%lld rows=%lld ms=%.1f already=%d\n", (long long)r.snapshot_id,
                        (long long)r.sequence_number, r.attempts, (long long)start, (long long)n, r.ms, int(r.already_committed));
            std::fflush(stdout);
            return 0;
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    std::fprintf(stderr, "unknown command %s\n", cmd.c_str());
    return 2;
}
