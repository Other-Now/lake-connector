// Unit tests: Avro round trip, Iceberg bound encoding, predicate parsing, and a brute-force property
// test that pruning is safe (a file is never skipped while one of its rows matches).
#include <cstdio>
#include <random>

#include "avro.hpp"
#include "lake.hpp"

using namespace lake;

static int failures = 0;
#define CHECK(c)                                                              \
    do {                                                                      \
        if (!(c)) { std::printf("FAIL %s:%d %s\n", __FILE__, __LINE__, #c); ++failures; } \
    } while (0)

static void test_avro_roundtrip() {
    json schema = json::parse(R"({"type":"record","name":"r","fields":[
        {"name":"a","type":"long"},{"name":"b","type":["null","string"]},{"name":"c","type":"double"},
        {"name":"d","type":{"type":"array","items":{"type":"record","name":"kv","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}},
        {"name":"e","type":{"type":"map","values":"long"}},{"name":"f","type":"boolean"},
        {"name":"g","type":{"type":"fixed","name":"f4","size":4}},{"name":"h","type":["null","kv"]}]})");
    std::vector<json> recs;
    for (int i = 0; i < 300; ++i) {
        json r;
        r["a"] = int64_t(i) * (i % 2 ? -1 : 1) * 1000003LL;
        r["b"] = i % 3 ? json("s" + std::to_string(i)) : json(nullptr);
        r["c"] = i * 0.5;
        r["d"] = json::array({{{"key", i}, {"value", json::binary({uint8_t(i), 0, 255})}}});
        r["e"] = {{"x", i}, {"y", -i}};
        r["f"] = i % 2 == 0;
        r["g"] = json::binary({1, 2, 3, uint8_t(i)});
        r["h"] = i % 5 ? json(nullptr) : json({{"key", 7}, {"value", json::binary({9})}});
        recs.push_back(r);
    }
    for (const char* codec : {"null", "deflate"}) {
        std::string bytes = avro_write(schema, recs, {{"k", "v"}}, codec);
        AvroFile f = avro_read(bytes);
        CHECK(f.records.size() == recs.size());
        CHECK(f.meta["k"] == "v");
        bool same = true;
        for (size_t i = 0; i < recs.size(); ++i) same &= f.records[i] == recs[i];
        CHECK(same);
    }
}

static void test_bounds() {
    for (int64_t v : {int64_t(0), int64_t(-1), int64_t(1) << 40, INT64_MIN})
        CHECK(std::get<int64_t>(iceberg_decode_bound(LType::Long, iceberg_encode_bound(LType::Long, v))) == v);
    for (int64_t v : {int64_t(0), int64_t(-5), int64_t(19000)})
        CHECK(std::get<int64_t>(iceberg_decode_bound(LType::Date, iceberg_encode_bound(LType::Date, v))) == v);
    CHECK(std::get<double>(iceberg_decode_bound(LType::Double, iceberg_encode_bound(LType::Double, 2.5))) == 2.5);
    CHECK(std::get<std::string>(iceberg_decode_bound(LType::String, iceberg_encode_bound(LType::String, std::string("héllo")))) == "héllo");
    CHECK(days_from_civil(1970, 1, 1) == 0);
    CHECK(civil_from_days(days_from_civil(2024, 2, 29)) == "2024-02-29");
}

static void test_preds() {
    LSchema s{{1, "id", LType::Long}, {2, "name", LType::String}, {3, "d", LType::Date}, {4, "x", LType::Double}};
    auto p = parse_preds("id >= 10 and name = 'a and b' AND d < '2024-01-02' and x<>1.5", s);
    CHECK(p.size() == 4);
    CHECK(p[0].col == 0 && p[0].op == Op::Ge && std::get<int64_t>(p[0].lit) == 10);
    CHECK(p[1].col == 1 && std::get<std::string>(p[1].lit) == "a and b");
    CHECK(p[2].op == Op::Lt && std::get<int64_t>(p[2].lit) == days_from_civil(2024, 1, 2));
    CHECK(p[3].op == Op::Ne && std::get<double>(p[3].lit) == 1.5);
}

// Random files of random values; for every predicate, may_match() == false must imply no row matches.
static void test_pruning_is_safe() {
    std::mt19937_64 g(42);
    LSchema s{{1, "v", LType::Long}, {2, "s", LType::String}};
    int skipped = 0, checked = 0;
    for (int it = 0; it < 20000; ++it) {
        int n = 1 + int(g() % 8);
        std::vector<LRow> rows;
        DataFile f;
        f.lower.assign(2, LValue{});
        f.upper.assign(2, LValue{});
        for (int i = 0; i < n; ++i) {
            LRow r{int64_t(g() % 50) - 25, std::string(1 + g() % 3, char('a' + g() % 4))};
            for (int c = 0; c < 2; ++c) {
                if (std::holds_alternative<std::monostate>(f.lower[c]) || compare(r[c], f.lower[c]) < 0) f.lower[c] = r[c];
                if (std::holds_alternative<std::monostate>(f.upper[c]) || compare(r[c], f.upper[c]) > 0) f.upper[c] = r[c];
            }
            rows.push_back(r);
        }
        Pred p;
        p.col = int(g() % 2);
        p.op = Op(g() % 6);
        p.lit = p.col == 0 ? LValue{int64_t(g() % 60) - 30} : LValue{std::string(1 + g() % 3, char('a' + g() % 5))};
        bool any = false;
        for (auto& r : rows) any |= eval(p, r[size_t(p.col)]);
        bool may = may_match(f, {p});
        if (!may) ++skipped;
        ++checked;
        if (any && !may) { CHECK(!"pruned a file with a matching row"); break; }
    }
    std::printf("pruning property: %d cases, %d skipped, 0 unsafe skips\n", checked, skipped);
}

int main() {
    test_avro_roundtrip();
    test_bounds();
    test_preds();
    test_pruning_is_safe();
    if (failures) { std::printf("%d failures\n", failures); return 1; }
    std::printf("all tests passed\n");
}
