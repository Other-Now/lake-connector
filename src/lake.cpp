#include "lake.hpp"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstring>
#include <unistd.h>

namespace lake {

const char* type_name(LType t) {
    switch (t) {
        case LType::Bool: return "boolean";
        case LType::Int: return "int";
        case LType::Long: return "long";
        case LType::Float: return "float";
        case LType::Double: return "double";
        case LType::String: return "string";
        case LType::Date: return "date";
        case LType::Timestamp: return "timestamp";
        default: return "other";
    }
}

void write_file_atomic(const std::string& path, const std::string& data) {
    std::filesystem::create_directories(std::filesystem::path(path).parent_path());
    std::string tmp = path + ".tmp" + std::to_string(::getpid());
    {
        std::ofstream f(tmp, std::ios::binary | std::ios::trunc);
        if (!f) throw LakeError("cannot write " + tmp);
        f.write(data.data(), std::streamsize(data.size()));
        if (!f) throw LakeError("short write " + tmp);
    }
    std::filesystem::rename(tmp, path);
}

std::string local_path(const std::string& uri) {
    if (uri.rfind("file://", 0) == 0) return uri.substr(7);
    if (uri.rfind("file:", 0) == 0) return uri.substr(5);
    if (uri.find("://") != std::string::npos) throw LakeError("only local paths are supported: " + uri);
    return uri;
}

// Howard Hinnant's civil-date algorithms.
int64_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = unsigned(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + int64_t(doe) - 719468;
}
std::string civil_from_days(int64_t z) {
    z += 719468;
    const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = unsigned(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const int64_t y = int64_t(yoe) + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp < 10 ? mp + 3 : mp - 9;
    char buf[32];
    std::snprintf(buf, sizeof buf, "%04lld-%02u-%02u", (long long)(y + (m <= 2)), m, d);
    return buf;
}

std::string to_text(const LValue& v) {
    if (std::holds_alternative<std::monostate>(v)) return "";
    if (auto* b = std::get_if<bool>(&v)) return *b ? "true" : "false";
    if (auto* i = std::get_if<int64_t>(&v)) return std::to_string(*i);
    if (auto* d = std::get_if<double>(&v)) {
        char buf[40];
        std::snprintf(buf, sizeof buf, "%.17g", *d);
        return buf;
    }
    return std::get<std::string>(v);
}

int compare(const LValue& a, const LValue& b) {
    auto num = [](const LValue& v, double& out) {
        if (auto* i = std::get_if<int64_t>(&v)) { out = double(*i); return true; }
        if (auto* d = std::get_if<double>(&v)) { out = *d; return true; }
        return false;
    };
    if (auto* x = std::get_if<int64_t>(&a))
        if (auto* y = std::get_if<int64_t>(&b)) return *x < *y ? -1 : *x > *y;
    double x, y;
    if (num(a, x) && num(b, y)) return x < y ? -1 : x > y;
    if (auto* s = std::get_if<std::string>(&a))
        if (auto* t = std::get_if<std::string>(&b)) {
            int c = std::memcmp(s->data(), t->data(), std::min(s->size(), t->size()));   // byte order, as Iceberg
            if (c) return c < 0 ? -1 : 1;
            return s->size() < t->size() ? -1 : s->size() > t->size();
        }
    if (auto* p = std::get_if<bool>(&a))
        if (auto* q = std::get_if<bool>(&b)) return int(*p) - int(*q);
    throw LakeError("cannot compare " + to_text(a) + " with " + to_text(b));
}

bool eval(const Pred& p, const LValue& v) {
    if (std::holds_alternative<std::monostate>(v)) return false;   // NULL never matches
    int c = compare(v, p.lit);
    switch (p.op) {
        case Op::Eq: return c == 0;
        case Op::Ne: return c != 0;
        case Op::Lt: return c < 0;
        case Op::Le: return c <= 0;
        case Op::Gt: return c > 0;
        case Op::Ge: return c >= 0;
    }
    return true;
}

bool may_match(const DataFile& f, const std::vector<Pred>& preds) {
    for (auto& p : preds) {
        const LValue& lo = f.lower.size() > size_t(p.col) ? f.lower[size_t(p.col)] : LValue{};
        const LValue& hi = f.upper.size() > size_t(p.col) ? f.upper[size_t(p.col)] : LValue{};
        bool has_lo = !std::holds_alternative<std::monostate>(lo);
        bool has_hi = !std::holds_alternative<std::monostate>(hi);
        bool ok = true;
        switch (p.op) {
            case Op::Eq: ok = (!has_lo || compare(lo, p.lit) <= 0) && (!has_hi || compare(hi, p.lit) >= 0); break;
            case Op::Lt: ok = !has_lo || compare(lo, p.lit) < 0; break;
            case Op::Le: ok = !has_lo || compare(lo, p.lit) <= 0; break;
            case Op::Gt: ok = !has_hi || compare(hi, p.lit) > 0; break;
            case Op::Ge: ok = !has_hi || compare(hi, p.lit) >= 0; break;
            case Op::Ne: ok = !(has_lo && has_hi && compare(lo, p.lit) == 0 && compare(hi, p.lit) == 0); break;
        }
        if (!ok) return false;
    }
    return true;
}

namespace {
std::string trim(std::string s) {
    size_t a = s.find_first_not_of(" \t\n"), b = s.find_last_not_of(" \t\n");
    return a == std::string::npos ? "" : s.substr(a, b - a + 1);
}
std::string lower(std::string s) {
    for (auto& c : s) c = char(std::tolower(static_cast<unsigned char>(c)));
    return s;
}
}  // namespace

std::vector<Pred> parse_preds(const std::string& text, const LSchema& schema) {
    std::vector<Pred> out;
    if (trim(text).empty()) return out;
    // split on the word AND (outside quotes)
    std::vector<std::string> parts;
    std::string cur;
    bool q = false;
    for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '\'') q = !q;
        if (!q && i + 5 <= text.size() && lower(text.substr(i, 5)) == " and ") {
            parts.push_back(cur);
            cur.clear();
            i += 4;
            continue;
        }
        cur += text[i];
    }
    parts.push_back(cur);
    for (auto& raw : parts) {
        std::string s = trim(raw);
        static const char* ops[] = {">=", "<=", "!=", "<>", "=", "<", ">"};
        size_t pos = std::string::npos;
        std::string op;
        for (auto* o : ops) {
            size_t p = s.find(o);
            if (p != std::string::npos && (pos == std::string::npos || p < pos || (p == pos && std::strlen(o) > op.size()))) {
                pos = p;
                op = o;
            }
        }
        if (pos == std::string::npos) throw LakeError("bad predicate: " + s);
        std::string col = trim(s.substr(0, pos)), lit = trim(s.substr(pos + op.size()));
        Pred p;
        for (size_t i = 0; i < schema.size(); ++i)
            if (schema[i].name == col) p.col = int(i);
        if (p.col < 0) throw LakeError("unknown column in predicate: " + col);
        p.op = op == "=" ? Op::Eq : op == "!=" || op == "<>" ? Op::Ne : op == "<" ? Op::Lt
             : op == "<=" ? Op::Le : op == ">" ? Op::Gt : Op::Ge;
        bool quoted = lit.size() >= 2 && lit.front() == '\'' && lit.back() == '\'';
        std::string body = quoted ? lit.substr(1, lit.size() - 2) : lit;
        switch (schema[size_t(p.col)].type) {
            case LType::String: p.lit = body; break;
            case LType::Bool: p.lit = lower(body) == "true"; break;
            case LType::Float:
            case LType::Double: p.lit = std::stod(body); break;
            case LType::Date:
                if (body.size() == 10 && body[4] == '-') {
                    p.lit = days_from_civil(std::stoi(body.substr(0, 4)), unsigned(std::stoi(body.substr(5, 2))),
                                            unsigned(std::stoi(body.substr(8, 2))));
                    break;
                }
                [[fallthrough]];
            default: p.lit = int64_t(std::stoll(body)); break;
        }
        out.push_back(std::move(p));
    }
    return out;
}

}  // namespace lake
