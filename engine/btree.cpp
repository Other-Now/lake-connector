#include "btree.hpp"

#include <algorithm>
#include <cstring>
#include <mutex>
#include <optional>
#include <vector>

namespace nrdb {

namespace {

// Node layout: [0] u8 level (0 = leaf), [2..3] u16 count, [4..7] u32 next leaf,
// then keys at offset 8. Internal nodes keep child page ids after the key array.
// An internal node with n keys has n+1 children; child i covers [key i-1, key i).
struct Node {
    char* d;
    int level() const { return uint8_t(d[0]); }
    bool leaf() const { return level() == 0; }
    void set_level(int l) { d[0] = char(l); }
    int count() const { uint16_t c; std::memcpy(&c, d + 2, 2); return c; }
    void set_count(int c) { uint16_t v = uint16_t(c); std::memcpy(d + 2, &v, 2); }
    page_id_t next() const { page_id_t p; std::memcpy(&p, d + 4, 4); return p; }
    void set_next(page_id_t p) { std::memcpy(d + 4, &p, 4); }
    BKey* keys() const { return reinterpret_cast<BKey*>(d + 8); }
    page_id_t* kids() const {
        return reinterpret_cast<page_id_t*>(d + 8 + sizeof(BKey) * BPlusTree::kInternalCap);
    }
    int child_index(BKey k) const { return int(std::upper_bound(keys(), keys() + count(), k) - keys()); }
    int lower(BKey k) const { return int(std::lower_bound(keys(), keys() + count(), k) - keys()); }
};

Node node(const ReadPage& p) { return Node{const_cast<char*>(p.data())}; }
Node node(WritePage& p) { return Node{p.data()}; }

struct Carry {          // result of a split: separator key and the new right page
    BKey sep;
    page_id_t right;
};

// Inserts k into a leaf that has room for one more key (count <= max).
// Splits if it then holds more than max keys.
std::optional<Carry> leaf_insert(BufferPool& bp, Node n, BKey k, int max_leaf) {
    int pos = n.lower(k), c = n.count();
    std::memmove(n.keys() + pos + 1, n.keys() + pos, sizeof(BKey) * (c - pos));
    n.keys()[pos] = k;
    n.set_count(++c);
    if (c <= max_leaf) return std::nullopt;
    page_id_t rid;
    WritePage rp = bp.write_new(&rid);
    Node r = node(rp);
    int mid = c / 2;
    r.set_level(0);
    r.set_count(c - mid);
    std::memcpy(r.keys(), n.keys() + mid, sizeof(BKey) * (c - mid));
    r.set_next(n.next());
    n.set_next(rid);
    n.set_count(mid);
    return Carry{r.keys()[0], rid};
}

// Inserts separator + right child after child `idx` of an internal node.
std::optional<Carry> internal_insert(BufferPool& bp, Node n, int idx, Carry in, int max_int) {
    int c = n.count();
    std::memmove(n.keys() + idx + 1, n.keys() + idx, sizeof(BKey) * (c - idx));
    std::memmove(n.kids() + idx + 2, n.kids() + idx + 1, sizeof(page_id_t) * (c - idx));
    n.keys()[idx] = in.sep;
    n.kids()[idx + 1] = in.right;
    n.set_count(++c);
    if (c <= max_int) return std::nullopt;
    page_id_t rid;
    WritePage rp = bp.write_new(&rid);
    Node r = node(rp);
    int mid = c / 2;                       // keys[mid] moves up
    r.set_level(n.level());
    r.set_count(c - mid - 1);
    r.set_next(kInvalidPage);
    std::memcpy(r.keys(), n.keys() + mid + 1, sizeof(BKey) * (c - mid - 1));
    std::memcpy(r.kids(), n.kids() + mid + 1, sizeof(page_id_t) * (c - mid));
    n.set_count(mid);
    return Carry{n.keys()[mid], rid};
}

bool contains_exact(Node n, BKey k) {
    int pos = n.lower(k);
    return pos < n.count() && n.keys()[pos] == k;
}

}  // namespace

BPlusTree::BPlusTree(BufferPool& bp, LatchMode mode, int max_leaf, int max_internal)
    : bp_(bp), mode_(mode),
      max_leaf_(max_leaf > 0 ? std::min(max_leaf, kLeafCap - 1) : kLeafCap - 1),
      max_internal_(max_internal > 0 ? std::min(max_internal, kInternalCap - 1) : kInternalCap - 1) {
    if (max_leaf_ < 3 || max_internal_ < 3) throw DbError("btree fanout must be >= 3");
    WritePage p = bp_.write_new(&root_);
    Node n = node(p);
    n.set_level(0);
    n.set_count(0);
    n.set_next(kInvalidPage);
}

bool BPlusTree::insert(BKey k) {
    switch (mode_) {
        case LatchMode::Global: {
            std::unique_lock g(global_);
            return insert_pessimistic(k);
        }
        case LatchMode::Pessimistic: return insert_pessimistic(k);
        case LatchMode::Optimistic: return insert_optimistic(k);
    }
    return false;
}

bool BPlusTree::insert_pessimistic(BKey k) {
    std::unique_lock rl(root_latch_);
    struct Step { WritePage page; int idx; };
    std::vector<Step> path;              // write-latched nodes that may still split
    page_id_t pid = root_;
    for (;;) {
        WritePage p = bp_.write(pid);
        Node n = node(p);
        bool safe = n.count() < (n.leaf() ? max_leaf_ : max_internal_);
        if (safe) {                      // nothing above can change: let go of it
            path.clear();
            if (rl.owns_lock()) rl.unlock();
        }
        if (n.leaf()) { path.push_back({std::move(p), -1}); break; }
        int idx = n.child_index(k);
        pid = n.kids()[idx];
        path.push_back({std::move(p), idx});
    }
    Node leaf = node(path.back().page);
    if (contains_exact(leaf, k)) return false;
    std::optional<Carry> carry = leaf_insert(bp_, leaf, k, max_leaf_);
    for (int i = int(path.size()) - 2; carry && i >= 0; --i)
        carry = internal_insert(bp_, node(path[i].page), path[i].idx, *carry, max_internal_);
    if (carry) {                         // the root itself split: grow the tree
        page_id_t nid;
        WritePage np = bp_.write_new(&nid);
        Node r = node(np);
        r.set_level(root_level_ + 1);
        r.set_count(1);
        r.set_next(kInvalidPage);
        r.keys()[0] = carry->sep;
        r.kids()[0] = root_;
        r.kids()[1] = carry->right;
        root_ = nid;                     // still under the exclusive root latch
        ++root_level_;
    }
    return true;
}

bool BPlusTree::insert_optimistic(BKey k) {
    WritePage leaf;
    {
        std::shared_lock rl(root_latch_);
        if (root_level_ == 0) {
            leaf = bp_.write(root_);
        } else {
            ReadPage cur = bp_.read(root_);
            rl.unlock();
            for (;;) {
                Node n = node(cur);
                page_id_t child = n.kids()[n.child_index(k)];
                if (n.level() == 1) { leaf = bp_.write(child); break; }
                ReadPage nx = bp_.read(child);
                cur = std::move(nx);     // crab: child latched, now drop parent
            }
        }
    }
    Node n = node(leaf);
    if (contains_exact(n, k)) return false;
    if (n.count() < max_leaf_) {         // will not split: done with only the leaf
        leaf_insert(bp_, n, k, max_leaf_);
        return true;
    }
    leaf.release();
    restarts_.fetch_add(1, std::memory_order_relaxed);
    return insert_pessimistic(k);
}

ReadPage BPlusTree::find_leaf_read(BKey k) {
    std::shared_lock rl(root_latch_);
    ReadPage cur = bp_.read(root_);
    rl.unlock();
    while (!node(cur).leaf()) {
        Node n = node(cur);
        ReadPage nx = bp_.read(n.kids()[n.child_index(k)]);
        cur = std::move(nx);
    }
    return cur;
}

bool BPlusTree::contains(BKey k) {
    std::shared_lock<std::shared_mutex> g;
    if (mode_ == LatchMode::Global) g = std::shared_lock(global_);
    ReadPage leaf = find_leaf_read(k);
    return contains_exact(node(leaf), k);
}

void BPlusTree::scan(BKey lo, BKey hi, const std::function<bool(const BKey&)>& fn) {
    std::shared_lock<std::shared_mutex> g;
    if (mode_ == LatchMode::Global) g = std::shared_lock(global_);
    ReadPage leaf = find_leaf_read(lo);
    int pos = node(leaf).lower(lo);
    for (;;) {
        Node n = node(leaf);
        for (; pos < n.count(); ++pos) {
            if (hi < n.keys()[pos]) return;
            if (!fn(n.keys()[pos])) return;
        }
        if (n.next() == kInvalidPage) return;
        ReadPage nx = bp_.read(n.next());   // latch right sibling before letting go
        leaf = std::move(nx);
        pos = 0;
    }
}

int BPlusTree::height() {
    std::shared_lock rl(root_latch_);
    return root_level_ + 1;
}

size_t BPlusTree::verify() {
    // Recursive check of order, bounds, levels and fill; then the leaf chain.
    size_t keys = 0;
    page_id_t leftmost = kInvalidPage;
    std::function<void(page_id_t, int, const BKey*, const BKey*)> walk =
        [&](page_id_t pid, int level, const BKey* lo, const BKey* hi) {
            ReadPage p = bp_.read(pid);
            Node n = node(p);
            if (n.level() != level) throw DbError("btree: wrong level");
            int c = n.count();
            for (int i = 0; i < c; ++i) {
                if (i && !(n.keys()[i - 1] < n.keys()[i])) throw DbError("btree: keys out of order");
                if (lo && n.keys()[i] < *lo) throw DbError("btree: key below separator");
                if (hi && !(n.keys()[i] < *hi)) throw DbError("btree: key above separator");
            }
            if (n.leaf()) {
                if (leftmost == kInvalidPage) leftmost = pid;
                keys += size_t(c);
                return;
            }
            if (c < 1) throw DbError("btree: empty internal node");
            std::vector<page_id_t> kids(n.kids(), n.kids() + c + 1);
            std::vector<BKey> ks(n.keys(), n.keys() + c);
            p.release();
            for (int i = 0; i <= c; ++i)
                walk(kids[i], level - 1, i ? &ks[i - 1] : lo, i < c ? &ks[i] : hi);
        };
    walk(root_, root_level_, nullptr, nullptr);
    size_t chain = 0;
    std::optional<BKey> prev;
    for (page_id_t pid = leftmost; pid != kInvalidPage;) {
        ReadPage p = bp_.read(pid);
        Node n = node(p);
        for (int i = 0; i < n.count(); ++i) {
            if (prev && !(*prev < n.keys()[i])) throw DbError("btree: leaf chain out of order");
            prev = n.keys()[i];
            ++chain;
        }
        pid = n.next();
    }
    if (chain != keys) throw DbError("btree: leaf chain misses keys");
    return keys;
}

}  // namespace nrdb
