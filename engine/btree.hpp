// B+ tree index on buffer-pool pages.
//
// Keys are (value, rid) pairs, so duplicate column values are fine: the rid makes
// every key unique. Leaves hold the keys and are chained left to right for range
// scans. Inserts and lookups only: there is no delete (no merge/redistribute).
//
// Concurrency, selected per tree (see LatchMode):
//  * Global:      one tree-wide reader/writer lock. Inserts are serialised.
//  * Pessimistic: latch crabbing. Writers take write latches top-down and release
//                 all ancestors once the current node is "safe" (cannot split).
//                 Every insert still write-latches the root first.
//  * Optimistic:  writers read-latch down to the leaf and write-latch only the
//                 leaf. If the leaf could split, they release and retry
//                 pessimistically. Most inserts never write-latch the root.
// Readers always crab with read latches: latch child, then release parent.
#pragma once
#include <atomic>
#include <compare>
#include <functional>
#include <shared_mutex>

#include "buffer_pool.hpp"

namespace nrdb {

struct BKey {
    int64_t v;
    uint64_t rid;
    auto operator<=>(const BKey&) const = default;
};

enum class LatchMode { Global, Pessimistic, Optimistic };

class BPlusTree {
public:
    static constexpr int kLeafCap = int((kPageSize - 8) / sizeof(BKey));   // 511
    static constexpr int kInternalCap = 408;  // 8 + 16*408 + 4*409 <= 8192

    // max_leaf / max_internal: keys per node before a split. 0 = as many as fit.
    // Tests use tiny values (e.g. 4) to force deep trees.
    explicit BPlusTree(BufferPool& bp, LatchMode mode = LatchMode::Optimistic,
                       int max_leaf = 0, int max_internal = 0);

    bool insert(BKey k);     // false if the exact key is already present
    bool contains(BKey k);
    // Calls fn for every key in [lo, hi] in order; fn returns false to stop.
    void scan(BKey lo, BKey hi, const std::function<bool(const BKey&)>& fn);

    size_t verify();         // checks all invariants (single-threaded); returns key count
    int height();
    uint64_t restarts() const { return restarts_.load(); }   // optimistic -> pessimistic

private:
    bool insert_pessimistic(BKey k);
    bool insert_optimistic(BKey k);
    ReadPage find_leaf_read(BKey k);

    BufferPool& bp_;
    LatchMode mode_;
    int max_leaf_, max_internal_;
    std::shared_mutex global_;       // LatchMode::Global only
    std::shared_mutex root_latch_;   // protects root_ and root_level_
    page_id_t root_;
    int root_level_ = 0;
    std::atomic<uint64_t> restarts_{0};
};

}  // namespace nrdb
