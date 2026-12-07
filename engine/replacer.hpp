// Page replacement policies for the buffer pool: CLOCK, LRU, LRU-K.
//
// The pool serialises evict()/remove() (and access() too, except for CLOCK).
// Pins are not tracked here: evict() proposes candidates in policy order and the
// pool's `claim` callback accepts one only if it is unpinned (atomically, under
// that page's shard lock). So the hot path never has to tell the replacer that
// a frame became pinned or unpinned.
#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace nrdb {

using frame_id_t = uint32_t;
using Claim = std::function<bool(frame_id_t)>;   // true = frame was free to evict and is now detached

class Replacer {
public:
    virtual ~Replacer() = default;
    virtual void access(frame_id_t f) = 0;                       // page in frame f was used
    virtual std::optional<frame_id_t> evict(const Claim& claim) = 0;
    virtual void remove(frame_id_t f) = 0;                       // frame holds no page now
    // True if access() may run concurrently with everything (no pool lock needed).
    virtual bool lock_free_access() const { return false; }
};

// CLOCK (second chance): a reference bit per frame and a sweeping hand.
// access() is a single atomic store, which is why CLOCK needs no lock on a hit.
class ClockReplacer : public Replacer {
public:
    explicit ClockReplacer(size_t n) : n_(n), ref_(new std::atomic<uint8_t>[n]) {
        for (size_t i = 0; i < n; ++i) ref_[i].store(0, std::memory_order_relaxed);
    }
    void access(frame_id_t f) override { ref_[f].store(1, std::memory_order_relaxed); }
    void remove(frame_id_t f) override { ref_[f].store(0, std::memory_order_relaxed); }
    bool lock_free_access() const override { return true; }
    std::optional<frame_id_t> evict(const Claim& claim) override {
        for (size_t step = 0; step < 2 * n_ + 1; ++step) {   // two sweeps clear all bits
            frame_id_t f = hand_;
            hand_ = frame_id_t((hand_ + 1) % n_);
            if (ref_[f].exchange(0, std::memory_order_relaxed)) continue;
            if (claim(f)) return f;
        }
        return std::nullopt;
    }

private:
    size_t n_;
    std::unique_ptr<std::atomic<uint8_t>[]> ref_;
    frame_id_t hand_ = 0;
};

// LRU: a recency list, most recent at the front.
class LruReplacer : public Replacer {
public:
    explicit LruReplacer(size_t n) : pos_(n), in_(n, 0) {}
    void access(frame_id_t f) override {
        if (in_[f]) order_.erase(pos_[f]);
        order_.push_front(f);
        pos_[f] = order_.begin();
        in_[f] = 1;
    }
    void remove(frame_id_t f) override {
        if (in_[f]) order_.erase(pos_[f]);
        in_[f] = 0;
    }
    std::optional<frame_id_t> evict(const Claim& claim) override {
        for (auto it = order_.rbegin(); it != order_.rend(); ++it) {
            frame_id_t f = *it;
            if (claim(f)) { remove(f); return f; }
        }
        return std::nullopt;
    }

private:
    std::list<frame_id_t> order_;
    std::vector<std::list<frame_id_t>::iterator> pos_;
    std::vector<uint8_t> in_;
};

// LRU-K: evict the frame whose K-th most recent access is oldest. Frames with
// fewer than K accesses have "infinite" distance and go first (oldest first).
// This is what makes it scan resistant: a page touched once by a sequential
// scan never displaces a page that has been touched twice.
// Simplification: history lives with the frame and is dropped on eviction.
class LruKReplacer : public Replacer {
public:
    LruKReplacer(size_t n, size_t k) : k_(k), hist_(n), young_pos_(n) {}
    void access(frame_id_t f) override {
        auto& h = hist_[f];
        if (h.size() >= k_) old_.erase({h.front(), f});
        else if (!h.empty()) young_.erase(young_pos_[f]);
        h.push_back(++clock_);
        if (h.size() > k_) h.erase(h.begin());
        if (h.size() >= k_) old_.insert({h.front(), f});
        else { young_.push_back(f); young_pos_[f] = std::prev(young_.end()); }
    }
    void remove(frame_id_t f) override {
        auto& h = hist_[f];
        if (h.size() >= k_) old_.erase({h.front(), f});
        else if (!h.empty()) young_.erase(young_pos_[f]);
        h.clear();
    }
    std::optional<frame_id_t> evict(const Claim& claim) override {
        // young_ is ordered by first access; old_ by K-th most recent access.
        for (auto it = young_.begin(); it != young_.end(); ++it)
            if (claim(*it)) { frame_id_t f = *it; remove(f); return f; }
        for (auto it = old_.begin(); it != old_.end(); ++it)
            if (claim(it->second)) { frame_id_t f = it->second; remove(f); return f; }
        return std::nullopt;
    }

private:
    size_t k_;
    uint64_t clock_ = 0;
    std::vector<std::vector<uint64_t>> hist_;           // last <= K access times
    std::list<frame_id_t> young_;                        // < K accesses
    std::vector<std::list<frame_id_t>::iterator> young_pos_;
    std::set<std::pair<uint64_t, frame_id_t>> old_;      // keyed by K-th recent access
};

inline std::unique_ptr<Replacer> make_replacer(const std::string& name, size_t frames) {
    if (name == "clock") return std::make_unique<ClockReplacer>(frames);
    if (name == "lru") return std::make_unique<LruReplacer>(frames);
    if (name == "lru2") return std::make_unique<LruKReplacer>(frames, 2);
    throw std::invalid_argument("unknown replacer: " + name);
}

}  // namespace nrdb
