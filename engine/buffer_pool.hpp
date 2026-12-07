// BufferPool: caches disk pages in a fixed set of in-memory frames.
//
// Two different "locks" protect a page, and they are not the same thing:
//  * the pin count stops the frame from being evicted;
//  * the frame latch (a reader/writer latch) protects the page bytes.
// fetch() pins, then the caller latches. A pinned frame is never evicted, so a
// thread holding a latch always holds a pin too.
//
// Concurrency (the first version had one mutex for everything, and a B+ tree
// got *slower* with every thread added; see README):
//  * page table split into 64 shards, each with its own mutex. A hit locks one
//    shard just long enough to find the frame and bump its pin count;
//  * pin counts and dirty flags are atomics, so unpin takes no lock;
//  * with CLOCK a hit only sets an atomic reference bit. LRU / LRU-2 must
//    reorder a list on every hit, so they take the replacer mutex there;
//  * misses and evictions are serialised by miss_mu_. The evictor claims a
//    victim under the victim page's shard lock, and only if its pin count is 0;
//    a hit increments the pin count under that same lock, so the two can't race.
// Lock order: miss_mu_ -> repl_mu_ -> one shard mutex. A hit holds only a shard
// mutex (then, separately, repl_mu_ for LRU), so there is no cycle.
#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

#include "common.hpp"
#include "disk.hpp"
#include "replacer.hpp"

namespace nrdb {

struct Frame {
    alignas(64) char data[kPageSize];
    page_id_t page = kInvalidPage;        // changes only while unpinned and unmapped
    std::atomic<int> pin{0};
    std::atomic<bool> dirty{false};
    std::shared_mutex latch;
};

class BufferPool;

// RAII handles: pinned + latched page; destruction unlatches then unpins.
class ReadPage {
public:
    ReadPage() = default;
    ReadPage(BufferPool* bp, Frame* f) : bp_(bp), f_(f) {}
    ReadPage(ReadPage&& o) noexcept : bp_(o.bp_), f_(o.f_) { o.f_ = nullptr; }
    ReadPage& operator=(ReadPage&& o) noexcept {
        if (this != &o) { release(); bp_ = o.bp_; f_ = o.f_; o.f_ = nullptr; }
        return *this;
    }
    ~ReadPage() { release(); }
    void release();
    const char* data() const { return f_->data; }
    page_id_t id() const { return f_->page; }
    explicit operator bool() const { return f_ != nullptr; }

private:
    BufferPool* bp_ = nullptr;
    Frame* f_ = nullptr;
};

class WritePage {
public:
    WritePage() = default;
    WritePage(BufferPool* bp, Frame* f) : bp_(bp), f_(f) {}
    WritePage(WritePage&& o) noexcept : bp_(o.bp_), f_(o.f_) { o.f_ = nullptr; }
    WritePage& operator=(WritePage&& o) noexcept {
        if (this != &o) { release(); bp_ = o.bp_; f_ = o.f_; o.f_ = nullptr; }
        return *this;
    }
    ~WritePage() { release(); }
    void release();
    char* data() { return f_->data; }
    const char* data() const { return f_->data; }
    page_id_t id() const { return f_->page; }
    explicit operator bool() const { return f_ != nullptr; }

private:
    BufferPool* bp_ = nullptr;
    Frame* f_ = nullptr;
};

class BufferPool {
public:
    static constexpr size_t kShards = 64;

    BufferPool(size_t frames, DiskManager& disk, std::unique_ptr<Replacer> replacer);
    ~BufferPool();

    // Pin a page (reading it from disk on a miss). Throws if every frame is pinned.
    Frame* fetch(page_id_t id);
    // Allocate a new zeroed page and pin it.
    Frame* create(page_id_t* id_out);
    void unpin(Frame* f, bool dirty) {
        if (dirty) f->dirty.store(true);
        f->pin.fetch_sub(1);
    }

    ReadPage read(page_id_t id) { Frame* f = fetch(id); f->latch.lock_shared(); return {this, f}; }
    WritePage write(page_id_t id) { Frame* f = fetch(id); f->latch.lock(); return {this, f}; }
    WritePage write_new(page_id_t* id) { Frame* f = create(id); f->latch.lock(); return {this, f}; }

    void flush_all();     // call when no other thread uses the pool
    size_t size() const { return n_; }
    uint64_t hits() const { return hits_.load(); }
    uint64_t misses() const { return misses_.load(); }
    void reset_stats() { hits_ = 0; misses_ = 0; }

private:
    struct alignas(64) Shard {
        std::mutex mu;
        std::unordered_map<page_id_t, frame_id_t> map;
    };
    Shard& shard(page_id_t id) { return shards_[mix64(id) % kShards]; }
    Frame* try_hit(page_id_t id);
    void touch(frame_id_t f);
    Frame* take_frame();        // caller holds miss_mu_
    void map_frame(Frame* f, page_id_t id);

    size_t n_;
    DiskManager& disk_;
    std::unique_ptr<Frame[]> frames_;
    std::unique_ptr<Replacer> replacer_;
    bool lock_free_access_;
    std::unique_ptr<Shard[]> shards_;
    std::mutex miss_mu_;            // misses, page creation, eviction, free list
    std::mutex repl_mu_;            // replacer state
    std::vector<frame_id_t> free_;
    std::atomic<uint64_t> hits_{0}, misses_{0};
};

inline void ReadPage::release() {
    if (!f_) return;
    f_->latch.unlock_shared();
    bp_->unpin(f_, false);
    f_ = nullptr;
}
inline void WritePage::release() {
    if (!f_) return;
    f_->latch.unlock();
    bp_->unpin(f_, true);
    f_ = nullptr;
}

}  // namespace nrdb
