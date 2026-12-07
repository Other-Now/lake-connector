#include "buffer_pool.hpp"

#include <cstring>

namespace nrdb {

BufferPool::BufferPool(size_t frames, DiskManager& disk, std::unique_ptr<Replacer> replacer)
    : n_(frames), disk_(disk), frames_(new Frame[frames]), replacer_(std::move(replacer)),
      lock_free_access_(replacer_->lock_free_access()), shards_(new Shard[kShards]) {
    free_.reserve(frames);
    for (size_t i = frames; i-- > 0;) free_.push_back(frame_id_t(i));
}

BufferPool::~BufferPool() { flush_all(); }

void BufferPool::touch(frame_id_t f) {
    if (lock_free_access_) {
        replacer_->access(f);
    } else {
        std::lock_guard g(repl_mu_);
        replacer_->access(f);
    }
}

Frame* BufferPool::try_hit(page_id_t id) {
    Shard& s = shard(id);
    frame_id_t fid;
    {
        std::lock_guard g(s.mu);
        auto it = s.map.find(id);
        if (it == s.map.end()) return nullptr;
        fid = it->second;
        frames_[fid].pin.fetch_add(1);    // under the shard lock: the evictor checks pin under it too
    }
    hits_.fetch_add(1, std::memory_order_relaxed);
    touch(fid);
    return &frames_[fid];
}

Frame* BufferPool::take_frame() {
    frame_id_t fid;
    if (!free_.empty()) {
        fid = free_.back();
        free_.pop_back();
    } else {
        // A frame may be evicted only if nobody has it pinned. Check that and
        // unmap the page atomically with respect to hits, under its shard lock.
        Claim claim = [&](frame_id_t f) {
            Frame& fr = frames_[f];
            if (fr.page == kInvalidPage) return false;
            Shard& s = shard(fr.page);
            std::lock_guard g(s.mu);
            if (fr.pin.load() != 0) return false;
            s.map.erase(fr.page);
            return true;
        };
        std::optional<frame_id_t> victim;
        {
            std::lock_guard g(repl_mu_);
            victim = replacer_->evict(claim);
        }
        if (!victim) throw DbError("buffer pool: all frames pinned");
        fid = *victim;
        Frame& f = frames_[fid];
        // Unmapped now, and miss_mu_ keeps any reader of this page waiting
        // until the write-back below has reached the disk.
        if (f.dirty.load()) disk_.write(f.page, f.data);
    }
    Frame& f = frames_[fid];
    f.page = kInvalidPage;
    f.dirty.store(false);
    return &f;
}

void BufferPool::map_frame(Frame* f, page_id_t id) {
    f->page = id;
    f->pin.store(1);
    Shard& s = shard(id);
    {
        std::lock_guard g(s.mu);
        s.map[id] = frame_id_t(f - frames_.get());
    }
    touch(frame_id_t(f - frames_.get()));
}

Frame* BufferPool::fetch(page_id_t id) {
    if (Frame* f = try_hit(id)) return f;
    std::lock_guard g(miss_mu_);
    if (Frame* f = try_hit(id)) return f;     // another thread loaded it meanwhile
    misses_.fetch_add(1, std::memory_order_relaxed);
    Frame* f = take_frame();
    disk_.read(id, f->data);
    map_frame(f, id);
    return f;
}

Frame* BufferPool::create(page_id_t* id_out) {
    std::lock_guard g(miss_mu_);
    Frame* f = take_frame();
    page_id_t id = disk_.allocate();
    std::memset(f->data, 0, kPageSize);
    f->dirty.store(true);
    map_frame(f, id);
    *id_out = id;
    return f;
}

void BufferPool::flush_all() {
    std::lock_guard g(miss_mu_);
    for (size_t i = 0; i < n_; ++i) {
        Frame& f = frames_[i];
        if (f.page != kInvalidPage && f.dirty.load()) {
            disk_.write(f.page, f.data);
            f.dirty.store(false);
        }
    }
}

}  // namespace nrdb
