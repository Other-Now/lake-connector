// Transactions on top of the lock manager: an in-memory undo log so an aborted
// transaction (e.g. a deadlock victim) can put back the rows it already changed.
// There is no WAL: this gives isolation and atomic abort, not durability.
#pragma once
#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "lock_manager.hpp"
#include "table_heap.hpp"

namespace nrdb {

class TxnManager {
public:
    explicit TxnManager(LockManager& lm) : lm_(lm) {}

    std::unique_ptr<Txn> begin() { return std::make_unique<Txn>(next_id_.fetch_add(1)); }

    // Write a row under an X lock, remembering the old bytes for abort.
    void write(Txn& t, TableHeap& heap, Rid rid, std::string_view rec, bool keep_undo = true) {
        lm_.lock(t, rid.pack(), LockMode::X);
        if (keep_undo) {
            std::string old = heap.get(rid);
            std::lock_guard g(mu_);
            undo_[t.id].push_back({&heap, rid, std::move(old)});
        }
        if (!heap.update(rid, rec)) throw DbError("update did not fit in place");
    }
    std::string read(Txn& t, TableHeap& heap, Rid rid, LockMode m = LockMode::S) {
        lm_.lock(t, rid.pack(), m);
        return heap.get(rid);
    }

    void commit(Txn& t) {
        drop_undo(t);
        lm_.release_all(t);          // strict 2PL: everything released at the end
    }
    void abort(Txn& t) {
        std::vector<Undo> log = take_undo(t);
        for (auto it = log.rbegin(); it != log.rend(); ++it) it->heap->update(it->rid, it->old);
        lm_.release_all(t);          // only after the undo, still holding X locks
    }

private:
    struct Undo {
        TableHeap* heap;
        Rid rid;
        std::string old;
    };
    std::vector<Undo> take_undo(Txn& t) {
        std::lock_guard g(mu_);
        auto it = undo_.find(t.id);
        if (it == undo_.end()) return {};
        std::vector<Undo> v = std::move(it->second);
        undo_.erase(it);
        return v;
    }
    void drop_undo(Txn& t) {
        std::lock_guard g(mu_);
        undo_.erase(t.id);
    }

    LockManager& lm_;
    std::atomic<txn_id_t> next_id_{1};
    std::mutex mu_;
    std::unordered_map<txn_id_t, std::vector<Undo>> undo_;
};

}  // namespace nrdb
