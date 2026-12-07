#include "lock_manager.hpp"

#include <algorithm>
#include <functional>
#include <unordered_set>

namespace nrdb {

namespace {
bool conflicts(LockMode a, LockMode b) { return a == LockMode::X || b == LockMode::X; }
}  // namespace

LockManager::LockManager(std::chrono::microseconds detect_interval) : interval_(detect_interval) {
    if (interval_.count() > 0) detector_ = std::thread([this] { detector_loop(); });
}

LockManager::~LockManager() {
    {
        std::lock_guard g(stop_mu_);
        stop_ = true;
    }
    stop_cv_.notify_all();
    if (detector_.joinable()) detector_.join();
}

bool LockManager::grantable(const Queue& q, std::list<Request>::const_iterator it) const {
    if (q.upgrading && q.upgrading != it->txn) return false;   // upgrader goes first
    for (auto r = q.reqs.begin(); r != it; ++r)
        if (!r->granted || conflicts(r->mode, it->mode)) return false;
    return true;
}

void LockManager::lock(Txn& t, LockId id, LockMode mode) {
    std::unique_lock lk(mu_);
    if (t.aborted) throw TxnAborted();
    Queue& q = table_[id];

    // Already holding it?
    for (auto it = q.reqs.begin(); it != q.reqs.end(); ++it) {
        if (it->txn != &t || !it->granted) continue;
        if (it->mode == LockMode::X || mode == LockMode::S) return;
        // S -> X upgrade.
        if (q.upgrading) {               // two upgraders wait for each other forever
            t.aborted = true;
            deadlocks_.fetch_add(1);
            victim_wait_us_.push_back(0.0);
            throw TxnAborted();
        }
        q.upgrading = &t;
        waiting_[t.id] = {&t, id};
        t.wait_start = clock::now();
        auto others_granted = [&] {
            for (auto& r : q.reqs)
                if (r.granted && r.txn != &t) return true;
            return false;
        };
        while (!t.aborted && others_granted()) q.cv.wait(lk);
        q.upgrading = nullptr;
        waiting_.erase(t.id);
        if (t.aborted) { q.cv.notify_all(); throw TxnAborted(); }
        it->mode = LockMode::X;
        // Keep granted requests as a prefix of the queue.
        q.reqs.splice(q.reqs.begin(), q.reqs, it);
        return;
    }

    q.reqs.push_back({&t, mode, false});
    auto it = std::prev(q.reqs.end());
    if (!grantable(q, it)) {
        waiting_[t.id] = {&t, id};
        t.wait_start = clock::now();
        while (!t.aborted && !grantable(q, it)) q.cv.wait(lk);
        waiting_.erase(t.id);
        if (t.aborted) {
            q.reqs.erase(it);
            if (q.reqs.empty() && !q.upgrading) table_.erase(id);
            else q.cv.notify_all();     // our request may have been blocking others
            throw TxnAborted();
        }
    }
    it->granted = true;
    t.held.push_back(id);
}

void LockManager::release_all(Txn& t) {
    std::lock_guard lk(mu_);
    for (LockId id : t.held) {
        auto qi = table_.find(id);
        if (qi == table_.end()) continue;
        Queue& q = qi->second;
        q.reqs.remove_if([&](const Request& r) { return r.txn == &t; });
        if (q.reqs.empty() && !q.upgrading) table_.erase(qi);
        else q.cv.notify_all();
    }
    t.held.clear();
}

std::vector<double> LockManager::victim_wait_us() {
    std::lock_guard lk(mu_);
    return victim_wait_us_;
}

void LockManager::detector_loop() {
    std::unique_lock sl(stop_mu_);
    while (!stop_) {
        stop_cv_.wait_for(sl, interval_);
        if (stop_) break;
        std::lock_guard lk(mu_);
        detect_once();
    }
}

void LockManager::detect_once() {
    if (waiting_.size() < 2) return;
    // Build edges: waiter -> each transaction it is waiting behind.
    std::unordered_map<txn_id_t, std::vector<txn_id_t>> edges;
    std::unordered_map<txn_id_t, Txn*> txns;
    for (auto& [tid, w] : waiting_) {
        if (w.txn->aborted) continue;
        txns[tid] = w.txn;
        Queue& q = table_.at(w.lock);
        auto& out = edges[tid];
        if (q.upgrading == w.txn) {
            for (auto& r : q.reqs)
                if (r.granted && r.txn != w.txn) out.push_back(r.txn->id);
            continue;
        }
        auto me = std::find_if(q.reqs.begin(), q.reqs.end(), [&](auto& r) { return r.txn == w.txn; });
        for (auto r = q.reqs.begin(); r != me; ++r)
            if (conflicts(r->mode, me->mode) || !r->granted) out.push_back(r->txn->id);
        if (q.upgrading && q.upgrading != w.txn) out.push_back(q.upgrading->id);
    }

    // Repeatedly find a cycle (DFS) and abort its youngest member.
    for (;;) {
        std::unordered_map<txn_id_t, int> color;    // 0 white, 1 on stack, 2 done
        std::vector<txn_id_t> stack, cycle;
        std::function<bool(txn_id_t)> dfs = [&](txn_id_t u) {
            color[u] = 1;
            stack.push_back(u);
            for (txn_id_t v : edges[u]) {
                if (!txns.count(v)) continue;       // v is running, not waiting
                if (color[v] == 1) {
                    cycle.assign(std::find(stack.begin(), stack.end(), v), stack.end());
                    return true;
                }
                if (color[v] == 0 && dfs(v)) return true;
            }
            stack.pop_back();
            color[u] = 2;
            return false;
        };
        bool found = false;
        std::vector<txn_id_t> order;
        for (auto& [tid, _] : txns) order.push_back(tid);
        std::sort(order.begin(), order.end());
        for (txn_id_t tid : order)
            if (color[tid] == 0 && dfs(tid)) { found = true; break; }
        if (!found) return;

        txn_id_t victim = *std::max_element(cycle.begin(), cycle.end());
        Txn* vt = txns[victim];
        vt->aborted = true;
        deadlocks_.fetch_add(1);
        victim_wait_us_.push_back(
            std::chrono::duration<double, std::micro>(clock::now() - vt->wait_start).count());
        table_.at(waiting_.at(victim).lock).cv.notify_all();
        txns.erase(victim);
        edges.erase(victim);
    }
}

}  // namespace nrdb
