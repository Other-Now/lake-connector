// Row-level lock manager: shared/exclusive locks, strict two-phase locking,
// deadlock detection with a wait-for graph.
//
// * Strict 2PL: a transaction acquires locks as it goes and releases all of
//   them only at commit/abort (release_all). That is what makes the schedule
//   serialisable and keeps other transactions from reading uncommitted writes.
// * Each lock has a FIFO queue. A request is granted when it is compatible with
//   every request ahead of it and all of those are granted (no barging, so
//   writers are not starved by a stream of readers).
// * Upgrade S -> X: the holder waits until it is the only granted holder.
//   Only one upgrader per lock may wait; a second one is a guaranteed deadlock
//   (each waits for the other to drop its S lock) and is aborted on the spot.
// * A background thread wakes every `detect_interval`, builds the wait-for
//   graph (T1 -> T2 if T1 waits for a lock T2 holds or is queued ahead for in a
//   conflicting mode), and aborts the youngest transaction of every cycle.
#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <list>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common.hpp"

namespace nrdb {

using txn_id_t = uint64_t;
using LockId = uint64_t;        // e.g. Rid::pack(), or (table << 48) | rid
enum class LockMode { S, X };

struct TxnAborted : std::runtime_error {
    TxnAborted() : std::runtime_error("transaction aborted (deadlock victim)") {}
};

struct Txn {
    explicit Txn(txn_id_t i) : id(i) {}
    txn_id_t id;                                    // bigger = younger
    std::atomic<bool> aborted{false};
    std::vector<LockId> held;
    std::chrono::steady_clock::time_point wait_start;
};

class LockManager {
public:
    using clock = std::chrono::steady_clock;
    explicit LockManager(std::chrono::microseconds detect_interval = std::chrono::milliseconds(1));
    ~LockManager();

    void lock(Txn& t, LockId id, LockMode mode);    // blocks; throws TxnAborted
    void release_all(Txn& t);

    uint64_t deadlocks() const { return deadlocks_.load(); }
    // How long each victim had been waiting when the detector aborted it.
    std::vector<double> victim_wait_us();

private:
    struct Request {
        Txn* txn;
        LockMode mode;
        bool granted;
    };
    struct Queue {
        std::list<Request> reqs;
        std::condition_variable cv;
        Txn* upgrading = nullptr;
    };
    struct Waiting {
        Txn* txn;
        LockId lock;
    };

    bool grantable(const Queue& q, std::list<Request>::const_iterator it) const;
    void detector_loop();
    void detect_once();      // caller holds mu_

    std::mutex mu_;
    std::unordered_map<LockId, Queue> table_;
    std::unordered_map<txn_id_t, Waiting> waiting_;
    std::vector<double> victim_wait_us_;
    std::atomic<uint64_t> deadlocks_{0};

    std::chrono::microseconds interval_;
    std::mutex stop_mu_;
    std::condition_variable stop_cv_;
    bool stop_ = false;
    std::thread detector_;
};

}  // namespace nrdb
