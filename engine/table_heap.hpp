// TableHeap: an unordered table stored as a linked chain of slotted pages.
#pragma once
#include <functional>
#include <mutex>
#include <string>

#include "buffer_pool.hpp"
#include "slotted_page.hpp"

namespace nrdb {

class TableHeap {
public:
    explicit TableHeap(BufferPool& bp);

    Rid insert(std::string_view rec);
    std::string get(Rid rid);                      // empty if deleted / missing
    bool update(Rid rid, std::string_view rec);    // in place, same or smaller size
    // Visits every live record in heap order; stop early by returning false.
    void scan(const std::function<bool(Rid, std::string_view)>& fn);
    // Appends a copy of every live record on page `pid`; returns the next page.
    page_id_t read_page(page_id_t pid, std::vector<std::string>& out);

    page_id_t first_page() const { return first_; }
    size_t num_pages() const { return pages_; }

private:
    BufferPool& bp_;
    std::mutex insert_mu_;   // one inserter at a time (appends to the last page)
    page_id_t first_ = kInvalidPage, last_ = kInvalidPage;
    size_t pages_ = 0;
};

}  // namespace nrdb
