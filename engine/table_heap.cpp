#include "table_heap.hpp"

namespace nrdb {

TableHeap::TableHeap(BufferPool& bp) : bp_(bp) {
    WritePage p = bp_.write_new(&first_);
    SlottedPage::init(p.data());
    last_ = first_;
    pages_ = 1;
}

Rid TableHeap::insert(std::string_view rec) {
    if (rec.size() + SlottedPage::kSlot + SlottedPage::kHeader > kPageSize)
        throw DbError("record larger than a page");
    std::lock_guard g(insert_mu_);
    {
        WritePage last = bp_.write(last_);
        if (auto slot = SlottedPage(last.data()).insert(rec)) return {last_, *slot};
    }
    // Full: build the new page first, then link it. Never holding two page
    // latches here keeps the latch order trivial (insert_mu_ makes us the only
    // inserter, and scanners don't see the new page until it is linked).
    page_id_t id;
    uint16_t slot;
    {
        WritePage fresh = bp_.write_new(&id);
        SlottedPage::init(fresh.data());
        slot = *SlottedPage(fresh.data()).insert(rec);
    }
    {
        WritePage last = bp_.write(last_);
        SlottedPage(last.data()).set_next(id);
    }
    last_ = id;
    ++pages_;
    return {id, slot};
}

std::string TableHeap::get(Rid rid) {
    ReadPage p = bp_.read(rid.page);
    std::string_view v = SlottedPage(const_cast<char*>(p.data())).get(rid.slot);
    return std::string(v);
}

bool TableHeap::update(Rid rid, std::string_view rec) {
    WritePage p = bp_.write(rid.page);
    return SlottedPage(p.data()).update(rid.slot, rec);
}

void TableHeap::scan(const std::function<bool(Rid, std::string_view)>& fn) {
    page_id_t pid = first_;
    while (pid != kInvalidPage) {
        ReadPage p = bp_.read(pid);
        SlottedPage sp(const_cast<char*>(p.data()));
        for (uint16_t s = 0; s < sp.nslots(); ++s) {
            std::string_view v = sp.get(s);
            if (!v.empty() && !fn({pid, s}, v)) return;
        }
        pid = sp.next();
    }
}

page_id_t TableHeap::read_page(page_id_t pid, std::vector<std::string>& out) {
    ReadPage p = bp_.read(pid);
    SlottedPage sp(const_cast<char*>(p.data()));
    for (uint16_t s = 0; s < sp.nslots(); ++s) {
        std::string_view v = sp.get(s);
        if (!v.empty()) out.emplace_back(v);
    }
    return sp.next();
}

}  // namespace nrdb
