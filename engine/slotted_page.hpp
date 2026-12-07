// Slotted page: variable-length records in one 8 KiB page.
//
//   +--------+-----------------+------------------>      <----------------+
//   | header | slot 0 | slot 1 | ...  free space ...  | tuple 1 | tuple 0 |
//   +--------+-----------------+------------------------------------------+
//   header: u16 nslots, u16 free_end, u32 next_page (heap chain)
//   slot:   u16 offset, u16 length   (offset 0 = deleted)
//
// The slot array grows up from the header, tuple bytes grow down from the end.
// A record's slot number never changes, so Rid{page, slot} stays valid even if
// the bytes move. (This version never compacts, so they never move.)
#pragma once
#include <cstring>
#include <optional>
#include <string_view>

#include "common.hpp"

namespace nrdb {

class SlottedPage {
public:
    static constexpr size_t kHeader = 8;
    static constexpr size_t kSlot = 4;

    explicit SlottedPage(char* d) : d_(d) {}

    static void init(char* d) {
        std::memset(d, 0, kHeader);
        set_free_end(d, kPageSize);
        put32(d + 4, kInvalidPage);
    }

    uint16_t nslots() const { return get16(d_); }
    size_t free_end() const { return free_end_of(d_); }
    size_t free_space() const { return free_end() - (kHeader + kSlot * nslots()); }
    page_id_t next() const { return get32(d_ + 4); }
    void set_next(page_id_t p) { put32(d_ + 4, p); }

    // Returns the slot, or nullopt if the record does not fit.
    std::optional<uint16_t> insert(std::string_view rec) {
        if (rec.size() == 0 || rec.size() + kSlot > free_space()) return std::nullopt;
        uint16_t slot = nslots();
        size_t off = free_end() - rec.size();
        std::memcpy(d_ + off, rec.data(), rec.size());
        set_free_end(d_, off);
        put16(slot_at(slot), uint16_t(off));
        put16(slot_at(slot) + 2, uint16_t(rec.size()));
        put16(d_, uint16_t(slot + 1));
        return slot;
    }

    // Empty view if the slot is out of range or deleted.
    std::string_view get(uint16_t slot) const {
        if (slot >= nslots()) return {};
        uint16_t off = get16(slot_at(slot));
        if (off == 0) return {};
        return {d_ + off, get16(slot_at(slot) + 2)};
    }

    // In-place update; only records of the same or smaller size (no relocation).
    bool update(uint16_t slot, std::string_view rec) {
        std::string_view old = get(slot);
        if (old.empty() || rec.size() > old.size() || rec.empty()) return false;
        std::memcpy(const_cast<char*>(old.data()), rec.data(), rec.size());
        put16(slot_at(slot) + 2, uint16_t(rec.size()));
        return true;
    }

    void erase(uint16_t slot) {
        if (slot < nslots()) put16(slot_at(slot), 0);
    }

private:
    char* slot_at(uint16_t s) const { return d_ + kHeader + kSlot * s; }
    static uint16_t get16(const char* p) { uint16_t v; std::memcpy(&v, p, 2); return v; }
    static uint32_t get32(const char* p) { uint32_t v; std::memcpy(&v, p, 4); return v; }
    static void put16(char* p, uint16_t v) { std::memcpy(p, &v, 2); }
    static void put32(char* p, uint32_t v) { std::memcpy(p, &v, 4); }
    // free_end can be 8192, which does not fit in u16: store it minus one.
    static size_t free_end_of(const char* d) { return size_t(get16(d + 2)) + 1; }
    static void set_free_end(char* d, size_t v) { put16(d + 2, uint16_t(v - 1)); }

    char* d_;
};

}  // namespace nrdb
