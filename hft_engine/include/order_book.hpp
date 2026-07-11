#pragma once
#include "order.hpp"
#include "object_pool.hpp"
#include <vector>
#include <unordered_map>
#include <cstdint>
#include <algorithm>
#include <cassert>

namespace hft {

// A single price level: head/tail of an intrusive doubly linked list of
// order pool-indices, plus the aggregate resting quantity (handy for FOK
// liquidity checks without walking the list).
struct PriceLevel {
    int32_t  head = -1;
    int32_t  tail = -1;
    Quantity total_qty = 0;

    bool empty() const { return head == -1; }
};

// Flat-array order book for a single symbol.
//
// Design notes:
//  - Price is represented as an integer tick offset from min_price, so each
//    side of the book is just a contiguous std::vector<PriceLevel> indexed
//    by tick -> O(1) level lookup instead of O(log n) tree lookup.
//  - best_bid_/best_ask_ are tracked incrementally and only rescanned when
//    the best level empties out, so the common case (matching at the touch)
//    never scans the array.
//  - All order storage is index-based (ObjectPool<Order>), never raw
//    pointers, so orders are cache-friendly and the whole book can be
//    memcpy'd/snapshotted if needed for crash recovery.
class OrderBook {
public:
    OrderBook(Price min_price, Price max_price, size_t order_pool_capacity)
        : min_price_(min_price),
          max_price_(max_price),
          bids_(static_cast<size_t>(max_price - min_price + 1)),
          asks_(static_cast<size_t>(max_price - min_price + 1)),
          pool_(order_pool_capacity) {
        id_index_.reserve(order_pool_capacity);
        best_bid_tick_ = -1;                              // no bids
        best_ask_tick_ = static_cast<int64_t>(bids_.size()); // no asks
    }

    Price min_price() const { return min_price_; }
    Price max_price() const { return max_price_; }

    bool has_bid() const { return best_bid_tick_ >= 0; }
    bool has_ask() const { return best_ask_tick_ < static_cast<int64_t>(asks_.size()); }

    Price best_bid() const { return has_bid() ? tick_to_price(best_bid_tick_) : 0; }
    Price best_ask() const { return has_ask() ? tick_to_price(best_ask_tick_) : 0; }

    int64_t price_to_tick(Price p) const { return p - min_price_; }
    Price   tick_to_price(int64_t t) const { return t + min_price_; }

    // Total resting quantity available at or better than `price` on the
    // given side. Used by FOK to check liquidity before committing.
    Quantity liquidity_available(Side taker_side, Price limit_price, bool price_bound) const {
        Quantity total = 0;
        if (taker_side == Side::Buy) {
            // taker buys, so it eats asks from best_ask up to limit_price (if bounded)
            for (int64_t t = best_ask_tick_; t < static_cast<int64_t>(asks_.size()); ++t) {
                if (asks_[t].empty()) continue;
                if (price_bound && tick_to_price(t) > limit_price) break;
                total += asks_[t].total_qty;
            }
        } else {
            for (int64_t t = best_bid_tick_; t >= 0; --t) {
                if (bids_[t].empty()) continue;
                if (price_bound && tick_to_price(t) < limit_price) break;
                total += bids_[t].total_qty;
            }
        }
        return total;
    }

    ObjectPool<Order>& pool() { return pool_; }
    std::vector<PriceLevel>& bids() { return bids_; }
    std::vector<PriceLevel>& asks() { return asks_; }

    int32_t find_order_index(OrderId id) const {
        auto it = id_index_.find(id);
        return it == id_index_.end() ? -1 : it->second;
    }

    void register_order(OrderId id, int32_t pool_index) { id_index_[id] = pool_index; }
    void unregister_order(OrderId id) { id_index_.erase(id); }

    // Insert an order at the back of its price level's FIFO list (time
    // priority = arrival order). O(1).
    void push_to_level(Side side, Price price, int32_t idx) {
        int64_t tick = price_to_tick(price);
        PriceLevel& level = (side == Side::Buy) ? bids_[tick] : asks_[tick];
        Order& ord = pool_[idx];
        ord.prev = level.tail;
        ord.next = -1;
        if (level.tail != -1) pool_[level.tail].next = idx;
        level.tail = idx;
        if (level.head == -1) level.head = idx;
        level.total_qty += ord.quantity;

        if (side == Side::Buy) {
            if (tick > best_bid_tick_) best_bid_tick_ = tick;
        } else {
            if (tick < best_ask_tick_) best_ask_tick_ = tick;
        }
    }

    // Remove an order from its level's FIFO list. O(1). Caller supplies
    // side/price since the Order itself doesn't store them redundantly
    // beyond what's already on the struct.
    void remove_from_level(Side side, Price price, int32_t idx) {
        int64_t tick = price_to_tick(price);
        PriceLevel& level = (side == Side::Buy) ? bids_[tick] : asks_[tick];
        Order& ord = pool_[idx];

        if (ord.prev != -1) pool_[ord.prev].next = ord.next; else level.head = ord.next;
        if (ord.next != -1) pool_[ord.next].prev = ord.prev; else level.tail = ord.prev;
        level.total_qty -= ord.quantity;
        ord.prev = ord.next = -1;

        if (level.empty()) {
            if (side == Side::Buy && tick == best_bid_tick_) rescan_best_bid();
            if (side == Side::Sell && tick == best_ask_tick_) rescan_best_ask();
        }
    }

    void rescan_best_bid() {
        int64_t t = best_bid_tick_;
        while (t >= 0 && bids_[t].empty()) --t;
        best_bid_tick_ = t;
    }

    void rescan_best_ask() {
        int64_t t = best_ask_tick_;
        while (t < static_cast<int64_t>(asks_.size()) && asks_[t].empty()) ++t;
        best_ask_tick_ = t;
    }

private:
    Price min_price_, max_price_;
    std::vector<PriceLevel> bids_;
    std::vector<PriceLevel> asks_;
    int64_t best_bid_tick_;
    int64_t best_ask_tick_;

    ObjectPool<Order> pool_;
    std::unordered_map<OrderId, int32_t> id_index_; // O(1) cancel/modify lookup
};

} // namespace hft
