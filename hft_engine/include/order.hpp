#pragma once
#include <cstdint>
#include <chrono>
#include <atomic>

namespace hft {

using OrderId   = uint64_t;
using Price     = int64_t;   // price expressed in integer ticks (no floating point in hot path)
using Quantity  = uint64_t;
using Timestamp = int64_t;   // nanoseconds since steady_clock epoch

enum class Side : uint8_t { Buy = 0, Sell = 1 };

enum class OrderType : uint8_t {
    Limit  = 0,
    Market = 1,
    IOC    = 2,   // Immediate-Or-Cancel
    FOK    = 3    // Fill-Or-Kill
};

enum class OrderStatus : uint8_t {
    New = 0,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected
};

// Commands the matching engine understands, pushed through the ingestion queue.
enum class CommandType : uint8_t { NewOrder = 0, Cancel = 1, Modify = 2 };

inline Timestamp now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// A resting/incoming order. Intrusive doubly linked list node for O(1)
// insert/remove at a price level (time priority).
struct Order {
    OrderId    id        = 0;
    Side       side       = Side::Buy;
    OrderType  type       = OrderType::Limit;
    Price      price      = 0;      // ignored for Market orders
    Quantity   quantity   = 0;      // remaining quantity
    Quantity   orig_qty   = 0;      // original quantity, for reporting
    Timestamp  ts_enqueue = 0;      // when it entered the system (for latency measurement)
    Timestamp  ts_book    = 0;      // when it was placed on the book (time priority key)
    OrderStatus status    = OrderStatus::New;

    // Intrusive list pointers - index-based, not raw pointers, so the whole
    // book can live in a flat, pool-allocated array (cache-friendly, no malloc).
    int32_t prev = -1;
    int32_t next = -1;
    int32_t pool_index = -1; // index of this order within the object pool
};

// A command submitted by a client thread through the lock-free queue.
struct Command {
    CommandType type = CommandType::NewOrder;
    Order       order;          // used for NewOrder / Modify (new price/qty)
    OrderId     target_id = 0;  // used for Cancel / Modify
};

// Emitted by the engine for every state change - fills, acks, cancels, rejects.
struct ExecutionReport {
    OrderId     order_id     = 0;
    OrderId     counterparty = 0;   // 0 if not a trade (e.g. ack/cancel)
    Side        side         = Side::Buy;
    Price       price        = 0;
    Quantity    exec_qty     = 0;
    Quantity    leaves_qty   = 0;
    OrderStatus status       = OrderStatus::New;
    Timestamp   ts_enqueue   = 0;   // when the originating command entered the system
    Timestamp   ts_report    = 0;   // when this report was generated
};

} // namespace hft
