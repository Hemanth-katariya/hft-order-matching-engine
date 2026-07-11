#pragma once
#include "order.hpp"
#include "order_book.hpp"
#include "spsc_queue.hpp"
#include <thread>
#include <atomic>
#include <functional>
#include <vector>
#include <string>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace hft {

constexpr size_t kCommandQueueCapacity = 1 << 20; // must be power of 2
constexpr size_t kReportQueueCapacity  = 1 << 20;

// Single-symbol matching core.
//
// Concurrency model: many client threads call submit()/cancel()/modify(),
// which push Commands into a lock-free MPSC queue. Exactly ONE matching
// thread drains that queue and mutates the OrderBook -> the book itself
// never needs a mutex, because it only ever has one writer. This is the
// same "single-writer principle" real exchange cores use (e.g. LMAX
// Disruptor-style designs): serialize all state mutation onto one thread,
// and get correctness for free instead of paying for locks.
class MatchingEngine {
public:
    using ReportCallback = std::function<void(const ExecutionReport&)>;

    MatchingEngine(std::string symbol, Price min_price, Price max_price,
                   size_t order_pool_capacity = 1 << 20)
        : symbol_(std::move(symbol)),
          book_(min_price, max_price, order_pool_capacity) {}

    // Called from ANY client thread. Lock-free, wait-free-ish (bounded CAS retries).
    bool submit(const Order& order) {
        Command cmd;
        cmd.type = CommandType::NewOrder;
        cmd.order = order;
        cmd.order.ts_enqueue = now_ns();
        cmd.order.status = OrderStatus::New;
        return in_queue_.try_push(cmd);
    }

    bool cancel(OrderId id) {
        Command cmd;
        cmd.type = CommandType::Cancel;
        cmd.target_id = id;
        cmd.order.ts_enqueue = now_ns();
        return in_queue_.try_push(cmd);
    }

    bool modify(OrderId id, Price new_price, Quantity new_qty) {
        Command cmd;
        cmd.type = CommandType::Modify;
        cmd.target_id = id;
        cmd.order.price = new_price;
        cmd.order.quantity = new_qty;
        cmd.order.ts_enqueue = now_ns();
        return in_queue_.try_push(cmd);
    }

    // Start the dedicated matching thread. `on_report` is invoked
    // synchronously on the matching thread for every execution report;
    // callers that need to do slow work (logging, network) should hand it
    // off to another thread/pool rather than block here.
    void start(ReportCallback on_report, int cpu_affinity = -1) {
        report_cb_ = std::move(on_report);
        running_.store(true, std::memory_order_release);
        worker_ = std::thread([this, cpu_affinity] {
            if (cpu_affinity >= 0) pin_to_cpu(cpu_affinity);
            run();
        });
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (worker_.joinable()) worker_.join();
    }

    const std::string& symbol() const { return symbol_; }
    OrderBook& book() { return book_; }

    uint64_t orders_processed() const { return orders_processed_.load(std::memory_order_relaxed); }
    uint64_t trades_executed() const { return trades_executed_.load(std::memory_order_relaxed); }

    // Synchronous, single-threaded processing path: bypasses the queue and
    // the dedicated worker thread entirely, running the command directly on
    // the calling thread. This isolates and measures the raw cost of the
    // matching algorithm itself, decoupled from cross-thread queue/
    // scheduling latency, and also supports deterministic single-threaded
    // replay / backtesting use cases. Not to be mixed with start()/stop().
    void set_report_callback(ReportCallback cb) { report_cb_ = std::move(cb); }
    void process_sync(const Order& order) {
        Order o = order;
        o.ts_enqueue = now_ns();
        handle_new_order(o);
        ++orders_processed_;
    }
    void cancel_sync(OrderId id) {
        handle_cancel(id, now_ns());
        ++orders_processed_;
    }

private:
    static void pin_to_cpu(int cpu) {
#if defined(__linux__)
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(cpu, &cpuset);
        pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#else
        (void)cpu;
#endif
    }

    void run() {
        Command cmd;
        while (running_.load(std::memory_order_acquire)) {
            if (in_queue_.try_pop(cmd)) {
                handle_command(cmd);
            } else {
                // Busy-spin is the right call for a matching core: sleeping
                // or yielding introduces scheduler latency that can dwarf
                // the matching work itself. In production you'd pin this
                // thread to an isolated core so spinning doesn't steal
                // cycles from anything else.
                std::this_thread::yield();
            }
        }
        // Drain remaining commands before shutting down so nothing is lost.
        while (in_queue_.try_pop(cmd)) handle_command(cmd);
    }

    void handle_command(const Command& cmd) {
        switch (cmd.type) {
            case CommandType::NewOrder: handle_new_order(cmd.order); break;
            case CommandType::Cancel:   handle_cancel(cmd.target_id, cmd.order.ts_enqueue); break;
            case CommandType::Modify:   handle_modify(cmd.target_id, cmd.order.price, cmd.order.quantity, cmd.order.ts_enqueue); break;
        }
        ++orders_processed_;
    }

    void emit(const ExecutionReport& r) {
        if (report_cb_) report_cb_(r);
    }

    // --- Order type handlers -----------------------------------------

    void handle_new_order(Order incoming) {
        switch (incoming.type) {
            case OrderType::Limit:  match_limit(incoming);          break;
            case OrderType::Market: match_market(incoming);         break;
            case OrderType::IOC:    match_ioc(incoming);            break;
            case OrderType::FOK:    match_fok(incoming);            break;
        }
    }

    void handle_cancel(OrderId id, Timestamp ts_enqueue) {
        int32_t idx = book_.find_order_index(id);
        ExecutionReport r;
        r.order_id = id;
        r.ts_enqueue = ts_enqueue;
        r.ts_report = now_ns();
        if (idx == -1) {
            r.status = OrderStatus::Rejected; // unknown / already gone
            emit(r);
            return;
        }
        Order& ord = book_.pool()[idx];
        book_.remove_from_level(ord.side, ord.price, idx);
        book_.unregister_order(id);
        r.side = ord.side;
        r.price = ord.price;
        r.leaves_qty = 0;
        r.status = OrderStatus::Cancelled;
        emit(r);
        book_.pool().release(idx);
    }

    // Modify semantics (mirrors real venues):
    //  - Quantity DECREASE at same price -> keeps time priority (in place).
    //  - Price change, or quantity INCREASE -> loses time priority:
    //    implemented as cancel + re-insert at the back of the new level.
    void handle_modify(OrderId id, Price new_price, Quantity new_qty, Timestamp ts_enqueue) {
        int32_t idx = book_.find_order_index(id);
        ExecutionReport r;
        r.order_id = id;
        r.ts_enqueue = ts_enqueue;
        r.ts_report = now_ns();
        if (idx == -1) {
            r.status = OrderStatus::Rejected;
            emit(r);
            return;
        }
        Order ord = book_.pool()[idx]; // copy - we may mutate the pool slot below
        bool price_changed = (new_price != ord.price);
        bool qty_increased  = (new_qty > ord.quantity);

        if (!price_changed && !qty_increased) {
            // in-place quantity reduction, priority preserved
            PriceLevel& level = (ord.side == Side::Buy) ? book_.bids()[book_.price_to_tick(ord.price)]
                                                          : book_.asks()[book_.price_to_tick(ord.price)];
            level.total_qty -= (ord.quantity - new_qty);
            book_.pool()[idx].quantity = new_qty;
            r.side = ord.side;
            r.price = ord.price;
            r.leaves_qty = new_qty;
            r.status = OrderStatus::New; // acked, still resting
            emit(r);
            return;
        }

        // Loses priority: pull off book, re-submit as new order (may match immediately).
        book_.remove_from_level(ord.side, ord.price, idx);
        book_.unregister_order(id);
        book_.pool().release(idx);

        Order fresh = ord;
        fresh.price = new_price;
        fresh.quantity = new_qty;
        fresh.orig_qty = new_qty;
        fresh.status = OrderStatus::New;
        fresh.ts_enqueue = ts_enqueue;
        match_limit(fresh); // re-enter price-time priority queue at new level
    }

    // --- Matching core --------------------------------------------------
    //
    // All four order types funnel through variants of the same core loop:
    // walk the opposite side best-to-worst while the incoming order still
    // wants to trade and prices cross, generating a trade per fill against
    // the resting order at the head of each level (strict time priority
    // within a level).

    void match_limit(Order incoming) {
        cross(incoming, /*price_bound=*/true, /*allow_rest=*/true);
    }

    void match_market(Order incoming) {
        cross(incoming, /*price_bound=*/false, /*allow_rest=*/false);
    }

    void match_ioc(Order incoming) {
        cross(incoming, /*price_bound=*/true, /*allow_rest=*/false);
    }

    void match_fok(Order incoming) {
        Quantity avail = book_.liquidity_available(incoming.side, incoming.price, /*price_bound=*/true);
        if (avail < incoming.quantity) {
            ExecutionReport r;
            r.order_id = incoming.id;
            r.side = incoming.side;
            r.price = incoming.price;
            r.exec_qty = 0;
            r.leaves_qty = incoming.quantity;
            r.status = OrderStatus::Cancelled; // killed, no partial fill
            r.ts_enqueue = incoming.ts_enqueue;
            r.ts_report = now_ns();
            emit(r);
            return;
        }
        // Guaranteed fully fillable - cross without resting the remainder
        // (there won't be a remainder, by construction).
        cross(incoming, /*price_bound=*/true, /*allow_rest=*/false);
    }

    // Generic crossing routine shared by Limit/Market/IOC/FOK.
    void cross(Order incoming, bool price_bound, bool allow_rest) {
        Timestamp t_enq = incoming.ts_enqueue;

        while (incoming.quantity > 0) {
            bool matched_this_round = false;

            if (incoming.side == Side::Buy && book_.has_ask()) {
                Price ask_px = book_.best_ask();
                if (!price_bound || incoming.price >= ask_px || incoming.type == OrderType::Market) {
                    matched_this_round = fill_against_level(incoming, Side::Sell, ask_px, t_enq);
                }
            } else if (incoming.side == Side::Sell && book_.has_bid()) {
                Price bid_px = book_.best_bid();
                if (!price_bound || incoming.price <= bid_px || incoming.type == OrderType::Market) {
                    matched_this_round = fill_against_level(incoming, Side::Buy, bid_px, t_enq);
                }
            }

            if (!matched_this_round) break;
        }

        if (incoming.quantity > 0) {
            if (allow_rest && incoming.type == OrderType::Limit) {
                rest_order(incoming);
            } else {
                // IOC/Market/FOK remainder (or unrestable Limit remainder): cancel it.
                ExecutionReport r;
                r.order_id = incoming.id;
                r.side = incoming.side;
                r.price = incoming.price;
                r.exec_qty = 0;
                r.leaves_qty = incoming.quantity;
                r.status = (incoming.quantity == incoming.orig_qty) ? OrderStatus::Cancelled
                                                                     : OrderStatus::PartiallyFilled;
                r.ts_enqueue = t_enq;
                r.ts_report = now_ns();
                emit(r);
            }
        }
    }

    // Match `incoming` against the FIFO queue at price level `level_price`
    // on `resting_side`. Consumes resting orders head-first (time priority)
    // until either the incoming order is filled or the level is exhausted.
    // Returns true if at least one trade occurred.
    bool fill_against_level(Order& incoming, Side resting_side, Price level_price, Timestamp t_enq) {
        int64_t tick = book_.price_to_tick(level_price);
        PriceLevel& level = (resting_side == Side::Buy) ? book_.bids()[tick] : book_.asks()[tick];
        if (level.empty()) return false;

        bool traded = false;
        int32_t idx = level.head;
        while (idx != -1 && incoming.quantity > 0) {
            Order& resting = book_.pool()[idx];
            Quantity fill_qty = std::min(incoming.quantity, resting.quantity);

            incoming.quantity -= fill_qty;
            resting.quantity  -= fill_qty;
            level.total_qty   -= fill_qty;
            traded = true;
            ++trades_executed_;

            Timestamp t_now = now_ns();

            ExecutionReport taker_r;
            taker_r.order_id = incoming.id;
            taker_r.counterparty = resting.id;
            taker_r.side = incoming.side;
            taker_r.price = level_price; // trades print at the resting order's price
            taker_r.exec_qty = fill_qty;
            taker_r.leaves_qty = incoming.quantity;
            taker_r.status = incoming.quantity == 0 ? OrderStatus::Filled : OrderStatus::PartiallyFilled;
            taker_r.ts_enqueue = t_enq;
            taker_r.ts_report = t_now;
            emit(taker_r);

            ExecutionReport maker_r;
            maker_r.order_id = resting.id;
            maker_r.counterparty = incoming.id;
            maker_r.side = resting.side;
            maker_r.price = level_price;
            maker_r.exec_qty = fill_qty;
            maker_r.leaves_qty = resting.quantity;
            maker_r.status = resting.quantity == 0 ? OrderStatus::Filled : OrderStatus::PartiallyFilled;
            maker_r.ts_enqueue = resting.ts_enqueue;
            maker_r.ts_report = t_now;
            emit(maker_r);

            int32_t next_idx = resting.next;
            if (resting.quantity == 0) {
                // fully consumed - unlink and free
                book_.remove_from_level(resting_side, level_price, idx);
                book_.unregister_order(resting.id);
                book_.pool().release(idx);
            }
            idx = next_idx;
        }
        return traded;
    }

    void rest_order(Order incoming) {
        int32_t idx = book_.pool().acquire();
        if (idx == -1) {
            // pool exhausted - reject rather than corrupt state
            ExecutionReport r;
            r.order_id = incoming.id;
            r.status = OrderStatus::Rejected;
            r.ts_enqueue = incoming.ts_enqueue;
            r.ts_report = now_ns();
            emit(r);
            return;
        }
        incoming.ts_book = now_ns();
        incoming.status = incoming.quantity == incoming.orig_qty ? OrderStatus::New
                                                                   : OrderStatus::PartiallyFilled;
        book_.pool()[idx] = incoming;
        book_.pool()[idx].pool_index = idx;
        book_.register_order(incoming.id, idx);
        book_.push_to_level(incoming.side, incoming.price, idx);

        ExecutionReport r;
        r.order_id = incoming.id;
        r.side = incoming.side;
        r.price = incoming.price;
        r.exec_qty = 0;
        r.leaves_qty = incoming.quantity;
        r.status = incoming.status;
        r.ts_enqueue = incoming.ts_enqueue;
        r.ts_report = now_ns();
        emit(r);
    }

    std::string symbol_;
    OrderBook book_;
    MPSCQueue<Command, kCommandQueueCapacity> in_queue_;
    ReportCallback report_cb_;
    std::thread worker_;
    std::atomic<bool> running_{false};
    std::atomic<uint64_t> orders_processed_{0};
    std::atomic<uint64_t> trades_executed_{0};
};

} // namespace hft
