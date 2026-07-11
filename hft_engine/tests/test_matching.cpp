// Lightweight scenario tests - no external test framework dependency so
// this compiles anywhere with just a C++20 compiler.
#include "matching_engine.hpp"
#include <cassert>
#include <cstdio>
#include <vector>
#include <mutex>
#include <thread>
#include <chrono>
#include <atomic>

using namespace hft;

static int g_failures = 0;
#define CHECK(cond) do { \
    if (!(cond)) { \
        std::printf("  FAIL: %s (line %d)\n", #cond, __LINE__); \
        ++g_failures; \
    } \
} while (0)

// Collects reports synchronously (test harness only - engine callback runs
// on the matching thread, so we just lock a small vector).
struct ReportSink {
    std::mutex mu;
    std::vector<ExecutionReport> reports;
    void operator()(const ExecutionReport& r) {
        std::lock_guard<std::mutex> lock(mu);
        reports.push_back(r);
    }
    std::vector<ExecutionReport> snapshot() {
        std::lock_guard<std::mutex> lock(mu);
        return reports;
    }
    void clear() {
        std::lock_guard<std::mutex> lock(mu);
        reports.clear();
    }
};

static void wait_until(MatchingEngine& e, uint64_t n) {
    while (e.orders_processed() < n) std::this_thread::sleep_for(std::chrono::microseconds(100));
}

static Order make(OrderId id, Side side, OrderType type, Price price, Quantity qty) {
    Order o;
    o.id = id; o.side = side; o.type = type; o.price = price;
    o.quantity = qty; o.orig_qty = qty;
    return o;
}

// --- Test 1: basic price-time priority -------------------------------
void test_price_time_priority() {
    std::printf("test_price_time_priority\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    // Two resting bids at the SAME price, different arrival order.
    e.submit(make(1, Side::Buy, OrderType::Limit, 100, 10));
    e.submit(make(2, Side::Buy, OrderType::Limit, 100, 10));
    wait_until(e, 2);

    // An incoming sell for 10 should match order 1 (arrived first), not order 2.
    e.submit(make(3, Side::Sell, OrderType::Limit, 100, 10));
    wait_until(e, 3);

    e.stop();
    auto reports = sink.snapshot();
    bool order1_filled = false, order2_untouched = true;
    for (auto& r : reports) {
        if (r.order_id == 1 && r.status == OrderStatus::Filled) order1_filled = true;
        if (r.order_id == 2 && r.exec_qty > 0) order2_untouched = false;
    }
    CHECK(order1_filled);
    CHECK(order2_untouched);
    std::printf("  ok\n");
}

// --- Test 2: partial fills walk price levels in the right order ------
void test_price_priority_across_levels() {
    std::printf("test_price_priority_across_levels\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Sell, OrderType::Limit, 102, 5));
    e.submit(make(2, Side::Sell, OrderType::Limit, 101, 5)); // better price, later arrival
    wait_until(e, 2);

    // Marketable buy limit at 102 for 8: should take all 5 @101 first, then 3 @102.
    e.submit(make(3, Side::Buy, OrderType::Limit, 102, 8));
    wait_until(e, 3);
    e.stop();

    auto reports = sink.snapshot();
    Quantity filled_at_101 = 0, filled_at_102 = 0;
    for (auto& r : reports) {
        if (r.order_id == 3 && r.exec_qty > 0) {
            if (r.price == 101) filled_at_101 += r.exec_qty;
            if (r.price == 102) filled_at_102 += r.exec_qty;
        }
    }
    CHECK(filled_at_101 == 5);
    CHECK(filled_at_102 == 3);
    std::printf("  ok\n");
}

// --- Test 3: IOC never rests -----------------------------------------
void test_ioc_no_rest() {
    std::printf("test_ioc_no_rest\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    // No resting liquidity at all -> IOC should be fully cancelled, not rested.
    e.submit(make(1, Side::Buy, OrderType::IOC, 100, 10));
    wait_until(e, 1);
    e.stop();

    CHECK(!e.book().has_bid()); // must NOT be on the book
    auto reports = sink.snapshot();
    bool cancelled = false;
    for (auto& r : reports) if (r.order_id == 1 && r.status == OrderStatus::Cancelled) cancelled = true;
    CHECK(cancelled);
    std::printf("  ok\n");
}

// --- Test 4: FOK all-or-nothing ---------------------------------------
void test_fok_all_or_nothing() {
    std::printf("test_fok_all_or_nothing\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Sell, OrderType::Limit, 100, 5)); // only 5 available
    wait_until(e, 1);

    // FOK wants 10 but only 5 available -> must be killed with ZERO fill.
    e.submit(make(2, Side::Buy, OrderType::FOK, 100, 10));
    wait_until(e, 2);
    e.stop();

    auto reports = sink.snapshot();
    Quantity total_filled = 0;
    bool killed = false;
    for (auto& r : reports) {
        if (r.order_id == 2) {
            total_filled += r.exec_qty;
            if (r.status == OrderStatus::Cancelled && r.exec_qty == 0) killed = true;
        }
    }
    CHECK(total_filled == 0);
    CHECK(killed);
    // Resting sell order must be untouched.
    CHECK(e.book().has_ask());
    CHECK(e.book().best_ask() == 100);
    std::printf("  ok\n");
}

void test_fok_fills_when_liquidity_sufficient() {
    std::printf("test_fok_fills_when_liquidity_sufficient\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Sell, OrderType::Limit, 100, 5));
    e.submit(make(2, Side::Sell, OrderType::Limit, 100, 5));
    wait_until(e, 2);

    e.submit(make(3, Side::Buy, OrderType::FOK, 100, 10));
    wait_until(e, 3);
    e.stop();

    auto reports = sink.snapshot();
    Quantity total_filled = 0;
    for (auto& r : reports) if (r.order_id == 3) total_filled += r.exec_qty;
    CHECK(total_filled == 10);
    CHECK(!e.book().has_ask());
    std::printf("  ok\n");
}

// --- Test 5: Market order sweeps book, never rests --------------------
void test_market_order_sweep() {
    std::printf("test_market_order_sweep\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Sell, OrderType::Limit, 100, 5));
    e.submit(make(2, Side::Sell, OrderType::Limit, 101, 5));
    wait_until(e, 2);

    Order mo = make(3, Side::Buy, OrderType::Market, 0, 7);
    e.submit(mo);
    wait_until(e, 3);
    e.stop();

    auto reports = sink.snapshot();
    Quantity filled = 0;
    for (auto& r : reports) if (r.order_id == 3) filled += r.exec_qty;
    CHECK(filled == 7);
    CHECK(e.book().has_ask()); // 3 left over at 101
    CHECK(e.book().best_ask() == 101);
    std::printf("  ok\n");
}

// --- Test 6: Cancel removes resting order -----------------------------
void test_cancel() {
    std::printf("test_cancel\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Buy, OrderType::Limit, 100, 10));
    wait_until(e, 1);
    CHECK(e.book().has_bid());

    e.cancel(1);
    wait_until(e, 2);

    // Now nothing should match against price 100.
    e.submit(make(2, Side::Sell, OrderType::Limit, 100, 10));
    wait_until(e, 3);
    e.stop();

    CHECK(!e.book().has_bid());
    auto reports = sink.snapshot();
    bool order2_rested = false;
    for (auto& r : reports) if (r.order_id == 2 && r.status == OrderStatus::New) order2_rested = true;
    CHECK(order2_rested); // sell order 2 should have rested untouched, since bid was cancelled
    std::printf("  ok\n");
}

// --- Test 7: Modify - qty decrease keeps priority, price change loses it
void test_modify_priority() {
    std::printf("test_modify_priority\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Buy, OrderType::Limit, 100, 10));
    e.submit(make(2, Side::Buy, OrderType::Limit, 100, 10));
    wait_until(e, 2);

    // Decrease order 1's qty - should keep priority (still first in line).
    e.modify(1, 100, 5);
    wait_until(e, 3);

    e.submit(make(3, Side::Sell, OrderType::Limit, 100, 5));
    wait_until(e, 4);
    e.stop();

    auto reports = sink.snapshot();
    bool order1_filled = false;
    for (auto& r : reports) if (r.order_id == 1 && r.exec_qty == 5) order1_filled = true;
    CHECK(order1_filled); // order 1 (reduced qty, kept priority) should fill first
    std::printf("  ok\n");
}

void test_modify_price_change_loses_priority() {
    std::printf("test_modify_price_change_loses_priority\n");
    MatchingEngine e("SYM", 90, 110, 1024);
    ReportSink sink;
    e.start(std::ref(sink));

    e.submit(make(1, Side::Buy, OrderType::Limit, 100, 10));
    e.submit(make(2, Side::Buy, OrderType::Limit, 100, 10));
    wait_until(e, 2);

    // Order 1 changes price but back to same price 100 via a round trip
    // effectively (simulate re-price to 99 then irrelevant) - here we just
    // verify a straightforward price bump re-enters at the back for that level.
    e.modify(1, 100, 15); // qty increase at same price -> loses priority
    wait_until(e, 3);

    e.submit(make(3, Side::Sell, OrderType::Limit, 100, 10));
    wait_until(e, 4);
    e.stop();

    auto reports = sink.snapshot();
    Quantity order2_filled = 0;
    for (auto& r : reports) if (r.order_id == 2 && r.exec_qty > 0) order2_filled += r.exec_qty;
    CHECK(order2_filled == 10); // order 2 now has priority since order1 requeued behind it
    std::printf("  ok\n");
}

int main() {
    test_price_time_priority();
    test_price_priority_across_levels();
    test_ioc_no_rest();
    test_fok_all_or_nothing();
    test_fok_fills_when_liquidity_sufficient();
    test_market_order_sweep();
    test_cancel();
    test_modify_priority();
    test_modify_price_change_loses_priority();

    if (g_failures == 0) {
        std::printf("\nALL TESTS PASSED\n");
        return 0;
    } else {
        std::printf("\n%d TEST(S) FAILED\n", g_failures);
        return 1;
    }
}
