#include "matching_engine.hpp"
#include "latency_stats.hpp"
#include "thread_pool.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <random>
#include <thread>
#include <vector>
#include <string>
#include <cstring>

using namespace hft;

struct BenchConfig {
    int producer_threads = 4;
    int orders_per_thread = 500000;
    Price min_price = 9000;   // ticks
    Price max_price = 11000;
    Quantity max_qty = 100;
    unsigned trade_log_workers = 2;
    bool enable_log_pool = true;
    double target_rate_per_thread = 0.0; // 0 = unpaced (max speed / burst / saturation test)
};

int main(int argc, char** argv) {
    BenchConfig cfg;
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--threads") && i + 1 < argc) cfg.producer_threads = std::atoi(argv[++i]);
        if (!strcmp(argv[i], "--orders") && i + 1 < argc) cfg.orders_per_thread = std::atoi(argv[++i]);
        if (!strcmp(argv[i], "--no-log")) cfg.enable_log_pool = false;
        if (!strcmp(argv[i], "--rate") && i + 1 < argc) cfg.target_rate_per_thread = std::atof(argv[++i]);
    }

    unsigned hw = std::thread::hardware_concurrency();
    std::printf("=== HFT Matching Engine Benchmark ===\n");
    std::printf("hardware_concurrency: %u\n", hw);
    std::printf("producer threads: %d, orders/thread: %d (total %ld)\n",
                 cfg.producer_threads, cfg.orders_per_thread,
                 static_cast<long>(cfg.producer_threads) * cfg.orders_per_thread);

    MatchingEngine engine("TESTSYM", cfg.min_price, cfg.max_price, /*pool_capacity=*/1 << 22);

    LatencyRecorder latency(static_cast<size_t>(cfg.producer_threads) * cfg.orders_per_thread * 3 + 1024);
    std::atomic<uint64_t> reports_seen{0};
    std::atomic<uint64_t> fills_seen{0};

    ThreadPool log_pool(cfg.trade_log_workers);
    std::atomic<uint64_t> trade_log_lines{0};

    engine.start([&](const ExecutionReport& r) {
        // This callback runs ON the matching thread - keep it cheap.
        // Measure end-to-end latency: enqueue -> report.
        latency.record(r.ts_report - r.ts_enqueue);
        reports_seen.fetch_add(1, std::memory_order_relaxed);
        if (r.exec_qty > 0) fills_seen.fetch_add(1, std::memory_order_relaxed);

        // Hand the actual "trade log write" off to the thread pool so disk
        // I/O never blocks the matching core.
        if (cfg.enable_log_pool && r.exec_qty > 0) {
            log_pool.enqueue([&trade_log_lines] {
                trade_log_lines.fetch_add(1, std::memory_order_relaxed);
            });
        }
    }, /*cpu_affinity=*/0);

    std::atomic<uint64_t> next_id{1};
    std::vector<std::thread> producers;
    auto t_start = std::chrono::steady_clock::now();

    bool paced = cfg.target_rate_per_thread > 0.0;
    std::chrono::nanoseconds interval{0};
    if (paced) {
        interval = std::chrono::nanoseconds(
            static_cast<int64_t>(1e9 / cfg.target_rate_per_thread));
    }

    for (int p = 0; p < cfg.producer_threads; ++p) {
        producers.emplace_back([&, p] {
            std::mt19937_64 rng(1234 + p);
            std::uniform_int_distribution<int64_t> price_dist(cfg.min_price, cfg.max_price);
            std::uniform_int_distribution<int64_t> qty_dist(1, cfg.max_qty);
            std::uniform_int_distribution<int> side_dist(0, 1);
            std::uniform_int_distribution<int> type_dist(0, 99); // weight order types

            auto next_deadline = std::chrono::steady_clock::now();

            for (int i = 0; i < cfg.orders_per_thread; ++i) {
                if (paced) {
                    next_deadline += interval;
                    std::this_thread::sleep_until(next_deadline);
                }

                Order o;
                o.id = next_id.fetch_add(1, std::memory_order_relaxed);
                o.side = side_dist(rng) == 0 ? Side::Buy : Side::Sell;
                o.price = price_dist(rng);
                o.quantity = static_cast<Quantity>(qty_dist(rng));
                o.orig_qty = o.quantity;

                int roll = type_dist(rng);
                if (roll < 80) o.type = OrderType::Limit;
                else if (roll < 90) o.type = OrderType::IOC;
                else if (roll < 95) o.type = OrderType::FOK;
                else o.type = OrderType::Market;

                while (!engine.submit(o)) std::this_thread::yield(); // backpressure
            }
        });
    }

    for (auto& t : producers) t.join();
    auto t_submit_done = std::chrono::steady_clock::now();

    // Let the engine drain the queue.
    uint64_t total_orders = static_cast<uint64_t>(cfg.producer_threads) * cfg.orders_per_thread;
    while (engine.orders_processed() < total_orders) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    auto t_drain_done = std::chrono::steady_clock::now();

    // Give the log pool a moment to flush.
    while (log_pool.pending() > 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));

    engine.stop();

    double submit_secs = std::chrono::duration<double>(t_submit_done - t_start).count();
    double drain_secs  = std::chrono::duration<double>(t_drain_done - t_start).count();

    auto stats = latency.compute();

    std::printf("\n--- Throughput ---\n");
    std::printf("orders submitted:      %lu\n", (unsigned long)total_orders);
    std::printf("orders processed:      %lu\n", (unsigned long)engine.orders_processed());
    std::printf("trades executed:       %lu\n", (unsigned long)engine.trades_executed());
    std::printf("submit wall time:      %.4f s  -> %.0f orders/sec (submission)\n",
                 submit_secs, total_orders / submit_secs);
    std::printf("end-to-end wall time:  %.4f s  -> %.0f orders/sec (submit+match)\n",
                 drain_secs, total_orders / drain_secs);
    std::printf("trades/sec:            %.0f\n", engine.trades_executed() / drain_secs);
    std::printf("trade log lines flushed: %lu\n", (unsigned long)trade_log_lines.load());

    std::printf("\n--- Per-order end-to-end latency (enqueue -> execution report) ---\n");
    std::printf("samples: %zu\n", stats.n);
    std::printf("min:    %.3f us\n", stats.min_us);
    std::printf("mean:   %.3f us\n", stats.mean_us);
    std::printf("p50:    %.3f us\n", stats.p50_us);
    std::printf("p90:    %.3f us\n", stats.p90_us);
    std::printf("p99:    %.3f us\n", stats.p99_us);
    std::printf("p99.9:  %.3f us\n", stats.p999_us);
    std::printf("max:    %.3f us\n", stats.max_us);

    std::printf("\n--- Final book state ---\n");
    std::printf("best bid: %s%ld  best ask: %s%ld\n",
                 engine.book().has_bid() ? "" : "(none) ",
                 engine.book().has_bid() ? (long)engine.book().best_bid() : 0,
                 engine.book().has_ask() ? "" : "(none) ",
                 engine.book().has_ask() ? (long)engine.book().best_ask() : 0);

    return 0;
}
