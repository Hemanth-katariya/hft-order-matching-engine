// Single-threaded microbenchmark. Bypasses the lock-free queue and worker
// thread entirely (see MatchingEngine::process_sync) so what we measure is
// purely: hash lookup + linked-list splice + price-level array access per
// order. This is the number that matters when judging the matching
// algorithm's own efficiency, independent of however many cores/threads
// happen to be available to feed it in a given environment.
#include "matching_engine.hpp"
#include "latency_stats.hpp"
#include <chrono>
#include <cstdio>
#include <random>

using namespace hft;

int main(int argc, char** argv) {
    int n = 2000000;
    if (argc > 1) n = std::atoi(argv[1]);

    MatchingEngine engine("SYM", 9000, 11000, 1 << 22);
    LatencyRecorder latency(static_cast<size_t>(n));
    uint64_t trades = 0;

    engine.set_report_callback([&](const ExecutionReport& r) {
        latency.record(r.ts_report - r.ts_enqueue);
        if (r.exec_qty > 0) ++trades;
    });

    std::mt19937_64 rng(42);
    std::uniform_int_distribution<int64_t> price_dist(9000, 11000);
    std::uniform_int_distribution<int64_t> qty_dist(1, 100);
    std::uniform_int_distribution<int> side_dist(0, 1);
    std::uniform_int_distribution<int> type_dist(0, 99);

    std::vector<Order> orders(n);
    for (int i = 0; i < n; ++i) {
        Order& o = orders[i];
        o.id = i + 1;
        o.side = side_dist(rng) == 0 ? Side::Buy : Side::Sell;
        o.price = price_dist(rng);
        o.quantity = static_cast<Quantity>(qty_dist(rng));
        o.orig_qty = o.quantity;
        int roll = type_dist(rng);
        o.type = roll < 80 ? OrderType::Limit : roll < 90 ? OrderType::IOC
                                              : roll < 95 ? OrderType::FOK
                                                          : OrderType::Market;
    }

    auto t0 = std::chrono::steady_clock::now();
    for (auto& o : orders) engine.process_sync(o);
    auto t1 = std::chrono::steady_clock::now();

    double secs = std::chrono::duration<double>(t1 - t0).count();
    auto stats = latency.compute();

    std::printf("=== Single-threaded core matching benchmark ===\n");
    std::printf("orders:        %d\n", n);
    std::printf("trades:        %lu\n", (unsigned long)trades);
    std::printf("wall time:     %.4f s\n", secs);
    std::printf("throughput:    %.0f orders/sec\n", n / secs);
    std::printf("avg ns/order:  %.1f ns\n", secs * 1e9 / n);
    std::printf("\nPer-order processing latency (algorithm only, no queue/thread crossing):\n");
    std::printf("samples: %zu\n", stats.n);
    std::printf("min:    %.3f us\n", stats.min_us);
    std::printf("mean:   %.3f us\n", stats.mean_us);
    std::printf("p50:    %.3f us\n", stats.p50_us);
    std::printf("p90:    %.3f us\n", stats.p90_us);
    std::printf("p99:    %.3f us\n", stats.p99_us);
    std::printf("p99.9:  %.3f us\n", stats.p999_us);
    std::printf("max:    %.3f us\n", stats.max_us);
    return 0;
}
