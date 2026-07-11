// Client for the TCP order gateway. Connects, submits orders over a real
// socket, and measures round-trip latency (client send -> server receive
// -> match -> server send -> client receive) - the network-inclusive
// number that complements the in-process benchmark in main.cpp.
//
// Multiple instances of this client can be run concurrently against one
// gateway_server; pass a distinct --client-id to each so their order ids
// don't collide with each other or with the connection-id space the
// server assigns (see gateway_server.cpp's make_order_id).
#include "wire_protocol.hpp"
#include "net_util.hpp"
#include "latency_stats.hpp"
#include "order.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <netinet/in.h>
#include <random>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_set>
#include <vector>

using namespace hft;
using namespace hft::wire;

struct ClientConfig {
    std::string host = "127.0.0.1";
    int port = 5555;
    int n_orders = 20000;
    double rate_per_sec = 0.0; // 0 = unpaced (max speed)
};

int main(int argc, char** argv) {
    ClientConfig cfg;
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--host") && i + 1 < argc) cfg.host = argv[++i];
        if (!strcmp(argv[i], "--port") && i + 1 < argc) cfg.port = std::atoi(argv[++i]);
        if (!strcmp(argv[i], "--orders") && i + 1 < argc) cfg.n_orders = std::atoi(argv[++i]);
        if (!strcmp(argv[i], "--rate") && i + 1 < argc) cfg.rate_per_sec = std::atof(argv[++i]);
    }

    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { std::perror("socket"); return 1; }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(cfg.port));
    if (::inet_pton(AF_INET, cfg.host.c_str(), &addr.sin_addr) <= 0) {
        std::fprintf(stderr, "invalid host: %s\n", cfg.host.c_str());
        return 1;
    }

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("connect");
        std::fprintf(stderr, "is gateway_server running on %s:%d ?\n", cfg.host.c_str(), cfg.port);
        return 1;
    }
    net::set_low_latency_opts(fd);
    std::printf("[client] connected to %s:%d\n", cfg.host.c_str(), cfg.port);

    // Reader thread: drains execution reports as they arrive.
    //
    // IMPORTANT measurement distinction: an order can generate multiple
    // reports over its lifetime - an immediate ack when it rests on the
    // book, then (whenever some LATER order happens to cross its price) a
    // fill report. The time-to-fill for a resting order legitimately
    // includes however long it sat on the book waiting for a
    // counterparty - that's real market dwell time, not system latency,
    // and lumping it in with system responsiveness produces a misleading
    // tail. So we track two separate numbers:
    //   - ack_latency:  client send -> FIRST report received for that
    //                    order id. This is the true "how fast did the
    //                    system respond" number.
    //   - fill_latency: client send -> any report with a nonzero fill
    //                    (exec_qty > 0). This includes book dwell time by
    //                    construction and is expected to have a much
    //                    longer, more spread-out tail - report it
    //                    separately rather than conflating the two.
    LatencyRecorder ack_latency(static_cast<size_t>(cfg.n_orders) + 1024);
    LatencyRecorder fill_latency(static_cast<size_t>(cfg.n_orders) * 3 + 1024);
    std::unordered_set<uint64_t> seen_orders; // reader-thread-only, no lock needed
    std::atomic<uint64_t> reports_received{0};
    std::atomic<uint64_t> fills_received{0};
    std::atomic<bool> reader_running{true};

    std::thread reader([&] {
        WireExecutionReport wr;
        while (reader_running.load(std::memory_order_acquire)) {
            if (!net::recv_all(fd, &wr, sizeof(wr))) break; // connection closed / done
            int64_t now = now_ns();
            if (wr.client_send_ts_ns > 0) {
                int64_t rtt = now - wr.client_send_ts_ns;
                if (seen_orders.insert(wr.order_id).second) {
                    ack_latency.record(rtt); // first report for this order id
                }
                if (wr.exec_qty > 0) {
                    fill_latency.record(rtt);
                }
            }
            reports_received.fetch_add(1, std::memory_order_relaxed);
            if (wr.exec_qty > 0) fills_received.fetch_add(1, std::memory_order_relaxed);
        }
    });

    // Writer: submits n_orders new orders, optionally paced to a target rate.
    std::mt19937_64 rng(7);
    std::uniform_int_distribution<int64_t> price_dist(9000, 11000);
    std::uniform_int_distribution<int64_t> qty_dist(1, 100);
    std::uniform_int_distribution<int> side_dist(0, 1);
    std::uniform_int_distribution<int> type_dist(0, 99);

    bool paced = cfg.rate_per_sec > 0.0;
    std::chrono::nanoseconds interval{0};
    if (paced) interval = std::chrono::nanoseconds(static_cast<int64_t>(1e9 / cfg.rate_per_sec));
    auto next_deadline = std::chrono::steady_clock::now();

    auto t_start = std::chrono::steady_clock::now();
    for (int i = 0; i < cfg.n_orders; ++i) {
        if (paced) {
            next_deadline += interval;
            std::this_thread::sleep_until(next_deadline);
        }

        WireOrderRequest req;
        req.client_seq = static_cast<uint64_t>(i + 1);
        req.side = static_cast<uint8_t>(side_dist(rng));
        int roll = type_dist(rng);
        req.order_type = roll < 80 ? 0 : roll < 90 ? 2 : roll < 95 ? 3 : 1; // Limit/IOC/FOK/Market
        req.price = price_dist(rng);
        req.quantity = static_cast<uint64_t>(qty_dist(rng));
        req.client_send_ts_ns = now_ns();

        if (!net::send_all(fd, &req, sizeof(req))) {
            std::fprintf(stderr, "[client] send failed at order %d\n", i);
            break;
        }
    }
    auto t_submit_done = std::chrono::steady_clock::now();

    // Give the server a moment to finish sending back reports for orders
    // still in flight, then stop the reader.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    ::shutdown(fd, SHUT_RDWR);
    reader_running.store(false, std::memory_order_release);
    if (reader.joinable()) reader.join();
    ::close(fd);

    double submit_secs = std::chrono::duration<double>(t_submit_done - t_start).count();
    auto ack_stats = ack_latency.compute();
    auto fill_stats = fill_latency.compute();

    std::printf("\n=== TCP Gateway Client Benchmark ===\n");
    std::printf("orders sent:          %d\n", cfg.n_orders);
    std::printf("reports received:     %lu\n", (unsigned long)reports_received.load());
    std::printf("fills received:       %lu\n", (unsigned long)fills_received.load());
    std::printf("submit wall time:     %.4f s -> %.0f orders/sec\n",
                 submit_secs, cfg.n_orders / submit_secs);

    std::printf("\n--- ACK latency: client send -> first report (true system responsiveness) ---\n");
    std::printf("samples: %zu\n", ack_stats.n);
    std::printf("min:    %.3f us\n", ack_stats.min_us);
    std::printf("mean:   %.3f us\n", ack_stats.mean_us);
    std::printf("p50:    %.3f us\n", ack_stats.p50_us);
    std::printf("p90:    %.3f us\n", ack_stats.p90_us);
    std::printf("p99:    %.3f us\n", ack_stats.p99_us);
    std::printf("p99.9:  %.3f us\n", ack_stats.p999_us);
    std::printf("max:    %.3f us\n", ack_stats.max_us);

    std::printf("\n--- FILL latency: client send -> fill report (INCLUDES real order-book dwell time - NOT a system latency number) ---\n");
    std::printf("samples: %zu\n", fill_stats.n);
    std::printf("min:    %.3f us\n", fill_stats.min_us);
    std::printf("mean:   %.3f us\n", fill_stats.mean_us);
    std::printf("p50:    %.3f us\n", fill_stats.p50_us);
    std::printf("p90:    %.3f us\n", fill_stats.p90_us);
    std::printf("p99:    %.3f us\n", fill_stats.p99_us);
    std::printf("p99.9:  %.3f us\n", fill_stats.p999_us);
    std::printf("max:    %.3f us\n", fill_stats.max_us);
    return 0;
}
