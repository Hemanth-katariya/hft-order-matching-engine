// TCP order gateway. This is the piece that was previously missing: a
// real client/server boundary in front of the matching engine, using a
// fixed-size binary wire protocol over TCP sockets - so "network hop"
// latency (serialize -> send -> kernel -> recv -> deserialize -> match ->
// serialize -> send -> kernel -> recv -> deserialize) is a real, measured
// number instead of an in-process function call.
//
// Design:
//  - One MatchingEngine (single matching thread, as before).
//  - One thread per client connection, reading WireOrderRequest messages
//    off that connection's socket and submitting them to the engine.
//  - The engine's execution-report callback (which runs ON the matching
//    thread) looks up which connection owns a given order id and writes
//    the WireExecutionReport directly back to that connection's socket.
//    Only the matching thread ever writes to a given socket, and only
//    that connection's own reader thread ever reads from it, so no lock
//    is needed on the socket itself - only the order-id -> connection map
//    needs protecting, since multiple reader threads insert into it while
//    the matching thread looks entries up and erases terminal ones.
#include "matching_engine.hpp"
#include "wire_protocol.hpp"
#include "net_util.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>
#include <csignal>

using namespace hft;
using namespace hft::wire;

namespace {

// Encodes which connection an order belongs to directly into the
// engine-level OrderId, so we never need a second lookup just to route a
// cancel/modify: connection_id occupies the high bits, the client's own
// sequence number occupies the low bits.
constexpr int kClientSeqBits = 40;
constexpr uint64_t kClientSeqMask = (uint64_t(1) << kClientSeqBits) - 1;

uint64_t make_order_id(uint32_t conn_id, uint64_t client_seq) {
    return (uint64_t(conn_id) << kClientSeqBits) | (client_seq & kClientSeqMask);
}
[[maybe_unused]] uint32_t conn_id_of(uint64_t order_id) { return static_cast<uint32_t>(order_id >> kClientSeqBits); }
uint64_t client_seq_of(uint64_t order_id) { return order_id & kClientSeqMask; }

// IMPORTANT: the matching thread must never block on socket I/O - a slow
// or congested client would otherwise stall matching for every other
// order in the system (this is a single-writer engine; there is exactly
// one matching thread). So report emission is decoupled from the actual
// socket write via a per-connection outgoing queue + dedicated writer
// thread, the same "never block the hot path" pattern already used for
// trade-log writes in the in-process benchmark's thread pool.
struct Connection {
    int fd;
    uint32_t id;
    std::atomic<bool> alive{true};

    std::mutex out_mu;
    std::condition_variable out_cv;
    std::deque<WireExecutionReport> out_queue;
    bool shutdown = false;
    std::thread writer;

    void enqueue_report(const WireExecutionReport& wr) {
        {
            std::lock_guard<std::mutex> lock(out_mu);
            out_queue.push_back(wr);
        }
        out_cv.notify_one();
    }
};

void writer_loop(Connection* conn) {
    for (;;) {
        std::vector<WireExecutionReport> batch;
        {
            std::unique_lock<std::mutex> lock(conn->out_mu);
            conn->out_cv.wait(lock, [&] { return conn->shutdown || !conn->out_queue.empty(); });
            if (conn->shutdown && conn->out_queue.empty()) return;
            batch.assign(conn->out_queue.begin(), conn->out_queue.end());
            conn->out_queue.clear();
        }
        for (auto& wr : batch) {
            if (!net::send_all(conn->fd, &wr, sizeof(wr))) {
                conn->alive.store(false, std::memory_order_release);
                return; // dead client - stop trying to write to it
            }
        }
    }
}

std::mutex g_conn_mu;
std::unordered_map<uint32_t, Connection*> g_connections;      // conn_id -> Connection
std::unordered_map<uint64_t, uint32_t> g_order_owner;         // order_id -> conn_id

std::atomic<bool> g_running{true};
void handle_sigint(int) { g_running.store(false); }

// Tracks the client's original send timestamp per order id, so it can be
// echoed back in the execution report for round-trip latency calculation
// on the client side. Populated by connection_thread on each new request,
// read (and erased, once terminal) by send_report_to_client.
std::mutex g_ts_mu;
std::unordered_map<uint64_t, int64_t> g_send_ts_map;

// Called ON THE MATCHING THREAD via the engine's report callback. Must be
// fast and non-blocking: it only does map lookups and pushes onto a
// per-connection queue (mutex-protected, but cheap and never blocks on
// I/O) - the actual socket write happens on that connection's own writer
// thread instead.
void send_report_to_client(const ExecutionReport& r) {
    std::lock_guard<std::mutex> lock(g_conn_mu); // guards both maps AND connection lifetime
    auto owner_it = g_order_owner.find(r.order_id);
    if (owner_it == g_order_owner.end()) return; // unknown / already routed away
    uint32_t conn_id = owner_it->second;

    auto cit = g_connections.find(conn_id);
    if (cit == g_connections.end() || !cit->second->alive.load(std::memory_order_acquire)) return;
    Connection* conn = cit->second;

    int64_t client_send_ts = 0;
    {
        std::lock_guard<std::mutex> ts_lock(g_ts_mu);
        auto tit = g_send_ts_map.find(r.order_id);
        if (tit != g_send_ts_map.end()) client_send_ts = tit->second;
    }

    WireExecutionReport wr;
    wr.order_id = r.order_id;
    wr.client_seq = client_seq_of(r.order_id);
    wr.counterparty = r.counterparty;
    wr.side = static_cast<uint8_t>(r.side);
    wr.price = r.price;
    wr.exec_qty = r.exec_qty;
    wr.leaves_qty = r.leaves_qty;
    wr.status = static_cast<uint8_t>(r.status);
    wr.client_send_ts_ns = client_send_ts;
    wr.server_report_ts_ns = now_ns();

    conn->enqueue_report(wr); // O(1), never touches the socket

    if (r.status == OrderStatus::Filled || r.status == OrderStatus::Cancelled ||
        r.status == OrderStatus::Rejected) {
        g_order_owner.erase(owner_it);
        std::lock_guard<std::mutex> ts_lock(g_ts_mu);
        g_send_ts_map.erase(r.order_id);
    }
}

void connection_thread(MatchingEngine& engine, int client_fd, uint32_t conn_id) {
    net::set_low_latency_opts(client_fd);
    Connection* conn = new Connection{};
    conn->fd = client_fd;
    conn->id = conn_id;
    {
        std::lock_guard<std::mutex> lock(g_conn_mu);
        g_connections[conn_id] = conn;
    }
    conn->writer = std::thread(writer_loop, conn);

    WireOrderRequest req;
    while (g_running.load() && net::recv_all(client_fd, &req, sizeof(req))) {
        if (req.magic != 0xA5) {
            std::fprintf(stderr, "[server] bad magic byte from conn %u, dropping connection\n", conn_id);
            break;
        }

        uint64_t order_id = make_order_id(conn_id, req.client_seq);
        {
            std::lock_guard<std::mutex> lock(g_conn_mu);
            g_order_owner[order_id] = conn_id;
        }
        {
            std::lock_guard<std::mutex> lock(g_ts_mu);
            g_send_ts_map[order_id] = req.client_send_ts_ns;
        }

        auto type = static_cast<WireMsgType>(req.msg_type);
        if (type == WireMsgType::NewOrder) {
            Order o;
            o.id = order_id;
            o.side = static_cast<Side>(req.side);
            o.type = static_cast<OrderType>(req.order_type);
            o.price = req.price;
            o.quantity = req.quantity;
            o.orig_qty = req.quantity;
            while (!engine.submit(o)) std::this_thread::yield();
        } else if (type == WireMsgType::Cancel) {
            while (!engine.cancel(order_id)) std::this_thread::yield();
        } else if (type == WireMsgType::Modify) {
            while (!engine.modify(order_id, req.price, req.quantity)) std::this_thread::yield();
        }
    }

    conn->alive.store(false, std::memory_order_release);
    ::close(client_fd);
    {
        // Erase from the map BEFORE signaling/joining the writer thread and
        // deleting: send_report_to_client holds g_conn_mu for its whole
        // lookup+enqueue, so once this erase completes under the same
        // lock, no in-flight matching-thread call can still be holding a
        // pointer to `conn` - safe to delete after the writer joins.
        std::lock_guard<std::mutex> lock(g_conn_mu);
        g_connections.erase(conn_id);
    }
    {
        std::lock_guard<std::mutex> lock(conn->out_mu);
        conn->shutdown = true;
    }
    conn->out_cv.notify_all();
    if (conn->writer.joinable()) conn->writer.join();
    delete conn;

    std::printf("[server] connection %u closed\n", conn_id);
}

} // namespace

int main(int argc, char** argv) {
    int port = 5555;
    if (argc > 1) port = std::atoi(argv[1]);

    std::signal(SIGINT, handle_sigint);
    std::signal(SIGPIPE, SIG_IGN); // writing to a closed socket shouldn't kill the server

    MatchingEngine engine("GATEWAY_SYM", 9000, 11000, 1 << 22);
    engine.start([](const ExecutionReport& r) {
        send_report_to_client(r);
    }, /*cpu_affinity=*/0);

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { std::perror("socket"); return 1; }

    int reuse = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("bind"); return 1;
    }
    if (::listen(listen_fd, 64) < 0) { std::perror("listen"); return 1; }

    std::printf("[server] matching engine gateway listening on port %d\n", port);

    std::atomic<uint32_t> next_conn_id{1};
    std::vector<std::thread> conn_threads;

    while (g_running.load()) {
        sockaddr_in client_addr{};
        socklen_t len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&client_addr), &len);
        if (client_fd < 0) {
            if (!g_running.load()) break;
            continue;
        }
        uint32_t conn_id = next_conn_id.fetch_add(1);
        std::printf("[server] accepted connection %u\n", conn_id);
        conn_threads.emplace_back(connection_thread, std::ref(engine), client_fd, conn_id);
    }

    ::close(listen_fd);
    for (auto& t : conn_threads) if (t.joinable()) t.join();
    engine.stop();
    return 0;
}
