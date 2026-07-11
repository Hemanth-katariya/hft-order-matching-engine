# HFT Order Matching Engine (C++20)

A single-symbol, price-time-priority matching engine built the way real
exchange cores are built: **one single-threaded matching core with no
shared mutable state**, fed by many producer threads through a lock-free
queue. No mutex ever protects the order book.

## Why single-writer, not "lock everything"

The naive approach — many threads calling into a shared order book,
protected by a mutex — is *not* how real matching engines work, and it's
also slow: contention on a single lock serializes everything anyway, while
adding lock overhead and destroying cache locality. Instead:

```
[client thread] --\
[client thread] ---> lock-free MPSC queue --> [ONE matching thread] --> ExecutionReport --> [thread pool: logging/I-O]
[client thread] --/
```

Because exactly one thread ever mutates the book, the book itself needs
zero synchronization. Determinism (replayable order of operations) and
correctness come for free. This mirrors the Disruptor / single-writer
pattern used in real low-latency trading systems.

## Components

| File | Responsibility |
|---|---|
| `include/order.hpp` | Order, Command, ExecutionReport, enums |
| `include/spsc_queue.hpp` | Lock-free MPSC ring buffer (CAS-based, cache-line padded) |
| `include/object_pool.hpp` | Free-list pool allocator — zero heap allocation on the hot path |
| `include/order_book.hpp` | Flat-array price levels (O(1) best-price access) + intrusive FIFO linked lists (O(1) insert/remove) + hash index for O(1) cancel/modify |
| `include/matching_engine.hpp` | The matching core: Limit/Market/IOC/FOK, Cancel, Modify, price-time priority crossing |
| `include/latency_stats.hpp` | Allocation-free latency recorder computing p50/p90/p99/p99.9 after the run |
| `include/thread_pool.hpp` | Generic pool for off-hot-path work (trade log writes, gateway I/O) |
| `src/main.cpp` | Multi-threaded throughput/latency benchmark harness |
| `src/core_bench.cpp` | Single-threaded microbenchmark isolating pure matching-algorithm cost |
| `include/wire_protocol.hpp` | Fixed-size binary wire protocol for the TCP gateway |
| `include/net_util.hpp` | Socket send/recv-all helpers, TCP_NODELAY setup |
| `src/gateway_server.cpp` | TCP server wrapping the matching engine — real client/server network boundary |
| `src/tcp_client.cpp` | TCP client — submits orders over the network, measures round-trip latency |
| `tests/test_matching.cpp` | 9 correctness scenarios (see below) |

## Order book data structure

- Price is stored as an integer **tick offset**, not floating point — no
  float comparisons anywhere in the matching path.
- Each side (bid/ask) is a flat `std::vector<PriceLevel>` indexed directly
  by tick, so **best-price lookup and level access are O(1)**, not O(log n)
  as with a `std::map`/red-black tree based book. `best_bid_tick_` /
  `best_ask_tick_` are maintained incrementally and only rescanned when the
  touch level empties.
- Each `PriceLevel` is the head/tail of an **intrusive doubly linked list**
  of orders (indices into a pool, not pointers) — insert/remove at a level
  is O(1), and FIFO order = time priority.
- An `unordered_map<OrderId, pool_index>` gives O(1) cancel/modify lookup.
- All `Order` objects live in one preallocated `ObjectPool` — **no heap
  allocation** happens once the pool is warmed up, which matters a lot for
  tail latency (`malloc` is not latency-deterministic).

## Order types implemented

- **LIMIT** — matches while price crosses, rests the remainder.
- **MARKET** — sweeps the book at whatever price is available, never rests.
- **IOC** (Immediate-Or-Cancel) — matches what it can immediately, cancels
  any remainder; never rests.
- **FOK** (Fill-Or-Kill) — pre-checks total available liquidity across
  price levels *before* touching the book; either fills completely or is
  killed with **zero** partial fills (no partial-then-rollback trick —
  it's checked up front so the book is never left in an inconsistent
  state).
- **CANCEL** — O(1) removal via the id index.
- **MODIFY** — quantity *decrease* at the same price keeps time priority
  (in-place); price change or quantity *increase* loses priority (modeled
  as cancel + re-insert at the back of the new level), matching how real
  venues treat modifies.

## Correctness tests

`tests/test_matching.cpp` — no external framework, pure C++20, run with
`make test`:

1. Price-time priority within a level (first-in, first-matched)
2. Price priority across levels (better price fills first, even if it
   arrived later)
3. IOC never rests unfilled remainder
4. FOK kills with zero fill when liquidity is insufficient
5. FOK fills completely when liquidity is sufficient
6. Market order sweeps multiple levels, never rests
7. Cancel removes a resting order from the book
8. Modify (qty decrease) preserves time priority
9. Modify (qty increase) loses time priority, requeues behind other orders

All 9 pass.

## Benchmarks — and an honest caveat about this environment

This was built and benchmarked in a **single-core** sandbox
(`nproc` = 1). That's the worst possible environment for a
multi-threaded design: the producer thread(s), the matching thread, and
the logging thread pool are all fighting over one core, and the built-in
busy-spin (correct for a real isolated-core deployment) actively hurts
you when there's no second core to spin on. Cross-thread latency numbers
measured here (`matching_bench`) are dominated by scheduler noise, not by
the engine — they are **not representative** of real hardware and
shouldn't be quoted.

To get a number that *is* meaningful, `src/core_bench.cpp` bypasses the
queue and worker thread entirely and drives the matching algorithm
directly, single-threaded, in a tight loop — this isolates the actual
cost of the hash lookup + linked-list splice + price-level access per
order:

```
$ ./build/core_bench 2000000
orders:        2,000,000
trades:        3,082,986
throughput:    4,186,832 orders/sec
avg:           238.8 ns/order
p50 latency:   0.17 us
p90 latency:   7.6 us
p99 latency:   686 us   <-- see note below
```

**On the p99 tail**: the current best-price tracking rescans linearly
when the touch level empties (`rescan_best_bid`/`rescan_best_ask`). With
a wide price range and thin levels this occasionally walks a long way,
which shows up as p99/p99.9 tail latency. The honest fix — and a good
thing to bring up proactively in an interview — is to replace the linear
rescan with a bitset (or a small per-side skip structure) marking
occupied price levels, giving O(1) worst-case "next occupied level"
lookup via `__builtin_ctz`/`clz`-style bit tricks. That's the natural
next optimization pass and I'd rather flag it than hide it behind a
cherry-picked benchmark.

**On multi-threaded numbers**: run `./build/matching_bench --threads N
--orders M` on real multi-core hardware (4+ cores, ideally with isolated
cores + CPU pinning via the `cpu_affinity` param already wired into
`MatchingEngine::start`) to get throughput/latency numbers that actually
reflect the producer/consumer pipeline design. On this sandbox those
numbers are noise; on real hardware, the single-writer design + lock-free
queue + zero-allocation pool is exactly the shape that gets you into
single-digit-microsecond median matching latency.

## TCP order gateway (network layer)

The matching engine itself is transport-agnostic — it was originally driven
only via direct in-process C++ calls. `src/gateway_server.cpp` and
`src/tcp_client.cpp` add a real client/server network boundary in front of
it, using a fixed-size binary wire protocol over TCP sockets
(`include/wire_protocol.hpp`, `include/net_util.hpp`).

**Architecture:**
```
[tcp_client] <--TCP socket--> [gateway_server]
                                   |-- one reader thread per connection
                                   |-- one MatchingEngine (single matching thread, as before)
                                   |-- report callback (on the matching thread) routes each
                                       ExecutionReport back to the socket of the connection
                                       that owns that order id
```

- Each accepted connection gets its own reader thread, parsing
  fixed-size `WireOrderRequest` messages and calling
  `engine.submit()/cancel()/modify()`.
- The engine's single report callback (running on the matching thread)
  looks up which connection owns a given order id, then pushes the report
  onto that connection's own outgoing queue and returns immediately — it
  never touches the socket directly. Each connection has its own
  dedicated writer thread that drains that queue and does the actual
  (blocking) socket send. This matters: the matching thread must never
  block on network I/O, since it's the *only* matching thread in the
  system — one slow/congested client blocking a direct socket write would
  otherwise stall matching for every order from every client. This is the
  same "never block the hot path" principle already used for trade-log
  writes in the in-process benchmark's thread pool, applied here to
  network I/O as well.
- `TCP_NODELAY` is set on every socket — without disabling Nagle's
  algorithm, small fixed-size messages like these get buffered for up to
  ~40ms waiting to coalesce, which would swamp the actual matching
  latency we're trying to measure.
- Order ids are constructed as `(connection_id << 40) | client_sequence`,
  so routing a Cancel/Modify back to the right connection is O(1) with no
  extra lookup table.

**Build and run:**
```
make gateway
./build/gateway_server 5555 &
./build/tcp_client --port 5555 --orders 20000 --rate 5000
```
`tcp_client` supports `--rate <orders/sec>` for paced, realistic-load
latency measurement, the same way `matching_bench` does — see the
saturation-vs-steady-state discussion earlier in this README; the same
principle applies here, doubly so, since network round trips make the
gap between "as fast as possible" and "sustainable rate" even more
pronounced.

**On latency measurement — ACK latency vs. fill latency.** An order can
generate more than one execution report over its lifetime: an immediate
acknowledgment when it rests on the book, and later, whenever some
*other, later* order happens to cross its price, a fill report. The time
between submission and that eventual fill legitimately includes however
long the order sat on the book waiting for a counterparty — that is real
market dwell time, not system latency, and a benchmark that lumps the two
together produces a misleading tail. `tcp_client` therefore reports them
separately:

- **ACK latency** (client send → first report): the true "how fast did
  the system respond" number.
- **Fill latency** (client send → any report with `exec_qty > 0`):
  includes book dwell time by construction, and is expected to have a
  much longer, more spread-out tail — this is normal and not a system
  defect.

Measured on a 12-core WSL2 machine, 20,000 orders paced at 5,000
orders/sec/connection:

| Metric | ACK latency | Fill latency |
|---|---|---|
| p50 | 33 μs | 190 μs |
| p90 | 38 μs | 12.8 ms |
| p99 | 50 μs | 285 ms |
| max | 1.1 ms | 1.76 s |

The ACK-latency column is the honest "system latency" number for the
gateway — tight, single-digit-to-tens-of-microseconds, no pathological
tail. The fill-latency column's long tail is exactly what you'd expect
from a synthetic random order stream over a short test window, where some
resting limit orders simply don't get a counterparty for a while — it
says nothing bad about the engine.

**Honest scope note on the wire protocol.** This is deliberately *not* a
production-grade serialization format:
- No endianness handling (`#pragma pack(1)` structs are sent as raw
  bytes) — this assumes client and server share the same architecture,
  true for the loopback/same-machine testing this project targets, but
  not safe across heterogeneous hardware. A production system would use
  network byte order for multi-byte fields or a schema-based serializer
  (e.g. SBE, FlatBuffers).
- No protocol versioning or capability negotiation.
- No authentication/session layer.
- Order ids must be unique per connection by construction (the
  connection-id bits guarantee this across connections automatically),
  but there's no reconciliation if a client reconnects mid-session.

These are the right things to leave out of a learning/portfolio project
and the wrong things to leave out of an actual exchange gateway — the
gap between the two is exactly the kind of thing worth being able to
explain clearly rather than paper over.



```
make test       # correctness tests
make corebench  # single-threaded algorithm benchmark (meaningful anywhere)
make bench      # multi-threaded pipeline benchmark (needs real cores to be meaningful)
./build/matching_bench --threads 8 --orders 1000000
```

## What's deliberately left out (honest scope note)

- Only one symbol per `MatchingEngine`; sharding across symbols (one
  engine + one pinned thread per symbol) is a straightforward extension
  since each engine is already fully self-contained — the harness would
  just route by symbol before pushing to the right queue.
- No persistence/crash-recovery (WAL/snapshotting) — the index-based,
  pool-allocated design makes this feasible (the whole book is one
  contiguous block that could be memcpy'd or journaled) but it isn't built.
- No FIX protocol front-end — the TCP gateway uses a simple fixed-size
  binary protocol of its own (see "TCP order gateway" above), not FIX or
  a schema-based serializer like SBE.
- Bit-set based O(1) level rescanning (see p99 note above) is a known
  next step, not yet implemented.
