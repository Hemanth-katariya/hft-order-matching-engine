#pragma once
#include <cstdint>

namespace hft::wire {

// Fixed-size binary messages sent directly over TCP (no framing needed
// since every message is exactly sizeof(WireOrderRequest) or
// sizeof(WireExecutionReport) bytes) - the same approach real low-latency
// binary protocols (ITCH/OUCH-style) use: fixed layout, no parsing
// overhead, no length prefix, no text encoding.
//
// NOTE on portability: this assumes client and server share the same
// endianness (true for loopback / same-architecture testing, which is
// what this project targets). A production implementation would convert
// multi-byte fields to network byte order (or use a schema-based
// serializer like SBE/FlatBuffers) before this protocol could safely
// cross architectures. Documenting that gap here rather than silently
// pretending it doesn't exist.

#pragma pack(push, 1)

enum class WireMsgType : uint8_t { NewOrder = 0, Cancel = 1, Modify = 2 };

struct WireOrderRequest {
    uint8_t  magic      = 0xA5;      // simple framing sanity-check byte
    uint8_t  msg_type    = 0;         // WireMsgType
    uint64_t client_seq  = 0;         // client-assigned id, unique per connection
    uint8_t  side        = 0;         // 0 = Buy, 1 = Sell
    uint8_t  order_type  = 0;         // 0=Limit 1=Market 2=IOC 3=FOK
    int64_t  price       = 0;
    uint64_t quantity    = 0;
    int64_t  client_send_ts_ns = 0;   // client's local send timestamp (for RTT)
};
static_assert(sizeof(WireOrderRequest) == 36, "wire layout changed - check both ends");

struct WireExecutionReport {
    uint8_t  magic          = 0x5A;
    uint64_t order_id       = 0;      // server-assigned global order id
    uint64_t client_seq     = 0;      // echoed back so the client can match it to its own request
    uint64_t counterparty   = 0;
    uint8_t  side           = 0;
    int64_t  price          = 0;
    uint64_t exec_qty       = 0;
    uint64_t leaves_qty     = 0;
    uint8_t  status         = 0;      // OrderStatus
    int64_t  client_send_ts_ns = 0;   // echoed back for client-side RTT calc
    int64_t  server_report_ts_ns = 0; // server's local report timestamp (server-side latency)
};
static_assert(sizeof(WireExecutionReport) == 67, "wire layout changed - check both ends");

#pragma pack(pop)

} // namespace hft::wire
