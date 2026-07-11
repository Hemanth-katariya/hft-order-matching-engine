#pragma once
#include <cstddef>
#include <cstdint>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <cstring>

namespace hft::net {

// TCP is a byte stream, not a message stream - a single send() on one end
// can arrive as multiple recv()s on the other, or vice versa. These
// helpers loop until exactly `len` bytes have been transferred (or the
// connection dies), which is required for the fixed-size wire protocol
// to be parsed correctly.

inline bool send_all(int fd, const void* buf, size_t len) {
    const char* p = static_cast<const char*>(buf);
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, p + sent, len - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

inline bool recv_all(int fd, void* buf, size_t len) {
    char* p = static_cast<char*>(buf);
    size_t got = 0;
    while (got < len) {
        ssize_t n = ::recv(fd, p + got, len - got, 0);
        if (n <= 0) return false; // 0 = peer closed, <0 = error
        got += static_cast<size_t>(n);
    }
    return true;
}

// Disables Nagle's algorithm - without this, small fixed-size messages
// like ours get buffered up to ~40ms waiting to coalesce with more data,
// which would dominate and hide the actual matching-engine latency we're
// trying to measure. Every low-latency trading system disables this.
inline void set_low_latency_opts(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

} // namespace hft::net
