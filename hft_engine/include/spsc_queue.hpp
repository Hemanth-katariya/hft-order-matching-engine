#pragma once
#include <atomic>
#include <vector>
#include <cstddef>
#include <optional>
#include <new>

namespace hft {

// Fixed-capacity, lock-free ring buffer.
//  - Multiple producers may call try_push concurrently (CAS on write_idx).
//  - A single consumer calls try_pop (matching thread drains it).
// This gives us a lock-free MPSC queue, which is exactly the shape a
// matching engine needs: many client/gateway threads feeding one
// deterministic matching core.
template <typename T, size_t Capacity>
class MPSCQueue {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");

public:
    MPSCQueue() : buffer_(Capacity) {
        for (auto& slot : buffer_) slot.sequence.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < Capacity; ++i) buffer_[i].sequence.store(i, std::memory_order_relaxed);
    }

    // Multi-producer safe push. Returns false if the queue is full.
    bool try_push(const T& item) {
        Slot* slot;
        size_t pos = write_idx_.load(std::memory_order_relaxed);
        for (;;) {
            slot = &buffer_[pos & (Capacity - 1)];
            size_t seq = slot->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
            if (diff == 0) {
                // slot is free; try to claim it
                if (write_idx_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false; // queue full
            } else {
                pos = write_idx_.load(std::memory_order_relaxed);
            }
        }
        slot->data = item;
        slot->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Single-consumer pop. Returns false if the queue is empty.
    bool try_pop(T& out) {
        Slot* slot = &buffer_[read_idx_ & (Capacity - 1)];
        size_t seq = slot->sequence.load(std::memory_order_acquire);
        intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(read_idx_ + 1);
        if (diff != 0) return false; // empty
        out = slot->data;
        slot->sequence.store(read_idx_ + Capacity, std::memory_order_release);
        ++read_idx_;
        return true;
    }

    size_t approx_size() const {
        return write_idx_.load(std::memory_order_relaxed) - read_idx_;
    }

private:
    struct Slot {
        std::atomic<size_t> sequence;
        T data;
    };

    // Padding to avoid false sharing between producer/consumer cache lines.
    alignas(64) std::atomic<size_t> write_idx_{0};
    alignas(64) size_t read_idx_{0};
    std::vector<Slot> buffer_;
};

} // namespace hft
