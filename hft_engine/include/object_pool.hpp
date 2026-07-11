#pragma once
#include <vector>
#include <cstdint>
#include <stdexcept>

namespace hft {

// A simple free-list backed object pool. All Order objects live in one
// contiguous, preallocated vector. Acquiring/releasing an order is O(1)
// and never touches the heap after warm-up, which is essential to keep
// the matching hot path allocation-free.
template <typename T>
class ObjectPool {
public:
    explicit ObjectPool(size_t capacity) : storage_(capacity), free_list_(capacity) {
        for (size_t i = 0; i < capacity; ++i) free_list_[i] = static_cast<int32_t>(capacity - 1 - i);
        free_top_ = static_cast<int32_t>(capacity);
    }

    // Returns the index of a free slot, or -1 if the pool is exhausted.
    int32_t acquire() {
        if (free_top_ == 0) return -1;
        return free_list_[--free_top_];
    }

    void release(int32_t index) {
        free_list_[free_top_++] = index;
    }

    T& operator[](int32_t index) { return storage_[index]; }
    const T& operator[](int32_t index) const { return storage_[index]; }

    size_t capacity() const { return storage_.size(); }
    size_t in_use() const { return storage_.size() - free_top_; }

private:
    std::vector<T> storage_;
    std::vector<int32_t> free_list_;
    int32_t free_top_ = 0;
};

} // namespace hft
