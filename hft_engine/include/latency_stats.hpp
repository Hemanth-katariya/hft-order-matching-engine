#pragma once
#include <vector>
#include <algorithm>
#include <cstdint>
#include <numeric>
#include <atomic>

namespace hft {

// Preallocated latency recorder. Push raw samples during the run (O(1),
// no allocation, no locking beyond an atomic index bump), compute
// percentiles once, after the run is over. This is the same idea as an
// HDR histogram: never do math in the hot path.
class LatencyRecorder {
public:
    explicit LatencyRecorder(size_t capacity) : samples_(capacity) {}

    // Safe to call from multiple threads concurrently.
    void record(int64_t nanos) {
        size_t i = count_.fetch_add(1, std::memory_order_relaxed);
        if (i < samples_.size()) samples_[i] = nanos;
        else overflow_.fetch_add(1, std::memory_order_relaxed);
    }

    struct Stats {
        double min_us, max_us, mean_us, p50_us, p90_us, p99_us, p999_us;
        size_t n;
    };

    Stats compute() {
        size_t n = std::min(count_.load(std::memory_order_relaxed), samples_.size());
        std::vector<int64_t> data(samples_.begin(), samples_.begin() + n);
        std::sort(data.begin(), data.end());

        Stats s{};
        s.n = n;
        if (n == 0) return s;
        auto at = [&](double pct) -> double {
            size_t idx = std::min(n - 1, static_cast<size_t>(pct * n));
            return data[idx] / 1000.0; // ns -> us
        };
        s.min_us = data.front() / 1000.0;
        s.max_us = data.back() / 1000.0;
        s.mean_us = std::accumulate(data.begin(), data.end(), 0.0) / n / 1000.0;
        s.p50_us = at(0.50);
        s.p90_us = at(0.90);
        s.p99_us = at(0.99);
        s.p999_us = at(0.999);
        return s;
    }

private:
    std::vector<int64_t> samples_;
    std::atomic<size_t> count_{0};
    std::atomic<size_t> overflow_{0};
};

} // namespace hft
