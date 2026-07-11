#pragma once
#include <vector>
#include <thread>
#include <queue>
#include <functional>
#include <mutex>
#include <condition_variable>
#include <atomic>

namespace hft {

// General-purpose thread pool used for work that must NOT run on the
// matching thread: writing the trade log to disk, pushing execution
// reports out over a network gateway, updating a market-data feed, etc.
// Kept deliberately simple (mutex + condvar) since this is off the
// latency-critical path; the matching core itself never uses this.
class ThreadPool {
public:
    explicit ThreadPool(size_t n_threads) {
        workers_.reserve(n_threads);
        for (size_t i = 0; i < n_threads; ++i) {
            workers_.emplace_back([this] { worker_loop(); });
        }
    }

    ~ThreadPool() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : workers_) if (t.joinable()) t.join();
    }

    void enqueue(std::function<void()> job) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            jobs_.push(std::move(job));
        }
        cv_.notify_one();
    }

    size_t pending() const {
        std::lock_guard<std::mutex> lock(mu_);
        return jobs_.size();
    }

private:
    void worker_loop() {
        for (;;) {
            std::function<void()> job;
            {
                std::unique_lock<std::mutex> lock(mu_);
                cv_.wait(lock, [this] { return stop_ || !jobs_.empty(); });
                if (stop_ && jobs_.empty()) return;
                job = std::move(jobs_.front());
                jobs_.pop();
            }
            job();
        }
    }

    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> jobs_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    bool stop_ = false;
};

} // namespace hft
