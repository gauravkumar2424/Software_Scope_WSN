#ifndef RING_BUFFER_H
#define RING_BUFFER_H

#include <vector>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <random>
#include <limits>
#include <cmath>

enum class BufferMode {
    DROP,
    WAIT,
    TIMED_WAIT,
    ADAPTIVE_TIMED_WAIT,
    ADAPTIVE_IMPORTANCE,
    RANDOM_DROP,
    DROP_MIDDLE,
    DROP_LOW_VARIANCE
};

template <typename T>
class RingBuffer {
public:
    RingBuffer(size_t capacity, BufferMode mode = BufferMode::DROP,
               std::chrono::milliseconds timeout = std::chrono::milliseconds(20))
        : capacity_(capacity),
          mode_(mode),
          timeout_(timeout),
          head_(0),
          tail_(0),
          size_(0),
          drop_count_(0),
          max_producer_wait_ms_(0.0) {
        buffer_.resize(capacity_);
    }

    void push(const T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        auto start = std::chrono::high_resolution_clock::now();

        while (size_ == capacity_) {
            if (mode_ == BufferMode::WAIT) {
                cond_full_.wait(lock);
            } else if (mode_ == BufferMode::TIMED_WAIT || mode_ == BufferMode::ADAPTIVE_TIMED_WAIT) {
                auto effective_timeout = (mode_ == BufferMode::ADAPTIVE_TIMED_WAIT)
                                         ? std::chrono::milliseconds(static_cast<long>(timeout_.count() * (1.0 - static_cast<double>(size_) / capacity_)))
                                         : timeout_;

                if (!cond_full_.wait_for(lock, effective_timeout, [this] { return size_ < capacity_; })) {
                    performEviction();
                }
            } else {
                performEviction();
            }
        }

        auto end = std::chrono::high_resolution_clock::now();
        double wait_ms = std::chrono::duration<double, std::milli>(end - start).count();
        if (wait_ms > max_producer_wait_ms_) {
            max_producer_wait_ms_ = wait_ms;
        }

        buffer_[tail_] = value;
        tail_ = (tail_ + 1) % capacity_;
        ++size_;

        cond_empty_.notify_one();
    }

    T pop() {
        std::unique_lock<std::mutex> lock(mutex_);
        cond_empty_.wait(lock, [this] { return size_ > 0 || !running_; });

        if (size_ == 0) {
            throw std::runtime_error("Buffer is empty and production finished");
        }

        T value = buffer_[head_];
        head_ = (head_ + 1) % capacity_;
        --size_;

        cond_full_.notify_one();
        return value;
    }

    void finish() {
        std::unique_lock<std::mutex> lock(mutex_);
        running_ = false;
        cond_empty_.notify_all();
    }

    size_t getDropCount() const { return drop_count_; }
    double getMaxProducerWaitMs() const { return max_producer_wait_ms_; }

private:
    size_t capacity_;
    BufferMode mode_;
    std::chrono::milliseconds timeout_;

    std::vector<T> buffer_;
    size_t head_;
    size_t tail_;
    size_t size_;
    bool running_ = true;

    mutable std::mutex mutex_;
    std::condition_variable cond_full_;
    std::condition_variable cond_empty_;

    size_t drop_count_ = 0;
    double max_producer_wait_ms_ = 0.0;

    void performEviction() {
        if (size_ == 0) return;

        size_t idx_to_remove = 0;

        switch (mode_) {
            case BufferMode::DROP:
            case BufferMode::ADAPTIVE_TIMED_WAIT:
                idx_to_remove = head_;  // drop oldest
                break;

            case BufferMode::RANDOM_DROP:
                idx_to_remove = rand() % size_;
                break;

            case BufferMode::DROP_MIDDLE:
                idx_to_remove = size_ / 2;
                break;

            case BufferMode::DROP_LOW_VARIANCE: {
                double min_var = std::numeric_limits<double>::max();
                for (size_t i = 1; i < size_ - 1; ++i) {
                    double v1 = buffer_[(head_ + i - 1) % capacity_];
                    double v2 = buffer_[(head_ + i) % capacity_];
                    double v3 = buffer_[(head_ + i + 1) % capacity_];
                    double mean = (v1 + v2 + v3) / 3.0;
                    double var = ((v1 - mean) * (v1 - mean) + (v2 - mean) * (v2 - mean) + (v3 - mean) * (v3 - mean)) / 3.0;
                    if (var < min_var) {
                        min_var = var;
                        idx_to_remove = i;
                    }
                }
                break;
            }

            case BufferMode::ADAPTIVE_IMPORTANCE: {
                double min_deriv = std::numeric_limits<double>::max();
                for (size_t i = 1; i < size_; ++i) {
                    double deriv = std::abs(buffer_[(head_ + i) % capacity_] - buffer_[(head_ + i - 1) % capacity_]);
                    if (deriv < min_deriv) {
                        min_deriv = deriv;
                        idx_to_remove = i;
                    }
                }
                break;
            }

            default:
                idx_to_remove = head_;  // fallback
                break;
        }

        // Remove the selected index (shift elements left)
        for (size_t i = idx_to_remove; i < size_ - 1; ++i) {
            size_t src = (head_ + i + 1) % capacity_;
            size_t dst = (head_ + i) % capacity_;
            buffer_[dst] = buffer_[src];
        }
        --size_;
        ++drop_count_;
    }
};

#endif // RING_BUFFER_H
