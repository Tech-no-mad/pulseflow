#pragma once

#include "pulseflow/types.hpp"

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <type_traits>

namespace pulseflow {

/// Cache-line-aligned Lock-Free Single-Producer Single-Consumer (SPSC) ring buffer.
/// Uses acquire/release memory ordering and producer/consumer cached remote indices
/// to eliminate false sharing and minimize cross-core cache invalidations.
template <typename T, std::size_t Capacity>
    requires(std::is_trivially_copyable_v<T> && std::has_single_bit(Capacity) && Capacity >= 2)
class SpscRingBuffer {
public:
    static constexpr std::size_t kCapacity = Capacity;
    static constexpr std::size_t kMask = Capacity - 1;

    SpscRingBuffer() : buffer_(std::make_unique<T[]>(Capacity)) {}
    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

    /// Attempts to enqueue one item (producer thread only).
    [[nodiscard]] bool try_push(const T& item) noexcept {
        if (!try_push_impl(item)) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    /// Enqueues an item according to the specified BackpressurePolicy.
    [[nodiscard]] bool push(const T& item, BackpressurePolicy policy) noexcept {
        if (policy == BackpressurePolicy::Reject) {
            return try_push(item);
        }
        std::uint32_t spins = 0;
        while (!try_push_impl(item)) {
            backpressure_events_.fetch_add(1, std::memory_order_relaxed);
            if (++spins < 64U) {
                // Short spin before yielding to OS scheduler
            } else {
                std::this_thread::yield();
                spins = 0;
            }
        }
        return true;
    }

    /// Attempts to dequeue one item (consumer thread only).
    [[nodiscard]] bool try_pop(T& out) noexcept {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        if (cached_tail_ == head) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (cached_tail_ == head) {
                return false;
            }
        }
        out = buffer_[head & kMask];
        head_.store(head + 1, std::memory_order_release);
        popped_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::size_t size_approx() const noexcept {
        const std::size_t tail = tail_.load(std::memory_order_acquire);
        const std::size_t head = head_.load(std::memory_order_acquire);
        return tail >= head ? (tail - head) : 0;
    }

    [[nodiscard]] std::uint64_t pushed_count() const noexcept {
        return pushed_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t popped_count() const noexcept {
        return popped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t dropped_count() const noexcept {
        return dropped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t backpressure_count() const noexcept {
        return backpressure_events_.load(std::memory_order_relaxed);
    }

private:
    [[nodiscard]] bool try_push_impl(const T& item) noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail - cached_head_ >= Capacity) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail - cached_head_ >= Capacity) {
                return false;
            }
        }
        buffer_[tail & kMask] = item;
        tail_.store(tail + 1, std::memory_order_release);
        pushed_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    // Producer-owned cache line
    alignas(kCacheLineSize) std::atomic<std::size_t> tail_{0};
    std::size_t cached_head_{0};
    std::atomic<std::uint64_t> pushed_{0};
    std::atomic<std::uint64_t> dropped_{0};
    std::atomic<std::uint64_t> backpressure_events_{0};

    // Consumer-owned cache line
    alignas(kCacheLineSize) std::atomic<std::size_t> head_{0};
    std::size_t cached_tail_{0};
    std::atomic<std::uint64_t> popped_{0};

    // Heap-allocated once at construction so large rings never overflow caller stack
    alignas(kCacheLineSize) std::unique_ptr<T[]> buffer_;
};

/// Bounded Lock-Free Multi-Producer Single-Consumer (MPSC) ring buffer
/// based on Dmitry Vyukov's per-slot sequence-numbered bounded queue.
template <typename T, std::size_t Capacity>
    requires(std::is_trivially_copyable_v<T> && std::has_single_bit(Capacity) && Capacity >= 2)
class MpscRingBuffer {
public:
    static constexpr std::size_t kCapacity = Capacity;
    static constexpr std::size_t kMask = Capacity - 1;

    MpscRingBuffer() : slots_(std::make_unique<Slot[]>(Capacity)) {
        for (std::size_t i = 0; i < Capacity; ++i) {
            slots_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    MpscRingBuffer(const MpscRingBuffer&) = delete;
    MpscRingBuffer& operator=(const MpscRingBuffer&) = delete;

    /// Thread-safe push callable concurrently by any number of producer threads.
    [[nodiscard]] bool try_push(const T& item) noexcept {
        if (!try_push_impl(item)) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool push(const T& item, BackpressurePolicy policy) noexcept {
        if (policy == BackpressurePolicy::Reject) {
            return try_push(item);
        }
        std::uint32_t spins = 0;
        while (!try_push_impl(item)) {
            backpressure_events_.fetch_add(1, std::memory_order_relaxed);
            if (++spins >= 64U) {
                std::this_thread::yield();
                spins = 0;
            }
        }
        return true;
    }

    /// Single-consumer pop (must only be called by the owning consumer thread).
    [[nodiscard]] bool try_pop(T& out) noexcept {
        const std::size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        Slot& slot = slots_[pos & kMask];
        const std::size_t seq = slot.sequence.load(std::memory_order_acquire);
        const auto diff =
            static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos + 1);
        if (diff < 0) {
            return false;
        }
        out = slot.data;
        slot.sequence.store(pos + Capacity, std::memory_order_release);
        dequeue_pos_.store(pos + 1, std::memory_order_relaxed);
        popped_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] bool empty() const noexcept {
        const std::size_t pos = dequeue_pos_.load(std::memory_order_acquire);
        const std::size_t seq = slots_[pos & kMask].sequence.load(std::memory_order_acquire);
        return static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos + 1) < 0;
    }

    [[nodiscard]] std::uint64_t pushed_count() const noexcept {
        return pushed_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t popped_count() const noexcept {
        return popped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t dropped_count() const noexcept {
        return dropped_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t backpressure_count() const noexcept {
        return backpressure_events_.load(std::memory_order_relaxed);
    }

private:
    [[nodiscard]] bool try_push_impl(const T& item) noexcept {
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            Slot& slot = slots_[pos & kMask];
            const std::size_t seq = slot.sequence.load(std::memory_order_acquire);
            const auto diff =
                static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos);
            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed)) {
                    slot.data = item;
                    slot.sequence.store(pos + 1, std::memory_order_release);
                    pushed_.fetch_add(1, std::memory_order_relaxed);
                    return true;
                }
            } else if (diff < 0) {
                return false;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
    }

    struct alignas(kCacheLineSize) Slot {
        std::atomic<std::size_t> sequence{0};
        T data{};
    };

    alignas(kCacheLineSize) std::unique_ptr<Slot[]> slots_;
    alignas(kCacheLineSize) std::atomic<std::size_t> enqueue_pos_{0};
    alignas(kCacheLineSize) std::atomic<std::size_t> dequeue_pos_{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> pushed_{0};
    std::atomic<std::uint64_t> dropped_{0};
    std::atomic<std::uint64_t> backpressure_events_{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> popped_{0};
};

}  // namespace pulseflow
