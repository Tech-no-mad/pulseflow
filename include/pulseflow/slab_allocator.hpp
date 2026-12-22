#pragma once

#include "pulseflow/types.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace pulseflow {

/// Single-threaded O(1) deterministic fixed-block Slab Pool.
/// Pre-allocates contiguous aligned storage upfront so hot-path allocations
/// never hit OS/malloc locks or cause heap fragmentation.
template <typename T>
class SlabPool {
public:
    explicit SlabPool(std::size_t capacity)
        : capacity_(capacity),
          slots_(capacity) {
        assert(capacity > 0 && "SlabPool capacity must be positive");
        for (std::size_t i = 0; i + 1 < capacity_; ++i) {
            slots_[i].next_free = i + 1;
        }
        slots_[capacity_ - 1].next_free = kInvalidIndex;
        free_head_ = 0;
    }

    SlabPool(const SlabPool&) = delete;
    SlabPool& operator=(const SlabPool&) = delete;
    SlabPool(SlabPool&&) = delete;
    SlabPool& operator=(SlabPool&&) = delete;

    ~SlabPool() = default;

    /// Constructs T in-place in an available slab slot. Returns nullptr if exhausted.
    template <typename... Args>
    [[nodiscard]] T* allocate(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args...>) {
        if (free_head_ == kInvalidIndex) {
            ++failed_allocs_;
            return nullptr;
        }
        const std::size_t idx = free_head_;
        free_head_ = slots_[idx].next_free;
        slots_[idx].in_use = true;
        ++active_count_;
        ++total_allocs_;
        if (active_count_ > peak_count_) {
            peak_count_ = active_count_;
        }
        T* ptr = std::construct_at(reinterpret_cast<T*>(slots_[idx].storage),
                                   std::forward<Args>(args)...);
        return ptr;
    }

    /// Destroys T and returns its slot to the free list in O(1).
    void deallocate(T* ptr) noexcept {
        if (ptr == nullptr) {
            return;
        }
        const std::size_t idx = index_of(ptr);
        assert(idx < capacity_ && "Pointer does not belong to this SlabPool");
        assert(slots_[idx].in_use && "Double-free detected in SlabPool");
        std::destroy_at(ptr);
        slots_[idx].in_use = false;
        slots_[idx].next_free = free_head_;
        free_head_ = idx;
        --active_count_;
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] std::size_t active_count() const noexcept { return active_count_; }
    [[nodiscard]] std::size_t peak_count() const noexcept { return peak_count_; }
    [[nodiscard]] std::size_t total_allocs() const noexcept { return total_allocs_; }
    [[nodiscard]] std::size_t failed_allocs() const noexcept { return failed_allocs_; }
    [[nodiscard]] bool owns(const T* ptr) const noexcept {
        if (ptr == nullptr) {
            return false;
        }
        const auto addr = reinterpret_cast<std::uintptr_t>(ptr);
        const auto begin_addr = reinterpret_cast<std::uintptr_t>(slots_.data());
        const auto end_addr = begin_addr + capacity_ * sizeof(Slot);
        if (addr < begin_addr || addr >= end_addr) {
            return false;
        }
        const std::size_t offset = addr - begin_addr;
        return (offset % sizeof(Slot)) == 0;
    }

private:
    static constexpr std::size_t kInvalidIndex = static_cast<std::size_t>(-1);

    struct alignas(alignof(T) > kCacheLineSize ? alignof(T) : kCacheLineSize) Slot {
        alignas(T) std::byte storage[sizeof(T)];
        std::size_t next_free{kInvalidIndex};
        bool in_use{false};
    };

    [[nodiscard]] std::size_t index_of(const T* ptr) const noexcept {
        const auto addr = reinterpret_cast<std::uintptr_t>(ptr);
        const auto base = reinterpret_cast<std::uintptr_t>(slots_.data());
        assert(addr >= base);
        return static_cast<std::size_t>((addr - base) / sizeof(Slot));
    }

    std::size_t capacity_;
    std::vector<Slot> slots_;
    std::size_t free_head_{kInvalidIndex};
    std::size_t active_count_{0};
    std::size_t peak_count_{0};
    std::size_t total_allocs_{0};
    std::size_t failed_allocs_{0};
};

/// Lock-free thread-safe fixed-block Slab Pool using a tagged Treiber free-list
/// (32-bit version tag + 32-bit slot index packed into a 64-bit atomic) to prevent
/// ABA hazards across concurrent producer/consumer threads.
template <typename T>
class ThreadSafeSlabPool {
public:
    explicit ThreadSafeSlabPool(std::size_t capacity)
        : capacity_(capacity),
          slots_(capacity) {
        assert(capacity > 0 && capacity <= 0xFFFFFFFEULL &&
               "ThreadSafeSlabPool capacity must be in [1, 2^32 - 2]");
        for (std::size_t i = 0; i + 1 < capacity_; ++i) {
            slots_[i].next_free.store(static_cast<std::uint32_t>(i + 1),
                                       std::memory_order_relaxed);
        }
        slots_[capacity_ - 1].next_free.store(kNullIndex, std::memory_order_relaxed);
        head_.store(pack(0U, 0U), std::memory_order_release);
    }

    ThreadSafeSlabPool(const ThreadSafeSlabPool&) = delete;
    ThreadSafeSlabPool& operator=(const ThreadSafeSlabPool&) = delete;

    ~ThreadSafeSlabPool() = default;

    template <typename... Args>
    [[nodiscard]] T* allocate(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args...>) {
        std::uint64_t old_head = head_.load(std::memory_order_acquire);
        for (;;) {
            const std::uint32_t idx = unpack_index(old_head);
            if (idx == kNullIndex) {
                failed_allocs_.fetch_add(1, std::memory_order_relaxed);
                return nullptr;
            }
            const std::uint32_t tag = unpack_tag(old_head);
            const std::uint32_t next_idx = slots_[idx].next_free.load(std::memory_order_relaxed);
            const std::uint64_t new_head = pack(next_idx, tag + 1U);
            if (head_.compare_exchange_weak(old_head, new_head,
                                            std::memory_order_acquire,
                                            std::memory_order_acquire)) {
                active_count_.fetch_add(1, std::memory_order_relaxed);
                total_allocs_.fetch_add(1, std::memory_order_relaxed);
                return std::construct_at(reinterpret_cast<T*>(slots_[idx].storage),
                                         std::forward<Args>(args)...);
            }
        }
    }

    void deallocate(T* ptr) noexcept {
        if (ptr == nullptr) {
            return;
        }
        const std::uint32_t idx = index_of(ptr);
        std::destroy_at(ptr);

        std::uint64_t old_head = head_.load(std::memory_order_acquire);
        for (;;) {
            const std::uint32_t head_idx = unpack_index(old_head);
            const std::uint32_t tag = unpack_tag(old_head);
            slots_[idx].next_free.store(head_idx, std::memory_order_relaxed);
            const std::uint64_t new_head = pack(idx, tag + 1U);
            if (head_.compare_exchange_weak(old_head, new_head,
                                            std::memory_order_release,
                                            std::memory_order_acquire)) {
                active_count_.fetch_sub(1, std::memory_order_relaxed);
                return;
            }
        }
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] std::size_t active_count() const noexcept {
        return active_count_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::size_t total_allocs() const noexcept {
        return total_allocs_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::size_t failed_allocs() const noexcept {
        return failed_allocs_.load(std::memory_order_relaxed);
    }

private:
    static constexpr std::uint32_t kNullIndex = 0xFFFFFFFFU;

    struct alignas(kCacheLineSize) Slot {
        alignas(T) std::byte storage[sizeof(T)];
        std::atomic<std::uint32_t> next_free{kNullIndex};
    };

    [[nodiscard]] static constexpr std::uint64_t pack(std::uint32_t idx, std::uint32_t tag) noexcept {
        return (static_cast<std::uint64_t>(tag) << 32U) | static_cast<std::uint64_t>(idx);
    }

    [[nodiscard]] static constexpr std::uint32_t unpack_index(std::uint64_t v) noexcept {
        return static_cast<std::uint32_t>(v & 0xFFFFFFFFULL);
    }

    [[nodiscard]] static constexpr std::uint32_t unpack_tag(std::uint64_t v) noexcept {
        return static_cast<std::uint32_t>(v >> 32U);
    }

    [[nodiscard]] std::uint32_t index_of(const T* ptr) const noexcept {
        const auto addr = reinterpret_cast<std::uintptr_t>(ptr);
        const auto base = reinterpret_cast<std::uintptr_t>(slots_.data());
        assert(addr >= base);
        const std::size_t idx = static_cast<std::size_t>((addr - base) / sizeof(Slot));
        assert(idx < capacity_);
        return static_cast<std::uint32_t>(idx);
    }

    std::size_t capacity_;
    std::vector<Slot> slots_;
    alignas(kCacheLineSize) std::atomic<std::uint64_t> head_{0};
    alignas(kCacheLineSize) std::atomic<std::size_t> active_count_{0};
    alignas(kCacheLineSize) std::atomic<std::size_t> total_allocs_{0};
    alignas(kCacheLineSize) std::atomic<std::size_t> failed_allocs_{0};
};

/// RAII deleter & smart handle for objects allocated from any PoolType.
template <typename T, typename PoolType>
struct PoolDeleter {
    PoolType* pool{nullptr};

    void operator()(T* ptr) const noexcept {
        if (pool != nullptr && ptr != nullptr) {
            pool->deallocate(ptr);
        }
    }
};

template <typename T, typename PoolType>
using PooledPtr = std::unique_ptr<T, PoolDeleter<T, PoolType>>;

template <typename T, typename PoolType, typename... Args>
[[nodiscard]] PooledPtr<T, PoolType> make_pooled(PoolType& pool, Args&&... args) {
    T* raw = pool.allocate(std::forward<Args>(args)...);
    return PooledPtr<T, PoolType>(raw, PoolDeleter<T, PoolType>{&pool});
}

}  // namespace pulseflow
