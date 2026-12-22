#include "pulseflow/slab_allocator.hpp"
#include "test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

using namespace pulseflow;

struct SamplePayload {
    std::uint64_t id{0};
    double val{0.0};
    bool* destroyed_flag{nullptr};

    SamplePayload(std::uint64_t i, double v, bool* flag = nullptr)
        : id(i), val(v), destroyed_flag(flag) {}

    ~SamplePayload() {
        if (destroyed_flag != nullptr) {
            *destroyed_flag = true;
        }
    }
};

PF_TEST(slab_pool_exhaustion_and_reuse) {
    SlabPool<SamplePayload> pool(4);
    PF_EXPECT_EQ(pool.capacity(), 4U);
    PF_EXPECT_EQ(pool.active_count(), 0U);

    bool d0 = false;
    auto* p0 = pool.allocate(10ULL, 1.5, &d0);
    auto* p1 = pool.allocate(11ULL, 2.5);
    auto* p2 = pool.allocate(12ULL, 3.5);
    auto* p3 = pool.allocate(13ULL, 4.5);
    PF_EXPECT(p0 != nullptr && p1 != nullptr && p2 != nullptr && p3 != nullptr);
    PF_EXPECT(pool.owns(p0));
    PF_EXPECT_EQ(pool.active_count(), 4U);
    PF_EXPECT_EQ(pool.peak_count(), 4U);

    auto* p_fail = pool.allocate(14ULL, 5.5);
    PF_EXPECT(p_fail == nullptr);
    PF_EXPECT_EQ(pool.failed_allocs(), 1U);

    pool.deallocate(p0);
    PF_EXPECT(d0);
    PF_EXPECT_EQ(pool.active_count(), 3U);

    auto* p_reused = pool.allocate(99ULL, 9.9);
    PF_EXPECT(p_reused != nullptr);
    PF_EXPECT_EQ(p_reused->id, 99ULL);
    PF_EXPECT_EQ(pool.active_count(), 4U);

    pool.deallocate(p1);
    pool.deallocate(p2);
    pool.deallocate(p3);
    pool.deallocate(p_reused);
    PF_EXPECT_EQ(pool.active_count(), 0U);
}

PF_TEST(raii_pooled_ptr_auto_returns_slot) {
    SlabPool<SamplePayload> pool(2);
    bool destroyed = false;
    {
        auto ptr = make_pooled<SamplePayload>(pool, 42ULL, 3.14, &destroyed);
        PF_EXPECT(ptr != nullptr);
        PF_EXPECT_EQ(pool.active_count(), 1U);
        PF_EXPECT_EQ(ptr->id, 42ULL);
    }
    PF_EXPECT(destroyed);
    PF_EXPECT_EQ(pool.active_count(), 0U);
}

PF_TEST(thread_safe_slab_pool_concurrent_stress) {
    constexpr std::size_t kPoolSize = 512;
    constexpr std::size_t kThreads = 4;
    constexpr std::size_t kItersPerThread = 25000;

    ThreadSafeSlabPool<std::uint64_t> pool(kPoolSize);
    std::atomic<std::uint64_t> successes{0};

    std::vector<std::jthread> workers;
    workers.reserve(kThreads);
    for (std::size_t t = 0; t < kThreads; ++t) {
        workers.emplace_back([&pool, &successes, t]() {
            for (std::size_t i = 0; i < kItersPerThread; ++i) {
                if (auto* p = pool.allocate(static_cast<std::uint64_t>(t * 1000000ULL + i))) {
                    PF_EXPECT_EQ(*p, static_cast<std::uint64_t>(t * 1000000ULL + i));
                    pool.deallocate(p);
                    successes.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    workers.clear();

    PF_EXPECT_EQ(pool.active_count(), 0U);
    PF_EXPECT_EQ(successes.load(), kThreads * kItersPerThread);
}

int main() {
    return pulseflow::test::run_all("SlabAllocatorTests");
}
