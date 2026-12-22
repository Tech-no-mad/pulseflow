#include "pulseflow/lockfree_ring.hpp"
#include "test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

using namespace pulseflow;

PF_TEST(spsc_basic_fifo_and_wraparound) {
    SpscRingBuffer<TelemetryEvent, 8> ring;
    PF_EXPECT(ring.empty());

    for (std::uint64_t i = 0; i < 8; ++i) {
        TelemetryEvent ev{};
        ev.sequence_id = i;
        PF_EXPECT(ring.try_push(ev));
    }
    PF_EXPECT_EQ(ring.size_approx(), 8U);
    TelemetryEvent extra{};
    PF_EXPECT(!ring.try_push(extra));
    PF_EXPECT_EQ(ring.dropped_count(), 1U);

    for (std::uint64_t i = 0; i < 5; ++i) {
        TelemetryEvent out{};
        PF_EXPECT(ring.try_pop(out));
        PF_EXPECT_EQ(out.sequence_id, i);
    }
    for (std::uint64_t i = 8; i < 13; ++i) {
        TelemetryEvent ev{};
        ev.sequence_id = i;
        PF_EXPECT(ring.try_push(ev));
    }
    for (std::uint64_t i = 5; i < 13; ++i) {
        TelemetryEvent out{};
        PF_EXPECT(ring.try_pop(out));
        PF_EXPECT_EQ(out.sequence_id, i);
    }
    PF_EXPECT(ring.empty());
}

PF_TEST(spsc_concurrent_throughput_integrity) {
    constexpr std::uint64_t kCount = 500000;
    SpscRingBuffer<TelemetryEvent, 4096> ring;

    std::jthread producer([&]() {
        for (std::uint64_t i = 1; i <= kCount; ++i) {
            TelemetryEvent ev{};
            ev.sequence_id = i;
            ev.raw_value = static_cast<double>(i) * 0.5;
            PF_EXPECT(ring.push(ev, BackpressurePolicy::SpinYield));
        }
    });

    std::uint64_t expected = 1;
    std::jthread consumer([&]() {
        TelemetryEvent out{};
        while (expected <= kCount) {
            if (ring.try_pop(out)) {
                PF_EXPECT_EQ(out.sequence_id, expected);
                PF_EXPECT_NEAR(out.raw_value, static_cast<double>(expected) * 0.5, 1e-12);
                ++expected;
            } else {
                std::this_thread::yield();
            }
        }
    });

    producer.join();
    consumer.join();
    PF_EXPECT(ring.empty());
    PF_EXPECT_EQ(ring.pushed_count(), kCount);
    PF_EXPECT_EQ(ring.popped_count(), kCount);
}

PF_TEST(mpsc_multi_producer_completeness) {
    constexpr std::size_t kProducers = 4;
    constexpr std::size_t kPerProducer = 50000;
    constexpr std::size_t kTotal = kProducers * kPerProducer;

    MpscRingBuffer<TelemetryEvent, 4096> ring;
    std::vector<std::uint8_t> seen(kTotal, 0);

    std::vector<std::jthread> producers;
    for (std::size_t p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            for (std::size_t i = 0; i < kPerProducer; ++i) {
                TelemetryEvent ev{};
                ev.sequence_id = static_cast<std::uint64_t>(p * kPerProducer + i);
                ev.channel_id = static_cast<std::uint32_t>(p);
                PF_EXPECT(ring.push(ev, BackpressurePolicy::SpinYield));
            }
        });
    }

    std::size_t received = 0;
    TelemetryEvent ev{};
    while (received < kTotal) {
        if (ring.try_pop(ev)) {
            PF_EXPECT(ev.sequence_id < kTotal);
            PF_EXPECT_EQ(seen[ev.sequence_id], 0U);
            seen[ev.sequence_id] = 1U;
            ++received;
        } else {
            std::this_thread::yield();
        }
    }

    producers.clear();
    PF_EXPECT(ring.empty());
    PF_EXPECT_EQ(ring.pushed_count(), kTotal);
    PF_EXPECT_EQ(ring.popped_count(), kTotal);
}

int main() {
    return pulseflow::test::run_all("LockFreeRingTests");
}
