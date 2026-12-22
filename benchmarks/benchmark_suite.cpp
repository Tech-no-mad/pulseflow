#include "pulseflow/dag_pipeline.hpp"
#include "pulseflow/lockfree_ring.hpp"
#include "pulseflow/metrics.hpp"
#include "pulseflow/slab_allocator.hpp"
#include "pulseflow/types.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

using namespace pulseflow;

namespace {

template <typename T>
class MutexQueueBaseline {
public:
    void push(const T& item) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            q_.push(item);
        }
        cv_.notify_one();
    }

    bool pop(T& out, bool& closed) {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait(lk, [&]() { return !q_.empty() || closed_; });
        if (q_.empty() && closed_) {
            closed = true;
            return false;
        }
        out = q_.front();
        q_.pop();
        return true;
    }

    void close() {
        {
            std::lock_guard<std::mutex> lk(mu_);
            closed_ = true;
        }
        cv_.notify_all();
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::queue<T> q_;
    bool closed_{false};
};

void print_header(const char* title) {
    std::cout << "\n=== " << title << " ===\n";
}

void bench_queue_vs_lockfree() {
    print_header("1. Queue Transport: Mutex+CV+Heap vs Lock-Free SPSC Ring (500,000 events)");
    constexpr std::uint64_t kEvents = 500000;

    // A) Baseline: Mutex + CV + shared_ptr heap allocation per event
    LatencyHistogram baseline_hist;
    const auto t0 = std::chrono::steady_clock::now();
    {
        MutexQueueBaseline<std::shared_ptr<TelemetryEvent>> q;
        std::jthread prod([&]() {
            for (std::uint64_t i = 0; i < kEvents; ++i) {
                auto ev = std::make_shared<TelemetryEvent>();
                ev->sequence_id = i;
                ev->ingest_timestamp_ns = now_ns();
                q.push(ev);
            }
            q.close();
        });
        std::jthread cons([&]() {
            std::shared_ptr<TelemetryEvent> ev;
            bool closed = false;
            while (q.pop(ev, closed)) {
                const std::uint64_t dt = now_ns() - ev->ingest_timestamp_ns;
                baseline_hist.record(dt);
            }
        });
    }
    const double base_sec =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    const double base_meps = (static_cast<double>(kEvents) / base_sec) / 1e6;

    // B) PulseFlow: Cache-line-aligned Lock-Free SPSC Ring (zero heap alloc)
    LatencyHistogram lf_hist;
    const auto t1 = std::chrono::steady_clock::now();
    {
        SpscRingBuffer<TelemetryEvent, 8192> ring;
        std::atomic<bool> done{false};
        std::jthread prod([&]() {
            for (std::uint64_t i = 0; i < kEvents; ++i) {
                TelemetryEvent ev{};
                ev.sequence_id = i;
                ev.ingest_timestamp_ns = now_ns();
                (void)ring.push(ev, BackpressurePolicy::SpinYield);
            }
            done.store(true, std::memory_order_release);
        });
        std::jthread cons([&]() {
            TelemetryEvent ev{};
            for (;;) {
                if (ring.try_pop(ev)) {
                    const std::uint64_t dt = now_ns() - ev.ingest_timestamp_ns;
                    lf_hist.record(dt);
                } else if (done.load(std::memory_order_acquire) && ring.empty()) {
                    break;
                }
            }
        });
    }
    const double lf_sec =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
    const double lf_meps = (static_cast<double>(kEvents) / lf_sec) / 1e6;

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Baseline (Mutex+shared_ptr): " << base_meps << " M events/s | "
              << "P50=" << baseline_hist.percentile_ns(50) << " ns, "
              << "P99=" << baseline_hist.percentile_ns(99) << " ns, "
              << "P99.9=" << baseline_hist.percentile_ns(99.9) << " ns\n";
    std::cout << "  PulseFlow (Lock-Free SPSC) : " << lf_meps << " M events/s | "
              << "P50=" << lf_hist.percentile_ns(50) << " ns, "
              << "P99=" << lf_hist.percentile_ns(99) << " ns, "
              << "P99.9=" << lf_hist.percentile_ns(99.9) << " ns\n";
    std::cout << "  Speedup: " << (lf_meps / base_meps) << "x throughput\n";
}

void bench_allocator_vs_heap() {
    print_header("2. Memory Allocation: new/delete vs Pre-Allocated SlabPool (2,048,000 ops)");
    constexpr std::size_t kBatch = 4096;
    constexpr std::size_t kRounds = 500;
    constexpr std::size_t kOps = kBatch * kRounds;

    std::vector<TelemetryEvent*> ptrs(kBatch, nullptr);
    volatile std::uint64_t sink = 0;

    // A) Standard heap new/delete with live working set (prevents compiler heap-elision)
    const auto t0 = std::chrono::steady_clock::now();
    for (std::size_t r = 0; r < kRounds; ++r) {
        for (std::size_t i = 0; i < kBatch; ++i) {
            ptrs[i] = new TelemetryEvent{};
            ptrs[i]->sequence_id = r * kBatch + i;
        }
        for (std::size_t i = 0; i < kBatch; ++i) {
            sink = sink + ptrs[i]->sequence_id;
            delete ptrs[i];
        }
    }
    const double heap_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();

    // B) SlabPool O(1) with identical working set
    SlabPool<TelemetryEvent> pool(kBatch);
    const auto t1 = std::chrono::steady_clock::now();
    for (std::size_t r = 0; r < kRounds; ++r) {
        for (std::size_t i = 0; i < kBatch; ++i) {
            ptrs[i] = pool.allocate();
            ptrs[i]->sequence_id = r * kBatch + i;
        }
        for (std::size_t i = 0; i < kBatch; ++i) {
            sink = sink + ptrs[i]->sequence_id;
            pool.deallocate(ptrs[i]);
        }
    }
    const double slab_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t1).count();

    (void)sink;
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Standard new/delete : " << heap_ms << " ms ("
              << (heap_ms * 1e6 / static_cast<double>(kOps)) << " ns/op)\n";
    std::cout << "  PulseFlow SlabPool  : " << slab_ms << " ms ("
              << (slab_ms * 1e6 / static_cast<double>(kOps)) << " ns/op)\n";
    std::cout << "  Speedup: " << (heap_ms / slab_ms) << "x faster\n";
}

void bench_false_sharing() {
    print_header("3. Cache-Line Contention: Unpadded False Sharing vs alignas(64) (50M increments)");
    constexpr std::uint64_t kIters = 50000000ULL;

    struct UnpaddedCounters {
        std::atomic<std::uint64_t> a{0};
        std::atomic<std::uint64_t> b{0};
    } unpadded;

    struct PaddedCounters {
        alignas(kCacheLineSize) std::atomic<std::uint64_t> a{0};
        alignas(kCacheLineSize) std::atomic<std::uint64_t> b{0};
    } padded;

    const auto t0 = std::chrono::steady_clock::now();
    {
        std::jthread th1([&]() {
            for (std::uint64_t i = 0; i < kIters; ++i) {
                unpadded.a.fetch_add(1, std::memory_order_relaxed);
            }
        });
        std::jthread th2([&]() {
            for (std::uint64_t i = 0; i < kIters; ++i) {
                unpadded.b.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    const double unpadded_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();

    const auto t1 = std::chrono::steady_clock::now();
    {
        std::jthread th1([&]() {
            for (std::uint64_t i = 0; i < kIters; ++i) {
                padded.a.fetch_add(1, std::memory_order_relaxed);
            }
        });
        std::jthread th2([&]() {
            for (std::uint64_t i = 0; i < kIters; ++i) {
                padded.b.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    const double padded_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t1).count();

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Unpadded (False Sharing) : " << unpadded_ms << " ms\n";
    std::cout << "  alignas(64) Isolated     : " << padded_ms << " ms\n";
    std::cout << "  Speedup: " << (unpadded_ms / padded_ms) << "x faster\n";
}

void bench_end_to_end_dag() {
    print_header("4. End-to-End 4-Channel Multi-Stage DAG Pipeline (1,000,000 events, no WAL)");
    constexpr std::size_t kProducers = 4;
    constexpr std::size_t kPerProducer = 250000;

    PipelineConfig cfg{};
    cfg.backpressure = BackpressurePolicy::SpinYield;
    cfg.window_size = 50000;

    DagPipeline pipeline(cfg);
    if (!pipeline.start()) {
        std::cerr << "Failed to start pipeline\n";
        return;
    }

    std::vector<std::jthread> producers;
    for (std::size_t p = 0; p < kProducers; ++p) {
        producers.emplace_back([&pipeline, p]() {
            for (std::size_t i = 0; i < kPerProducer; ++i) {
                TelemetryEvent ev{};
                ev.sequence_id = static_cast<std::uint64_t>(p * kPerProducer + i + 1);
                ev.channel_id = static_cast<std::uint32_t>(p);
                ev.ingest_timestamp_ns = now_ns();
                ev.raw_value = 60.0 + static_cast<double>(i % 20) * 0.25;
                (void)pipeline.submit(ev);
            }
        });
    }
    producers.clear();
    pipeline.stop_and_drain();

    const PipelineReport rep = pipeline.report();
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Completed  : " << rep.events_completed << " events in "
              << rep.elapsed_seconds * 1000.0 << " ms\n";
    std::cout << "  Throughput : " << (rep.throughput_eps / 1e6) << " M events/sec\n";
    std::cout << "  Latency    : P50=" << rep.end_to_end_latency.percentile_ns(50) << " ns | "
              << "P95=" << rep.end_to_end_latency.percentile_ns(95) << " ns | "
              << "P99=" << rep.end_to_end_latency.percentile_ns(99) << " ns | "
              << "P99.9=" << rep.end_to_end_latency.percentile_ns(99.9) << " ns\n";
}

}  // namespace

int main() {
    std::cout << "PulseFlow C++20 Microbenchmark Suite\n";
    std::cout << "Hardware concurrency: " << std::thread::hardware_concurrency() << " threads\n";

    bench_queue_vs_lockfree();
    bench_allocator_vs_heap();
    bench_false_sharing();
    bench_end_to_end_dag();
    return 0;
}
