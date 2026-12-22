#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace pulseflow {

/// Standard x86_64 / ARM64 L1 cache-line size used to prevent false sharing.
inline constexpr std::size_t kCacheLineSize = 64;

/// Returns a monotonic timestamp in nanoseconds since epoch.
[[nodiscard]] inline std::uint64_t now_ns() noexcept {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

/// Severity classification emitted by streaming anomaly detectors.
enum class Severity : std::uint8_t {
    Normal = 0,
    Warning = 1,
    Critical = 2
};

/// Backpressure policy for bounded lock-free queues when full.
enum class BackpressurePolicy : std::uint8_t {
    Reject = 0,     // Return false immediately without blocking producer
    SpinYield = 1,  // Busy-spin briefly, then std::this_thread::yield() until space frees
};

/// Cache-friendly, trivially copyable telemetry sample representing a single
/// sensor/telemetry measurement entering the pipeline.
struct alignas(kCacheLineSize) TelemetryEvent {
    std::uint64_t sequence_id{0};
    std::uint64_t ingest_timestamp_ns{0};
    std::uint32_t channel_id{0};
    Severity severity{Severity::Normal};
    std::uint8_t flags{0};
    std::uint16_t reserved{0};
    double raw_value{0.0};
    double filtered_value{0.0};
    double z_score{0.0};
    std::uint64_t stage_complete_ns{0};
};

static_assert(sizeof(TelemetryEvent) == kCacheLineSize,
              "TelemetryEvent must fit cleanly in one 64-byte cache line");
static_assert(std::is_trivially_copyable_v<TelemetryEvent>,
              "TelemetryEvent must be trivially copyable for lock-free rings and binary WAL");

/// Aggregated statistics emitted by the tumbling window operator.
struct WindowSummary {
    std::uint32_t channel_id{0};
    std::uint64_t window_index{0};
    std::uint64_t sample_count{0};
    std::uint64_t anomaly_count{0};
    double min_value{0.0};
    double max_value{0.0};
    double mean_value{0.0};
    double stddev_value{0.0};
    std::uint64_t p99_latency_ns{0};
};

}  // namespace pulseflow
