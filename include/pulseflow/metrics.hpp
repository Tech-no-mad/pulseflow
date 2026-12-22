#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <string>

namespace pulseflow {

/// Zero-allocation logarithmic-bucket latency histogram for nanosecond SLA reporting.
/// Covers [1 ns .. >68 seconds] across 64 power-of-two buckets with O(1) recording.
class LatencyHistogram {
public:
    static constexpr std::size_t kNumBuckets = 64;

    void record(std::uint64_t latency_ns) noexcept {
        ++count_;
        sum_ns_ += latency_ns;
        if (latency_ns < min_ns_) {
            min_ns_ = latency_ns;
        }
        if (latency_ns > max_ns_) {
            max_ns_ = latency_ns;
        }
        const std::size_t bucket =
            latency_ns == 0 ? 0 : static_cast<std::size_t>(63 - std::countl_zero(latency_ns));
        ++buckets_[bucket];
    }

    void merge(const LatencyHistogram& other) noexcept {
        if (other.count_ == 0) {
            return;
        }
        count_ += other.count_;
        sum_ns_ += other.sum_ns_;
        min_ns_ = std::min(min_ns_, other.min_ns_);
        max_ns_ = std::max(max_ns_, other.max_ns_);
        for (std::size_t i = 0; i < kNumBuckets; ++i) {
            buckets_[i] += other.buckets_[i];
        }
    }

    [[nodiscard]] std::uint64_t count() const noexcept { return count_; }
    [[nodiscard]] std::uint64_t min_ns() const noexcept { return count_ == 0 ? 0 : min_ns_; }
    [[nodiscard]] std::uint64_t max_ns() const noexcept { return max_ns_; }
    [[nodiscard]] double mean_ns() const noexcept {
        return count_ == 0 ? 0.0 : static_cast<double>(sum_ns_) / static_cast<double>(count_);
    }

    /// Returns an upper-bound nanosecond estimate for percentile p in (0.0, 100.0].
    [[nodiscard]] std::uint64_t percentile_ns(double p) const noexcept {
        if (count_ == 0) {
            return 0;
        }
        const double clamped = std::clamp(p, 0.0, 100.0);
        const auto target = static_cast<std::uint64_t>(
            std::max(1.0, (clamped / 100.0) * static_cast<double>(count_)));
        std::uint64_t cumulative = 0;
        for (std::size_t i = 0; i < kNumBuckets; ++i) {
            cumulative += buckets_[i];
            if (cumulative >= target) {
                return (i == 0) ? 1ULL : (1ULL << i);
            }
        }
        return max_ns_;
    }

private:
    std::array<std::uint64_t, kNumBuckets> buckets_{};
    std::uint64_t count_{0};
    std::uint64_t sum_ns_{0};
    std::uint64_t min_ns_{std::numeric_limits<std::uint64_t>::max()};
    std::uint64_t max_ns_{0};
};

struct PipelineReport {
    std::uint64_t events_ingested{0};
    std::uint64_t events_completed{0};
    std::uint64_t events_dropped{0};
    std::uint64_t anomalies_warning{0};
    std::uint64_t anomalies_critical{0};
    std::uint64_t wal_frames_written{0};
    double elapsed_seconds{0.0};
    double throughput_eps{0.0};
    LatencyHistogram end_to_end_latency{};
};

}  // namespace pulseflow
