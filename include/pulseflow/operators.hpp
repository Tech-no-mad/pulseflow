#pragma once

#include "pulseflow/metrics.hpp"
#include "pulseflow/types.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace pulseflow {

/// Per-channel Exponential Moving Average (EMA) low-pass denoiser.
/// Zero heap allocations on hot path; supports up to MaxChannels fixed channels.
template <std::size_t MaxChannels = 64>
class EmaFilterOperator {
public:
    explicit EmaFilterOperator(double alpha = 0.25) noexcept : alpha_(alpha) {}

    void process(TelemetryEvent& event) noexcept {
        const std::size_t ch = static_cast<std::size_t>(event.channel_id) % MaxChannels;
        if (!initialized_[ch]) {
            state_[ch] = event.raw_value;
            initialized_[ch] = true;
        } else {
            state_[ch] = alpha_ * event.raw_value + (1.0 - alpha_) * state_[ch];
        }
        event.filtered_value = state_[ch];
    }

private:
    double alpha_;
    std::array<double, MaxChannels> state_{};
    std::array<bool, MaxChannels> initialized_{};
};

/// Numerically stable Welford's Online Streaming Variance & Z-Score Anomaly Detector.
/// Detects transient spikes and sustained regime shifts in O(1) time per sample.
template <std::size_t MaxChannels = 64>
class WelfordAnomalyOperator {
public:
    struct Config {
        std::uint64_t warmup_samples{32};
        double warning_z{3.0};
        double critical_z{4.5};
        double min_stddev{1e-6};
    };

    explicit WelfordAnomalyOperator(Config cfg = Config{}) noexcept : cfg_(cfg) {}

    void process(TelemetryEvent& event) noexcept {
        const std::size_t ch = static_cast<std::size_t>(event.channel_id) % MaxChannels;
        ChannelState& st = channels_[ch];

        const double x = event.filtered_value;
        double z = 0.0;
        if (st.count >= cfg_.warmup_samples) {
            const double variance = st.m2 / static_cast<double>(st.count - 1);
            const double stddev = std::max(std::sqrt(variance), cfg_.min_stddev);
            z = std::abs(x - st.mean) / stddev;
        }
        event.z_score = z;

        if (z >= cfg_.critical_z) {
            event.severity = Severity::Critical;
            ++critical_count_;
        } else if (z >= cfg_.warning_z) {
            event.severity = Severity::Warning;
            ++warning_count_;
        } else {
            event.severity = Severity::Normal;
        }

        // Only fold non-critical samples into baseline statistics so extreme outliers
        // do not immediately mask subsequent consecutive anomalies.
        if (event.severity != Severity::Critical) {
            ++st.count;
            const double delta = x - st.mean;
            st.mean += delta / static_cast<double>(st.count);
            const double delta2 = x - st.mean;
            st.m2 += delta * delta2;
        }
    }

    [[nodiscard]] std::uint64_t warning_count() const noexcept { return warning_count_; }
    [[nodiscard]] std::uint64_t critical_count() const noexcept { return critical_count_; }

private:
    struct ChannelState {
        std::uint64_t count{0};
        double mean{0.0};
        double m2{0.0};
    };

    Config cfg_;
    std::array<ChannelState, MaxChannels> channels_{};
    std::uint64_t warning_count_{0};
    std::uint64_t critical_count_{0};
};

/// Tumbling-window summary aggregator collecting per-channel min/max/mean/stddev/p99.
template <std::size_t MaxChannels = 64>
class TumblingWindowOperator {
public:
    explicit TumblingWindowOperator(std::uint64_t window_size = 10000) noexcept
        : window_size_(window_size == 0 ? 1 : window_size) {}

    void process(const TelemetryEvent& event, std::uint64_t latency_ns) {
        const std::size_t ch = static_cast<std::size_t>(event.channel_id) % MaxChannels;
        WindowAcc& acc = accumulators_[ch];

        if (acc.count == 0) {
            acc.min_v = event.filtered_value;
            acc.max_v = event.filtered_value;
        } else {
            acc.min_v = std::min(acc.min_v, event.filtered_value);
            acc.max_v = std::max(acc.max_v, event.filtered_value);
        }

        ++acc.count;
        const double delta = event.filtered_value - acc.mean;
        acc.mean += delta / static_cast<double>(acc.count);
        const double delta2 = event.filtered_value - acc.mean;
        acc.m2 += delta * delta2;

        if (event.severity != Severity::Normal) {
            ++acc.anomalies;
        }
        acc.latency_hist.record(latency_ns);

        if (acc.count >= window_size_) {
            emit_window(static_cast<std::uint32_t>(ch), acc);
        }
    }

    void flush_all() {
        for (std::size_t ch = 0; ch < MaxChannels; ++ch) {
            if (accumulators_[ch].count > 0) {
                emit_window(static_cast<std::uint32_t>(ch), accumulators_[ch]);
            }
        }
    }

    [[nodiscard]] const std::vector<WindowSummary>& summaries() const noexcept {
        return summaries_;
    }

private:
    struct WindowAcc {
        std::uint64_t window_idx{0};
        std::uint64_t count{0};
        std::uint64_t anomalies{0};
        double min_v{0.0};
        double max_v{0.0};
        double mean{0.0};
        double m2{0.0};
        LatencyHistogram latency_hist{};
    };

    void emit_window(std::uint32_t ch, WindowAcc& acc) {
        const double stddev =
            acc.count > 1 ? std::sqrt(acc.m2 / static_cast<double>(acc.count - 1)) : 0.0;
        summaries_.push_back(WindowSummary{
            .channel_id = ch,
            .window_index = acc.window_idx,
            .sample_count = acc.count,
            .anomaly_count = acc.anomalies,
            .min_value = acc.min_v,
            .max_value = acc.max_v,
            .mean_value = acc.mean,
            .stddev_value = stddev,
            .p99_latency_ns = acc.latency_hist.percentile_ns(99.0),
        });
        const std::uint64_t next_idx = acc.window_idx + 1;
        acc = WindowAcc{};
        acc.window_idx = next_idx;
    }

    std::uint64_t window_size_;
    std::array<WindowAcc, MaxChannels> accumulators_{};
    std::vector<WindowSummary> summaries_{};
};

}  // namespace pulseflow
