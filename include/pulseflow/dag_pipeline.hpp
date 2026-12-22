#pragma once

#include "pulseflow/lockfree_ring.hpp"
#include "pulseflow/metrics.hpp"
#include "pulseflow/operators.hpp"
#include "pulseflow/slab_allocator.hpp"
#include "pulseflow/types.hpp"
#include "pulseflow/wal.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace pulseflow {

/// Validates directed acyclic execution graphs via Kahn's topological sort.
/// Used by DagPipeline and exposed for standalone operator-graph verification.
class DagTopology {
public:
    struct ValidationResult {
        bool is_acyclic{false};
        std::vector<std::string> topological_order{};
        std::string error_message{};
    };

    void add_node(std::string name);
    bool add_edge(const std::string& from, const std::string& to);

    [[nodiscard]] ValidationResult validate() const;

private:
    std::vector<std::string> nodes_;
    std::vector<std::pair<std::string, std::string>> edges_;
};

/// Configuration for the multi-stage lock-free telemetry DAG pipeline:
///   [Producers] --(MPSC)--> [Stage 1: EMA Filter] --(SPSC)-->
///   [Stage 2: Welford Z-Score Detector] --(SPSC)--> [Stage 3: Window Aggregator + WAL Sink]
struct PipelineConfig {
    BackpressurePolicy backpressure{BackpressurePolicy::SpinYield};
    double ema_alpha{0.25};
    WelfordAnomalyOperator<>::Config anomaly_config{};
    std::uint64_t window_size{10000};
    std::optional<std::filesystem::path> wal_path{};
    std::size_t wal_flush_interval{2048};
};

/// Multi-threaded zero-allocation telemetry & compute DAG pipeline.
/// Each pipeline stage runs on its own pinned worker thread connected exclusively
/// via cache-line-aligned lock-free ring buffers (no mutexes on the hot path).
class DagPipeline {
public:
    static constexpr std::size_t kRingCapacity = 16384;

    explicit DagPipeline(PipelineConfig config = PipelineConfig{});
    ~DagPipeline();

    DagPipeline(const DagPipeline&) = delete;
    DagPipeline& operator=(const DagPipeline&) = delete;

    /// Validates topology and launches all stage worker threads.
    [[nodiscard]] bool start();

    /// Submits a raw telemetry event from any producer thread into the ingress MPSC ring.
    [[nodiscard]] bool submit(const TelemetryEvent& event);

    /// Signals producers finished, drains all in-flight events across every stage,
    /// flushes the WAL and window summaries, and joins all worker threads.
    void stop_and_drain();

    [[nodiscard]] PipelineReport report() const;
    [[nodiscard]] const std::vector<WindowSummary>& window_summaries() const noexcept;
    [[nodiscard]] const DagTopology& topology() const noexcept { return topology_; }

private:
    void run_filter_stage(std::stop_token st);
    void run_anomaly_stage(std::stop_token st);
    void run_sink_stage(std::stop_token st);

    PipelineConfig config_;
    DagTopology topology_;

    MpscRingBuffer<TelemetryEvent, kRingCapacity> ingress_to_filter_;
    SpscRingBuffer<TelemetryEvent, kRingCapacity> filter_to_anomaly_;
    SpscRingBuffer<TelemetryEvent, kRingCapacity> anomaly_to_sink_;

    EmaFilterOperator<> ema_filter_;
    WelfordAnomalyOperator<> anomaly_detector_;
    TumblingWindowOperator<> window_aggregator_;
    std::unique_ptr<WalWriter> wal_writer_;

    LatencyHistogram sink_latency_hist_;
    std::atomic<std::uint64_t> completed_count_{0};

    std::atomic<bool> running_{false};
    std::atomic<bool> ingress_closed_{false};
    std::atomic<std::size_t> active_submitters_{0};
    std::atomic<bool> filter_done_{false};
    std::atomic<bool> anomaly_done_{false};

    std::uint64_t start_ns_{0};
    std::uint64_t stop_ns_{0};

    std::jthread filter_thread_;
    std::jthread anomaly_thread_;
    std::jthread sink_thread_;
};

}  // namespace pulseflow
