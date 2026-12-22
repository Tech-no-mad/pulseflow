#include "pulseflow/dag_pipeline.hpp"

#include <algorithm>
#include <queue>
#include <unordered_map>

namespace pulseflow {

void DagTopology::add_node(std::string name) {
    if (std::find(nodes_.begin(), nodes_.end(), name) == nodes_.end()) {
        nodes_.push_back(std::move(name));
    }
}

bool DagTopology::add_edge(const std::string& from, const std::string& to) {
    const bool has_from = std::find(nodes_.begin(), nodes_.end(), from) != nodes_.end();
    const bool has_to = std::find(nodes_.begin(), nodes_.end(), to) != nodes_.end();
    if (!has_from || !has_to) {
        return false;
    }
    edges_.emplace_back(from, to);
    return true;
}

DagTopology::ValidationResult DagTopology::validate() const {
    ValidationResult res{};
    const std::size_t n = nodes_.size();
    std::unordered_map<std::string, std::size_t> index_of;
    index_of.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        index_of[nodes_[i]] = i;
    }

    std::vector<std::vector<std::size_t>> adj(n);
    std::vector<std::size_t> indegree(n, 0);
    for (const auto& [u_name, v_name] : edges_) {
        const std::size_t u = index_of.at(u_name);
        const std::size_t v = index_of.at(v_name);
        adj[u].push_back(v);
        ++indegree[v];
    }

    std::queue<std::size_t> q;
    for (std::size_t i = 0; i < n; ++i) {
        if (indegree[i] == 0) {
            q.push(i);
        }
    }

    while (!q.empty()) {
        const std::size_t u = q.front();
        q.pop();
        res.topological_order.push_back(nodes_[u]);
        for (const std::size_t v : adj[u]) {
            if (--indegree[v] == 0) {
                q.push(v);
            }
        }
    }

    if (res.topological_order.size() != n) {
        res.is_acyclic = false;
        res.topological_order.clear();
        res.error_message = "Cycle detected in DAG operator topology";
        return res;
    }

    res.is_acyclic = true;
    return res;
}

DagPipeline::DagPipeline(PipelineConfig config)
    : config_(std::move(config)),
      ema_filter_(config_.ema_alpha),
      anomaly_detector_(config_.anomaly_config),
      window_aggregator_(config_.window_size) {
    topology_.add_node("ingress_mpsc");
    topology_.add_node("ema_denoiser");
    topology_.add_node("welford_zscore_detector");
    topology_.add_node("window_and_wal_sink");

    topology_.add_edge("ingress_mpsc", "ema_denoiser");
    topology_.add_edge("ema_denoiser", "welford_zscore_detector");
    topology_.add_edge("welford_zscore_detector", "window_and_wal_sink");

    if (config_.wal_path.has_value()) {
        wal_writer_ = std::make_unique<WalWriter>(*config_.wal_path, config_.wal_flush_interval);
    }
}

DagPipeline::~DagPipeline() {
    if (running_.load(std::memory_order_acquire)) {
        stop_and_drain();
    }
}

bool DagPipeline::start() {
    if (running_.load(std::memory_order_acquire)) {
        return false;
    }
    const auto validation = topology_.validate();
    if (!validation.is_acyclic) {
        return false;
    }
    if (wal_writer_ && !wal_writer_->is_open()) {
        return false;
    }

    ingress_closed_.store(false, std::memory_order_release);
    filter_done_.store(false, std::memory_order_release);
    anomaly_done_.store(false, std::memory_order_release);
    completed_count_.store(0, std::memory_order_release);
    start_ns_ = now_ns();
    stop_ns_ = 0;

    running_.store(true, std::memory_order_release);

    sink_thread_ = std::jthread([this](std::stop_token st) { run_sink_stage(st); });
    anomaly_thread_ = std::jthread([this](std::stop_token st) { run_anomaly_stage(st); });
    filter_thread_ = std::jthread([this](std::stop_token st) { run_filter_stage(st); });
    return true;
}

bool DagPipeline::submit(const TelemetryEvent& event) {
    struct Guard {
        std::atomic<std::size_t>& counter;
        ~Guard() { counter.fetch_sub(1, std::memory_order_release); }
    };
    active_submitters_.fetch_add(1, std::memory_order_acq_rel);
    Guard guard{active_submitters_};

    if (!running_.load(std::memory_order_acquire) ||
        ingress_closed_.load(std::memory_order_acquire)) {
        return false;
    }
    return ingress_to_filter_.push(event, config_.backpressure);
}

void DagPipeline::stop_and_drain() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    ingress_closed_.store(true, std::memory_order_seq_cst);
    while (active_submitters_.load(std::memory_order_acquire) > 0) {
        std::this_thread::yield();
    }

    if (filter_thread_.joinable()) {
        filter_thread_.join();
    }
    if (anomaly_thread_.joinable()) {
        anomaly_thread_.join();
    }
    if (sink_thread_.joinable()) {
        sink_thread_.join();
    }
    stop_ns_ = now_ns();
}

void DagPipeline::run_filter_stage(std::stop_token st) {
    TelemetryEvent ev{};
    std::uint32_t empty_spins = 0;
    while (!st.stop_requested()) {
        if (ingress_to_filter_.try_pop(ev)) {
            empty_spins = 0;
            ema_filter_.process(ev);
            (void)filter_to_anomaly_.push(ev, BackpressurePolicy::SpinYield);
        } else {
            if (ingress_closed_.load(std::memory_order_acquire) && ingress_to_filter_.empty()) {
                // One final drain pass to guarantee visibility after ingress_closed_ fence
                while (ingress_to_filter_.try_pop(ev)) {
                    ema_filter_.process(ev);
                    (void)filter_to_anomaly_.push(ev, BackpressurePolicy::SpinYield);
                }
                break;
            }
            if (++empty_spins >= 64U) {
                std::this_thread::yield();
                empty_spins = 0;
            }
        }
    }
    filter_done_.store(true, std::memory_order_release);
}

void DagPipeline::run_anomaly_stage(std::stop_token st) {
    TelemetryEvent ev{};
    std::uint32_t empty_spins = 0;
    while (!st.stop_requested()) {
        if (filter_to_anomaly_.try_pop(ev)) {
            empty_spins = 0;
            anomaly_detector_.process(ev);
            (void)anomaly_to_sink_.push(ev, BackpressurePolicy::SpinYield);
        } else {
            if (filter_done_.load(std::memory_order_acquire) && filter_to_anomaly_.empty()) {
                while (filter_to_anomaly_.try_pop(ev)) {
                    anomaly_detector_.process(ev);
                    (void)anomaly_to_sink_.push(ev, BackpressurePolicy::SpinYield);
                }
                break;
            }
            if (++empty_spins >= 64U) {
                std::this_thread::yield();
                empty_spins = 0;
            }
        }
    }
    anomaly_done_.store(true, std::memory_order_release);
}

void DagPipeline::run_sink_stage(std::stop_token st) {
    TelemetryEvent ev{};
    std::uint32_t empty_spins = 0;

    auto handle_event = [this](TelemetryEvent& item) {
        const std::uint64_t end_ns = now_ns();
        item.stage_complete_ns = end_ns;
        const std::uint64_t latency =
            (item.ingest_timestamp_ns > 0 && end_ns >= item.ingest_timestamp_ns)
                ? (end_ns - item.ingest_timestamp_ns)
                : 0ULL;
        sink_latency_hist_.record(latency);
        window_aggregator_.process(item, latency);
        if (wal_writer_) {
            (void)wal_writer_->append(item);
        }
        completed_count_.fetch_add(1, std::memory_order_relaxed);
    };

    while (!st.stop_requested()) {
        if (anomaly_to_sink_.try_pop(ev)) {
            empty_spins = 0;
            handle_event(ev);
        } else {
            if (anomaly_done_.load(std::memory_order_acquire) && anomaly_to_sink_.empty()) {
                while (anomaly_to_sink_.try_pop(ev)) {
                    handle_event(ev);
                }
                break;
            }
            if (++empty_spins >= 64U) {
                std::this_thread::yield();
                empty_spins = 0;
            }
        }
    }

    window_aggregator_.flush_all();
    if (wal_writer_) {
        wal_writer_->close();
    }
}

PipelineReport DagPipeline::report() const {
    PipelineReport r{};
    r.events_ingested = ingress_to_filter_.pushed_count();
    r.events_dropped = ingress_to_filter_.dropped_count();
    r.events_completed = completed_count_.load(std::memory_order_acquire);
    r.anomalies_warning = anomaly_detector_.warning_count();
    r.anomalies_critical = anomaly_detector_.critical_count();
    r.wal_frames_written = wal_writer_ ? wal_writer_->frames_written() : 0ULL;
    r.end_to_end_latency = sink_latency_hist_;

    const std::uint64_t end_t = stop_ns_ > start_ns_ ? stop_ns_ : now_ns();
    if (start_ns_ > 0 && end_t > start_ns_) {
        r.elapsed_seconds = static_cast<double>(end_t - start_ns_) / 1e9;
        r.throughput_eps =
            static_cast<double>(r.events_completed) / std::max(r.elapsed_seconds, 1e-9);
    }
    return r;
}

const std::vector<WindowSummary>& DagPipeline::window_summaries() const noexcept {
    return window_aggregator_.summaries();
}

}  // namespace pulseflow
