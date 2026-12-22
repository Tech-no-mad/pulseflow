#include "pulseflow/dag_pipeline.hpp"
#include "pulseflow/wal.hpp"

#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace pulseflow;

namespace {

struct CliOptions {
    std::size_t channels{4};
    std::size_t events_per_channel{50000};
    std::filesystem::path wal_path{"pulseflow_stream.wal"};
    std::filesystem::path report_json_path{"pulseflow_report.json"};
    bool verify_wal{true};
};

void print_usage(const char* argv0) {
    std::cout << "Usage: " << argv0 << " [options]\n"
              << "  --channels <N>       Number of concurrent telemetry channels (default: 4)\n"
              << "  --events <N>         Samples per channel (default: 50000)\n"
              << "  --wal <path>         Binary WAL output path (default: pulseflow_stream.wal)\n"
              << "  --report <path>      JSON report output path (default: pulseflow_report.json)\n"
              << "  --no-verify          Skip post-run WAL CRC32 replay verification\n"
              << "  --help               Show this message\n";
}

bool parse_args(int argc, char** argv, CliOptions& opts) {
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help") {
            print_usage(argv[0]);
            return false;
        }
        if (arg == "--no-verify") {
            opts.verify_wal = false;
        } else if (arg == "--channels" && i + 1 < argc) {
            opts.channels = static_cast<std::size_t>(std::stoull(argv[++i]));
        } else if (arg == "--events" && i + 1 < argc) {
            opts.events_per_channel = static_cast<std::size_t>(std::stoull(argv[++i]));
        } else if (arg == "--wal" && i + 1 < argc) {
            opts.wal_path = argv[++i];
        } else if (arg == "--report" && i + 1 < argc) {
            opts.report_json_path = argv[++i];
        } else {
            std::cerr << "Unknown or incomplete argument: " << arg << "\n";
            print_usage(argv[0]);
            return false;
        }
    }
    return true;
}

void write_json_report(const std::filesystem::path& path,
                       const PipelineReport& rep,
                       const std::vector<WindowSummary>& windows,
                       const WalReplayResult* replay) {
    std::ofstream out(path, std::ios::out | std::ios::trunc);
    if (!out.is_open()) {
        return;
    }
    out << std::fixed << std::setprecision(3);
    out << "{\n"
        << "  \"events_ingested\": " << rep.events_ingested << ",\n"
        << "  \"events_completed\": " << rep.events_completed << ",\n"
        << "  \"events_dropped\": " << rep.events_dropped << ",\n"
        << "  \"anomalies_warning\": " << rep.anomalies_warning << ",\n"
        << "  \"anomalies_critical\": " << rep.anomalies_critical << ",\n"
        << "  \"wal_frames_written\": " << rep.wal_frames_written << ",\n"
        << "  \"elapsed_seconds\": " << rep.elapsed_seconds << ",\n"
        << "  \"throughput_events_per_sec\": " << rep.throughput_eps << ",\n"
        << "  \"latency_ns\": {\n"
        << "    \"min\": " << rep.end_to_end_latency.min_ns() << ",\n"
        << "    \"mean\": " << rep.end_to_end_latency.mean_ns() << ",\n"
        << "    \"p50\": " << rep.end_to_end_latency.percentile_ns(50.0) << ",\n"
        << "    \"p95\": " << rep.end_to_end_latency.percentile_ns(95.0) << ",\n"
        << "    \"p99\": " << rep.end_to_end_latency.percentile_ns(99.0) << ",\n"
        << "    \"p99_9\": " << rep.end_to_end_latency.percentile_ns(99.9) << ",\n"
        << "    \"max\": " << rep.end_to_end_latency.max_ns() << "\n"
        << "  },\n"
        << "  \"window_count\": " << windows.size();
    if (replay != nullptr) {
        out << ",\n"
            << "  \"wal_verification\": {\n"
            << "    \"valid_frames\": " << replay->valid_frames << ",\n"
            << "    \"corrupted_frames\": " << replay->corrupted_frames << ",\n"
            << "    \"truncated_tail\": " << (replay->truncated_tail ? "true" : "false") << "\n"
            << "  }\n";
    } else {
        out << "\n";
    }
    out << "}\n";
}

}  // namespace

int main(int argc, char** argv) {
    CliOptions opts{};
    if (!parse_args(argc, argv, opts)) {
        return 0;
    }

    std::cout << "=================================================================\n"
              << "  PulseFlow v1.0.0 - Lock-Free Telemetry & DAG Compute Engine\n"
              << "=================================================================\n";

    PipelineConfig cfg{};
    cfg.backpressure = BackpressurePolicy::SpinYield;
    cfg.ema_alpha = 0.25;
    cfg.anomaly_config = {.warmup_samples = 64, .warning_z = 3.0, .critical_z = 4.5};
    cfg.window_size = opts.events_per_channel;
    cfg.wal_path = opts.wal_path;
    cfg.wal_flush_interval = 2048;

    DagPipeline pipeline(cfg);
    const auto topo = pipeline.topology().validate();
    std::cout << "DAG Topological Order: ";
    for (std::size_t i = 0; i < topo.topological_order.size(); ++i) {
        std::cout << topo.topological_order[i]
                  << (i + 1 < topo.topological_order.size() ? " -> " : "\n");
    }

    if (!pipeline.start()) {
        std::cerr << "Error: Failed to start PulseFlow pipeline.\n";
        return 1;
    }

    std::vector<std::jthread> producers;
    producers.reserve(opts.channels);
    for (std::size_t ch = 0; ch < opts.channels; ++ch) {
        producers.emplace_back([&pipeline, &opts, ch]() {
            const double base = 70.0 + static_cast<double>(ch) * 15.0;
            for (std::size_t i = 0; i < opts.events_per_channel; ++i) {
                TelemetryEvent ev{};
                ev.sequence_id = static_cast<std::uint64_t>(ch * opts.events_per_channel + i + 1);
                ev.channel_id = static_cast<std::uint32_t>(ch);
                ev.ingest_timestamp_ns = now_ns();

                // Synthetic periodic physiological/system waveform + periodic anomaly spikes
                double val = base + std::sin(static_cast<double>(i) * 0.05) * 1.5 +
                             std::cos(static_cast<double>(i) * 0.13) * 0.4;
                if (i > 200 && (i % 10000 == 0)) {
                    val += 25.0;  // Critical spike
                } else if (i > 200 && (i % 7500 == 0)) {
                    val += 9.0;   // Warning excursion
                }
                ev.raw_value = val;
                (void)pipeline.submit(ev);
            }
        });
    }
    producers.clear();
    pipeline.stop_and_drain();

    const PipelineReport rep = pipeline.report();
    const auto& windows = pipeline.window_summaries();

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "\n[Pipeline Execution Summary]\n"
              << "  Channels            : " << opts.channels << "\n"
              << "  Events Completed    : " << rep.events_completed << " / " << rep.events_ingested
              << " (dropped: " << rep.events_dropped << ")\n"
              << "  Elapsed Time        : " << (rep.elapsed_seconds * 1000.0) << " ms\n"
              << "  Sustained Throughput: " << (rep.throughput_eps / 1e6) << " M events/sec\n"
              << "  Anomalies Detected  : " << rep.anomalies_warning << " warning, "
              << rep.anomalies_critical << " critical\n"
              << "  End-to-End Latency  : P50=" << rep.end_to_end_latency.percentile_ns(50.0)
              << " ns | P95=" << rep.end_to_end_latency.percentile_ns(95.0)
              << " ns | P99=" << rep.end_to_end_latency.percentile_ns(99.0)
              << " ns | P99.9=" << rep.end_to_end_latency.percentile_ns(99.9) << " ns\n";

    std::cout << "\n[Per-Channel Tumbling Window Summaries]\n";
    for (const auto& w : windows) {
        std::cout << "  CH-" << w.channel_id << " [win " << w.window_index << "]"
                  << " n=" << w.sample_count
                  << " mean=" << w.mean_value
                  << " std=" << w.stddev_value
                  << " min=" << w.min_value
                  << " max=" << w.max_value
                  << " anomalies=" << w.anomaly_count
                  << " p99=" << w.p99_latency_ns << " ns\n";
    }

    WalReplayResult replay{};
    if (opts.verify_wal) {
        replay = WalReader::replay(opts.wal_path);
        std::cout << "\n[Binary WAL Integrity Verification]\n"
                  << "  File             : " << opts.wal_path.string() << "\n"
                  << "  Valid CRC32 Frames: " << replay.valid_frames << "\n"
                  << "  Corrupted Frames : " << replay.corrupted_frames << "\n"
                  << "  Truncated Tail   : " << (replay.truncated_tail ? "YES" : "NO") << "\n";
        write_json_report(opts.report_json_path, rep, windows, &replay);
    } else {
        write_json_report(opts.report_json_path, rep, windows, nullptr);
    }

    std::cout << "\nJSON telemetry report exported to: " << opts.report_json_path.string() << "\n";
    return 0;
}
