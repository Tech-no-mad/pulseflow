#include "pulseflow/dag_pipeline.hpp"
#include "pulseflow/wal.hpp"
#include "test_framework.hpp"

#include <cmath>
#include <filesystem>
#include <thread>
#include <vector>

using namespace pulseflow;

PF_TEST(dag_topology_validates_and_detects_cycles) {
    DagTopology dag;
    dag.add_node("ingest");
    dag.add_node("filter");
    dag.add_node("detect");
    dag.add_node("sink");
    PF_EXPECT(dag.add_edge("ingest", "filter"));
    PF_EXPECT(dag.add_edge("filter", "detect"));
    PF_EXPECT(dag.add_edge("detect", "sink"));

    auto ok = dag.validate();
    PF_EXPECT(ok.is_acyclic);
    PF_EXPECT_EQ(ok.topological_order.size(), 4U);
    PF_EXPECT_EQ(ok.topological_order.front(), "ingest");
    PF_EXPECT_EQ(ok.topological_order.back(), "sink");

    // Introduce a cycle: sink -> filter
    PF_EXPECT(dag.add_edge("sink", "filter"));
    auto bad = dag.validate();
    PF_EXPECT(!bad.is_acyclic);
}

PF_TEST(pipeline_end_to_end_anomaly_detection_and_wal_replay) {
    const std::filesystem::path wal_path =
        std::filesystem::temp_directory_path() / "pulseflow_pipeline_test.wal";

    PipelineConfig cfg{};
    cfg.ema_alpha = 0.5;
    cfg.anomaly_config = {.warmup_samples = 20, .warning_z = 3.0, .critical_z = 5.0};
    cfg.window_size = 500;
    cfg.wal_path = wal_path;
    cfg.wal_flush_interval = 256;

    DagPipeline pipeline(cfg);
    PF_EXPECT(pipeline.start());

    constexpr std::size_t kChannels = 2;
    constexpr std::size_t kSamplesPerChannel = 1000;

    std::vector<std::jthread> producers;
    for (std::size_t ch = 0; ch < kChannels; ++ch) {
        producers.emplace_back([&pipeline, ch]() {
            for (std::size_t i = 0; i < kSamplesPerChannel; ++i) {
                TelemetryEvent ev{};
                ev.sequence_id = ch * kSamplesPerChannel + i + 1;
                ev.channel_id = static_cast<std::uint32_t>(ch);
                ev.ingest_timestamp_ns = now_ns();
                // Stable signal around 72.0 with mild oscillation + 2 injected critical spikes
                double val = 72.0 + std::sin(static_cast<double>(i) * 0.1) * 0.5;
                if (i == 500 || i == 750) {
                    val = 220.0;  // Extreme outlier
                }
                ev.raw_value = val;
                PF_EXPECT(pipeline.submit(ev));
            }
        });
    }
    producers.clear();

    pipeline.stop_and_drain();

    const PipelineReport rep = pipeline.report();
    PF_EXPECT_EQ(rep.events_ingested, kChannels * kSamplesPerChannel);
    PF_EXPECT_EQ(rep.events_completed, kChannels * kSamplesPerChannel);
    PF_EXPECT_EQ(rep.events_dropped, 0U);
    PF_EXPECT_EQ(rep.wal_frames_written, kChannels * kSamplesPerChannel);
    PF_EXPECT(rep.anomalies_critical >= 4U);
    PF_EXPECT(rep.end_to_end_latency.count() == kChannels * kSamplesPerChannel);
    PF_EXPECT(!pipeline.window_summaries().empty());

    const auto replay = WalReader::replay(wal_path);
    PF_EXPECT_EQ(replay.valid_frames, kChannels * kSamplesPerChannel);
    PF_EXPECT_EQ(replay.corrupted_frames, 0U);
    PF_EXPECT(!replay.truncated_tail);

    std::filesystem::remove(wal_path);
}

int main() {
    return pulseflow::test::run_all("DagPipelineTests");
}
