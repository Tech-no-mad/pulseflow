# PulseFlow

[![PulseFlow CI](https://github.com/Tech-no-mad/pulseflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Tech-no-mad/pulseflow/actions/workflows/ci.yml)
![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)
![CMake](https://img.shields.io/badge/CMake-3.20%2B-064F8C.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

**PulseFlow** is a zero-allocation, lock-free **Telemetry & DAG Stream Processing Engine** written in modern **C++20**.

---

## Problem Statement

Modern latency-critical C++ platforms—such as **continuous clinical patient-monitoring & waveform telemetry pipelines (Philips Healthcare)** and **high-throughput multi-stage operator schedulers / runtime engines (Qualcomm Systems Software)**—ingest hundreds of thousands of events per second across concurrent producer feeds while enforcing strict **P99/P99.9 tail-latency SLAs**.

Naive multi-threaded architectures built on `std::mutex`-guarded `std::queue`s and per-event heap allocations (`new` / `std::make_shared`) suffer from:
1. **Mutex & Condition-Variable Contention**: Kernel-level context switches and priority inversion cause tail-latency spikes.
2. **Heap Allocator Lock Contention**: Frequent `malloc`/`free` across worker threads degrades determinism and fragments memory.
3. **False Sharing**: Adjacent atomic counters or ring indices sharing a 64-byte L1 cache line trigger continuous MESI cache invalidations across CPU cores.
4. **Lack of Crash-Safe Auditability**: Abrupt termination drops in-flight diagnostic telemetry without deterministic replay.

**PulseFlow** solves these bottlenecks with zero external dependencies using cache-line-aligned lock-free transport, O(1) fixed-block slab memory pools, an acyclic DAG compute scheduler, streaming numerical operators, and a CRC32-verified binary Write-Ahead Log (WAL).

---

## Architecture

```mermaid
flowchart LR
    P["Concurrent Telemetry Producers"] --> MPSC["MpscRingBuffer<16384>\n(Vyukov Per-Slot Sequence CAS)"]
    MPSC --> S1["Stage 1: EmaFilterOperator\n(O(1) Per-Channel Denoiser)"]
    S1 --> SPSC1["SpscRingBuffer<16384>\n(Acquire/Release + Cached Indices)"]
    SPSC1 --> S2["Stage 2: WelfordAnomalyOperator\n(Streaming Z-Score Detector)"]
    S2 --> SPSC2["SpscRingBuffer<16384>"]
    SPSC2 --> S3["Stage 3: TumblingWindowOperator + WalWriter\n(CRC32 Binary Persistence & Metrics)"]
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for deep-dive design notes on memory ordering, ABA protection, and cache-line layout.

---

## Key Features

- **Cache-Line-Aligned Lock-Free Rings** ([`include/pulseflow/lockfree_ring.hpp`](include/pulseflow/lockfree_ring.hpp))
  - `SpscRingBuffer<T, Capacity>` with `alignas(64)` isolation, producer/consumer cached remote indices, and explicit `acquire`/`release` memory ordering.
  - `MpscRingBuffer<T, Capacity>` implementing Vyukov's bounded multi-producer sequence-numbered queue with configurable `BackpressurePolicy` (`Reject` / `SpinYield`).
- **O(1) Deterministic Slab Allocators** ([`include/pulseflow/slab_allocator.hpp`](include/pulseflow/slab_allocator.hpp))
  - Single-threaded `SlabPool<T>` and lock-free ABA-safe `ThreadSafeSlabPool<T>` (32-bit version tag + 32-bit slot index packed in 64-bit `std::atomic`) + RAII `PooledPtr<T>`.
- **Topological DAG Pipeline Engine** ([`include/pulseflow/dag_pipeline.hpp`](include/pulseflow/dag_pipeline.hpp))
  - Kahn's topological sort + cycle detection (`DagTopology`), `std::jthread` stage workers, and race-free `stop_and_drain()` shutdown semantics.
- **Zero-Allocation Streaming Signal & Anomaly Operators** ([`include/pulseflow/operators.hpp`](include/pulseflow/operators.hpp))
  - Per-channel Exponential Moving Average (`EmaFilterOperator`), numerically stable Welford Online Variance & Z-Score Anomaly Detector (`WelfordAnomalyOperator`), and `TumblingWindowOperator`.
- **CRC32 Binary Write-Ahead Log & Deterministic Replay** ([`include/pulseflow/wal.hpp`](include/pulseflow/wal.hpp))
  - Compile-time IEEE 802.3 CRC32 table (`crc32.hpp`), `WalWriter` append-only framing, and `WalReader::replay` detecting single-bit corruption and truncated tails.
- **Nanosecond Latency Histogram & Microbenchmarks** ([`include/pulseflow/metrics.hpp`](include/pulseflow/metrics.hpp), [`benchmarks/benchmark_suite.cpp`](benchmarks/benchmark_suite.cpp))
  - Log-bucket histogram reporting Min, Mean, P50, P95, P99, P99.9, and Max latencies in nanoseconds.

---

## Measured Benchmarks

Measured with GCC `16.2.0` (`-std=c++20 -O3 -DNDEBUG`, Release build) on Windows x86_64 (`14` hardware threads) via `./build/pulseflow_bench`:

| Benchmark | Baseline | PulseFlow | Improvement |
|---|---|---|---|
| **Queue Transport** (500k events) | `std::mutex` + `CV` + `shared_ptr`: **2.11 M events/s** (`P99 = 4.19 ms`) | Lock-Free `SpscRingBuffer`: **12.22 M events/s** (`P99 = 1.05 ms`) | **5.81x throughput**, **4x lower P99** |
| **Memory Allocation** (2.048M ops, 4,096 live set) | Standard `new` / `delete`: **253.04 ms** (`123.55 ns/op`) | Pre-allocated `SlabPool<T>`: **7.97 ms** (`3.89 ns/op`) | **31.77x faster** |
| **Cache-Line Contention** (50M atomic increments) | Unpadded (False Sharing): **1949.26 ms** | `alignas(64)` Isolated: **383.09 ms** | **5.09x faster** |
| **End-to-End 4-Channel DAG Pipeline** (1M events) | — | **5.77 M events/sec** (`173.22 ms` total) | Zero dropped events |
| **Full Pipeline + CRC32 Binary WAL** (200k events) | — | **1.73 M events/sec** (`115.47 ms`, `200,000` verified frames) | `0` corrupted frames |

### Sample CLI Output (`pulseflow_cli --channels 4 --events 50000`)

```text
DAG Topological Order: ingress_mpsc -> ema_denoiser -> welford_zscore_detector -> window_and_wal_sink

[Pipeline Execution Summary]
  Channels            : 4
  Events Completed    : 200000 / 200000 (dropped: 0)
  Elapsed Time        : 115.47 ms
  Sustained Throughput: 1.73 M events/sec
  Anomalies Detected  : 60 warning, 20 critical
  End-to-End Latency  : P50=16777216 ns | P95=16777216 ns | P99=33554432 ns | P99.9=33554432 ns

[Binary WAL Integrity Verification]
  Valid CRC32 Frames: 200000
  Corrupted Frames : 0
  Truncated Tail   : NO
```

---

## Build & Run

### Prerequisites
- C++20 compiler (`g++ 11+`, `clang++ 14+`, or `MSVC 19.30+`)
- CMake `3.20+` and Ninja / Make

### Configure, Build, and Test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

### Run Interactive CLI Demo & Microbenchmarks

```bash
# Run 4-channel telemetry pipeline demo (200,000 events) + CRC32 WAL verification
./build/pulseflow_cli --channels 4 --events 50000

# Run comparative microbenchmark suite (Mutex+Heap vs Lock-Free, Slab vs new/delete, False Sharing)
./build/pulseflow_bench
```

### Sanitizer Builds (Linux/macOS GCC or Clang)

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DPULSEFLOW_ENABLE_ASAN=ON
cmake --build build-asan --parallel && ctest --test-dir build-asan --output-on-failure

cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DPULSEFLOW_ENABLE_TSAN=ON
cmake --build build-tsan --parallel && ctest --test-dir build-tsan --output-on-failure
```

---

## Project Structure

```text
.
├── .github/workflows/ci.yml      # Cross-platform CI (GCC ASan/UBSan, Clang TSan, Windows MSVC)
├── benchmarks/benchmark_suite.cpp # Baseline vs PulseFlow microbenchmarks
├── docs/ARCHITECTURE.md          # Memory ordering, ABA safety, and cache-line design
├── include/pulseflow/            # Public C++20 engine headers
│   ├── crc32.hpp
│   ├── dag_pipeline.hpp
│   ├── lockfree_ring.hpp
│   ├── metrics.hpp
│   ├── operators.hpp
│   ├── slab_allocator.hpp
│   ├── types.hpp
│   └── wal.hpp
├── src/
│   ├── dag_pipeline.cpp
│   ├── main.cpp                  # CLI demo + JSON metrics export + WAL replay
│   └── wal.cpp
└── tests/                        # Unit & multi-threaded stress tests via CTest
    ├── test_dag_pipeline.cpp
    ├── test_framework.hpp
    ├── test_lockfree_ring.cpp
    ├── test_slab_allocator.cpp
    └── test_wal.cpp
```
