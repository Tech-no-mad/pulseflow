# PulseFlow Architecture & Systems Design

## 1. Motivation & Industry Context
In latency-critical C++ domains—such as continuous clinical waveform ingestion and patient-monitoring pipelines (**Philips Healthcare**) or high-throughput heterogeneous operator scheduling and runtime telemetry (**Qualcomm Systems Software**)—steady-state hot paths must avoid two primary sources of tail-latency jitter:
1. **Kernel-level mutex contention** (`std::mutex` / `std::condition_variable`), which induces scheduler wakeups and priority inversion.
2. **Dynamic heap allocation contention** (`malloc` / `new` / `std::shared_ptr`), which acquires allocator arena locks and fragments memory.

PulseFlow eliminates both on the critical path using lock-free bounded ring buffers, pre-allocated fixed-block slab pools, cache-line isolation, and zero-allocation streaming operators.

## 2. Pipeline Dataflow

```mermaid
flowchart LR
    P0["Producer 0..N (Sensor / Telemetry Feeds)"] --> MPSC["MpscRingBuffer<TelemetryEvent, 16384>\n(Vyukov Per-Slot Sequence CAS)"]
    MPSC --> S1["Stage 1: EmaFilterOperator\n(Per-Channel O(1) Low-Pass Denoiser)"]
    S1 --> SPSC1["SpscRingBuffer<TelemetryEvent, 16384>\n(Acquire/Release + Cached Indices)"]
    SPSC1 --> S2["Stage 2: WelfordAnomalyOperator\n(Online Variance & Z-Score Detector)"]
    SPSC1 -.->|Cycle Validation| DAG["DagTopology (Kahn Topological Sort)"]
    S2 --> SPSC2["SpscRingBuffer<TelemetryEvent, 16384>"]
    SPSC2 --> S3["Stage 3: TumblingWindowOperator + WalWriter\n(CRC32 Binary Frame Persistence)"]
```

## 3. Core Engineering Primitives

### 3.1 Cache-Line Isolation (`alignas(64)`)
- `TelemetryEvent` is `sizeof(TelemetryEvent) == 64` bytes and `std::is_trivially_copyable_v<TelemetryEvent>`, fitting cleanly in a single L1 cache line.
- In `SpscRingBuffer`, the producer-owned `tail_` and `cached_head_` live on a separate 64-byte cache line from the consumer-owned `head_` and `cached_tail_`, preventing MESI cache-line invalidation bouncing across CPU cores.

### 3.2 Memory Ordering Discipline
- **Producer publish**: writes payload to `buffer_[tail & mask]` before `tail_.store(tail + 1, std::memory_order_release)`.
- **Consumer observe**: reads `tail_.load(std::memory_order_acquire)` before reading `buffer_[head & mask]`, guaranteeing happens-before visibility without expensive `std::memory_order_seq_cst` full memory barriers on x86/ARM.

### 3.3 ABA-Safe Lock-Free Slab Pool (`ThreadSafeSlabPool<T>`)
- Packs a 32-bit monotonic version tag alongside a 32-bit slot index into a single 64-bit `std::atomic<uint64_t>` Treiber stack head, eliminating ABA hazards during concurrent `allocate()`/`deallocate()`.

### 3.4 Crash-Safe Binary WAL & Deterministic Replay
- Each `WalRecord` prefixes the 64-byte `TelemetryEvent` with a 16-byte header (`PFWL` magic, version, payload length, and IEEE 802.3 compile-time-table CRC32).
- `WalReader::replay` detects single-bit corruption via CRC32 mismatch and gracefully reports truncated tail writes from abrupt termination.
