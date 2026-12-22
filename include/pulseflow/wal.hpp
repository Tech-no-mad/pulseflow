#pragma once

#include "pulseflow/types.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <vector>

namespace pulseflow {

/// 16-byte binary frame header preceding each 64-byte TelemetryEvent in WAL files.
/// Magic = "PFWL" (0x4C574650 little-endian). Total on-disk frame size = 80 bytes.
struct WalHeader {
    std::uint32_t magic{0x4C574650U};
    std::uint16_t version{1U};
    std::uint16_t payload_size{sizeof(TelemetryEvent)};
    std::uint32_t crc32_checksum{0U};
    std::uint32_t reserved{0U};
};

inline constexpr std::size_t kWalFrameSize = sizeof(WalHeader) + sizeof(TelemetryEvent);
static_assert(sizeof(WalHeader) == 16);
static_assert(kWalFrameSize == 80);

/// Append-only CRC32-checksummed binary Write-Ahead Log writer for deterministic crash recovery.
class WalWriter {
public:
    explicit WalWriter(const std::filesystem::path& path, std::size_t flush_interval = 1024);
    ~WalWriter();

    WalWriter(const WalWriter&) = delete;
    WalWriter& operator=(const WalWriter&) = delete;

    [[nodiscard]] bool is_open() const noexcept { return file_.is_open(); }
    [[nodiscard]] bool append(const TelemetryEvent& event);
    void flush();
    void close();

    [[nodiscard]] std::uint64_t frames_written() const noexcept { return frames_written_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    std::ofstream file_;
    std::size_t flush_interval_;
    std::size_t pending_since_flush_{0};
    std::uint64_t frames_written_{0};
};

struct WalReplayResult {
    std::vector<TelemetryEvent> events{};
    std::uint64_t valid_frames{0};
    std::uint64_t corrupted_frames{0};
    bool truncated_tail{false};
};

/// Reads and verifies CRC32 integrity of every frame in a PulseFlow WAL file.
class WalReader {
public:
    [[nodiscard]] static WalReplayResult replay(const std::filesystem::path& path);
};

}  // namespace pulseflow
