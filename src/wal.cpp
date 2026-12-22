#include "pulseflow/wal.hpp"
#include "pulseflow/crc32.hpp"

#include <array>
#include <cstddef>
#include <cstring>
#include <span>

namespace pulseflow {

namespace {

constexpr std::uint32_t kWalMagic = 0x4C574650U;
constexpr std::uint16_t kWalVersion = 1U;

[[nodiscard]] std::uint32_t compute_event_crc(const TelemetryEvent& event) noexcept {
    const auto* ptr = reinterpret_cast<const std::byte*>(&event);
    return crc32(std::span<const std::byte>(ptr, sizeof(TelemetryEvent)));
}

}  // namespace

WalWriter::WalWriter(const std::filesystem::path& path, std::size_t flush_interval)
    : path_(path),
      file_(path, std::ios::binary | std::ios::out | std::ios::trunc),
      flush_interval_(flush_interval == 0 ? 1 : flush_interval) {}

WalWriter::~WalWriter() {
    close();
}

bool WalWriter::append(const TelemetryEvent& event) {
    if (!file_.is_open()) {
        return false;
    }

    WalHeader header{};
    header.magic = kWalMagic;
    header.version = kWalVersion;
    header.payload_size = static_cast<std::uint16_t>(sizeof(TelemetryEvent));
    header.crc32_checksum = compute_event_crc(event);

    file_.write(reinterpret_cast<const char*>(&header), sizeof(WalHeader));
    file_.write(reinterpret_cast<const char*>(&event), sizeof(TelemetryEvent));
    if (!file_.good()) {
        return false;
    }

    ++frames_written_;
    ++pending_since_flush_;
    if (pending_since_flush_ >= flush_interval_) {
        file_.flush();
        pending_since_flush_ = 0;
    }
    return true;
}

void WalWriter::flush() {
    if (file_.is_open()) {
        file_.flush();
        pending_since_flush_ = 0;
    }
}

void WalWriter::close() {
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
}

WalReplayResult WalReader::replay(const std::filesystem::path& path) {
    WalReplayResult result{};
    std::ifstream in(path, std::ios::binary | std::ios::in);
    if (!in.is_open()) {
        return result;
    }

    WalHeader header{};
    TelemetryEvent event{};
    for (;;) {
        in.read(reinterpret_cast<char*>(&header), sizeof(WalHeader));
        const std::streamsize hdr_read = in.gcount();
        if (hdr_read == 0) {
            break;
        }
        if (static_cast<std::size_t>(hdr_read) < sizeof(WalHeader)) {
            result.truncated_tail = true;
            break;
        }
        in.read(reinterpret_cast<char*>(&event), sizeof(TelemetryEvent));
        const std::streamsize body_read = in.gcount();
        if (static_cast<std::size_t>(body_read) < sizeof(TelemetryEvent)) {
            result.truncated_tail = true;
            break;
        }

        if (header.magic != kWalMagic || header.version != kWalVersion ||
            header.payload_size != sizeof(TelemetryEvent)) {
            ++result.corrupted_frames;
            continue;
        }
        const std::uint32_t expected_crc = compute_event_crc(event);
        if (expected_crc != header.crc32_checksum) {
            ++result.corrupted_frames;
            continue;
        }
        result.events.push_back(event);
        ++result.valid_frames;
    }

    return result;
}

}  // namespace pulseflow
