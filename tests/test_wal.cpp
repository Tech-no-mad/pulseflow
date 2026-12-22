#include "pulseflow/crc32.hpp"
#include "pulseflow/wal.hpp"
#include "test_framework.hpp"

#include <cstddef>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

using namespace pulseflow;

PF_TEST(crc32_known_test_vector) {
    // Standard IEEE 802.3 CRC32("123456789") == 0xCBF43926
    const std::string input = "123456789";
    const std::span<const std::byte> bytes(
        reinterpret_cast<const std::byte*>(input.data()), input.size());
    PF_EXPECT_EQ(crc32(bytes), 0xCBF43926U);
}

PF_TEST(wal_roundtrip_and_corruption_detection) {
    const std::filesystem::path wal_path =
        std::filesystem::temp_directory_path() / "pulseflow_test_wal.bin";

    {
        WalWriter writer(wal_path, 4);
        PF_EXPECT(writer.is_open());
        for (std::uint64_t i = 0; i < 10; ++i) {
            TelemetryEvent ev{};
            ev.sequence_id = i + 1;
            ev.channel_id = static_cast<std::uint32_t>(i % 3);
            ev.raw_value = 100.0 + static_cast<double>(i);
            ev.filtered_value = 99.5 + static_cast<double>(i);
            PF_EXPECT(writer.append(ev));
        }
        writer.close();
        PF_EXPECT_EQ(writer.frames_written(), 10U);
    }

    auto clean_replay = WalReader::replay(wal_path);
    PF_EXPECT_EQ(clean_replay.valid_frames, 10U);
    PF_EXPECT_EQ(clean_replay.corrupted_frames, 0U);
    PF_EXPECT(!clean_replay.truncated_tail);
    PF_EXPECT_EQ(clean_replay.events.size(), 10U);
    PF_EXPECT_EQ(clean_replay.events[9].sequence_id, 10U);
    PF_EXPECT_NEAR(clean_replay.events[9].raw_value, 109.0, 1e-12);

    // Flip one bit inside the 3rd record's payload and verify CRC32 catches it
    {
        std::fstream corrupt(wal_path, std::ios::binary | std::ios::in | std::ios::out);
        PF_EXPECT(corrupt.is_open());
        const std::streamoff byte_offset = static_cast<std::streamoff>(2 * kWalFrameSize + 24);
        corrupt.seekg(byte_offset);
        char b = 0;
        corrupt.get(b);
        b ^= 0x01;
        corrupt.seekp(byte_offset);
        corrupt.put(b);
        corrupt.flush();
    }

    auto corrupted_replay = WalReader::replay(wal_path);
    PF_EXPECT_EQ(corrupted_replay.valid_frames, 9U);
    PF_EXPECT_EQ(corrupted_replay.corrupted_frames, 1U);

    // Append partial bytes to simulate mid-write crash truncation
    {
        std::ofstream append_partial(wal_path, std::ios::binary | std::ios::app);
        const char partial[12]{};
        append_partial.write(partial, sizeof(partial));
    }

    auto truncated_replay = WalReader::replay(wal_path);
    PF_EXPECT_EQ(truncated_replay.valid_frames, 9U);
    PF_EXPECT_EQ(truncated_replay.corrupted_frames, 1U);
    PF_EXPECT(truncated_replay.truncated_tail);

    std::filesystem::remove(wal_path);
}

int main() {
    return pulseflow::test::run_all("WalTests");
}
