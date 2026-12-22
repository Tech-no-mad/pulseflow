#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

namespace pulseflow {

namespace detail {

consteval std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    constexpr std::uint32_t kPolynomial = 0xEDB88320U;
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            if ((crc & 1U) != 0U) {
                crc = (crc >> 1U) ^ kPolynomial;
            } else {
                crc >>= 1U;
            }
        }
        table[i] = crc;
    }
    return table;
}

inline constexpr std::array<std::uint32_t, 256> kCrc32Table = make_crc32_table();

}  // namespace detail

/// Computes IEEE 802.3 CRC32 over a contiguous byte span using a compile-time lookup table.
[[nodiscard]] inline std::uint32_t crc32(std::span<const std::byte> data,
                                         std::uint32_t seed = 0U) noexcept {
    std::uint32_t crc = ~seed;
    for (const std::byte b : data) {
        const auto index = static_cast<std::uint8_t>(crc ^ std::to_integer<std::uint8_t>(b));
        crc = (crc >> 8U) ^ detail::kCrc32Table[index];
    }
    return ~crc;
}

}  // namespace pulseflow
