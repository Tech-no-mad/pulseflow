#pragma once

#include <chrono>
#include <cmath>
#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace pulseflow::test {

struct TestCase {
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> tests;
    return tests;
}

struct Registrar {
    Registrar(std::string name, std::function<void()> fn) {
        registry().push_back(TestCase{std::move(name), std::move(fn)});
    }
};

inline void fail(const char* expr, const char* file, int line) {
    std::ostringstream oss;
    oss << file << ":" << line << " assertion failed: " << expr;
    throw std::runtime_error(oss.str());
}

inline int run_all(const char* suite_name) {
    int passed = 0;
    int failed = 0;
    std::cout << "[SUITE] " << suite_name << " (" << registry().size() << " tests)\n";
    for (const auto& tc : registry()) {
        const auto t0 = std::chrono::steady_clock::now();
        try {
            tc.fn();
            const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
            std::cout << "  [PASS] " << tc.name << " (" << us << " us)\n";
            ++passed;
        } catch (const std::exception& ex) {
            std::cout << "  [FAIL] " << tc.name << " -> " << ex.what() << "\n";
            ++failed;
        }
    }
    std::cout << "[SUMMARY] " << passed << " passed, " << failed << " failed\n";
    return failed == 0 ? 0 : 1;
}

}  // namespace pulseflow::test

#define PF_TEST(name)                                                       \
    static void pf_test_##name();                                           \
    static ::pulseflow::test::Registrar pf_reg_##name(#name, pf_test_##name); \
    static void pf_test_##name()

#define PF_EXPECT(expr)                                                     \
    do {                                                                    \
        if (!(expr)) {                                                      \
            ::pulseflow::test::fail(#expr, __FILE__, __LINE__);             \
        }                                                                   \
    } while (false)

#define PF_EXPECT_EQ(a, b) PF_EXPECT((a) == (b))
#define PF_EXPECT_NEAR(a, b, eps) PF_EXPECT(std::abs((a) - (b)) <= (eps))
