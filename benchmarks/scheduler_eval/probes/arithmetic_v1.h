// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>

inline std::uint64_t Arithmetic(std::size_t i, std::size_t units) {
  std::uint64_t x = i + 1;
  // Keep the deterministic input opaque to constant folding on every compiler.
  asm volatile("" : "+r"(x));
  for (std::size_t j = 0; j < units; ++j) {
    x += UINT64_C(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
    x ^= x >> 31;
  }
  return x;
}
