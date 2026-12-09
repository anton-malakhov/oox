// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oox/eigen/rapid_start.h"
#include <chrono>
#include <thread>

namespace eigen_test_support {

// NB: the warmup observes an idle snapshot. Only the subsequent claim reserves workers.
inline void WaitForResidentWorkers(
    oox::detail::eigen_pool::rapid::RapidStartGroup group,
    std::chrono::steady_clock::duration             timeout) {
  if (group.IsEmpty()) {
    return;
  }
  group.Validate();
  auto &pool = *group.pool;
  if (!pool.UsesResidentBusyWait()) {
    throw std::invalid_argument("resident warmup requires a resident-busy pool");
  }
  const auto current  = pool.CurrentThreadId();
  const auto capacity = pool.ResidentCapacity(group.domain);
  // The pool creator owns a slot but never waits as a background worker.
  const auto caller_is_helper =
      current < pool.ResidentLimit() && group.domain.Contains(current)
      && pool.ResidentCapacity(
          {static_cast<unsigned>(current), static_cast<unsigned>(current + 1)});
  const auto expected = capacity - caller_is_helper;

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (pool.ResidentAvailableWorkers(group.domain) < expected && !pool.IsCancelled()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      throw std::runtime_error("resident warmup workers did not become ready");
    }
    std::this_thread::yield();
  }
}

} // namespace eigen_test_support
