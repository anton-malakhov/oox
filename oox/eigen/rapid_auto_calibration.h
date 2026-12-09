// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "rapid_auto.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

namespace oox::detail::eigen_pool::rapid {

struct AutoCalibrationOptions {
  std::chrono::nanoseconds probe_budget       = std::chrono::milliseconds(50);
  double                   relative_tolerance = 0.05;
};

struct AutoCalibrationTrial {
  size_t                       resident_limit = 0;
  std::array<std::uint64_t, 3> nanoseconds{};
};

struct AutoCalibrationResult {
  size_t                            resident_limit   = 0;
  std::uint64_t                     elapsed_ns       = 0;
  bool                              budget_exhausted = false;
  bool                              cancelled        = false;
  std::vector<AutoCalibrationTrial> trials;
};

namespace auto_calibration_detail {
using Clock = std::chrono::steady_clock;

inline size_t Select(const std::vector<AutoCalibrationTrial> &trials, double tolerance) {
  if (trials.empty()) {
    return 0;
  }
  const auto score = [](const auto &trial) {
    return static_cast<double>(trial.nanoseconds[0]) * trial.nanoseconds[1] * trial.nanoseconds[2];
  };
  double best = score(trials.front());
  for (const auto &trial : trials) {
    best = std::min(best, score(trial));
  }
  // NB: the score is the cube of the geometric mean of the three probe times.
  const auto factor      = 1. + tolerance;
  const auto upper_bound = best * factor * factor * factor;
  size_t     selected    = trials.size();
  for (size_t i = 0; i < trials.size(); ++i) {
    const auto competitive = score(trials[i]) <= upper_bound;
    if (!competitive) {
      continue;
    }
    if (selected == trials.size() || trials[i].resident_limit < trials[selected].resident_limit) {
      selected = i;
    }
  }
  return selected;
}

inline std::uint64_t Probe(
    RapidStartGroup group,
    std::vector<std::uint64_t> &output,
    unsigned kind) {
  // Launch, uniform work and heavy edges use the same arithmetic kernel.
  constexpr unsigned launch         = 0;
  constexpr unsigned balanced       = 1;
  const auto         interior_steps = kind == launch ? 0u : (kind == balanced ? 16u : 4u);
  const auto         edge_steps     = kind <= balanced ? interior_steps : 256u;

  const auto started = Clock::now();
  ParallelForAuto(group, 0, output.size(), [&](size_t i) {
    std::uint64_t value     = i + 1;
    const auto    edge_size = output.size() / 32;
    const auto    at_edge   = i < edge_size || i >= output.size() - edge_size;
    const auto    steps     = at_edge ? edge_steps : interior_steps;
    for (unsigned step = 0; step < steps; ++step) {
      value = (value ^ (value >> 27)) * 0x3c79ac492ba7b653ULL + step;
    }
    output[i] = value;
  });
  std::atomic_signal_fence(std::memory_order_seq_cst);
  const auto    elapsed  = static_cast<std::uint64_t>(std::max<std::int64_t>(
      1, std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started).count()));
  std::uint64_t checksum = 0;
  for (auto value : output) {
    checksum ^= value;
  }
  volatile std::uint64_t      consumed   = checksum;
  [[maybe_unused]] const auto final_read = consumed;
  return elapsed;
}

inline std::vector<size_t> CandidateLimits(size_t maximum) {
  std::vector<size_t> limits;
  // Intermediate sizes matter on heterogeneous/loaded CPUs; powers of two
  // alone can miss a useful cohort between half and all of the workers.
  for (size_t limit = 0; limit <= std::min(maximum, size_t{16}); ++limit) {
    limits.push_back(limit);
  }
  for (size_t limit = 32; limit <= maximum; limit *= 2) {
    limits.push_back(limit);
  }
  if (limits.back() != maximum) {
    limits.push_back(maximum);
  }
  return limits;
}

template <class Stop>
bool WaitForHelpers(RapidStartGroup group, const Stop &stop) {
  auto      &pool  = *group.pool;
  const auto ready = [&] {
    return pool.ResidentAvailableWorkers(group.domain) >= pool.ResidentCapacity(group.domain);
  };

  const auto started = Clock::now();
  while (!ready()) {
    if (stop() || Clock::now() - started >= std::chrono::milliseconds(1)) {
      break;
    }
    std::this_thread::yield();
  }
  return ready();
}

template <class Stop>
bool MeasureTrial(
    RapidStartGroup             group,
    std::vector<std::uint64_t> &output,
    AutoCalibrationTrial       &trial,
    const Stop                 &stop) {
  for (unsigned kind = 0; kind < trial.nanoseconds.size(); ++kind) {
    if (stop()) {
      return false;
    }

    [[maybe_unused]] const auto  warmup = Probe(group, output, kind);
    std::array<std::uint64_t, 3> samples{};
    for (auto &sample : samples) {
      if (stop()) {
        return false;
      }
      sample = Probe(group, output, kind);
      if (group.pool->IsCancelled()) {
        return false;
      }
    }
    std::sort(samples.begin(), samples.end());
    trial.nanoseconds[kind] = samples[1];
  }
  return true;
}
} // namespace auto_calibration_detail

// Explicit, serialized startup operation, never called by loop launches.
// Probes use ParallelForAuto on this pool. The soft budget is checked between
// joined probes; scheduling delays can extend it.
inline AutoCalibrationResult
CalibrateAutoGroup(RapidStartGroup group, AutoCalibrationOptions options = {}) {
  using namespace auto_calibration_detail;
  AutoCalibrationResult result;
  if (group.IsEmpty()) {
    return result;
  }
  group.Validate();
  auto &pool = *group.pool;
  const auto full_pool =
         pool.UsesResidentBusyWait()
      && group.domain.start == 0
      && group.domain.limit == pool.NumThreads();
  if (!full_pool) {
    throw std::invalid_argument("Auto calibration requires the full resident-capable pool");
  }
  if (pool.IsExecutingTask() || CurrentResidentPool()) {
    throw std::logic_error("Auto calibration requires a quiet startup/control context");
  }
  const auto tolerance = options.relative_tolerance;
  if (!(tolerance >= 0. && tolerance <= 0.25)) {
    throw std::invalid_argument("Auto calibration tolerance must be between 0 and 0.25");
  }

  struct Fallback {
    ThreadPool &pool;
    bool        committed = false;

    ~Fallback() {
      if (!committed) {
        pool.SetResidentLimit(0);
      }
    }
  } fallback{pool};

  const auto started = Clock::now();
  const auto stop    = [&] {
    return Clock::now() - started >= options.probe_budget || pool.IsCancelled();
  };
  pool.SetResidentLimit(0);
  if (pool.NumThreads() > 1 && options.probe_budget.count() > 0 && !pool.IsCancelled()) {
    const size_t               maximum = std::min(pool.MaxResidentLimit(), size_t{64});
    const auto                 limits  = CandidateLimits(maximum);
    std::vector<std::uint64_t> output(std::max(size_t{512}, maximum * 128));
    result.trials.reserve(limits.size());
    for (const auto limit : limits) {
      if (stop()) {
        break;
      }
      pool.SetResidentLimit(limit);
      if (!WaitForHelpers(group, stop)) {
        continue;
      }

      AutoCalibrationTrial trial{limit};
      if (!MeasureTrial(group, output, trial, stop)) {
        break;
      }
      result.trials.push_back(trial);
    }

    if (!result.trials.empty()) {
      const auto selected   = Select(result.trials, options.relative_tolerance);
      result.resident_limit = result.trials[selected].resident_limit;
    }
  }

  result.cancelled = pool.IsCancelled();
  if (result.cancelled) {
    result.resident_limit = 0;
  }
  pool.SetResidentLimit(result.resident_limit);
  const auto elapsed = Clock::now() - started;
  result.elapsed_ns  = static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
  result.budget_exhausted = elapsed >= options.probe_budget;
  fallback.committed      = true;
  return result;
}

} // namespace oox::detail::eigen_pool::rapid
