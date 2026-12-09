// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "test_support/eigen_resident.h"
#include "benchmarks/eigen/eigen_pool.h"
#include "benchmarks/eigen/thread_index.h"
#include "benchmarks/eigen/util.h"
#include "oox/eigen/rapid_auto.h"
#include "oox/eigen/rapid_auto_calibration.h"

namespace rapid_auto_eval {

class Runtime {
public:
  Runtime() : group_{&EigenPool(), {0, static_cast<unsigned>(GetNumThreads())}} {
    bool automatic = EIGEN_MODE == EIGEN_RAPID_AUTO;
    if (const char *value = std::getenv("OOX_RAPID_AUTOCALIBRATE")) {
      automatic =
          automatic
          && benchmark_arguments::Number<unsigned>(value, "OOX_RAPID_AUTOCALIBRATE", 0, 1) != 0;
    }
    if (const char *value = std::getenv("OOX_RAPID_RESIDENT_LIMIT")) {
      automatic = false;
      group_.pool->SetResidentLimit(benchmark_arguments::Number<unsigned>(
          value, "OOX_RAPID_RESIDENT_LIMIT", 0, GetNumThreads()));
    }
    if (automatic) {
      calibration_ = oox::detail::eigen_pool::rapid::CalibrateAutoGroup(group_);
      return;
    }
    eigen_test_support::WaitForResidentWorkers(group_, std::chrono::seconds(5));
    calibration_.resident_limit = group_.pool->ResidentLimit();
  }

  const oox::detail::eigen_pool::rapid::AutoCalibrationResult &Calibration() const noexcept {
    return calibration_;
  }

  template <class F>
  void Run(std::size_t first, std::size_t last, F &&function, std::size_t grain) {
#if EIGEN_MODE == EIGEN_AUTO_RESIDENT
    oox::detail::eigen_pool::ParallelFor(
        EigenPool(), first, last, std::forward<F>(function), grain);
#else
    oox::detail::eigen_pool::rapid::ParallelForAuto(
        group_, first, last, std::forward<F>(function), grain);
#endif
  }

private:
  oox::detail::eigen_pool::rapid::RapidStartGroup       group_;
  oox::detail::eigen_pool::rapid::AutoCalibrationResult calibration_;
};

inline Runtime &GetRuntime() {
  static Runtime runtime;
  return runtime;
}
} // namespace rapid_auto_eval

template <class F>
void ParallelFor(std::size_t first, std::size_t last, F &&function, std::size_t grain = 1) {
  rapid_auto_eval::GetRuntime().Run(first, last, std::forward<F>(function), grain);
}

inline void InitParallel(std::size_t threads) {
  if (threads != static_cast<std::size_t>(GetNumThreads())) {
    throw std::invalid_argument("Rapid auto worker-count mismatch");
  }
  rapid_auto_eval::GetRuntime();
}
