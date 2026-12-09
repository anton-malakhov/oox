#pragma once
#include "modes.h"
#include "num_threads.h"

#ifdef EIGEN_MODE

#define EIGEN_USE_THREADS
#include "oox/eigen/nonblocking_thread_pool.h"

inline oox::detail::eigen_pool::ThreadPool& EigenPool() {
#if EIGEN_MODE == EIGEN_RAPID_GROUP || EIGEN_MODE == EIGEN_RAPID_AUTO                              \
    || EIGEN_MODE == EIGEN_AUTO_RESIDENT
  static auto pool = oox::detail::eigen_pool::ThreadPool(
      GetNumThreads(), true, true, oox::detail::eigen_pool::WorkerIdleMode::ResidentAuto);
#else
  static auto pool =
      oox::detail::eigen_pool::ThreadPool(GetNumThreads(), true, true);
#endif
  return pool;
}

class EigenPoolWrapper {
public:
  template <typename F> void run(F &&f) {
    EigenPool().Schedule(
        oox::detail::eigen_pool::MakeTask(std::forward<F>(f)));
  }

  template <typename F> void run_on_thread(F &&f, size_t hint) {
    EigenPool().RunOnThread(
        oox::detail::eigen_pool::MakeTask(std::forward<F>(f)), hint);
  }

  bool join_main_thread() { return EigenPool().JoinMainThread(); }

  bool execute_something_else() {
    return EigenPool().TryExecuteSomething();
  }
};

#endif
