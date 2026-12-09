// SPDX-License-Identifier: Apache-2.0
// Public parallel_for entry points with natural cohort availability.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <time.h>
#include <span>
#include <utility>
#include <vector>
#ifdef OOX_ROUND2_PIN_CALLER
#include <sched.h>
#endif

#include "benchmarks/eigen/arguments.h"
#include "oox/eigen/rapid_auto.h"
#include "oox/eigen/rapid_parallel_for.h"
#include "arithmetic_v1.h"

namespace {
namespace eigen = oox::detail::eigen_pool;
using Clock     = std::chrono::steady_clock;
using namespace std::chrono_literals;

enum class Route { Native, Ordinary, Lazy, Group };

struct Job {
  std::string_view name;
  std::size_t      n;
  std::size_t      grain;
  std::size_t      steps;
  std::size_t      tail;
};

constexpr std::array jobs{
    Job{"Tiny4g1", 4, 1, 1, 1},
    Job{"Tiny8g2", 8, 2, 1, 1},
    Job{"Tiny3g1", 3, 1, 1, 1},
};

struct Options {
  std::size_t calls;
  std::size_t offset;
  std::size_t selected;
  bool        ready;
};

std::size_t Argument(int argc, char **argv, std::string_view key, std::size_t fallback) {
  for (int i = 1; i < argc; ++i) {
    if (argv[i] == key) {
      return benchmark_arguments::Number<std::size_t>(i + 1 < argc ? argv[i + 1] : "", key);
    }
  }
  return fallback;
}

unsigned Env(const char *key, unsigned fallback) {
  const char *value = std::getenv(key);
  return value ? benchmark_arguments::Number<unsigned>(value, key, 0, 64) : fallback;
}

#ifdef OOX_ROUND2_PIN_CALLER
void PinCaller() {
  cpu_set_t allowed;
  if (::sched_getaffinity(0, sizeof(allowed), &allowed)) {
    throw std::runtime_error("cannot get caller affinity");
  }
  for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
    if (!CPU_ISSET(cpu, &allowed)) {
      continue;
    }
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    if (::sched_setaffinity(0, sizeof(mask), &mask)) {
      throw std::runtime_error("cannot pin caller");
    }
    return;
  }
  throw std::runtime_error("empty caller affinity");
}
#endif

std::uint64_t ProcessCpuNs() {
  timespec now{};
  if (::clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &now)) {
    throw std::runtime_error("cannot read process CPU clock");
  }
  return std::uint64_t(now.tv_sec) * UINT64_C(1000000000) + now.tv_nsec;
}

std::uint64_t WallNs(Clock::time_point begin, Clock::time_point end) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count();
}

void WaitReady(eigen::rapid::RapidStartGroup group) {
  const auto stop   = Clock::now() + 2s;
  auto      &pool   = *group.pool;
  const auto target = pool.ResidentCapacity(group.domain);
  while (pool.ResidentAvailableWorkers(group.domain) < target) {
    if (Clock::now() >= stop) {
      throw std::runtime_error("workers did not advertise availability");
    }
    std::this_thread::yield();
  }
}

template <Route route, class Policy, class Body>
void Call(
    eigen::rapid::RapidStartGroup group,
    Policy                       &policy,
    const Job                    &job,
    Body                        &&body,
    [[maybe_unused]] std::size_t *activated) {
  if constexpr (route == Route::Native) {
    eigen::rapid::ParallelFor(group, 0, job.n, body, policy, job.grain, nullptr, activated);
  } else if constexpr (route == Route::Ordinary) {
    eigen::ParallelFor(*group.pool, 0, job.n, body, policy, job.grain);
  } else if constexpr (route == Route::Lazy) {
    eigen::rapid::ParallelForAuto(group, 0, job.n, body, job.grain);
  } else {
    eigen::rapid::ParallelForResidentRanges(
        group, 0, job.n, [&](std::size_t first, std::size_t last) {
          for (std::size_t i = first; i < last; ++i) {
            body(i);
          }
        });
  }
}

template <Route route, class Policy>
void Verify(eigen::rapid::RapidStartGroup group, Policy &policy, const Job &job) {
  std::vector<std::atomic<unsigned>> visits(job.n);
  std::atomic<bool>                  out_of_range{false};
  Call<route>(
      group, policy, job,
      [&](std::size_t i) {
        if (i < job.n) {
          visits[i].fetch_add(1, std::memory_order_relaxed);
        } else {
          out_of_range.store(true, std::memory_order_relaxed);
        }
      },
      nullptr);
  if (out_of_range.load()
      || std::any_of(visits.begin(), visits.end(), [](const auto &v) { return v.load() != 1; })) {
    throw std::runtime_error("visitation oracle failed");
  }
}

template <class Run>
std::pair<std::uint64_t, std::uint64_t>
MeasureCalls(std::size_t calls, const Run &run, std::vector<std::uint64_t> &windows) {
  constexpr std::size_t window = 1000;
  windows.reserve(calls / window + 1);
  const auto cpu_start = ProcessCpuNs();
  const auto begin     = Clock::now();
  auto       last      = begin;
  for (std::size_t first = 0; first < calls; first += window) {
    for (std::size_t i = first; i < std::min(first + window, calls); ++i) {
      run(i);
    }
    const auto now = Clock::now();
    windows.push_back(WallNs(last, now));
    last = now;
  }
  const auto cpu = ProcessCpuNs() - cpu_start;
  return {WallNs(begin, last), cpu};
}

template <class Values>
void PrintArray(const Values &values) {
  std::cout << '[';
  for (std::size_t i = 0; i < values.size(); ++i) {
    std::cout << (i ? "," : "") << values[i];
  }
  std::cout << ']';
}

template <Route route, class Policy>
void Evaluate(eigen::rapid::RapidStartGroup group, std::string_view mode, const Options &options) {
  const auto &[calls, offset, selected, ready] = options;
  Policy policy;
  auto &pool = *group.pool;

  constexpr bool observe =
#ifdef OOX_ROUND2_STREAM_OBSERVE
      true;
#else
      false;
#endif
  const auto job_count = selected < jobs.size() ? 1 : jobs.size();
  std::cout << std::setprecision(12) << "{\"mode\":\"" << mode
            << "\",\"workers\":" << pool.NumThreads()
            << ",\"active_resident_limit\":" << pool.ResidentLimit()
            << ",\"fixed_ready\":" << (ready ? "true" : "false")
            << ",\"instrumented\":" << (observe ? "true" : "false")
            << ",\"oracle_ok\":true,\"cases\":[";
  for (std::size_t row = 0; row < job_count; ++row) {
    const auto &job = jobs[selected < jobs.size() ? selected : (row + offset) % jobs.size()];
    std::array<std::size_t, 65> cohorts{};

    const auto run = [&](std::size_t serial) {
      if (ready) {
        WaitReady(group);
      }
      std::size_t activated = 0;
      Call<route>(
          group, policy, job,
          [&](std::size_t i) {
            const auto factor = i >= 3 * job.n / 4 ? job.tail : 1;
            auto       value  = Arithmetic(serial * job.n + i, job.steps * factor);
            asm volatile("" : "+r"(value) : : "memory");
          },
          observe ? &activated : nullptr);
      if constexpr (observe && route == Route::Native) {
        ++cohorts.at(activated);
      }
    };

    Verify<route>(group, policy, job);
    for (std::size_t i = 0; i < 256; ++i) {
      run(i);
    }
    if constexpr (observe) {
      cohorts.fill(0);
    }

    std::vector<std::uint64_t> windows;
    const auto [elapsed, cpu] = MeasureCalls(calls, run, windows);
    Verify<route>(group, policy, job);

    if (row) {
      std::cout << ',';
    }
    std::cout << "{\"case\":\"" << job.name << "\",\"calls\":" << calls << ",\"ns\":" << elapsed
              << ",\"cpu_ns\":" << cpu << ",\"windows_ns\":";
    PrintArray(windows);
    if constexpr (observe && route == Route::Native) {
      std::cout << ",\"helpers\":";
      PrintArray(std::span(cohorts).first(pool.NumThreads() + 1));
    }
    std::cout << '}';
  }
  std::cout << "]}\n";
}

template <Route route>
void SelectPolicy(
    eigen::rapid::RapidStartGroup group,
    std::string_view              mode,
    std::string_view              policy,
    const Options                &options) {
  if (policy == "AUTO") {
    Evaluate<route, eigen::AutoPartitioner>(group, mode, options);
  } else if (policy == "STATIC") {
    Evaluate<route, eigen::StaticPartitioner>(group, mode, options);
  } else if (policy == "SIMPLE") {
    Evaluate<route, eigen::SimplePartitioner>(group, mode, options);
  } else if (policy == "AFFINITY") {
    Evaluate<route, eigen::AffinityPartitioner>(group, mode, options);
  } else {
    throw std::invalid_argument("the executable name must specify a policy");
  }
}
} // namespace

int main(int argc, char **argv) {
  try {
    constexpr unsigned max_calls = 10000000;
    const auto         calls     = Argument(argc, argv, "--call-count", 100000);
    const auto         offset    = Argument(argc, argv, "--case-offset", 0);
    const auto         selected  = Argument(argc, argv, "--grid-size", jobs.size());
    if (calls == 0 || calls > max_calls || selected > jobs.size() || offset >= jobs.size()) {
      throw std::invalid_argument("invalid case or call count");
    }
    if (Arithmetic(0, 1) != UINT64_C(0x910a2dec89025cc1)) {
      throw std::runtime_error("arithmetic reference vector failed");
    }
    const std::string_view executable = argv[0];
    const auto             mode       = executable.substr(executable.find_last_of('/') + 1);
    auto                   name       = mode;
    const bool             ready      = name.ends_with("_READY");
    if (ready) {
      name.remove_suffix(6);
    }
    const bool parked = name.ends_with("_PARK");
    if (parked) {
      name.remove_suffix(5);
    }
    const auto workers = Env("BENCH_NUM_THREADS", 4);
    if (workers < 2) {
      throw std::invalid_argument("use at least two workers");
    }
    const auto idle = parked ? eigen::WorkerIdleMode::Park : eigen::WorkerIdleMode::ResidentAuto;
    eigen::ThreadPool pool(workers, true, true, idle);
#ifdef OOX_ROUND2_PIN_CALLER
    // The pool first needs the original mask to place its background workers.
    PinCaller();
#endif
    const auto limit = parked ? 0U : Env("OOX_RAPID_RESIDENT_LIMIT", workers);
    pool.SetResidentLimit(limit);
    const eigen::rapid::RapidStartGroup group{&pool, {0, workers}};
    if (!parked) {
      WaitReady(group);
    }
    const Options options{calls, offset, selected, ready};
    if (name.starts_with("NATIVE_")) {
      SelectPolicy<Route::Native>(group, mode, name.substr(7), options);
    } else if (name.starts_with("ORDINARY_")) {
      SelectPolicy<Route::Ordinary>(group, mode, name.substr(9), options);
    } else if (name == "LAZY") {
      Evaluate<Route::Lazy, eigen::AutoPartitioner>(group, mode, options);
    } else if (name == "GROUP") {
      Evaluate<Route::Group, eigen::AutoPartitioner>(group, mode, options);
    } else {
      throw std::invalid_argument("the executable name must specify a route");
    }
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
