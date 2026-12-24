// SPDX-License-Identifier: Apache-2.0
namespace resident_test_hook {
void Acquired(unsigned);
}

#define OOX_EIGEN_TEST_RESIDENT_ACQUIRED(worker) resident_test_hook::Acquired(worker)
#include "test_support/eigen_resident.h"
#undef OOX_EIGEN_TEST_RESIDENT_ACQUIRED

#include <oox/eigen/rapid_start.h>
#include <oox/eigen/resident_queue_scan.h>
#include <oox/eigen/parallel_for.h>
#include "eigen_test_wait.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

namespace resident_test_hook {
std::atomic<bool> armed{false}, acquired{false}, resume{false};

void Acquired(unsigned) {
  if (!armed.exchange(false)) {
    return;
  }
  acquired.store(true);
  eigen_test_support::WaitUntil([&] { return resume.load(); }, "resume acquired resident");
}
}

namespace {

using oox::detail::eigen_pool::MakeTask;
using oox::detail::eigen_pool::ThreadPool;
using oox::detail::eigen_pool::WorkerIdleMode;
using oox::detail::eigen_pool::rapid::CurrentResidentPool;
using oox::detail::eigen_pool::rapid::ParallelForResidentRanges;
using oox::detail::eigen_pool::rapid::RapidStartGroup;
using oox::detail::eigen_pool::rapid::ScopedResidentPool;
using namespace std::chrono_literals;

static_assert(!std::is_copy_constructible_v<ScopedResidentPool>);
static_assert(!std::is_copy_assignable_v<ScopedResidentPool>);

TEST(EigenRapidResident, NestedDisjointGroupOnSamePoolRunsDirectly) {
  ThreadPool      pool(4, true, true, WorkerIdleMode::ResidentBusy);
  RapidStartGroup inner{&pool, {2, 4}};
  for (unsigned outer_width : {1u, 2u}) {
    SCOPED_TRACE(outer_width);
    eigen_test_support::WaitForResidentWorkers({&pool, {0, 4}}, 5s);
    std::atomic<unsigned> calls{0};
    ParallelForResidentRanges({&pool, {0, outer_width}}, 0, 8, [&](size_t, size_t) {
      EXPECT_EQ(CurrentResidentPool(), &pool);
      const auto caller = std::this_thread::get_id();
      ParallelForResidentRanges(inner, 4, 12, [&](size_t first, size_t last) {
        EXPECT_EQ(first, 4u);
        EXPECT_EQ(last, 12u);
        EXPECT_EQ(std::this_thread::get_id(), caller);
        ++calls;
      });
    });
    EXPECT_EQ(calls.load(), outer_width);
    EXPECT_EQ(CurrentResidentPool(), nullptr);
  }
}

TEST(EigenRapidResident, NestedDifferentPoolRecruitsHelperAndRestoresContextOnException) {
  ThreadPool      outer(2, true, false, WorkerIdleMode::ResidentBusy);
  ThreadPool      inner(2, true, false, WorkerIdleMode::ResidentBusy);
  RapidStartGroup inner_group{&inner, {0, 2}};
  eigen_test_support::WaitForResidentWorkers(inner_group, 5s);
  std::atomic<unsigned> calls{0};
  ParallelForResidentRanges({&outer, {0, 2}}, 0, 1, [&](size_t, size_t) {
    const auto caller = std::this_thread::get_id();
    EXPECT_EQ(CurrentResidentPool(), &outer);
    EXPECT_THROW(
        ParallelForResidentRanges(
            inner_group, 0, 8,
            [&](size_t first, size_t last) {
              EXPECT_EQ(CurrentResidentPool(), &inner);
              EXPECT_EQ(last - first, 4u);
              EXPECT_EQ(std::this_thread::get_id() == caller, first == 0);
              // Both callbacks must enter before either can cancel the region.
              if (++calls == 2) {
                throw std::runtime_error("nested resident body");
              }
            }),
        std::runtime_error);
    EXPECT_EQ(CurrentResidentPool(), &outer);
  });
  EXPECT_EQ(calls.load(), 2u);
  EXPECT_EQ(CurrentResidentPool(), nullptr);
}

template <class F>
void ParallelForResident(RapidStartGroup group, size_t begin, size_t end, F body) {
  oox::detail::eigen_pool::rapid::ParallelForResidentRanges(
      group, begin, end, [&](size_t first, size_t last) {
        for (size_t i = first; i < last; ++i) {
          body(i);
        }
      });
}

struct RapidHarness {
  explicit RapidHarness(
      unsigned       workers,
      bool           spinning  = false,
      WorkerIdleMode idle_mode = WorkerIdleMode::Park)
      : pool(static_cast<int>(workers), spinning, false, idle_mode), group{&pool, {0, workers}} {}

  ThreadPool      pool;
  RapidStartGroup group;
};

TEST(EigenRapidResident, MatchesExactOnceOracleAcrossSmallRanges) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  for (size_t size = 0; size <= 257; ++size) {
    std::vector<std::atomic<unsigned>> visits(size);
    ParallelForResident(harness.group, 0, size, [&](size_t index) {
      visits[index].fetch_add(1, std::memory_order_relaxed);
    });
    for (size_t index = 0; index < size; ++index) {
      ASSERT_EQ(visits[index].load(std::memory_order_relaxed), 1u)
          << "size " << size << ", index " << index;
    }
  }
}

TEST(EigenRapidResident, ClaimMaskMatchesScanningOracle) {
  const auto oracle = [](uint64_t candidates, unsigned first, size_t count) {
    uint64_t result = 0;
    for (unsigned offset = 0; offset < 64 && count; ++offset) {
      const uint64_t bit = uint64_t{1} << ((first + offset) % 64);
      if (candidates & bit) {
        result |= bit;
        --count;
      }
    }
    return result;
  };
  uint64_t random = 0x21aab731;
  for (size_t case_index = 0; case_index < 1256; ++case_index) {
    random              = random * 6364136223846793005ULL + 1;
    const uint64_t mask = case_index < 256 ? case_index : random;
    for (unsigned first = 0; first < 64; ++first) {
      for (size_t count : {0u, 1u, 2u, 7u, 16u, 63u, 64u}) {
        EXPECT_EQ(
            oox::detail::eigen_pool::ResidentClaimMask(mask, first, count),
            oracle(mask, first, count))
            << "seed=0x21aab731 case=" << case_index << " first=" << first << " count=" << count;
      }
    }
  }
}

TEST(EigenRapidResident, ClaimWorkersAcrossWordBoundaries) {
  using oox::detail::eigen_pool::DomainId;
  using oox::detail::eigen_pool::internal::ResidentWorkerSet;
  constexpr unsigned size = 130;
  ResidentWorkerSet  workers(size, 0);
  bool               ready[size]{};
  for (unsigned id : {1u, 62u, 63u, 64u, 65u, 66u, 126u, 127u, 128u, 129u}) {
    ready[id] = true;
    workers.Word(id / 64).Advertise(id, size);
  }

  unsigned ids[size]{};
  auto     check = [&](DomainId domain, size_t capacity, const std::vector<unsigned> &expected) {
    SCOPED_TRACE(
        ::testing::Message() << "domain=[" << domain.start << ',' << domain.limit
                             << ") capacity=" << capacity);
    size_t available = 0;
    for (unsigned id = domain.start; id < domain.limit; ++id) {
      available += ready[id];
    }
    ASSERT_EQ(workers.Count(domain), available);
    ASSERT_EQ(workers.Claim(domain, ids, capacity), expected.size());
    EXPECT_EQ(std::vector<unsigned>(ids, ids + expected.size()), expected);
    for (unsigned id : expected) {
      ready[id] = false;
    }
    for (unsigned id = 0; id < size; ++id) {
      EXPECT_EQ(workers.Count({id, id + 1}), size_t(ready[id])) << "worker=" << id;
    }
  };

  check({64, 64}, 8, {});
  check({62, size}, 0, {});
  check({63, 66}, 1, {63});
  check({128, size}, 127, {128, 129});
  // Fill the request across the first word boundary in ascending worker order.
  check({0, size}, 3, {1, 62, 64});
  check({0, size}, 2, {65, 66});
  check({126, size}, 1, {126});
  check({0, size}, size, {127});

  ResidentWorkerSet caller_only(1, 1);
  EXPECT_EQ(caller_only.Claim({0, 1}, ids, 2), 0u);

  ResidentWorkerSet disabled(0, 0);
  EXPECT_EQ(disabled.Count({0, size}), 0u);
  EXPECT_EQ(disabled.Claim({0, size}, ids, 1), 0u);
}

TEST(EigenRapidResident, QueueScanCompletesRoundsAcrossPublications) {
  using oox::detail::eigen_pool::Task;
  using oox::detail::eigen_pool::internal::ResidentQueueScan;

  struct Queue {
    struct {
      bool Empty() const { return true; }
    } affinity_mailbox;

    struct {
      std::atomic<size_t> successful_steals{0};
    } statistics;

    unsigned               id;
    std::vector<unsigned> *visits;
    Task                  *local   = nullptr;
    bool                   pending = false;

    Task *PopFront() { return local; }

    bool MayHaveStealableWork() const {
      visits->push_back(id);
      return pending;
    }

    Task *PopBack(bool) { return nullptr; }
  };

  constexpr unsigned          size       = 5;
  constexpr unsigned          coprimes[] = {1, 2, 3, 4};
  const std::vector<unsigned> expected{2, 0, 3, 1, 4};
  std::vector<unsigned>       visits;
  std::vector<Queue>          queues(size);
  for (unsigned id = 0; id < size; ++id) {
    queues[id].id     = id;
    queues[id].visits = &visits;
  }
  ResidentQueueScan scan(10);
  auto              prepare = [&](uint64_t epoch) {
    return scan.Prepare(0, epoch, size, coprimes, [] { return uint32_t{1} << 31; });
  };
  auto probe = [&](uint64_t epoch) {
    EXPECT_TRUE(prepare(epoch));
    return scan.TryTake(0, queues);
  };
  auto round = [&](uint64_t epoch) {
    visits.clear();
    for (unsigned i = 0; i < size; ++i) {
      EXPECT_EQ(probe(epoch), nullptr);
    }
    EXPECT_EQ(visits, expected);
    EXPECT_TRUE(scan.RoundFinished());
  };

  struct LocalTask final : Task {
    void operator()() override {}
  } local;

  queues[0].local = &local;
  EXPECT_EQ(probe(10), &local);
  EXPECT_TRUE(visits.empty());
  queues[0].local = nullptr;
  EXPECT_EQ(probe(10), nullptr);
  // A publication after the first victim must not restart this round early.
  for (unsigned i = 1; i < size; ++i) {
    EXPECT_EQ(probe(11), nullptr);
  }
  EXPECT_EQ(visits, expected);

  queues[1].pending = true; // Another worker takes the task before PopBack.
  round(11);
  EXPECT_TRUE(scan.RetryRequested());
  queues[1].pending = false;
  round(11);
  EXPECT_FALSE(prepare(11));
  scan.AfterCommand();
  round(11);
  EXPECT_FALSE(prepare(11));
}

TEST(EigenRapidResident, InterleavedPublicationsMatchSerialOracle) {
  constexpr uint64_t seed   = 0x220929;
  uint64_t           random = seed;
  RapidHarness       harness(8, true, WorkerIdleMode::ResidentBusy);
  for (size_t case_index = 0; case_index < 256; ++case_index) {
    random = random * 6364136223846793005ULL + 1;
    const size_t size =
        case_index < 128 ? case_index : (case_index == 255 ? size_t{1} << 20 : random % 4096);
    SCOPED_TRACE(::testing::Message() << "seed=" << seed << " case=" << case_index);
    std::vector<std::atomic<unsigned>> actual(size);
    std::vector<unsigned>              expected(size);
    for (size_t i = 0; i < size; ++i) {
      expected[i] += i % 7 + 1;
    }
    for (size_t i = 0; i < size; ++i) {
      expected[i] += i % 13 + 3;
    }
    auto ordinary = std::async(std::launch::async, [&] {
      oox::detail::eigen_pool::ParallelFor(harness.pool, 0, size, [&](size_t i) {
        actual[i].fetch_add(i % 7 + 1, std::memory_order_relaxed);
      });
    });
    ParallelForResident(harness.group, 0, size, [&](size_t i) {
      actual[i].fetch_add(i % 13 + 3, std::memory_order_relaxed);
    });
    eigen_test_support::GetReady(ordinary, "interleaved ordinary loop");
    for (size_t i = 0; i < size; ++i) {
      ASSERT_EQ(actual[i].load(), expected[i]) << i;
    }
  }
}

TEST(EigenRapidResident, OrdinaryTasksAndNestedFallbackMakeProgress) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  constexpr size_t    tasks = 1000;
  std::atomic<size_t> ordinary{0};
  for (size_t task = 0; task < tasks; ++task) {
    harness.pool.Schedule(MakeTask([&] {
      if (ordinary.fetch_add(1, std::memory_order_acq_rel) + 1 == tasks) {
        harness.pool.NotifyTaskCompletion();
      }
    }));
  }
  std::atomic<size_t> nested{0};
  ParallelForResident(harness.group, 0, 128, [&](size_t outer) {
    ParallelForResident(harness.group, 0, 3, [&](size_t inner) {
      nested.fetch_add(outer + inner + 1, std::memory_order_relaxed);
    });
  });
  harness.pool.Wait([&] { return ordinary.load() == tasks; });
  EXPECT_EQ(ordinary.load(), tasks);
  EXPECT_EQ(nested.load(), 25152u);
}

TEST(EigenRapidResident, CapturedWorkerKeepsStolenTaskAvailableToRapidWait) {
  // Force the otherwise narrow steal -> claim -> command-publication race.
  // The independent oracle is one execution (or one discard on cancellation).
  for (unsigned test = 0; test < 64; ++test) {
    SCOPED_TRACE(::testing::Message() << "seed=240924 case=" << test);
    ThreadPool pool(2, true, true, WorkerIdleMode::ResidentBusy);
    eigen_test_support::WaitForResidentWorkers({&pool, {0, 2}}, 2s);
    std::atomic<unsigned> executed{0}, discarded{0};

    struct Ordinary final : oox::detail::eigen_pool::Task {
      Ordinary(std::atomic<unsigned> &e, std::atomic<unsigned> &d) : executions(e), discards(d) {}

      void operator()() override {
        ++executions;
        delete this;
      }

      void Discard() noexcept override {
        ++discards;
        delete this;
      }

      std::atomic<unsigned> &executions, &discards;
    };

    resident_test_hook::acquired = false;
    resident_test_hook::resume   = false;
    resident_test_hook::armed    = true;
    pool.RunOnThread(new Ordinary(executed, discarded), 0);
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!resident_test_hook::acquired && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    if (!resident_test_hook::acquired) {
      resident_test_hook::armed  = false;
      resident_test_hook::resume = true;
      FAIL() << "worker did not acquire ordinary work";
    }
    unsigned   worker  = 0;
    const auto claimed = pool.ClaimResidentWorkers({1, 2}, &worker, 1);
    if (!claimed) {
      resident_test_hook::resume = true;
      FAIL() << "worker withdrew before capture arbitration";
    }

    struct Command final : oox::detail::eigen_pool::ResidentTask {
      Command(ThreadPool &p, bool c) : pool(p), cancelled(c) {}

      void Run(size_t) noexcept override { helped = pool.TryExecuteSomething(); }

      ThreadPool &pool;
      bool        cancelled;
      bool        helped = false;
    } command(pool, test % 2 != 0);

    std::atomic<size_t> remaining{1};
    if (command.cancelled) {
      pool.Cancel();
    }
    // Keep publication delayed until after the worker has already lost its bit.
    resident_test_hook::resume = true;
    pool.PublishResident(command, remaining, worker, 0);
    eigen_test_support::WaitUntil(
        [&] { return remaining.load(std::memory_order_acquire) == 0; },
        "captured resident command completion");
    EXPECT_EQ(command.helped, !command.cancelled);
    EXPECT_EQ(executed.load(), command.cancelled ? 0u : 1u);
    EXPECT_EQ(discarded.load(), command.cancelled ? 1u : 0u);
  }
}

TEST(EigenRapidResident, PropagatesExceptionsAndSupportsLargePools) {
  RapidHarness harness(65, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  EXPECT_THROW(
      ParallelForResident(
          harness.group, 0, 1024,
          [](size_t index) {
            if (index == 517) {
              throw std::runtime_error("resident");
            }
          }),
      std::runtime_error);
  std::atomic<size_t> completed{0};
  ParallelForResident(harness.group, 0, 4096, [&](size_t) { completed.fetch_add(1); });
  EXPECT_EQ(completed.load(), 4096u);
}

TEST(EigenRapidResident, OrdinaryPublicationReleasesIdleResidents) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  std::vector<std::atomic<unsigned>> visits(257);
  auto                               execution = std::async(std::launch::async, [&] {
    oox::detail::eigen_pool::ParallelFor(harness.pool, 0, visits.size(), [&](size_t i) {
      visits[i].fetch_add(1, std::memory_order_relaxed);
    });
  });
  eigen_test_support::GetReady(execution, "ordinary publication to resident workers");
  for (size_t i = 0; i < visits.size(); ++i) {
    EXPECT_EQ(visits[i].load(), 1u) << "index=" << i;
  }
}

TEST(EigenRapidResident, PartialAvailabilityMatchesSerialOracle) {
  constexpr uint64_t seed = 0x7e572021;
  for (unsigned workers : {1u, 3u, 8u, 65u}) {
    for (unsigned busy : {0u, workers / 2, workers}) {
      RapidHarness harness(workers, true, WorkerIdleMode::ResidentBusy);
      eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
      std::promise<void>    release, entered;
      auto                  unblocked = release.get_future().share();
      std::atomic<unsigned> arrivals{0};
      for (unsigned i = 0; i < busy; ++i) {
        harness.pool.Schedule(MakeTask([&, unblocked] {
          if (arrivals.fetch_add(1) + 1 == busy) {
            entered.set_value();
          }
          unblocked.wait();
        }));
      }
      if (busy && entered.get_future().wait_for(2s) != std::future_status::ready) {
        release.set_value();
        FAIL() << "workers=" << workers << ", busy=" << busy;
      }
      uint64_t random = seed;
      for (size_t case_index = 0; case_index < 98; ++case_index) {
        random                                   = random * 6364136223846793005ULL + 1;
        const size_t                       size  = case_index < 64   ? case_index
                                                   : case_index < 96 ? (random >> 32) % 1024
                                                                     : 65537 + (random >> 32) % 65536;
        const size_t                       first = random % 97;
        std::vector<std::atomic<unsigned>> visits(size);
        std::atomic<bool>                  outside{false};
        auto                               body = [&](size_t i) {
          if (i < first || i - first >= size) {
            outside.store(true);
          } else {
            visits[i - first].fetch_add(1);
          }
        };
        // When every worker is blocked, resident execution must use the
        // caller. The other APIs require at least one scheduler worker.
        if (busy == workers || case_index % 4 == 0) {
          oox::detail::eigen_pool::rapid::ParallelForResidentRanges(
              harness.group, first, first + size, [&](size_t begin, size_t end) {
                for (size_t i = begin; i < end; ++i) {
                  body(i);
                }
              });
        } else if (case_index % 4 == 1) {
          ParallelForResident(harness.group, first, first + size, body);
        } else if (case_index % 4 == 2) {
          oox::detail::eigen_pool::ParallelFor(harness.pool, first, first + size, body);
        } else {
          oox::detail::eigen_pool::ParallelFor(
              harness.pool, first, first + size, body,
              oox::detail::eigen_pool::StaticPartitioner{});
        }
        EXPECT_FALSE(outside.load()) << "seed=" << seed << ", case=" << case_index;
        for (size_t i = 0; i < size; ++i) {
          if (visits[i].load() != 1) {
            release.set_value();
            FAIL() << "seed=" << seed << ", case=" << case_index << ", workers=" << workers
                   << ", busy=" << busy << ", index=" << i;
          }
        }
      }
      release.set_value();
    }
  }
}

TEST(EigenRapidResident, ConcurrentRangeRootsComposeWithDemandPartitioning) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  std::vector<std::atomic<unsigned>> visits(4 * 257);
  std::vector<std::future<void>>     roots;
  for (size_t root = 0; root < 4; ++root) {
    roots.push_back(std::async(std::launch::async, [&, root] {
      for (unsigned round = 0; round < 16; ++round) {
        oox::detail::eigen_pool::rapid::ParallelForResidentRanges(
            harness.group, 0, 257, [&](size_t first, size_t last) {
              oox::detail::eigen_pool::ParallelFor(harness.pool, first, last, [&](size_t i) {
                visits[root * 257 + i].fetch_add(1);
              });
            });
      }
    }));
  }
  for (auto &root : roots) {
    eigen_test_support::GetReady(root, "concurrent resident range root");
  }
  for (size_t i = 0; i < visits.size(); ++i) {
    EXPECT_EQ(visits[i].load(), 16u) << "index=" << i;
  }
}

TEST(EigenRapidResident, RangeExceptionsReleaseHelpersBeforeReuse) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  EXPECT_THROW(
      ParallelForResidentRanges(
          harness.group, 0, 257,
          [](size_t first, size_t last) {
            if (first <= 129 && 129 < last) {
              throw std::runtime_error("range callback");
            }
          }),
      std::runtime_error);
  std::vector<std::atomic<unsigned>> visits(257);
  ParallelForResidentRanges(harness.group, 0, visits.size(), [&](size_t first, size_t last) {
    ParallelForResidentRanges(harness.group, first, last, [&](size_t begin, size_t end) {
      for (size_t i = begin; i < end; ++i) {
        visits[i].fetch_add(1);
      }
    });
  });
  for (size_t i = 0; i < visits.size(); ++i) {
    EXPECT_EQ(visits[i].load(), 1u) << "index=" << i;
  }
}

TEST(EigenRapidResident, EmptyGroupsAndInvalidDomains) {
  const auto unexpected = [](size_t, size_t) { ADD_FAILURE() << "unexpected range callback"; };
  eigen_test_support::WaitForResidentWorkers({}, std::chrono::seconds(5));
  ParallelForResidentRanges({}, 0, 8, unexpected);
  RapidHarness harness(2, true, WorkerIdleMode::ResidentBusy);
  ParallelForResidentRanges({&harness.pool, {1, 1}}, 0, 8, unexpected);
  const RapidStartGroup reversed{&harness.pool, {1, 0}};
  EXPECT_THROW(ParallelForResidentRanges(reversed, 0, 8, unexpected), std::invalid_argument);
  const RapidStartGroup invalid{&harness.pool, {1, 3}};
  EXPECT_THROW(ParallelForResidentRanges(invalid, 0, 8, unexpected), std::invalid_argument);
  RapidHarness parked(2);
  EXPECT_THROW(
      eigen_test_support::WaitForResidentWorkers(parked.group, std::chrono::seconds(5)),
      std::invalid_argument);
  EXPECT_THROW(ParallelForResidentRanges(parked.group, 0, 8, unexpected), std::invalid_argument);
}

TEST(EigenRapidResident, LaunchDoesNotRequireAllWorkersReady) {
  std::promise<void> entered, release;
  auto               ready     = entered.get_future();
  auto               unblocked = release.get_future().share();
  ThreadPool         pool(2, true, true, WorkerIdleMode::ResidentBusy);
  RapidStartGroup    group{&pool, {0, 2}};
  eigen_test_support::WaitForResidentWorkers(group, 5s);
  pool.RunOnThread(
      MakeTask([&, unblocked] {
        entered.set_value();
        unblocked.wait();
      }),
      1);
  const auto status = ready.wait_for(2s);
  if (status != std::future_status::ready) {
    release.set_value();
    FAIL() << "worker did not start the blocking task";
  }
  EXPECT_THROW(eigen_test_support::WaitForResidentWorkers(group, 0s), std::runtime_error);
  size_t visits = 0;
  ParallelForResident(group, 0, 17, [&](size_t i) { EXPECT_EQ(i, visits++); });
  release.set_value();
  EXPECT_EQ(visits, 17u);
}

TEST(EigenRapidResident, CancellationJoinsCapturedHelpers) {
  RapidHarness harness(8, true, WorkerIdleMode::ResidentBusy);
  eigen_test_support::WaitForResidentWorkers(harness.group, std::chrono::seconds(5));
  oox::detail::eigen_pool::rapid::ParallelForResidentRanges(
      harness.group, 0, 257, [&](size_t first, size_t) {
        if (first == 0) {
          harness.pool.Cancel();
        }
      });
  EXPECT_TRUE(harness.pool.IsCancelled());
  bool called = false;
  ParallelForResident(harness.group, 0, 8, [&](size_t) { called = true; });
  EXPECT_FALSE(called);
}

} // namespace

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
