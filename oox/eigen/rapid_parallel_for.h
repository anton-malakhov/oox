// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "rapid_partitioning.h"
#include "rapid_cohort_launch.h"

namespace oox::detail::eigen_pool::rapid {
namespace policy_detail {

template <typename F, typename State, size_t Capacity>
class Launch final : public ResidentTask {
  using Work = partitioner_detail::Work<F, State>;
  using Join = partitioner_detail::PeerJoin<Work, State::adaptive>;
public:
  Launch(RapidStartGroup group, partitioner_detail::Region &region, F &function,
         partitioner_detail::LoopRange range, State state) noexcept
      : group_(group), region_(region), function_(function), frontier_(range, std::move(state)) {}

  // Everything which can allocate (including Affinity history) precedes claim.
  // Once workers are claimed, preparation and publication must not throw.
  void Prepare(const unsigned *workers, size_t helpers) noexcept {
    frontier_.SplitTo(helpers + 1);
    frontier_.Assign(region_.pool.CurrentThreadId(), workers, helpers);
    remaining_.store(helpers, std::memory_order_relaxed);
    if constexpr (State::adaptive)
      for (size_t i = 0; i < frontier_.Size(); ++i) region_.AddTask();
  }
  void Publish(ResidentCohort &cohort) noexcept { cohort.Publish(*this); }
  void SetAdmission(const partitioner_detail::WorkLease *admission) noexcept { admission_ = admission; }
  scheduler_sync::atomic<size_t> &CompletionCounter() noexcept { return remaining_; }
  size_t SeedCount() const noexcept { return frontier_.Size(); }

  void Run(size_t slot) noexcept final {
    const size_t index = frontier_.ForSlot(slot);
    if (index == frontier_.Size()) return;
    ScopedResidentPool resident(*group_.pool);
    region_.pool.RunInlineWork([&] {
      const auto &seed = frontier_.At(index);
      partitioner_detail::TaskContext<State> context{
          typename partitioner_detail::TaskContext<State>::Ownerless{}};
      context.SetHint(seed.state);
      Join *parent = nullptr;
      if constexpr (State::adaptive) parent = Join::Root(region_);
      // The cohort joins the prefix. Each adaptive seed retains one Region
      // reference for its ordinary descendant tree, not another full budget.
      partitioner_detail::Process<F, State, false>(region_, &function_, seed.range,
          seed.state, parent, context, admission_);
    });
  }

private:
  RapidStartGroup group_;
  partitioner_detail::Region &region_;
  F &function_;
  SeedFrontier<State, Capacity> frontier_;
  const partitioner_detail::WorkLease *admission_ = nullptr;
  scheduler_sync::atomic<size_t> remaining_{0};
};

template <size_t Capacity, typename F, typename State>
void Execute(RapidStartGroup group, size_t begin, size_t end, F &function,
             State state, size_t grain, partitioner_detail::Metrics *metrics,
             size_t *activated, size_t capacity) {
  auto &pool = *group.pool;
  OOX_SCHED_EVENT("rapid_begin", ::oox::scheduler_trace::Current());
  const auto release = [](partitioner_detail::Region *region) { region->TaskComplete(); };
  std::unique_ptr<partitioner_detail::Region, decltype(release)> region(
      NewSmallObject<partitioner_detail::Region>(pool, metrics, true), release);
  Launch<F, State, Capacity> launch(group, *region, function, {begin, end, grain}, std::move(state));
  const size_t helpers = detail::RunCohort<Capacity>(group, *region, launch, capacity,
      [&](const unsigned *workers, size_t count) { launch.Prepare(workers, count); });
  // Keep the frontier's Affinity history alive through callback admission close.
  // Queued cancelled children may outlive it, but cannot access borrowed slots.
  pool.Wait([&] { return region->IsComplete(); });
  OOX_SCHED_EVENT("rapid_tree_joined", ::oox::scheduler_trace::Current());
  region->CloseAndWait();
  OOX_SCHED_EVENT("rapid_closed", ::oox::scheduler_trace::Current());
  region->Rethrow();
  if (activated) *activated = helpers;
}

// A complete terminal frontier has no descendants that can outlive its cohort.
template <typename F, typename State>
class FourTerminalLaunch final : public ResidentTask {
public:
  FourTerminalLaunch(partitioner_detail::Region &region, F &function,
                     partitioner_detail::LoopRange range, State state) noexcept
      : region_(region), function_(function), frontier_(range, std::move(state)) {}

  void RunAndJoin() {
    constexpr std::array<unsigned, 3> workers{1, 2, 3};
    auto &pool = region_.pool;
    frontier_.SplitTo(workers.size() + 1);
    frontier_.Assign(pool.CurrentThreadId(), workers.data(), workers.size());
    assert(frontier_.Size() == workers.size() + 1);
    for (size_t i = 0; i < frontier_.Size(); ++i)
      assert(!frontier_.At(i).range.IsDivisible());

    ResidentCohort cohort(pool, workers.data(), workers.size(), remaining_);
    OOX_SCHED_EVENT("rapid_prepared", ::oox::scheduler_trace::Current(), workers.size(), frontier_.Size());
    partitioner_detail::WorkLease admission(region_, partitioner_detail::WorkLease::JoinedOwners{});
    admission_ = &admission;
    cohort.Publish(*this);
    OOX_SCHED_EVENT("rapid_published", ::oox::scheduler_trace::Current(), workers.size());
    Run(0);
    OOX_SCHED_EVENT("rapid_caller_finished", ::oox::scheduler_trace::Current());
    pool.HelpResidentUntil(cohort);
    cohort.Finalize();
    OOX_SCHED_EVENT("rapid_commands_joined", ::oox::scheduler_trace::Current());
    // All borrowers of the joined admission have returned.
    admission_ = nullptr;
  }

  void Run(size_t slot) noexcept final {
    const size_t index = frontier_.ForSlot(slot);
    if (index == frontier_.Size()) return;
    ScopedResidentPool resident(region_.pool);
    region_.pool.RunInlineWork([&] {
      const auto &seed = frontier_.At(index);
      partitioner_detail::TaskContext<State> context{
          typename partitioner_detail::TaskContext<State>::Ownerless{}};
      context.SetHint(seed.state);
      partitioner_detail::Process<F, State, false>(region_, &function_, seed.range,
          seed.state, nullptr, context, admission_);
    });
  }

private:
  partitioner_detail::Region &region_;
  F &function_;
  SeedFrontier<State, 4> frontier_;
  const partitioner_detail::WorkLease *admission_ = nullptr;
  scheduler_sync::atomic<size_t> remaining_{3};
};

template <typename F, typename State>
bool TryFourTerminalSeeds(RapidStartGroup group, size_t begin, size_t end, F &function,
                          State &state, size_t grain, partitioner_detail::Metrics *metrics,
                          size_t *activated) {
  static_assert(std::is_same_v<State, partitioning::AutoPartitionState> ||
                std::is_same_v<State, partitioning::AffinityPartitionState>);
  auto &pool = *group.pool;
  const size_t thread_count = pool.NumThreads();
  if ((thread_count != 4 && thread_count != 8) || group.domain.start != 0 ||
      group.domain.limit != thread_count || !pool.ClaimResidentPrefix(4))
    return false;
  OOX_SCHED_EVENT("rapid_adaptive_terminal_four", ::oox::scheduler_trace::Current());
  OOX_SCHED_EVENT("rapid_claimed", ::oox::scheduler_trace::Current(), 3, 3);
#ifdef OOX_EIGEN_TEST_RAPID_CLAIMED
  OOX_EIGEN_TEST_RAPID_CLAIMED(3);
#endif
  // At 3g < end - begin <= 4g, both children split again into terminal ranges.
  // SeedFrontier preserves their policy state and placement.
  partitioner_detail::Region region(pool, metrics);
  FourTerminalLaunch<F, State> launch(region, function, {begin, end, grain}, std::move(state));
  launch.RunAndJoin();
  OOX_SCHED_EVENT("rapid_tree_joined", ::oox::scheduler_trace::Current());
  region.CloseAndWait();
  OOX_SCHED_EVENT("rapid_closed", ::oox::scheduler_trace::Current());
  region.Rethrow();
  if (activated) *activated = 3;
  return true;
}

} // namespace policy_detail

// Policy is explicit: Auto means the ordinary Auto range-buffer algorithm.
// The separately named ParallelForAuto in rapid_auto.h keeps its optimized
// lazy-range semantics and is intentionally not redirected through this path.
template <typename F, typename Partitioner>
  requires policy_detail::SupportedPartitioner<Partitioner>
void ParallelFor(RapidStartGroup group, size_t begin, size_t end, F &&function,
                 Partitioner &&partitioner, size_t grain = 1,
                 partitioner_detail::Metrics *metrics = nullptr,
                 size_t *activated = nullptr) {
  if (activated) *activated = 0;
  if (group.IsEmpty() || begin >= end) return;
  group.Validate();
  auto &pool = *group.pool;
  if (!pool.UsesResidentBusyWait())
    throw std::invalid_argument("Rapid partitioners require a resident-capable pool");
  if (pool.IsCancelled()) return;
  grain = std::max(grain, size_t{1});
  if (CurrentResidentPool() || pool.IsExecutingTask() || pool.NumThreads() == 1 ||
      end - begin <= grain || !pool.HasResidentAvailableWorker(group.domain)) {
    OOX_SCHED_EVENT("rapid_fallback", ::oox::scheduler_trace::Current());
    return pool.RunInlineWork([&] {
      oox::detail::eigen_pool::ParallelFor(pool, begin, end, std::forward<F>(function),
          std::forward<Partitioner>(partitioner), grain, metrics);
    });
  }
  // One state per invocation. Affinity allocation/copy-on-overlap happens
  // before any worker is claimed, so failure cannot strand a resident.
  auto state = partitioner.MakeState(pool);
  using State = decltype(state);
  if constexpr (std::is_same_v<State, partitioning::AutoPartitionState> ||
                std::is_same_v<State, partitioning::AffinityPartitionState>) {
    if ((end - begin - 1) / grain == 3 &&
        policy_detail::TryFourTerminalSeeds(group, begin, end, function, state, grain, metrics, activated))
      return;
  }
  const size_t capacity = std::min({size_t{63}, pool.NumThreads() - 1,
      pool.ResidentCapacity(group.domain), (end - begin - 1) / grain});
  detail::WithCapacity(capacity, [&]<size_t N> {
    policy_detail::Execute<N>(group, begin, end, function, std::move(state), grain, metrics, activated, capacity);
  });
}

} // namespace oox::detail::eigen_pool::rapid
