// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "parallel_for.h"
#include "rapid_start.h"
#include <span>

namespace oox::detail::eigen_pool::rapid::detail {

// NB: the stack lease must cover every captured command, including cancellation.
template <class Launch>
void RunClaimedCohort(
    partitioner_detail::Region &region,
    Launch                     &launch,
    std::span<const unsigned>   workers) {
  ResidentCohort cohort(region.pool, workers.data(), workers.size(), launch.CompletionCounter());
  OOX_SCHED_EVENT(
      "rapid_prepared", ::oox::scheduler_trace::Current(), workers.size(), launch.SeedCount());
  partitioner_detail::WorkLease admission(region, partitioner_detail::WorkLease::JoinedOwners{});
  launch.SetAdmission(&admission);

  launch.Publish(cohort);
  OOX_SCHED_EVENT("rapid_published", ::oox::scheduler_trace::Current(), workers.size());
  launch.Run(0);
  OOX_SCHED_EVENT("rapid_caller_finished", ::oox::scheduler_trace::Current());

  region.pool.HelpResidentUntil(cohort);
  cohort.Finalize();
  OOX_SCHED_EVENT("rapid_commands_joined", ::oox::scheduler_trace::Current());
  // No captured command can read the borrowed stack lease after this join.
  launch.SetAdmission(nullptr);
}

// All potentially throwing preparation precedes the claim.
template <size_t Participants, class Launch, class Prepare>
size_t RunCohort(
    RapidStartGroup             group,
    partitioner_detail::Region &region,
    Launch                     &launch,
    size_t                      capacity,
    Prepare                     prepare) {
  std::array<unsigned, Participants - 1> workers;
  const auto helpers = group.pool->ClaimResidentWorkers(group.domain, workers.data(), capacity);
  OOX_SCHED_EVENT("rapid_claimed", ::oox::scheduler_trace::Current(), helpers, capacity);
#ifdef OOX_EIGEN_TEST_RAPID_CLAIMED
  OOX_EIGEN_TEST_RAPID_CLAIMED(helpers);
#endif
  prepare(workers.data(), helpers);
  RunClaimedCohort(region, launch, {workers.data(), helpers});
  return helpers;
}

template <class Run>
void WithCapacity(size_t helpers, Run run) {
  if (helpers < 2) {
    run.template operator()<2>();
  } else if (helpers < 4) {
    run.template operator()<4>();
  } else if (helpers < 8) {
    run.template operator()<8>();
  } else if (helpers < 16) {
    run.template operator()<16>();
  } else {
    run.template operator()<64>();
  }
}

} // namespace oox::detail::eigen_pool::rapid::detail
