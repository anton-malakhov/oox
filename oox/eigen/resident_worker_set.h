// SPDX-License-Identifier: MPL-2.0
#pragma once

#include "resident_worker_mask.h"
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace oox::detail::eigen_pool {

struct DomainId {
  unsigned start = 0;
  unsigned limit = 0;

  DomainId LimitedTo(size_t workers) const noexcept {
    return {start, static_cast<unsigned>(std::min<size_t>(limit, workers))};
  }

  size_t Size() const noexcept { return limit >= start ? limit - start : 0; }

  bool Contains(size_t worker) const noexcept { return worker >= start && worker < limit; }
};

namespace internal {

// The pool supplies the current eligibility limit. The set owns the ready
// words from which each launch reserves its helpers.
class ResidentWorkerSet {
public:
  ResidentWorkerSet(unsigned pool_size, unsigned first_background)
      : pool_size_(pool_size), first_background_(first_background),
        words_(pool_size ? std::make_unique<ResidentMaskWord[]>(WordCount()) : nullptr) {}

  size_t WordCount() const noexcept {
    constexpr auto width = ResidentMaskWord::width;
    return (size_t{pool_size_} + width - 1) / width;
  }

  unsigned FirstBackgroundWorker() const noexcept { return first_background_; }

  ResidentMaskWord &Word(size_t index) noexcept { return words_[index]; }

  const ResidentMaskWord &Word(size_t index) const noexcept { return words_[index]; }

  size_t Capacity(DomainId domain) const noexcept {
    const auto first = std::max(domain.start, first_background_);
    const auto last  = std::min(domain.limit, pool_size_);
    return last > first ? last - first : 0;
  }

  size_t Count(DomainId domain) const noexcept {
    size_t available = 0;
    for (size_t word = 0; word < WordCount(); ++word) {
      available += std::popcount(words_[word].Available(Allowed(word, domain)));
    }
    return available;
  }

  bool Any(DomainId domain) const noexcept {
    for (size_t word = 0; word < WordCount(); ++word) {
      if (words_[word].Available(Allowed(word, domain))) {
        return true;
      }
    }
    return false;
  }

  size_t Claim(DomainId domain, unsigned *workers, size_t capacity) noexcept {
    if (!capacity || !Capacity(domain)) {
      return 0;
    }

    const auto first_bit = ClaimStartBit(capacity);
    size_t     claimed   = 0;
    for (size_t word = 0; word < WordCount() && claimed < capacity; ++word) {
      auto selected = words_[word].ClaimResidentWord(
          Allowed(word, domain), first_bit, capacity - claimed, pool_size_);
      while (selected) {
        const auto worker  = word * ResidentMaskWord::width + std::countr_zero(selected);
        workers[claimed++] = static_cast<unsigned>(worker);
        selected &= selected - 1;
      }
    }
    return claimed;
  }

private:
  const unsigned pool_size_;

  // Background worker IDs start at 1 when the pool creator owns slot 0, otherwise at 0.
  // In a single-slot pool, the background worker always gets ID 0.
  const unsigned                      first_background_;
  std::unique_ptr<ResidentMaskWord[]> words_;

  uint64_t Allowed(size_t word, DomainId domain) const noexcept {
    return ResidentMaskWord::DomainMask(word, domain.start, std::min(domain.limit, pool_size_));
  }

  unsigned ClaimStartBit(size_t capacity) const noexcept {
    // NB: use the existing clock to rotate multi-helper claims without a second atomic.
    if (capacity <= 1 || !ResidentMaskWord::SupportsPackedCompletion(pool_size_)) {
      return 0;
    }

    const auto epoch = words_[0].PackedEpoch(pool_size_, std::memory_order_relaxed);
    if (!epoch) {
      return 0;
    }

    const auto background = pool_size_ - first_background_;
    return first_background_ + static_cast<unsigned>(*epoch % background);
  }
};

} // namespace internal
} // namespace oox::detail::eigen_pool
