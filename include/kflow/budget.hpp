#ifndef KFLOW_BUDGET_HPP
#define KFLOW_BUDGET_HPP

#include "kflow/error.hpp"
#include "kflow/result.hpp"

#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

namespace kflow {

/// Error returned when a MemoryBudget rejects a charge.
struct MemoryExceeded {};

/// Shared memory accounting interface implemented by embedders.
/// Implementations must be thread-safe when shared across concurrent stages.
class MemoryBudget {
 public:
  virtual ~MemoryBudget() = default;

  /// Attempts to reserve bytes from the budget, returning MemoryExceeded on rejection.
  virtual Result<void, MemoryExceeded> charge(std::size_t bytes) = 0;

  /// Returns previously charged bytes to the budget.
  virtual void release(std::size_t bytes) noexcept = 0;
};

/// Resolved per-element byte sizer stored on materialized operators.
/// Falls back to sizeof(T) when no custom sizer is registered.
template <class T>
class Sizer {
 public:
  using Fn = std::function<std::size_t(const T &)>;

  Sizer() = default;
  explicit Sizer(std::shared_ptr<Fn> custom) : custom_(std::move(custom)) {}

  /// Returns the estimated byte size of a single element.
  std::size_t size_of(const T &value) const {
    if (custom_) {
      return (*custom_)(value);
    }
    return sizeof(T);
  }

  /// Returns the saturating sum of element byte sizes in items.
  std::size_t size_of_slice(const std::vector<T> &items) const {
    if (!custom_) {
      if (items.size() > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
        return std::numeric_limits<std::size_t>::max();
      }
      return items.size() * sizeof(T);
    }
    std::size_t total = 0;
    for (const auto &item : items) {
      std::size_t one = (*custom_)(item);
      if (one > std::numeric_limits<std::size_t>::max() - total) {
        return std::numeric_limits<std::size_t>::max();
      }
      total += one;
    }
    return total;
  }

 private:
  std::shared_ptr<Fn> custom_;
};

/// Budget handle paired with type-indexed element sizers.
/// Attach to a pipeline with Pipe::with_memory_budget().
class MemoryContext {
 public:
  explicit MemoryContext(std::shared_ptr<MemoryBudget> budget) : budget_(std::move(budget)) {}

  /// Registers a custom byte-sizing function for elements of type T.
  template <class T, class F>
  MemoryContext &with_sizer(F fn) {
    using Fn = typename Sizer<T>::Fn;
    auto holder = std::make_shared<Fn>(std::move(fn));
    sizers_[detail::type_tag<T>()] = std::move(holder);
    return *this;
  }

  /// Registers a sizer for std::vector<T> using the currently registered sizer for T.
  template <class T>
  MemoryContext &with_vec_sizer() {
    auto elem_sizer = sizer_for<T>();
    return with_sizer<std::vector<T>>([elem_sizer](const std::vector<T> &vec) {
      std::size_t elems = elem_sizer.size_of_slice(vec);
      if (elems > std::numeric_limits<std::size_t>::max() - sizeof(std::vector<T>)) {
        return std::numeric_limits<std::size_t>::max();
      }
      return sizeof(std::vector<T>) + elems;
    });
  }

  /// Registers a sizer for std::pair<A, B> using the currently registered sizers for A and B.
  template <class A, class B>
  MemoryContext &with_pair_sizer() {
    auto a_sizer = sizer_for<A>();
    auto b_sizer = sizer_for<B>();
    return with_sizer<std::pair<A, B>>([a_sizer, b_sizer](const std::pair<A, B> &pair) {
      std::size_t first = a_sizer.size_of(pair.first);
      std::size_t second = b_sizer.size_of(pair.second);
      if (second > std::numeric_limits<std::size_t>::max() - first) {
        return std::numeric_limits<std::size_t>::max();
      }
      return first + second;
    });
  }

  /// Resolves the Sizer<T> for type T, defaulting to sizeof(T) if unregistered.
  template <class T>
  Sizer<T> sizer_for() const {
    auto it = sizers_.find(detail::type_tag<T>());
    if (it == sizers_.end()) {
      return Sizer<T>{};
    }
    using Fn = typename Sizer<T>::Fn;
    return Sizer<T>(std::static_pointer_cast<Fn>(it->second));
  }

  /// Charges bytes to the underlying MemoryBudget; succeeds immediately for 0 or null budget.
  Result<void, MemoryExceeded> charge(std::size_t bytes) const {
    if (bytes == 0 || !budget_) {
      return Result<void, MemoryExceeded>::ok();
    }
    return budget_->charge(bytes);
  }

  /// Releases bytes back to the underlying MemoryBudget.
  void release(std::size_t bytes) const noexcept {
    if (bytes == 0 || !budget_) {
      return;
    }
    budget_->release(bytes);
  }

 private:
  std::shared_ptr<MemoryBudget> budget_;
  std::unordered_map<const void *, std::shared_ptr<void>> sizers_;
};

/// RAII guard tracking charged bytes and releasing them on destruction.
class ChargeGuard {
 public:
  explicit ChargeGuard(std::shared_ptr<MemoryContext> ctx = {}) noexcept : ctx_(std::move(ctx)) {}

  ChargeGuard(ChargeGuard &&other) noexcept : ctx_(std::move(other.ctx_)), charged_(other.charged_) {
    other.charged_ = 0;
  }

  ChargeGuard &operator=(ChargeGuard &&other) noexcept {
    if (this != &other) {
      release_all();
      ctx_ = std::move(other.ctx_);
      charged_ = other.charged_;
      other.charged_ = 0;
    }
    return *this;
  }

  ChargeGuard(const ChargeGuard &) = delete;
  ChargeGuard &operator=(const ChargeGuard &) = delete;

  ~ChargeGuard() { release_all(); }

  /// Charges additional bytes and adds them to the guard's tracked total.
  /// Returns PipeError::memory_exceeded() on budget rejection or overflow.
  Result<void, PipeError> charge(std::size_t bytes) {
    if (bytes == 0 || !ctx_) {
      return Result<void, PipeError>::ok();
    }
    if (bytes > std::numeric_limits<std::size_t>::max() - charged_) {
      return Result<void, PipeError>::err(PipeError::memory_exceeded());
    }
    auto res = ctx_->charge(bytes);
    if (!res) {
      return Result<void, PipeError>::err(PipeError::memory_exceeded());
    }
    charged_ += bytes;
    return Result<void, PipeError>::ok();
  }

  /// Adjusts the guard's tracked charge up or down to match target bytes.
  Result<void, PipeError> set_bytes(std::size_t target) {
    if (!ctx_) {
      return Result<void, PipeError>::ok();
    }
    if (target > charged_) {
      return charge(target - charged_);
    }
    if (target < charged_) {
      ctx_->release(charged_ - target);
      charged_ = target;
    }
    return Result<void, PipeError>::ok();
  }

  /// Releases all bytes currently tracked by this guard.
  void release_all() noexcept {
    if (charged_ > 0 && ctx_) {
      ctx_->release(charged_);
    }
    charged_ = 0;
  }

  /// Returns the number of bytes currently held by this guard.
  std::size_t charged() const noexcept { return charged_; }

 private:
  std::shared_ptr<MemoryContext> ctx_;
  std::size_t charged_ = 0;
};

}

#endif
