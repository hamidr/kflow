#ifndef KFLOW_CANCEL_HPP
#define KFLOW_CANCEL_HPP

#include <cstdint>
#include <functional>
#include <memory>

namespace kflow {

class CancelToken;

/// RAII handle that unregisters a cancellation callback when destroyed.
class CancelRegistration {
 public:
  CancelRegistration() noexcept = default;
  CancelRegistration(CancelRegistration &&other) noexcept;
  CancelRegistration &operator=(CancelRegistration &&other) noexcept;
  ~CancelRegistration();

  CancelRegistration(const CancelRegistration &) = delete;
  CancelRegistration &operator=(const CancelRegistration &) = delete;

  /// Unregisters the associated callback early if it has not yet fired.
  void reset() noexcept;

 private:
  friend class CancelToken;
  struct State;

  CancelRegistration(std::weak_ptr<State> state, std::uint64_t id) noexcept;

  std::weak_ptr<State> state_;
  std::uint64_t id_ = 0;
};

/// Thread-safe cooperative cancellation signal shared across pipeline stages.
/// Copying a CancelToken shares the underlying cancellation state.
class CancelToken {
 public:
  /// Creates a new uncancelled token.
  CancelToken();

  /// Transitions the token to cancelled and invokes all registered callbacks once.
  /// Subsequent calls are no-ops.
  void cancel() const;

  /// Returns true if cancel() has been called on this token or any of its copies.
  bool is_cancelled() const noexcept;

  /// Registers a callback to run when cancel() is called.
  /// If the token is already cancelled, invokes callback synchronously and returns
  /// an empty CancelRegistration.
  CancelRegistration on_cancel(std::function<void()> callback) const;

 private:
  std::shared_ptr<CancelRegistration::State> state_;
};

}

#endif
