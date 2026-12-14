#ifndef LAZYFLOW_CANCEL_HPP
#define LAZYFLOW_CANCEL_HPP

#include <cstdint>
#include <functional>
#include <memory>

namespace lazyflow {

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

  void reset() noexcept;

 private:
  friend class CancelToken;
  struct State;

  CancelRegistration(std::weak_ptr<State> state, std::uint64_t id) noexcept;

  std::weak_ptr<State> state_;
  std::uint64_t id_ = 0;
};

/// Thread-safe cooperative cancellation signal shared across pipeline stages.
class CancelToken {
 public:
  CancelToken();

  void cancel() const;
  bool is_cancelled() const noexcept;

  CancelRegistration on_cancel(std::function<void()> callback) const;

 private:
  std::shared_ptr<CancelRegistration::State> state_;
};

}

#endif
