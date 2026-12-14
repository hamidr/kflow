#include "lazyflow/cancel.hpp"

#include <atomic>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace lazyflow {

struct CancelRegistration::State {
  std::atomic<bool> cancelled{false};
  std::mutex mutex;
  std::uint64_t next_id = 1;
  std::unordered_map<std::uint64_t, std::function<void()>> callbacks;
};

CancelRegistration::CancelRegistration(std::weak_ptr<State> state, std::uint64_t id) noexcept
    : state_(std::move(state)), id_(id) {}

CancelRegistration::CancelRegistration(CancelRegistration &&other) noexcept
    : state_(std::move(other.state_)), id_(other.id_) {
  other.id_ = 0;
}

CancelRegistration &CancelRegistration::operator=(CancelRegistration &&other) noexcept {
  if (this != &other) {
    reset();
    state_ = std::move(other.state_);
    id_ = other.id_;
    other.id_ = 0;
  }
  return *this;
}

CancelRegistration::~CancelRegistration() { reset(); }

void CancelRegistration::reset() noexcept {
  if (id_ == 0) {
    return;
  }
  if (auto state = state_.lock()) {
    std::lock_guard<std::mutex> lock(state->mutex);
    state->callbacks.erase(id_);
  }
  state_.reset();
  id_ = 0;
}

CancelToken::CancelToken() : state_(std::make_shared<CancelRegistration::State>()) {}

void CancelToken::cancel() const {
  std::vector<std::function<void()>> to_run;
  {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->cancelled.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    to_run.reserve(state_->callbacks.size());
    for (auto &[id, cb] : state_->callbacks) {
      to_run.push_back(std::move(cb));
    }
    state_->callbacks.clear();
  }
  for (auto &cb : to_run) {
    if (cb) {
      cb();
    }
  }
}

bool CancelToken::is_cancelled() const noexcept {
  return state_->cancelled.load(std::memory_order_acquire);
}

CancelRegistration CancelToken::on_cancel(std::function<void()> callback) const {
  if (!callback) {
    return CancelRegistration{};
  }
  {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (!state_->cancelled.load(std::memory_order_acquire)) {
      std::uint64_t id = state_->next_id++;
      state_->callbacks.emplace(id, std::move(callback));
      return CancelRegistration(state_, id);
    }
  }
  callback();
  return CancelRegistration{};
}

}
