#ifndef KFLOW_CHANNEL_HPP
#define KFLOW_CHANNEL_HPP

#include "kflow/cancel.hpp"
#include "kflow/error.hpp"
#include "kflow/result.hpp"
#include "kflow/runtime.hpp"

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace kflow {

/// Bounded, back-pressured async channel implementing the verified handoff protocol.
/// See models/channel_runtime.qnt for the formally verified state machine.
template <class T>
class Channel : public std::enable_shared_from_this<Channel<T>> {
 public:
  /// Creates a bounded channel; a capacity of 0 is clamped to 1.
  static std::shared_ptr<Channel<T>> create(std::size_t capacity) {
    return std::shared_ptr<Channel<T>>(new Channel<T>(capacity == 0 ? 1 : capacity));
  }

  /// Sends value into the channel, suspending when full until space opens,
  /// the channel closes (PipeError::closed()), or cancel fires (PipeError::cancelled()).
  Task<Result<void, PipeError>> send(T value, CancelToken cancel = {}) {
    struct SendAwaiter {
      std::shared_ptr<Channel<T>> chan;
      std::optional<T> value;
      CancelToken cancel;
      std::shared_ptr<SendWaiter> waiter;
      std::optional<Result<void, PipeError>> immediate;

      bool await_ready() noexcept { return false; }

      bool await_suspend(std::coroutine_handle<> caller) {
        std::shared_ptr<RecvWaiter> matched_recv;
        std::shared_ptr<SendWaiter> local_waiter;
        {
          std::lock_guard<std::mutex> lock(chan->mutex_);
          if (chan->closed_) {
            immediate.emplace(Result<void, PipeError>::err(PipeError::closed()));
            return false;
          }
          if (cancel.is_cancelled()) {
            immediate.emplace(Result<void, PipeError>::err(PipeError::cancelled()));
            return false;
          }
          while (!chan->recv_waiters_.empty()) {
            auto candidate = std::move(chan->recv_waiters_.front());
            chan->recv_waiters_.pop_front();
            if (!candidate->settled.exchange(true, std::memory_order_acq_rel)) {
              candidate->outcome.emplace(
                  Result<std::optional<T>, PipeError>::ok(std::move(*value)));
              matched_recv = std::move(candidate);
              break;
            }
          }
          if (matched_recv) {
            immediate.emplace(Result<void, PipeError>::ok());
          } else if (chan->buffer_.size() < chan->capacity_) {
            chan->buffer_.push_back(std::move(*value));
            immediate.emplace(Result<void, PipeError>::ok());
          } else {
            local_waiter = std::make_shared<SendWaiter>();
            local_waiter->value.emplace(std::move(*value));
            local_waiter->handle = caller;
            local_waiter->runtime = Runtime::current();
            waiter = local_waiter;
            chan->send_waiters_.push_back(local_waiter);
          }
        }

        if (matched_recv) {
          matched_recv->trigger_resume();
          return false;
        }
        if (immediate.has_value()) {
          return false;
        }

        local_waiter->cancel_reg = cancel.on_cancel([local_waiter]() {
          if (!local_waiter->settled.exchange(true, std::memory_order_acq_rel)) {
            local_waiter->outcome.emplace(Result<void, PipeError>::err(PipeError::cancelled()));
            local_waiter->trigger_resume();
          }
        });
        return local_waiter->arm();
      }

      Result<void, PipeError> await_resume() {
        if (immediate.has_value()) {
          return std::move(*immediate);
        }
        waiter->cancel_reg.reset();
        return std::move(*waiter->outcome);
      }
    };

    co_return co_await SendAwaiter{
        this->shared_from_this(), std::optional<T>(std::move(value)), std::move(cancel), {}, {}};
  }

  /// Receives the next value, suspending when empty until an item arrives,
  /// the channel is closed and drained (std::nullopt), or cancel fires (PipeError::cancelled()).
  Task<Result<std::optional<T>, PipeError>> recv(CancelToken cancel = {}) {
    struct RecvAwaiter {
      std::shared_ptr<Channel<T>> chan;
      CancelToken cancel;
      std::shared_ptr<RecvWaiter> waiter;
      std::optional<Result<std::optional<T>, PipeError>> immediate;

      bool await_ready() noexcept { return false; }

      bool await_suspend(std::coroutine_handle<> caller) {
        std::shared_ptr<SendWaiter> woken_sender;
        std::shared_ptr<RecvWaiter> local_waiter;
        {
          std::lock_guard<std::mutex> lock(chan->mutex_);
          if (!chan->buffer_.empty()) {
            T item = std::move(chan->buffer_.front());
            chan->buffer_.pop_front();

            while (!chan->send_waiters_.empty()) {
              auto candidate = std::move(chan->send_waiters_.front());
              chan->send_waiters_.pop_front();
              if (!candidate->settled.exchange(true, std::memory_order_acq_rel)) {
                chan->buffer_.push_back(std::move(*candidate->value));
                candidate->outcome.emplace(Result<void, PipeError>::ok());
                woken_sender = std::move(candidate);
                break;
              }
            }
            immediate.emplace(Result<std::optional<T>, PipeError>::ok(std::move(item)));
          } else if (chan->closed_) {
            immediate.emplace(Result<std::optional<T>, PipeError>::ok(std::nullopt));
          } else if (cancel.is_cancelled()) {
            immediate.emplace(Result<std::optional<T>, PipeError>::err(PipeError::cancelled()));
          } else {
            local_waiter = std::make_shared<RecvWaiter>();
            local_waiter->handle = caller;
            local_waiter->runtime = Runtime::current();
            waiter = local_waiter;
            chan->recv_waiters_.push_back(local_waiter);
          }
        }

        if (woken_sender) {
          woken_sender->trigger_resume();
        }
        if (immediate.has_value()) {
          return false;
        }

        local_waiter->cancel_reg = cancel.on_cancel([local_waiter]() {
          if (!local_waiter->settled.exchange(true, std::memory_order_acq_rel)) {
            local_waiter->outcome.emplace(
                Result<std::optional<T>, PipeError>::err(PipeError::cancelled()));
            local_waiter->trigger_resume();
          }
        });
        return local_waiter->arm();
      }

      Result<std::optional<T>, PipeError> await_resume() {
        if (immediate.has_value()) {
          return std::move(*immediate);
        }
        waiter->cancel_reg.reset();
        return std::move(*waiter->outcome);
      }
    };

    co_return co_await RecvAwaiter{this->shared_from_this(), std::move(cancel), {}, {}};
  }

  /// Closes the channel idempotently.
  /// Wakes suspended senders with PipeError::closed() and suspended receivers with std::nullopt.
  /// Buffered items remain receivable until drained.
  void close() {
    std::vector<std::shared_ptr<SendWaiter>> senders;
    std::vector<std::shared_ptr<RecvWaiter>> receivers;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (closed_) {
        return;
      }
      closed_ = true;
      while (!send_waiters_.empty()) {
        senders.push_back(std::move(send_waiters_.front()));
        send_waiters_.pop_front();
      }
      while (!recv_waiters_.empty()) {
        receivers.push_back(std::move(recv_waiters_.front()));
        recv_waiters_.pop_front();
      }
    }
    for (auto &w : senders) {
      if (!w->settled.exchange(true, std::memory_order_acq_rel)) {
        w->outcome.emplace(Result<void, PipeError>::err(PipeError::closed()));
        w->trigger_resume();
      }
    }
    for (auto &w : receivers) {
      if (!w->settled.exchange(true, std::memory_order_acq_rel)) {
        w->outcome.emplace(Result<std::optional<T>, PipeError>::ok(std::nullopt));
        w->trigger_resume();
      }
    }
  }

  /// Returns true if close() has been called on this channel.
  bool is_closed() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return closed_;
  }

 private:
  struct WaiterBase {
    std::atomic<bool> settled{false};
    std::mutex resume_mutex;
    bool armed = false;
    bool pending_resume = false;
    std::coroutine_handle<> handle;
    Runtime *runtime = nullptr;
    CancelRegistration cancel_reg;

    void trigger_resume() {
      bool should_schedule = false;
      {
        std::lock_guard<std::mutex> lock(resume_mutex);
        if (armed) {
          should_schedule = true;
        } else {
          pending_resume = true;
        }
      }
      if (should_schedule) {
        runtime->schedule(handle);
      }
    }

    bool arm() {
      std::lock_guard<std::mutex> lock(resume_mutex);
      if (pending_resume) {
        return false;
      }
      armed = true;
      return true;
    }
  };

  struct SendWaiter : WaiterBase {
    std::optional<T> value;
    std::optional<Result<void, PipeError>> outcome;
  };

  struct RecvWaiter : WaiterBase {
    std::optional<Result<std::optional<T>, PipeError>> outcome;
  };

  explicit Channel(std::size_t capacity) : capacity_(capacity) {}

  std::size_t capacity_;
  mutable std::mutex mutex_;
  std::deque<T> buffer_;
  std::deque<std::shared_ptr<SendWaiter>> send_waiters_;
  std::deque<std::shared_ptr<RecvWaiter>> recv_waiters_;
  bool closed_ = false;
};

}

#endif
