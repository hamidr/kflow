#ifndef KFLOW_RUNTIME_HPP
#define KFLOW_RUNTIME_HPP

#include "kflow/cancel.hpp"
#include "kflow/error.hpp"
#include "kflow/result.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdlib>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <thread>
#include <utility>
#include <vector>

namespace kflow {

/// Lazy C++20 coroutine task with symmetric transfer and no exceptions.
/// Starts suspended and executes when co_awaited or handed to Runtime::spawn/block_on.
template <class T = void>
class Task {
 public:
  struct promise_type {
    std::optional<T> value;
    std::coroutine_handle<> continuation;

    Task get_return_object() noexcept {
      return Task(std::coroutine_handle<promise_type>::from_promise(*this));
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct FinalAwaiter {
      bool await_ready() noexcept { return false; }

      std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> self) noexcept {
        auto cont = self.promise().continuation;
        return cont ? cont : std::noop_coroutine();
      }

      void await_resume() noexcept {}
    };

    FinalAwaiter final_suspend() noexcept { return {}; }

    void return_value(T v) noexcept(std::is_nothrow_move_constructible_v<T>) {
      value.emplace(std::move(v));
    }

    void unhandled_exception() noexcept { std::abort(); }
  };

  Task() noexcept = default;
  explicit Task(std::coroutine_handle<promise_type> handle) noexcept : handle_(handle) {}

  Task(Task &&other) noexcept : handle_(std::exchange(other.handle_, {})) {}

  Task &operator=(Task &&other) noexcept {
    if (this != &other) {
      if (handle_) {
        handle_.destroy();
      }
      handle_ = std::exchange(other.handle_, {});
    }
    return *this;
  }

  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;

  ~Task() {
    if (handle_) {
      handle_.destroy();
    }
  }

  bool valid() const noexcept { return static_cast<bool>(handle_); }

  struct Awaiter {
    std::coroutine_handle<promise_type> handle;

    bool await_ready() const noexcept { return !handle || handle.done(); }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
      handle.promise().continuation = caller;
      return handle;
    }

    T await_resume() noexcept(std::is_nothrow_move_constructible_v<T>) {
      return std::move(*handle.promise().value);
    }
  };

  Awaiter operator co_await() && noexcept { return Awaiter{handle_}; }
  Awaiter operator co_await() & noexcept { return Awaiter{handle_}; }

  std::coroutine_handle<promise_type> release() noexcept { return std::exchange(handle_, {}); }

 private:
  std::coroutine_handle<promise_type> handle_;
};

/// Specialization of Task for coroutines returning void.
template <>
class Task<void> {
 public:
  struct promise_type {
    std::coroutine_handle<> continuation;

    Task get_return_object() noexcept {
      return Task(std::coroutine_handle<promise_type>::from_promise(*this));
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct FinalAwaiter {
      bool await_ready() noexcept { return false; }

      std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> self) noexcept {
        auto cont = self.promise().continuation;
        return cont ? cont : std::noop_coroutine();
      }

      void await_resume() noexcept {}
    };

    FinalAwaiter final_suspend() noexcept { return {}; }

    void return_void() noexcept {}

    void unhandled_exception() noexcept { std::abort(); }
  };

  Task() noexcept = default;
  explicit Task(std::coroutine_handle<promise_type> handle) noexcept : handle_(handle) {}

  Task(Task &&other) noexcept : handle_(std::exchange(other.handle_, {})) {}

  Task &operator=(Task &&other) noexcept {
    if (this != &other) {
      if (handle_) {
        handle_.destroy();
      }
      handle_ = std::exchange(other.handle_, {});
    }
    return *this;
  }

  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;

  ~Task() {
    if (handle_) {
      handle_.destroy();
    }
  }

  bool valid() const noexcept { return static_cast<bool>(handle_); }

  struct Awaiter {
    std::coroutine_handle<promise_type> handle;

    bool await_ready() const noexcept { return !handle || handle.done(); }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
      handle.promise().continuation = caller;
      return handle;
    }

    void await_resume() noexcept {}
  };

  Awaiter operator co_await() && noexcept { return Awaiter{handle_}; }
  Awaiter operator co_await() & noexcept { return Awaiter{handle_}; }

  std::coroutine_handle<promise_type> release() noexcept { return std::exchange(handle_, {}); }

 private:
  std::coroutine_handle<promise_type> handle_;
};

/// Self-contained thread-pool executor and timer wheel for kflow coroutines.
/// Destroying Runtime signals shutdown and joins the timer and worker threads.
class Runtime {
 public:
  using Clock = std::chrono::steady_clock;
  using TimePoint = Clock::time_point;
  using Duration = Clock::duration;

  /// Creates a runtime with worker_count threads and one dedicated timer thread.
  /// Passing 0 selects max(2, std::thread::hardware_concurrency()).
  explicit Runtime(std::size_t worker_count = 0);
  ~Runtime();

  Runtime(const Runtime &) = delete;
  Runtime &operator=(const Runtime &) = delete;

  /// Returns the Runtime executing on the current thread, or nullptr outside worker threads.
  static Runtime *current() noexcept;

  /// Enqueues a suspended coroutine handle on the worker ready queue.
  void schedule(std::coroutine_handle<> handle);

  /// Schedules callback to execute on the timer thread at or after deadline.
  void schedule_at(TimePoint deadline, std::function<void()> callback);

  /// Detaches and schedules task to run concurrently on the runtime worker pool.
  void spawn(Task<void> task);

  /// Awaiter that suspends the current coroutine and re-enqueues it on the ready queue.
  struct YieldAwaiter {
    Runtime *runtime;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> caller) const { runtime->schedule(caller); }

    void await_resume() const noexcept {}
  };

  /// Cooperatively yields execution to other ready tasks on this runtime.
  YieldAwaiter yield() noexcept { return YieldAwaiter{this}; }

  /// Sleeps until deadline or until cancel is triggered.
  /// Returns true if the deadline was reached, false if cancelled early.
  Task<bool> sleep_until(TimePoint deadline, CancelToken cancel = {});

  /// Sleeps for duration or until cancel is triggered.
  /// Returns true if the duration elapsed, false if cancelled early.
  template <class Rep, class Period>
  Task<bool> sleep_for(std::chrono::duration<Rep, Period> duration, CancelToken cancel = {}) {
    return sleep_until(Clock::now() + std::chrono::duration_cast<Duration>(duration),
                       std::move(cancel));
  }

  /// Races task against deadline, returning task's result or PipeError::timeout().
  template <class T>
  Task<Result<T, PipeError>> race_deadline(Task<Result<T, PipeError>> task, TimePoint deadline) {
    struct Shared {
      Runtime *runtime;
      std::atomic<bool> settled{false};
      std::mutex mutex;
      std::coroutine_handle<> waiter;
      std::optional<Result<T, PipeError>> outcome;
      bool ready = false;
    };

    auto shared = std::make_shared<Shared>();
    shared->runtime = this;

    spawn([](std::shared_ptr<Shared> s, Task<Result<T, PipeError>> inner) -> Task<void> {
      auto res = co_await std::move(inner);
      if (!s->settled.exchange(true, std::memory_order_acq_rel)) {
        std::coroutine_handle<> to_resume;
        {
          std::lock_guard<std::mutex> lock(s->mutex);
          s->outcome.emplace(std::move(res));
          s->ready = true;
          to_resume = std::exchange(s->waiter, {});
        }
        if (to_resume) {
          s->runtime->schedule(to_resume);
        }
      }
      co_return;
    }(shared, std::move(task)));

    schedule_at(deadline, [shared]() {
      if (!shared->settled.exchange(true, std::memory_order_acq_rel)) {
        std::coroutine_handle<> to_resume;
        {
          std::lock_guard<std::mutex> lock(shared->mutex);
          shared->outcome.emplace(Result<T, PipeError>::err(PipeError::timeout()));
          shared->ready = true;
          to_resume = std::exchange(shared->waiter, {});
        }
        if (to_resume) {
          shared->runtime->schedule(to_resume);
        }
      }
    });

    struct RaceAwaiter {
      std::shared_ptr<Shared> shared;

      bool await_ready() const {
        std::lock_guard<std::mutex> lock(shared->mutex);
        return shared->ready;
      }

      bool await_suspend(std::coroutine_handle<> caller) const {
        std::lock_guard<std::mutex> lock(shared->mutex);
        if (shared->ready) {
          return false;
        }
        shared->waiter = caller;
        return true;
      }

      Result<T, PipeError> await_resume() const {
        std::lock_guard<std::mutex> lock(shared->mutex);
        return std::move(*shared->outcome);
      }
    };

    co_return co_await RaceAwaiter{shared};
  }

  /// Blocks the calling OS thread until task completes and returns its value.
  template <class T>
  T block_on(Task<T> task) {
    struct SyncState {
      std::mutex mutex;
      std::condition_variable cv;
      bool done = false;
      std::optional<T> value;
    };

    auto state = std::make_shared<SyncState>();
    spawn([](std::shared_ptr<SyncState> s, Task<T> inner) -> Task<void> {
      T res = co_await std::move(inner);
      {
        std::lock_guard<std::mutex> lock(s->mutex);
        s->value.emplace(std::move(res));
        s->done = true;
      }
      s->cv.notify_one();
      co_return;
    }(state, std::move(task)));

    std::unique_lock<std::mutex> lock(state->mutex);
    state->cv.wait(lock, [&]() { return state->done; });
    return std::move(*state->value);
  }

  /// Blocks the calling OS thread until a void task completes.
  void block_on(Task<void> task);

 private:
  struct TimerEntry {
    TimePoint deadline;
    std::uint64_t seq;
    std::function<void()> callback;

    bool operator>(const TimerEntry &other) const noexcept {
      if (deadline != other.deadline) {
        return deadline > other.deadline;
      }
      return seq > other.seq;
    }
  };

  void worker_loop();
  void timer_loop();

  std::mutex queue_mutex_;
  std::condition_variable queue_cv_;
  std::deque<std::coroutine_handle<>> ready_queue_;
  bool stopping_ = false;

  std::mutex timer_mutex_;
  std::condition_variable timer_cv_;
  std::priority_queue<TimerEntry, std::vector<TimerEntry>, std::greater<TimerEntry>> timers_;
  std::uint64_t timer_seq_ = 0;

  std::vector<std::thread> workers_;
  std::thread timer_thread_;
};

}

#endif
