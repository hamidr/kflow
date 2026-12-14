#include "lazyflow/runtime.hpp"

#include <algorithm>

namespace lazyflow {

namespace {

thread_local Runtime *tl_current_runtime = nullptr;

struct DetachedTask {
  struct promise_type {
    DetachedTask get_return_object() noexcept {
      return DetachedTask{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_never final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() noexcept { std::abort(); }
  };

  std::coroutine_handle<promise_type> handle;
};

DetachedTask make_detached(Task<void> task) {
  co_await std::move(task);
  co_return;
}

}

Runtime::Runtime(std::size_t worker_count) {
  if (worker_count == 0) {
    unsigned hw = std::thread::hardware_concurrency();
    worker_count = hw >= 2 ? static_cast<std::size_t>(hw) : 2;
  }
  workers_.reserve(worker_count);
  for (std::size_t i = 0; i < worker_count; ++i) {
    workers_.emplace_back([this]() { worker_loop(); });
  }
  timer_thread_ = std::thread([this]() { timer_loop(); });
}

Runtime::~Runtime() {
  {
    std::lock_guard<std::mutex> qlock(queue_mutex_);
    std::lock_guard<std::mutex> tlock(timer_mutex_);
    stopping_ = true;
  }
  queue_cv_.notify_all();
  timer_cv_.notify_all();

  if (timer_thread_.joinable()) {
    timer_thread_.join();
  }
  for (auto &worker : workers_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

Runtime *Runtime::current() noexcept { return tl_current_runtime; }

void Runtime::schedule(std::coroutine_handle<> handle) {
  if (!handle) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (stopping_) {
      return;
    }
    ready_queue_.push_back(handle);
  }
  queue_cv_.notify_one();
}

void Runtime::schedule_at(TimePoint deadline, std::function<void()> callback) {
  if (!callback) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(timer_mutex_);
    if (stopping_) {
      return;
    }
    timers_.push(TimerEntry{deadline, timer_seq_++, std::move(callback)});
  }
  timer_cv_.notify_one();
}

void Runtime::spawn(Task<void> task) {
  auto detached = make_detached(std::move(task));
  schedule(detached.handle);
}

Task<bool> Runtime::sleep_until(TimePoint deadline, CancelToken cancel) {
  struct SleepState {
    Runtime *runtime;
    std::atomic<bool> settled{false};
    std::mutex resume_mutex;
    bool armed = false;
    bool pending_resume = false;
    bool completed = false;
    std::coroutine_handle<> handle;
    CancelRegistration cancel_reg;

    void finish(bool done) {
      if (settled.exchange(true, std::memory_order_acq_rel)) {
        return;
      }
      completed = done;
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

  struct SleepAwaiter {
    Runtime *runtime;
    TimePoint deadline;
    CancelToken cancel;
    std::shared_ptr<SleepState> state;

    bool await_ready() const noexcept {
      if (cancel.is_cancelled()) {
        return true;
      }
      return Clock::now() >= deadline;
    }

    bool await_suspend(std::coroutine_handle<> caller) {
      auto s = std::make_shared<SleepState>();
      s->runtime = runtime;
      s->handle = caller;
      state = s;

      if (cancel.is_cancelled()) {
        s->settled.store(true, std::memory_order_release);
        s->completed = false;
        return false;
      }

      s->cancel_reg = cancel.on_cancel([s]() { s->finish(false); });
      if (!s->settled.load(std::memory_order_acquire)) {
        runtime->schedule_at(deadline, [s]() { s->finish(true); });
      }
      return s->arm();
    }

    bool await_resume() const noexcept {
      if (!state) {
        return !cancel.is_cancelled();
      }
      state->cancel_reg.reset();
      return state->completed;
    }
  };

  co_return co_await SleepAwaiter{this, deadline, std::move(cancel), {}};
}

void Runtime::block_on(Task<void> task) {
  struct SyncState {
    std::mutex mutex;
    std::condition_variable cv;
    bool done = false;
  };

  auto state = std::make_shared<SyncState>();
  spawn([](std::shared_ptr<SyncState> s, Task<void> inner) -> Task<void> {
    co_await std::move(inner);
    {
      std::lock_guard<std::mutex> lock(s->mutex);
      s->done = true;
    }
    s->cv.notify_one();
    co_return;
  }(state, std::move(task)));

  std::unique_lock<std::mutex> lock(state->mutex);
  state->cv.wait(lock, [&]() { return state->done; });
}

void Runtime::worker_loop() {
  tl_current_runtime = this;
  for (;;) {
    std::coroutine_handle<> next;
    {
      std::unique_lock<std::mutex> lock(queue_mutex_);
      queue_cv_.wait(lock, [this]() { return stopping_ || !ready_queue_.empty(); });
      if (stopping_ && ready_queue_.empty()) {
        break;
      }
      next = ready_queue_.front();
      ready_queue_.pop_front();
    }
    if (next) {
      next.resume();
    }
  }
  tl_current_runtime = nullptr;
}

void Runtime::timer_loop() {
  tl_current_runtime = this;
  for (;;) {
    std::vector<std::function<void()>> due;
    {
      std::unique_lock<std::mutex> lock(timer_mutex_);
      if (timers_.empty()) {
        timer_cv_.wait(lock, [this]() { return stopping_ || !timers_.empty(); });
      } else {
        auto next_deadline = timers_.top().deadline;
        timer_cv_.wait_until(lock, next_deadline, [this, next_deadline]() {
          return stopping_ || timers_.empty() || timers_.top().deadline < next_deadline;
        });
      }
      if (stopping_) {
        break;
      }
      auto now = Clock::now();
      while (!timers_.empty() && timers_.top().deadline <= now) {
        due.push_back(std::move(const_cast<TimerEntry &>(timers_.top()).callback));
        timers_.pop();
      }
    }
    for (auto &cb : due) {
      if (cb) {
        cb();
      }
    }
  }
  tl_current_runtime = nullptr;
}

}
