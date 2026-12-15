# Async runtime, channels, and time

`kflow` ships its own C++20 coroutine runtime (`include/kflow/runtime.hpp`) and
bounded async channel (`include/kflow/channel.hpp`) with zero external
dependencies.

## `Task<T>`

`Task<T>` (and `Task<void>`) is a lazy, move-only C++20 coroutine handle:

- **Lazy start**: `initial_suspend()` returns `std::suspend_always`, so calling
  a coroutine function allocates the frame and suspends before its body runs.
- **Symmetric transfer**: `co_await` sets the callee's continuation and
  transfers directly to the callee handle; `final_suspend()` transfers back to
  the caller without growing the OS call stack.
- **Exception-free**: `unhandled_exception()` calls `std::abort()`. Return
  `Result<T, PipeError>` for all recoverable errors.

## `Runtime`

`Runtime` combines a thread-pool executor with a dedicated timer thread backed
by `std::chrono::steady_clock`:

- `Runtime(std::size_t worker_count = 0)`: spawns `worker_count` worker threads
  plus one timer thread. Passing `0` uses
  `std::max<std::size_t>(2, std::thread::hardware_concurrency())`.
- `Runtime::current()`: thread-local pointer to the active `Runtime` inside
  worker and timer threads (`nullptr` on external OS threads). Async operators
  and `Channel` use `Runtime::current()` to resume suspended coroutines, so
  always drive `Pipe` terminals through `Runtime::block_on` or `Runtime::spawn`.
- `block_on(Task<T>)`: spawns the task on the pool and blocks the calling OS
  thread until completion. Do not call `block_on` from a runtime worker thread
  when all workers could deadlock waiting on each other; use `co_await` inside
  coroutines instead.
- `spawn(Task<void>)`: detaches a coroutine onto the worker ready queue.
- `yield()`: suspends the current coroutine and pushes it to the back of the
  ready queue.
- `sleep_for(duration, cancel = {})` / `sleep_until(deadline, cancel = {})`:
  returns `Task<bool>` (`true` if the deadline elapsed, `false` if cancelled
  early by `cancel`).
- `race_deadline(Task<Result<T, PipeError>>, deadline)`: races a task against a
  steady-clock deadline, returning the task's result or `PipeError::timeout()`.
- **Shutdown**: `~Runtime()` sets the stop flag, wakes all threads, and joins
  the timer thread and worker threads. Ensure spawned tasks complete or stop
  before destroying `Runtime`.

### Example: `eval_map` with `Runtime::current()->sleep_for`

```cpp
#include "kflow/kflow.hpp"
#include <chrono>

using namespace std::chrono_literals;

kflow::Runtime rt(2);
auto pipe = kflow::Pipe<int>::from_vec({1, 2, 3})
                .eval_map([](int x) -> kflow::Task<kflow::Result<int, kflow::PipeError>> {
                  co_await kflow::Runtime::current()->sleep_for(1ms);
                  co_return kflow::Result<int, kflow::PipeError>::ok(x * 10);
                });

auto res = rt.block_on(pipe.collect()); // {10, 20, 30}
```

## `Channel<T>`

`Channel<T>` is a bounded, multi-producer / multi-consumer async channel with
back-pressure and cooperative cancellation:

- Construct via `Channel<T>::create(capacity)`. A `capacity` of `0` is clamped
  to `1`.
- `send(T value, CancelToken cancel = {})` returns
  `Task<Result<void, PipeError>>`:
  - If a receiver is waiting, hands the value directly to it.
  - Otherwise, if the buffer has room, pushes the value and returns immediately.
  - Otherwise, suspends until space opens, `close()` is called
    (`PipeError::closed()`), or `cancel` fires (`PipeError::cancelled()`).
- `recv(CancelToken cancel = {})` returns
  `Task<Result<std::optional<T>, PipeError>>`:
  - Drains buffered items first, waking a waiting sender to refill the freed
    slot.
  - Once the buffer is empty and the channel is closed, returns
    `Result::ok(std::nullopt)`.
  - Otherwise suspends until an item arrives, the channel closes, or `cancel`
    fires (`PipeError::cancelled()`).
- `close()` is idempotent and wakes all suspended senders with
  `PipeError::closed()` and all suspended receivers with `std::nullopt`.

### Example: producer and consumer over `Channel<int>`

```cpp
#include "kflow/kflow.hpp"

kflow::Runtime rt(2);
auto ch = kflow::Channel<int>::create(2);

rt.spawn([ch]() -> kflow::Task<void> {
  for (int i = 1; i <= 4; ++i) {
    auto s = co_await ch->send(i);
    if (!s) {
      break;
    }
  }
  ch->close();
  co_return;
}());

auto sum = rt.block_on([ch]() -> kflow::Task<int> {
  int total = 0;
  for (;;) {
    auto r = co_await ch->recv();
    if (!r || !r.value().has_value()) {
      break;
    }
    total += *r.value();
  }
  co_return total;
}());
// sum == 10
```

## Time operators in detail

- `timeout(duration)`: attaches a `StepGuard` deadline to each upstream pull.
  If an async step underneath takes longer than `duration`, `PullDriver`
  unwinds the active frames above the `TimeoutOp` and fails with
  `PipeError::timeout()`. Nested `timeout()` operators automatically race
  against the earliest active deadline on the stack.
- `delay_by(duration)`: sleeps `duration` before yielding each element.
- `throttle(interval)`: emits the first element immediately, then spaces each
  subsequent element by at least `interval` using `sleep_until`.
- `debounce(quiet)`: runs upstream in a background `ChannelBridge` (buffer size
  32) and waits for `quiet` with no newer element before emitting the latest
  value. When upstream reaches EOF, the most recently received element is
  flushed immediately.
- `chunks_timeout(max_size, max_wait)`: waits indefinitely for the first item
  of a batch, then collects up to `max_size` items until `max_wait` elapses
  after the first item arrived (or upstream ends). Buffered items are charged
  to the active `MemoryContext`.
