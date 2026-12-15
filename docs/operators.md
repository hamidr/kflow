# Operator reference

All operators are methods on `kflow::Pipe<T>` (defined in
`include/kflow/pipe.hpp`). Chaining operators builds an immutable blueprint;
execution starts only when a terminal is awaited on a `kflow::Runtime`.

## Sources

| Method | Output | Behavior |
| --- | --- | --- |
| `Pipe<T>::empty()` | `Pipe<T>` | Yields no elements and ends immediately. |
| `Pipe<T>::once(value)` | `Pipe<T>` | Yields a single copy of `value` per materialization. |
| `Pipe<T>::from_vec(items)` | `Pipe<T>` | Yields elements from `items` in chunks of up to 256. |
| `Pipe<T>::from_iter(first, last)` | `Pipe<T>` | Copies `[first, last)` into a vector-backed pipe. |
| `Pipe<T>::iterate(init, step)` | `Pipe<T>` | Infinite source yielding `init`, `step(init)`, `step(step(init))`, ... in chunks of 64. Pair with `take` or `take_while`. |
| `Pipe<T>::unfold(seed, step)` | `Pipe<T>` | Calls `step(S) -> std::optional<std::pair<T, S>>`; emits `.first`, continues with `.second`, stops on `std::nullopt`. |
| `Pipe<T>::from_pull(factory)` | `Pipe<T>` | Invokes `factory() -> std::unique_ptr<PullOperator<T>>` on each materialization. See [Custom sources](custom-sources.md). |

Example using `unfold`:

```cpp
kflow::Runtime rt;
auto fib = kflow::Pipe<int>::unfold(
    std::pair<int, int>{0, 1},
    [](std::pair<int, int> s) -> std::optional<std::pair<int, std::pair<int, int>>> {
      if (s.first > 20) {
        return std::nullopt;
      }
      return std::pair{s.first, std::pair{s.second, s.first + s.second}};
    });
auto res = rt.block_on(fib.collect()); // {0, 1, 1, 2, 3, 5, 8, 13}
```

## Combiners

| Method | Output | Behavior |
| --- | --- | --- |
| `Pipe<T>::zip(left, right)` | `Pipe<std::pair<A, B>>` | Pulls `left` and `right` in lockstep; terminates when either side ends. |
| `Pipe<T>::merge(pipes)` | `Pipe<T>` | Spawns one concurrent `PullDriver` per input pipe into a bounded `Channel` (capacity `2 * pipes.size()`). Emits chunks as they arrive (interleaving is nondeterministic). Cancels all siblings on first error or drop. |

## Synchronous combinators

| Method | Callable signature | Output | Notes |
| --- | --- | --- | --- |
| `map(fn)` | `fn(T) -> U` | `Pipe<U>` | Transforms each element. |
| `try_map(fn)` | `fn(T) -> Result<U, PipeError>` | `Pipe<U>` | Short-circuits on first error. |
| `filter(pred)` | `pred(const T&) -> bool` | `Pipe<T>` | Retains elements matching `pred`. |
| `filter_map(fn)` | `fn(T) -> std::optional<U>` | `Pipe<U>` | Keeps `has_value()` results. |
| `try_filter_map(fn)` | `fn(T) -> Result<std::optional<U>, PipeError>` | `Pipe<U>` | Fallible filter and map. |
| `flat_map(fn)` | `fn(T) -> Pipe<U>` | `Pipe<U>` | Flattens sub-pipes sequentially; propagates outer `MemoryContext`. |
| `scan(init, fn)` | `fn(S, T) -> std::pair<S, U>` | `Pipe<U>` | `.first` is the next state `S`, `.second` is emitted `U`. |
| `take(n)` | none | `Pipe<T>` | Emits at most `n` elements and stops pulling upstream. |
| `drop(n)` / `skip(n)` | none | `Pipe<T>` | Discards the first `n` elements. |
| `take_while(pred)` | `pred(const T&) -> bool` | `Pipe<T>` | Emits while `pred` holds, then ends. |
| `chunks(size)` | none | `Pipe<std::vector<T>>` | Batches up to `size` elements (`0` clamped to `1`). Final batch may be shorter. Charges active `MemoryContext`. |
| `enumerate()` | none | `Pipe<std::pair<std::size_t, T>>` | Pairs each element with its 0-based index. |

Example using `scan` and `chunks`:

```cpp
kflow::Runtime rt;
auto running_sum = kflow::Pipe<int>::from_vec({1, 2, 3, 4})
                       .scan(0, [](int acc, int x) {
                         int next = acc + x;
                         return std::pair{next, next};
                       })
                       .chunks(2);
auto res = rt.block_on(running_sum.collect()); // {{1, 3}, {6, 10}}
```

## Async combinators (`eval_*`)

Async combinators evaluate one element at a time using C++20 coroutines
(`Task<Result<..., PipeError>>`), preserving order and back-pressure.

| Method | Callable signature | Output |
| --- | --- | --- |
| `eval_map(fn)` | `fn(T) -> Task<Result<U, PipeError>>` | `Pipe<U>` |
| `eval_filter(fn)` | `fn(const T&) -> Task<Result<bool, PipeError>>` | `Pipe<T>` |
| `eval_filter_map(fn)` | `fn(T) -> Task<Result<std::optional<U>, PipeError>>` | `Pipe<U>` |
| `eval_flat_map(fn)` | `fn(T) -> Task<Result<Pipe<U>, PipeError>>` | `Pipe<U>` |
| `eval_scan(init, fn)` | `fn(S, T) -> Task<Result<std::pair<S, U>, PipeError>>` | `Pipe<U>` |
| `eval_take_while(fn)` | `fn(const T&) -> Task<Result<bool, PipeError>>` | `Pipe<T>` |

## Time operators

All durations accept any `std::chrono::duration<Rep, Period>`. See
[Async runtime, channels, and time](async-and-time.md) for timing details.

| Method | Output | Behavior |
| --- | --- | --- |
| `timeout(duration)` | `Pipe<T>` | Sets a per-pull deadline; fails with `PipeError::timeout()` if upstream does not yield before `duration`. |
| `delay_by(duration)` | `Pipe<T>` | Sleeps `duration` before emitting each element. |
| `throttle(interval)` | `Pipe<T>` | Emits first element immediately, then spaces subsequent elements by at least `interval`. |
| `debounce(quiet)` | `Pipe<T>` | Emits the latest element after `quiet` elapses with no newer upstream item; flushes latest on EOF. |
| `chunks_timeout(max_size, max_wait)` | `Pipe<std::vector<T>>` | Waits for the first item of a batch, then collects up to `max_size` (`0` clamped to `1`) or flushes after `max_wait`. Charges active `MemoryContext`. |

## Control and resource operators

| Method | Behavior |
| --- | --- |
| `with_cancel(token)` | Checks `CancelToken` on each pull and terminates the stream cleanly (EOF) once cancelled. |
| `with_memory_budget(ctx)` | Attaches a `MemoryContext` using outer-wins scoping. See [Memory budgets and cancellation](budget-and-cancel.md). |

## Terminals

Terminals materialize the `PlanNode` graph into a `PullDriver` and return a
`Task<Result<..., PipeError>>`.

| Method | Return type | Behavior |
| --- | --- | --- |
| `collect()` | `Task<Result<std::vector<T>, PipeError>>` | Collects all elements into a vector; charges root `MemoryContext` if present. |
| `fold(init, fn)` | `Task<Result<S, PipeError>>` | Sync fold with `fn(S, T) -> S`. |
| `eval_fold(init, fn)` | `Task<Result<S, PipeError>>` | Async fold with `fn(S, T) -> Task<Result<S, PipeError>>`. |
| `first()` | `Task<Result<std::optional<T>, PipeError>>` | Pulls until the first element or EOF (`std::nullopt`). |
| `count()` | `Task<Result<std::size_t, PipeError>>` | Pulls all elements and returns the total count. |
| `for_each(fn)` | `Task<Result<void, PipeError>>` | Calls sync `fn(T)` on every element. |
| `eval_for_each(fn)` | `Task<Result<void, PipeError>>` | Awaits `fn(T) -> Task<Result<void, PipeError>>` on every element. |
