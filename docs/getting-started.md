# Getting started

## Requirements

- C++20 compiler with `<coroutine>` support (Clang or GCC).
- CMake 3.20 or newer.
- POSIX / standard threads (`Threads::Threads`).
- Zero third-party runtime dependencies.

## CMake integration

Include `kflow` as a subdirectory or via `FetchContent` and link against the
imported alias target `kflow::kflow`:

```cmake
include(FetchContent)
FetchContent_Declare(
  kflow
  SOURCE_DIR /path/to/kflow
)
set(KFLOW_BUILD_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(kflow)

add_executable(app main.cpp)
target_link_libraries(app PRIVATE kflow::kflow)
```

Include the umbrella header `#include "kflow/kflow.hpp"` or individual headers
under `include/kflow/`.

### Exception-free builds

By default `KFLOW_NO_EXCEPTIONS=ON` compiles `kflow` with `-fno-exceptions`.
If your application uses exceptions, `kflow`'s public headers remain
compatible: `kflow` never throws internally and propagates all recoverable
failures through `Result<T, PipeError>`. Set `-DKFLOW_NO_EXCEPTIONS=OFF` if
you want `kflow` compiled with exception tables enabled.

Note: unhandled exceptions escaping a `Task<T>` coroutine body invoke
`std::abort()`. Return `Result<T, PipeError>` instead of throwing.

## Core mental model

`kflow` separates **pipeline definition** from **pipeline execution**:

1. **`Pipe<T>` is an immutable blueprint.** Calling `.filter(...)`, `.map(...)`,
   `.take(...)`, etc. constructs a shared `PlanNode` graph and returns a new
   `Pipe`. No elements are pulled and no threads or coroutines run yet.
2. **Pipes are cheap to copy and reuse.** Because `Pipe<T>` holds a
   `std::shared_ptr<PlanNode>`, you can run the same `Pipe` multiple times or
   branch two pipelines from a common prefix; each terminal materializes an
   independent execution state.
3. **Terminals return `Task<Result<..., PipeError>>`.** Calling `pipe.collect()`
   returns a lazy C++20 coroutine `Task`. Pass that `Task` to
   `Runtime::block_on(...)`, `Runtime::spawn(...)`, or `co_await` it inside
   another coroutine running on a `Runtime`.

### Reusing and branching a Pipe

```cpp
#include "kflow/kflow.hpp"

kflow::Runtime rt;
auto base = kflow::Pipe<int>::from_vec({1, 2, 3, 4, 5});
auto doubled = base.map([](int x) { return x * 2; });
auto evens = base.filter([](const int &x) { return x % 2 == 0; });

auto r1 = rt.block_on(doubled.collect()); // {2, 4, 6, 8, 10}
auto r2 = rt.block_on(evens.collect());   // {2, 4}
```

## Error handling

### `Result<T, E>`

`Result<T, E>` (and its specialization `Result<void, E>`) represents success or
failure without exceptions:

- Construct with `Result<T, E>::ok(value)` or `Result<T, E>::err(error)`.
- Check state with `res.has_value()` or `if (res)`.
- Access with `res.value()` or `res.error()` (supports `&`, `const &`, `&&`).
  Calling `value()` on an error or `error()` on a value calls `std::abort()`.

### `PipeError` and typed custom payloads

`PipeError` carries a `PipeErrorKind`, a diagnostic `message()`, and an
optional type-safe payload for `PipeErrorKind::Custom`:

| `PipeErrorKind` | Factory | Typical cause |
| --- | --- | --- |
| `Io` | `PipeError::io(msg)` | I/O failure from a custom source or stage. |
| `Closed` | `PipeError::closed()` | Sending on a closed `Channel`. |
| `RetryExhausted` | `PipeError::retry_exhausted()` | Caller-defined retry limit reached. |
| `Timeout` | `PipeError::timeout()` | `Pipe::timeout` or `Runtime::race_deadline` expired. |
| `MemoryExceeded` | `PipeError::memory_exceeded()` | `MemoryBudget::charge` rejected a charge. |
| `Cancelled` | `PipeError::cancelled()` | `CancelToken` fired on a stage, channel, or sleep. |
| `Custom` | `PipeError::custom(payload, msg)` or `PipeError::custom_message(msg)` | Domain error with optional typed payload. |

Retrieve a typed custom payload with `downcast_ref<T>()` (works without RTTI):

```cpp
struct ParseError {
  int line;
};

kflow::Runtime rt;
auto pipe = kflow::Pipe<int>::from_vec({1, -2, 3}).try_map([](int x) {
  if (x < 0) {
    return kflow::Result<int, kflow::PipeError>::err(
        kflow::PipeError::custom(ParseError{2}, "negative input"));
  }
  return kflow::Result<int, kflow::PipeError>::ok(x * 10);
});

auto res = rt.block_on(pipe.collect());
// !res.has_value()
// res.error().kind() == kflow::PipeErrorKind::Custom
// res.error().downcast_ref<ParseError>()->line == 2
```
