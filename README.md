# kflow

Lazy, pull-based, back-pressured async streams for C++20, mirroring Rust
`lazyflow` with zero third-party runtime dependencies.

## Features

- **Lazy and cloneable**: `Pipe<T>` wraps an immutable `PlanNode` blueprint;
  nothing runs until a terminal (`collect`, `fold`, `eval_fold`, `first`,
  `count`, `for_each`, `eval_for_each`) pulls it. A single `Pipe<T>` can be
  reused or branched into multiple downstream pipelines.
- **Stack-safe**: `PullDriver` runs a heap-stack trampoline with iterative
  materialization and destruction, handling thousands of nested stages in O(1)
  OS stack depth.
- **Self-contained C++20 coroutine runtime**: `Task<T>` (symmetric transfer),
  `Runtime` (thread pool and timer thread), and bounded async `Channel<T>` with
  zero external runtime dependencies.
- **Exception-free core**: all fallible paths return `Result<T, PipeError>`
  and compile cleanly with `-fno-exceptions`.
- **Memory-budgeted and cancellable**: opt-in `MemoryBudget` / `MemoryContext`
  with outer-wins scoping and RAII `ChargeGuard`, plus thread-safe cooperative
  `CancelToken`.

## Quick start

```cpp
#include "kflow/kflow.hpp"

int main() {
  kflow::Runtime rt;
  auto pipe = kflow::Pipe<int>::from_vec({1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
                  .filter([](const int &x) { return x % 2 == 0; })
                  .map([](int x) { return x * 10; })
                  .take(3);

  auto res = rt.block_on(pipe.collect());
  // res.has_value() == true, res.value() == {20, 40, 60}
}
```

Every example in this README and under `docs/` is compiled and verified in
`tests/test_doc_examples.cpp`.

## Documentation

- [Getting started](docs/getting-started.md): requirements, CMake integration,
  core mental model, and error handling (`Result` and `PipeError`).
- [Operator reference](docs/operators.md): complete catalog of sources, sync
  and async combinators, combiners, time operators, and terminals.
- [Async runtime, channels, and time](docs/async-and-time.md): `Runtime`,
  `Task<T>`, bounded `Channel<T>`, and time-based stream operators.
- [Memory budgets and cancellation](docs/budget-and-cancel.md): cooperative
  `CancelToken`, `MemoryBudget`, custom `Sizer<T>`, and outer-wins scoping.
- [Custom sources](docs/custom-sources.md): implementing `PullOperator<T>` and
  bridging async producers with `Pipe<T>::from_pull`.
- [Architecture](docs/architecture.md): `PlanNode`, the `PullDriver`
  heap-stack trampoline, O(1) stack safety, and the Quint channel model.

## Integration

### CMake

Add `kflow` via `add_subdirectory` or `FetchContent`, then link `kflow::kflow`:

```cmake
add_subdirectory(external/kflow)

add_executable(my_app main.cpp)
target_link_libraries(my_app PRIVATE kflow::kflow)
```

CMake options (all default values shown):

| Option | Default | Description |
| --- | --- | --- |
| `KFLOW_BUILD_TESTS` | `ON` | Build and register the CTest suite. |
| `KFLOW_NO_EXCEPTIONS` | `ON` | Compile `kflow` and tests with `-fno-exceptions`. |
| `KFLOW_SANITIZE` | `OFF` | Enable AddressSanitizer and UndefinedBehaviorSanitizer. |

Note: `kflow` requires a C++20 compiler with coroutine support and links
`Threads::Threads`.

## Build and test

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

With ASan and UBSan:

```bash
cmake -S . -B build-asan -G Ninja -DKFLOW_SANITIZE=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure
```

With Nix flakes (`flake-parts`):

```bash
nix flake check --no-build
nix build
nix develop
```
