# lazyflow-cpp

Lazy, pull-based, back-pressured async streams for C++20, mirroring Rust
`lazyflow` with zero third-party runtime dependencies.

## Features

- **Lazy and cloneable**: `Pipe<T>` wraps an immutable `PlanNode` blueprint;
  nothing runs until a terminal (`collect`, `fold`, `first`, `count`,
  `for_each`) pulls it.
- **Stack-safe**: `PullDriver` runs a heap-stack trampoline with iterative
  materialization and destruction, handling thousands of nested stages in O(1)
  OS stack depth.
- **Self-contained C++20 coroutine runtime**: `Task<T>` (symmetric transfer),
  `Runtime` (thread pool + timer wheel), and bounded async `Channel<T>` with
  zero external runtime dependencies.
- **Exception-free core**: all fallible paths return `Result<T, PipeError>`
  and compile cleanly with `-fno-exceptions`.
- **Memory-budgeted and cancellable**: opt-in `MemoryBudget` / `MemoryContext`
  with outer-wins scoping and RAII `ChargeGuard`, plus cooperative
  `CancelToken`.

## Example

```cpp
#include "lazyflow/lazyflow.hpp"

lazyflow::Runtime rt;
auto pipe = lazyflow::Pipe<int>::from_vec({1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
                .filter([](const int &x) { return x % 2 == 0; })
                .map([](int x) { return x * 10; })
                .take(3);

auto res = rt.block_on(pipe.collect());
// res.value() == {20, 40, 60}
```

## Build and test

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

With ASan and UBSan:

```bash
cmake -S . -B build-asan -G Ninja -DLAZYFLOW_SANITIZE=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure
```

With Nix flakes (`flake-parts`):

```bash
nix flake check --no-build
nix build
nix develop
```

## klisp C++ bridge

Include `lazyflow/klisp_bridge.hpp` alongside `klisp.hpp` to lower and run
`klisp` pipe blueprints (`PipeHeadKind`, `PipeStageKind`, `PipeTerminalKind`)
with host sources, async commands, `fail`/`recover`, budgets, and cancellation:

```bash
cmake -S . -B build-klisp -G Ninja \
  -DLAZYFLOW_KLISP_DIR=/path/to/klisp/klisp-capi
cmake --build build-klisp
ctest --test-dir build-klisp --output-on-failure
```
