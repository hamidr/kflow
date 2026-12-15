# Memory budgets and cancellation

`kflow` provides two opt-in resource controls: cooperative cancellation via
`CancelToken` (`include/kflow/cancel.hpp`) and bounded memory accounting via
`MemoryBudget` / `MemoryContext` (`include/kflow/budget.hpp`).

## Cooperative cancellation

`CancelToken` is a thread-safe, copyable handle to a shared cancellation flag
and callback registry:

- `CancelToken token;` creates an uncancelled token. Copying `token` shares the
  same underlying state.
- `token.cancel()` transitions the token to cancelled and invokes every
  registered callback once. Subsequent calls are no-ops.
- `token.is_cancelled()` checks the atomic flag with acquire semantics.
- `token.on_cancel(cb)` registers `cb` and returns an RAII `CancelRegistration`.
  Destroying the registration (or calling `reset()`) unregisters `cb` if it has
  not yet fired. If the token is already cancelled, `on_cancel` invokes `cb`
  synchronously and returns an empty `CancelRegistration`.

### Where `CancelToken` integrates

- `Pipe::with_cancel(token)`: checks `token.is_cancelled()` on every pull and
  terminates the stream cleanly (EOF) once cancelled.
- `Channel::send(val, token)` and `Channel::recv(token)`: wake immediately with
  `PipeError::cancelled()` if cancelled while suspended.
- `Runtime::sleep_for(dur, token)` and `Runtime::sleep_until(tp, token)`: wake
  early and return `false` when cancelled.

```cpp
#include "kflow/kflow.hpp"

kflow::Runtime rt;
kflow::CancelToken token;
token.cancel();

auto res = rt.block_on(
    kflow::Pipe<int>::from_vec({1, 2, 3}).with_cancel(token).collect());
// res.has_value() && res.value().empty()
```

## Memory budgets

### Implementing `MemoryBudget`

Embedders enforce memory limits by subclassing `kflow::MemoryBudget`:

```cpp
#include "kflow/kflow.hpp"
#include <atomic>

class AtomicBudget final : public kflow::MemoryBudget {
 public:
  explicit AtomicBudget(std::size_t limit) : limit_(limit) {}

  kflow::Result<void, kflow::MemoryExceeded> charge(std::size_t bytes) override {
    std::size_t cur = used_.load(std::memory_order_relaxed);
    while (true) {
      if (bytes > limit_ || cur > limit_ - bytes) {
        return kflow::Result<void, kflow::MemoryExceeded>::err(kflow::MemoryExceeded{});
      }
      if (used_.compare_exchange_weak(cur, cur + bytes, std::memory_order_acq_rel)) {
        return kflow::Result<void, kflow::MemoryExceeded>::ok();
      }
    }
  }

  void release(std::size_t bytes) noexcept override {
    used_.fetch_sub(bytes, std::memory_order_acq_rel);
  }

  std::size_t used() const noexcept { return used_.load(std::memory_order_acquire); }

 private:
  std::size_t limit_;
  std::atomic<std::size_t> used_{0};
};
```

### `MemoryContext` and custom `Sizer<T>`

Wrap your `std::shared_ptr<MemoryBudget>` in a `kflow::MemoryContext`. By
default, `Sizer<T>` estimates each element's size as `sizeof(T)`. For types
that own heap memory (such as `std::string` or nested containers), register
custom sizers before materializing the pipe:

- `ctx->with_sizer<T>(fn)`: registers `std::size_t(const T &)` for `T`.
- `ctx->with_vec_sizer<T>()`: registers a sizer for `std::vector<T>` using the
  currently registered sizer for `T` (`sizeof(std::vector<T>) + sum(elems)`).
- `ctx->with_pair_sizer<A, B>()`: registers a sizer for `std::pair<A, B>` using
  the currently registered sizers for `A` and `B`.

Note: call `with_sizer<T>` before `with_vec_sizer<T>()` or
`with_pair_sizer<A, B>()` because the composite helpers capture `sizer_for<T>()`
at registration time.

### Attaching a budget and outer-wins scoping

Attach a `MemoryContext` to a pipeline with `.with_memory_budget(ctx)`:

```cpp
auto budget = std::make_shared<AtomicBudget>(64);
auto ctx = std::make_shared<kflow::MemoryContext>(budget);
ctx->with_sizer<std::string>([](const std::string &s) {
  return sizeof(std::string) + s.capacity();
});

auto pipe = kflow::Pipe<std::string>::from_vec({"short", "a very long string that exceeds 64 bytes"})
                .with_memory_budget(ctx);

auto res = rt.block_on(pipe.collect());
// Fails with PipeErrorKind::MemoryExceeded; budget->used() returns to 0 on exit.
```

**Outer-wins scoping rule**: during `PlanNode::materialize`, budgets propagate
top-down from the outermost `with_memory_budget` node. If an outer budget is
already active, any inner `with_memory_budget` node in an upstream sub-pipeline
or inside `flat_map` / `eval_flat_map` is ignored so a nested library component
cannot escape a caller's budget ceiling.

### Which operations charge the budget

- `chunks(size)`: charges each buffered element via `ChargeGuard`, releasing on
  batch emission, error, or drop.
- `chunks_timeout(max_size, max_wait)`: charges each buffered element via
  `ChargeGuard`, releasing when the batch task completes or fails.
- `collect()`: checks `PlanNode::root_budget(plan)` and charges each collected
  chunk via `ChargeGuard`. Put `.with_memory_budget(ctx)` as the outermost
  stage before `.collect()` so `collect()` accounts for the output vector.
- `flat_map` and `eval_flat_map`: forward the active `MemoryContext` when
  materializing each dynamically created sub-pipe.
- Custom operators can use `kflow::ChargeGuard` directly for RAII accounting
  (`charge(bytes)`, `set_bytes(target)`, `release_all()`).
