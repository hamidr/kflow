# Custom sources

To feed external data (files, sockets, databases, or `Channel<T>` producers)
into a `kflow` pipeline, implement `kflow::PullOperator<T>` (from
`include/kflow/pipe_ops.hpp`) and wrap a factory with `Pipe<T>::from_pull(...)`.

## `PullOperator<T>` contract

```cpp
template <class T>
class PullOperator {
 public:
  virtual ~PullOperator() = default;
  virtual Task<Result<std::optional<std::vector<T>>, PipeError>> next_chunk() = 0;
};
```

Return values from `next_chunk()`:

- `Result::ok(std::vector<T>{...})`: yields a batch of elements downstream.
  Batching elements (for example 64 to 256 per chunk) amortizes coroutine and
  trampoline overhead.
- `Result::ok(std::nullopt)`: signals clean end-of-stream (EOF).
- `Result::err(PipeError::...)`: aborts the pipeline and propagates the error
  to the terminal.

`Pipe<T>::from_pull(factory)` stores `factory` in the immutable `PlanNode`
blueprint and calls `factory()` once per materialization. Each terminal run
gets a fresh `PullOperator<T>` instance so the `Pipe` stays reusable.

## Example: a paged async source

```cpp
#include "kflow/kflow.hpp"
#include <memory>
#include <vector>

class RangeSource final : public kflow::PullOperator<int> {
 public:
  RangeSource(int start, int end, int page_size)
      : cur_(start), end_(end), page_size_(page_size) {}

  kflow::Task<kflow::Result<std::optional<std::vector<int>>, kflow::PipeError>>
  next_chunk() override {
    if (cur_ >= end_) {
      co_return kflow::Result<std::optional<std::vector<int>>, kflow::PipeError>::ok(
          std::nullopt);
    }
    co_await kflow::Runtime::current()->yield();
    std::vector<int> batch;
    batch.reserve(static_cast<std::size_t>(page_size_));
    for (int i = 0; i < page_size_ && cur_ < end_; ++i, ++cur_) {
      batch.push_back(cur_);
    }
    co_return kflow::Result<std::optional<std::vector<int>>, kflow::PipeError>::ok(
        std::move(batch));
  }

 private:
  int cur_;
  int end_;
  int page_size_;
};

kflow::Runtime rt;
auto pipe = kflow::Pipe<int>::from_pull([]() -> std::unique_ptr<kflow::PullOperator<int>> {
              return std::make_unique<RangeSource>(0, 10, 4);
            }).filter([](const int &x) { return x % 2 == 0; });

auto res = rt.block_on(pipe.collect()); // {0, 2, 4, 6, 8}
```

## Bridging a `Channel<T>` into a `Pipe<T>`

When a push-based producer writes into a `std::shared_ptr<Channel<T>>`, wrap
`ch->recv(cancel)` in a `PullOperator<T>` so downstream stages pull with full
back-pressure and cancellation support:

- Call `co_await ch->recv(cancel_)`.
- Propagate errors directly.
- Return `std::nullopt` when `recv` returns `std::nullopt` (channel closed and
  drained).
- Wrap the received value in a single-element `std::vector<T>` (or drain
  multiple items if needed).
