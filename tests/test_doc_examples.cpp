#include "check.hpp"
#include "kflow/kflow.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct ParseError {
  int line;
};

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

void test_readme_quick_start() {
  kflow::Runtime rt;
  auto pipe = kflow::Pipe<int>::from_vec({1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
                  .filter([](const int &x) { return x % 2 == 0; })
                  .map([](int x) { return x * 10; })
                  .take(3);

  auto res = rt.block_on(pipe.collect());
  CHECK(res.has_value());
  CHECK((res.value() == std::vector<int>{20, 40, 60}));
}

void test_getting_started_branching_and_errors() {
  kflow::Runtime rt;
  auto base = kflow::Pipe<int>::from_vec({1, 2, 3, 4, 5});
  auto doubled = base.map([](int x) { return x * 2; });
  auto evens = base.filter([](const int &x) { return x % 2 == 0; });

  auto r1 = rt.block_on(doubled.collect());
  auto r2 = rt.block_on(evens.collect());
  CHECK(r1.has_value());
  CHECK(r2.has_value());
  CHECK((r1.value() == std::vector<int>{2, 4, 6, 8, 10}));
  CHECK((r2.value() == std::vector<int>{2, 4}));

  auto pipe = kflow::Pipe<int>::from_vec({1, -2, 3}).try_map([](int x) {
    if (x < 0) {
      return kflow::Result<int, kflow::PipeError>::err(
          kflow::PipeError::custom(ParseError{2}, "negative input"));
    }
    return kflow::Result<int, kflow::PipeError>::ok(x * 10);
  });

  auto err_res = rt.block_on(pipe.collect());
  CHECK(!err_res.has_value());
  CHECK(err_res.error().kind() == kflow::PipeErrorKind::Custom);
  const auto *payload = err_res.error().downcast_ref<ParseError>();
  CHECK(payload != nullptr);
  CHECK(payload->line == 2);
}

void test_operators_unfold_scan_chunks() {
  kflow::Runtime rt;
  auto fib = kflow::Pipe<int>::unfold(
      std::pair<int, int>{0, 1},
      [](std::pair<int, int> s) -> std::optional<std::pair<int, std::pair<int, int>>> {
        if (s.first > 20) {
          return std::nullopt;
        }
        return std::pair{s.first, std::pair{s.second, s.first + s.second}};
      });
  auto fib_res = rt.block_on(fib.collect());
  CHECK(fib_res.has_value());
  CHECK((fib_res.value() == std::vector<int>{0, 1, 1, 2, 3, 5, 8, 13}));

  auto running_sum = kflow::Pipe<int>::from_vec({1, 2, 3, 4})
                         .scan(0, [](int acc, int x) {
                           int next = acc + x;
                           return std::pair{next, next};
                         })
                         .chunks(2);
  auto sum_res = rt.block_on(running_sum.collect());
  CHECK(sum_res.has_value());
  CHECK(sum_res.value().size() == 2);
  CHECK((sum_res.value()[0] == std::vector<int>{1, 3}));
  CHECK((sum_res.value()[1] == std::vector<int>{6, 10}));
}

void test_async_and_channel_examples() {
  kflow::Runtime rt(2);
  auto pipe = kflow::Pipe<int>::from_vec({1, 2, 3})
                  .eval_map([](int x) -> kflow::Task<kflow::Result<int, kflow::PipeError>> {
                    co_await kflow::Runtime::current()->sleep_for(1ms);
                    co_return kflow::Result<int, kflow::PipeError>::ok(x * 10);
                  });
  auto eval_res = rt.block_on(pipe.collect());
  CHECK(eval_res.has_value());
  CHECK((eval_res.value() == std::vector<int>{10, 20, 30}));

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
  CHECK(sum == 10);
}

void test_budget_and_cancel_examples() {
  kflow::Runtime rt;
  kflow::CancelToken token;
  token.cancel();

  auto cancel_res = rt.block_on(
      kflow::Pipe<int>::from_vec({1, 2, 3}).with_cancel(token).collect());
  CHECK(cancel_res.has_value());
  CHECK(cancel_res.value().empty());

  auto budget = std::make_shared<AtomicBudget>(64);
  auto ctx = std::make_shared<kflow::MemoryContext>(budget);
  ctx->with_sizer<std::string>([](const std::string &s) {
    return sizeof(std::string) + s.capacity();
  });

  auto pipe = kflow::Pipe<std::string>::from_vec(
                  {"short", "a very long string that exceeds 64 bytes"})
                  .with_memory_budget(ctx);
  auto budget_res = rt.block_on(pipe.collect());
  CHECK(!budget_res.has_value());
  CHECK(budget_res.error().kind() == kflow::PipeErrorKind::MemoryExceeded);
  CHECK(budget->used() == 0);
}

void test_custom_source_example() {
  kflow::Runtime rt;
  auto pipe = kflow::Pipe<int>::from_pull([]() -> std::unique_ptr<kflow::PullOperator<int>> {
                return std::make_unique<RangeSource>(0, 10, 4);
              }).filter([](const int &x) { return x % 2 == 0; });

  auto res = rt.block_on(pipe.collect());
  CHECK(res.has_value());
  CHECK((res.value() == std::vector<int>{0, 2, 4, 6, 8}));
}

}

int main() {
  RUN(test_readme_quick_start);
  RUN(test_getting_started_branching_and_errors);
  RUN(test_operators_unfold_scan_chunks);
  RUN(test_async_and_channel_examples);
  RUN(test_budget_and_cancel_examples);
  RUN(test_custom_source_example);
  return check::finish("test_doc_examples");
}
