#include "check.hpp"
#include "lazyflow/lazyflow.hpp"

#include <chrono>
#include <optional>
#include <utility>
#include <vector>

namespace {

using namespace lazyflow;
using namespace std::chrono_literals;

void given_eval_map_filter_scan_when_run_then_execute_coroutines_per_element() {
  Runtime rt(2);

  auto mapped = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3, 4})
          .eval_filter([](const int &x) -> Task<Result<bool, PipeError>> {
            co_await Runtime::current()->yield();
            co_return Result<bool, PipeError>::ok(x % 2 == 0);
          })
          .eval_map([](int x) -> Task<Result<int, PipeError>> {
            co_await Runtime::current()->yield();
            co_return Result<int, PipeError>::ok(x * 10);
          })
          .collect());
  CHECK(mapped.has_value());
  CHECK((mapped.value() == std::vector<int>{20, 40}));

  auto scanned = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3})
          .eval_scan(0, [](int acc, int x) -> Task<Result<std::pair<int, int>, PipeError>> {
            co_await Runtime::current()->yield();
            co_return Result<std::pair<int, int>, PipeError>::ok(std::make_pair(acc + x, acc + x));
          })
          .collect());
  CHECK(scanned.has_value());
  CHECK((scanned.value() == std::vector<int>{1, 3, 6}));
}

void given_eval_flat_map_and_eval_fold_when_run_then_compose_async_stages() {
  Runtime rt(2);

  auto sum = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3})
          .eval_flat_map([](int x) -> Task<Result<Pipe<int>, PipeError>> {
            co_await Runtime::current()->yield();
            co_return Result<Pipe<int>, PipeError>::ok(Pipe<int>::from_vec({x, x * 2}));
          })
          .eval_fold(0, [](int acc, int x) -> Task<Result<int, PipeError>> {
            co_await Runtime::current()->yield();
            co_return Result<int, PipeError>::ok(acc + x);
          }));
  CHECK(sum.has_value() && sum.value() == 18);
}

void given_timeout_and_delay_by_when_run_then_enforce_timing() {
  Runtime rt(2);

  auto timed_out = rt.block_on(
      Pipe<int>::from_vec({1, 2})
          .eval_map([](int x) -> Task<Result<int, PipeError>> {
            co_await Runtime::current()->sleep_for(120ms);
            co_return Result<int, PipeError>::ok(x);
          })
          .timeout(25ms)
          .collect());
  CHECK(!timed_out.has_value());
  if (!timed_out.has_value()) {
    CHECK(timed_out.error().kind() == PipeErrorKind::Timeout);
  }

  auto start = Runtime::Clock::now();
  auto delayed = rt.block_on(Pipe<int>::from_vec({1, 2}).delay_by(15ms).collect());
  auto elapsed = Runtime::Clock::now() - start;
  CHECK(delayed.has_value());
  CHECK((delayed.value() == std::vector<int>{1, 2}));
  CHECK(elapsed >= 25ms);
}

void given_throttle_and_chunks_timeout_when_run_then_pace_and_flush_batches() {
  Runtime rt(2);

  auto start = Runtime::Clock::now();
  auto throttled = rt.block_on(Pipe<int>::from_vec({1, 2, 3}).throttle(15ms).collect());
  auto elapsed = Runtime::Clock::now() - start;
  CHECK(throttled.has_value());
  CHECK((throttled.value() == std::vector<int>{1, 2, 3}));
  CHECK(elapsed >= 25ms);

  auto batched = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3})
          .delay_by(30ms)
          .chunks_timeout(10, 20ms)
          .collect());
  CHECK(batched.has_value());
  CHECK(batched.value().size() >= 2);
}

void given_debounce_when_rapid_burst_followed_by_quiet_then_emits_last_in_burst() {
  Runtime rt(2);
  auto res = rt.block_on(Pipe<int>::from_vec({1, 2, 3}).debounce(20ms).collect());
  CHECK(res.has_value());
  CHECK((res.value() == std::vector<int>{3}));
}

}

int main() {
  RUN(given_eval_map_filter_scan_when_run_then_execute_coroutines_per_element);
  RUN(given_eval_flat_map_and_eval_fold_when_run_then_compose_async_stages);
  RUN(given_timeout_and_delay_by_when_run_then_enforce_timing);
  RUN(given_throttle_and_chunks_timeout_when_run_then_pace_and_flush_batches);
  RUN(given_debounce_when_rapid_burst_followed_by_quiet_then_emits_last_in_burst);
  return check::finish("test_pipe_async_time");
}
