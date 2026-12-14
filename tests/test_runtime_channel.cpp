#include "check.hpp"
#include "lazyflow/cancel.hpp"
#include "lazyflow/channel.hpp"
#include "lazyflow/runtime.hpp"

#include <atomic>
#include <chrono>
#include <vector>

namespace {

using namespace std::chrono_literals;

lazyflow::Task<int> compute_sum(int a, int b) { co_return a + b; }

lazyflow::Task<int> nested_compute() {
  int x = co_await compute_sum(10, 20);
  int y = co_await compute_sum(x, 12);
  co_return y;
}

void given_nested_tasks_when_block_on_then_returns_result() {
  lazyflow::Runtime rt(2);
  int result = rt.block_on(nested_compute());
  CHECK(result == 42);
}

lazyflow::Task<int> deep_symmetric_chain(int depth) {
  if (depth == 0) {
    co_return 1;
  }
  int v = co_await deep_symmetric_chain(depth - 1);
  co_return v + 1;
}

void given_deep_task_chain_when_block_on_then_symmetric_transfer_avoids_overflow() {
  lazyflow::Runtime rt(2);
  int result = rt.block_on(deep_symmetric_chain(2000));
  CHECK(result == 2001);
}

void given_sleep_for_when_awaited_then_elapses_at_least_duration() {
  lazyflow::Runtime rt(2);
  auto start = std::chrono::steady_clock::now();
  rt.block_on([](lazyflow::Runtime &r) -> lazyflow::Task<void> {
    co_await r.sleep_for(25ms);
    co_return;
  }(rt));
  auto elapsed = std::chrono::steady_clock::now() - start;
  CHECK(elapsed >= 20ms);
}

void given_sleep_with_cancel_when_cancelled_early_then_wakes_immediately() {
  lazyflow::Runtime rt(2);
  lazyflow::CancelToken token;
  auto start = std::chrono::steady_clock::now();

  rt.spawn([](lazyflow::Runtime &r, lazyflow::CancelToken t) -> lazyflow::Task<void> {
    co_await r.sleep_for(15ms);
    t.cancel();
    co_return;
  }(rt, token));

  bool completed = rt.block_on([](lazyflow::Runtime &r, lazyflow::CancelToken t) -> lazyflow::Task<bool> {
    co_return co_await r.sleep_for(5000ms, t);
  }(rt, token));

  auto elapsed = std::chrono::steady_clock::now() - start;
  CHECK(!completed);
  CHECK(elapsed < 500ms);
}

void given_bounded_channel_when_producers_and_consumer_run_then_preserves_all_items() {
  lazyflow::Runtime rt(4);
  auto ch = lazyflow::Channel<int>::create(2);

  rt.spawn([](auto chan) -> lazyflow::Task<void> {
    for (int i = 1; i <= 50; ++i) {
      auto res = co_await chan->send(i);
      if (!res) {
        break;
      }
    }
    chan->close();
    co_return;
  }(ch));

  std::vector<int> got = rt.block_on([](auto chan) -> lazyflow::Task<std::vector<int>> {
    std::vector<int> out;
    for (;;) {
      auto item = co_await chan->recv();
      if (!item || !item.value().has_value()) {
        break;
      }
      out.push_back(*item.value());
    }
    co_return out;
  }(ch));

  CHECK(got.size() == 50);
  if (got.size() == 50) {
    CHECK(got.front() == 1);
    CHECK(got.back() == 50);
  }
}

void given_channel_when_closed_with_waiting_receiver_then_returns_nullopt() {
  lazyflow::Runtime rt(2);
  auto ch = lazyflow::Channel<int>::create(1);

  rt.spawn([](lazyflow::Runtime &r, auto chan) -> lazyflow::Task<void> {
    co_await r.sleep_for(15ms);
    chan->close();
    co_return;
  }(rt, ch));

  auto res = rt.block_on(ch->recv());
  CHECK(res.has_value());
  if (res.has_value()) {
    CHECK(!res.value().has_value());
  }
}

void given_channel_when_cancelled_while_waiting_then_returns_cancelled_error() {
  lazyflow::Runtime rt(2);
  auto ch = lazyflow::Channel<int>::create(1);
  lazyflow::CancelToken token;

  rt.spawn([](lazyflow::Runtime &r, lazyflow::CancelToken t) -> lazyflow::Task<void> {
    co_await r.sleep_for(15ms);
    t.cancel();
    co_return;
  }(rt, token));

  auto res = rt.block_on(ch->recv(token));
  CHECK(!res.has_value());
  if (!res.has_value()) {
    CHECK(res.error().kind() == lazyflow::PipeErrorKind::Cancelled);
  }
}

}

int main() {
  RUN(given_nested_tasks_when_block_on_then_returns_result);
  RUN(given_deep_task_chain_when_block_on_then_symmetric_transfer_avoids_overflow);
  RUN(given_sleep_for_when_awaited_then_elapses_at_least_duration);
  RUN(given_sleep_with_cancel_when_cancelled_early_then_wakes_immediately);
  RUN(given_bounded_channel_when_producers_and_consumer_run_then_preserves_all_items);
  RUN(given_channel_when_closed_with_waiting_receiver_then_returns_nullopt);
  RUN(given_channel_when_cancelled_while_waiting_then_returns_cancelled_error);
  return check::finish("test_runtime_channel");
}
