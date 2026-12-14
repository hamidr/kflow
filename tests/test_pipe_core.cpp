#include "check.hpp"
#include "lazyflow/lazyflow.hpp"

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace lazyflow;

class AtomicBudget final : public MemoryBudget {
 public:
  explicit AtomicBudget(std::size_t cap) : cap_(cap) {}

  Result<void, MemoryExceeded> charge(std::size_t bytes) override {
    std::size_t cur = used_.load(std::memory_order_relaxed);
    for (;;) {
      if (bytes > cap_ || cur > cap_ - bytes) {
        return Result<void, MemoryExceeded>::err(MemoryExceeded{});
      }
      if (used_.compare_exchange_weak(cur, cur + bytes, std::memory_order_acq_rel,
                                      std::memory_order_relaxed)) {
        return Result<void, MemoryExceeded>::ok();
      }
    }
  }

  void release(std::size_t bytes) noexcept override {
    used_.fetch_sub(bytes, std::memory_order_acq_rel);
  }

  std::size_t used() const noexcept { return used_.load(std::memory_order_acquire); }

 private:
  std::size_t cap_;
  std::atomic<std::size_t> used_{0};
};

void given_from_vec_filter_map_take_when_collected_then_matches_expected() {
  Runtime rt(2);
  auto pipe = Pipe<int>::from_vec({1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
                  .filter([](const int &x) { return x % 2 == 0; })
                  .map([](int x) { return x * 10; })
                  .take(3);

  auto res = rt.block_on(pipe.collect());
  CHECK(res.has_value());
  CHECK((res.value() == std::vector<int>{20, 40, 60}));

  auto res2 = rt.block_on(pipe.collect());
  CHECK(res2.has_value());
  CHECK((res2.value() == std::vector<int>{20, 40, 60}));
}

void given_empty_and_once_when_terminals_run_then_behave_correctly() {
  Runtime rt(2);
  auto empty_first = rt.block_on(Pipe<int>::empty().first());
  CHECK(empty_first.has_value() && !empty_first.value().has_value());

  auto empty_count = rt.block_on(Pipe<int>::empty().count());
  CHECK(empty_count.has_value() && empty_count.value() == 0);

  auto once_first = rt.block_on(Pipe<int>::once(77).first());
  CHECK(once_first.has_value() && once_first.value().has_value() && *once_first.value() == 77);
}

void given_iterate_and_unfold_when_taken_then_produce_lazy_sequences() {
  Runtime rt(2);
  auto powers = rt.block_on(Pipe<int>::iterate(1, [](const int &x) { return x * 2; })
                                .drop(1)
                                .take(4)
                                .collect());
  CHECK(powers.has_value());
  CHECK((powers.value() == std::vector<int>{2, 4, 8, 16}));

  auto unfolded = rt.block_on(
      Pipe<int>::unfold(0, [](int s) -> std::optional<std::pair<int, int>> {
        if (s >= 4) {
          return std::nullopt;
        }
        return std::make_pair(s * 10, s + 1);
      }).collect());
  CHECK(unfolded.has_value());
  CHECK((unfolded.value() == std::vector<int>{0, 10, 20, 30}));
}

void given_flat_map_scan_chunks_enumerate_when_collected_then_transform_accurately() {
  Runtime rt(2);

  auto expanded = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3})
          .flat_map([](int x) { return Pipe<int>::from_vec({x, x * 10}); })
          .collect());
  CHECK(expanded.has_value());
  CHECK((expanded.value() == std::vector<int>{1, 10, 2, 20, 3, 30}));

  auto scanned = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3, 4})
          .scan(0, [](int acc, int x) { return std::make_pair(acc + x, acc + x); })
          .collect());
  CHECK(scanned.has_value());
  CHECK((scanned.value() == std::vector<int>{1, 3, 6, 10}));

  auto chunked = rt.block_on(Pipe<int>::from_vec({1, 2, 3, 4, 5}).chunks(2).collect());
  CHECK(chunked.has_value());
  CHECK(chunked.value().size() == 3);
  if (chunked.value().size() == 3) {
    CHECK((chunked.value()[0] == std::vector<int>{1, 2}));
    CHECK((chunked.value()[1] == std::vector<int>{3, 4}));
    CHECK((chunked.value()[2] == std::vector<int>{5}));
  }

  auto enumerated = rt.block_on(Pipe<std::string>::from_vec({"a", "b"}).enumerate().collect());
  CHECK(enumerated.has_value());
  CHECK(enumerated.value().size() == 2);
  if (enumerated.value().size() == 2) {
    CHECK(enumerated.value()[0].first == 0 && enumerated.value()[0].second == "a");
    CHECK(enumerated.value()[1].first == 1 && enumerated.value()[1].second == "b");
  }
}

void given_filter_map_take_while_try_map_when_run_then_handle_values_and_errors() {
  Runtime rt(2);

  auto fm = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3, 4})
          .filter_map([](int x) -> std::optional<int> {
            if (x % 2 == 0) {
              return x * 3;
            }
            return std::nullopt;
          })
          .collect());
  CHECK(fm.has_value());
  CHECK((fm.value() == std::vector<int>{6, 12}));

  auto tw = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3, 10, 4})
          .take_while([](const int &x) { return x < 5; })
          .collect());
  CHECK(tw.has_value());
  CHECK((tw.value() == std::vector<int>{1, 2, 3}));

  auto failed = rt.block_on(
      Pipe<int>::from_vec({1, -2, 3})
          .try_map([](int x) -> Result<int, PipeError> {
            if (x < 0) {
              return Result<int, PipeError>::err(PipeError::custom_message("negative"));
            }
            return Result<int, PipeError>::ok(x * 2);
          })
          .collect());
  CHECK(!failed.has_value());
  if (!failed.has_value()) {
    CHECK(failed.error().message() == "negative");
  }
}

void given_zip_and_merge_when_collected_then_combine_streams() {
  Runtime rt(4);

  auto zipped = rt.block_on(
      Pipe<int>::zip(Pipe<int>::from_vec({1, 2, 3}), Pipe<std::string>::from_vec({"x", "y"}))
          .collect());
  CHECK(zipped.has_value());
  CHECK(zipped.value().size() == 2);
  if (zipped.value().size() == 2) {
    CHECK(zipped.value()[0].first == 1 && zipped.value()[0].second == "x");
    CHECK(zipped.value()[1].first == 2 && zipped.value()[1].second == "y");
  }

  auto merged = rt.block_on(
      Pipe<int>::merge({Pipe<int>::from_vec({1, 2, 3}), Pipe<int>::from_vec({10, 20, 30})})
          .collect());
  CHECK(merged.has_value());
  if (merged.has_value()) {
    auto v = merged.value();
    std::sort(v.begin(), v.end());
    CHECK((v == std::vector<int>{1, 2, 3, 10, 20, 30}));
  }
}

void given_fold_and_for_each_when_run_then_consume_all_elements() {
  Runtime rt(2);
  auto sum = rt.block_on(
      Pipe<int>::from_vec({1, 2, 3, 4}).fold(0, [](int acc, int x) { return acc + x; }));
  CHECK(sum.has_value() && sum.value() == 10);

  int side = 0;
  auto fe = rt.block_on(Pipe<int>::from_vec({5, 6, 7}).for_each([&side](int x) { side += x; }));
  CHECK(fe.has_value() && side == 18);
}

void given_memory_budget_when_collect_exceeds_cap_then_fails_and_releases_to_zero() {
  Runtime rt(2);
  auto budget = std::make_shared<AtomicBudget>(64);
  auto ctx = std::make_shared<MemoryContext>(budget);
  ctx->with_sizer<std::string>([](const std::string &s) { return sizeof(std::string) + s.size(); });

  std::vector<std::string> items(10, std::string(32, 'x'));
  auto res = rt.block_on(Pipe<std::string>::from_vec(items).with_memory_budget(ctx).collect());
  CHECK(!res.has_value());
  if (!res.has_value()) {
    CHECK(res.error().kind() == PipeErrorKind::MemoryExceeded);
  }
  CHECK(budget->used() == 0);
}

void given_cancel_token_when_cancelled_before_pull_then_stops_gracefully() {
  Runtime rt(2);
  CancelToken token;
  token.cancel();
  auto res = rt.block_on(Pipe<int>::from_vec({1, 2, 3}).with_cancel(token).collect());
  CHECK(res.has_value() && res.value().empty());
}

void given_custom_pull_operator_when_wrapped_with_from_pull_then_streams_chunks() {
  class RangePull final : public PullOperator<int> {
   public:
    RangePull(int start, int end) : cur_(start), end_(end) {}

    Task<Result<std::optional<std::vector<int>>, PipeError>> next_chunk() override {
      if (cur_ >= end_) {
        co_return Result<std::optional<std::vector<int>>, PipeError>::ok(std::nullopt);
      }
      int next = std::min(cur_ + 2, end_);
      std::vector<int> chunk;
      for (int i = cur_; i < next; ++i) {
        chunk.push_back(i);
      }
      cur_ = next;
      co_return Result<std::optional<std::vector<int>>, PipeError>::ok(std::move(chunk));
    }

   private:
    int cur_;
    int end_;
  };

  Runtime rt(2);
  auto pipe = Pipe<int>::from_pull([]() { return std::make_unique<RangePull>(1, 6); });
  auto res = rt.block_on(pipe.collect());
  CHECK(res.has_value());
  CHECK((res.value() == std::vector<int>{1, 2, 3, 4, 5}));
}

}

int main() {
  RUN(given_from_vec_filter_map_take_when_collected_then_matches_expected);
  RUN(given_empty_and_once_when_terminals_run_then_behave_correctly);
  RUN(given_iterate_and_unfold_when_taken_then_produce_lazy_sequences);
  RUN(given_flat_map_scan_chunks_enumerate_when_collected_then_transform_accurately);
  RUN(given_filter_map_take_while_try_map_when_run_then_handle_values_and_errors);
  RUN(given_zip_and_merge_when_collected_then_combine_streams);
  RUN(given_fold_and_for_each_when_run_then_consume_all_elements);
  RUN(given_memory_budget_when_collect_exceeds_cap_then_fails_and_releases_to_zero);
  RUN(given_cancel_token_when_cancelled_before_pull_then_stops_gracefully);
  RUN(given_custom_pull_operator_when_wrapped_with_from_pull_then_streams_chunks);
  return check::finish("test_pipe_core");
}
