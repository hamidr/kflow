#include "check.hpp"
#include "klisp.hpp"
#include "lazyflow/klisp_bridge.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

namespace {

using namespace std::chrono_literals;

template <class T>
T ok_klisp(klisp::result<T> res, const char *label) {
  if (!res) {
    auto msg = res.error().message();
    std::fprintf(stderr, "klisp error in %s: %.*s\n", label, static_cast<int>(msg.size()),
                 msg.data());
    std::abort();
  }
  return std::move(res).value();
}

klisp::Value make_int(std::int64_t v) { return ok_klisp(klisp::Value::integer(v), "make_int"); }

klisp::Dialect make_test_dialect() {
  auto builder = ok_klisp(klisp::DialectBuilder::create(), "DialectBuilder::create");
  auto int_t = ok_klisp(klisp::Type::integer(), "Type::integer");
  auto unit_t = ok_klisp(klisp::Type::unit(), "Type::unit");
  (void)builder.pipe_source("events", {int_t}, int_t);
  (void)builder.command("enrich", {int_t}, int_t);
  (void)builder.command("record", {int_t}, unit_t);
  return ok_klisp(builder.build(), "DialectBuilder::build");
}

void given_host_source_effectful_map_take_fold_when_driven_then_matches_pipe_app() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(klisp::declare_with(dialect, "sum_top",
                                         "(fn [^int n] "
                                         "  (pipe/fold "
                                         "    (pipe/take "
                                         "      (pipe/map "
                                         "        (pipe/filter (events n) (fn [x] (> x 1))) "
                                         "        (fn [x] (enrich x))) "
                                         "      3) "
                                         "    0 "
                                         "    (fn [acc x] (+ acc x))))"),
                     "sum_top");

  lazyflow::klisp_bridge::PipeRegistry registry;
  registry.register_source(
      "events",
      [](const std::vector<klisp::Value> &args)
          -> lazyflow::Result<lazyflow::Pipe<klisp::Value>, lazyflow::PipeError> {
        std::int64_t n = args[0].as_int().value();
        std::vector<klisp::Value> items;
        for (std::int64_t i = 1; i <= n; ++i) {
          items.push_back(make_int(i));
        }
        return lazyflow::Result<lazyflow::Pipe<klisp::Value>, lazyflow::PipeError>::ok(
            lazyflow::Pipe<klisp::Value>::from_vec(std::move(items)));
      });
  registry.register_command(
      "enrich",
      [](std::vector<klisp::Value> args)
          -> lazyflow::Task<lazyflow::Result<klisp::Value, std::string>> {
        co_await lazyflow::Runtime::current()->yield();
        std::int64_t x = args[0].as_int().value();
        co_return lazyflow::Result<klisp::Value, std::string>::ok(make_int(x * 10));
      });

  lazyflow::Runtime rt(2);
  auto res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {make_int(6)}, registry));
  CHECK(res.has_value());
  if (res.has_value()) {
    CHECK(ok_klisp(res.value().as_int(), "sum_top int") == 90);
  }
}

void given_stage_fail_with_recover_when_driven_then_preserves_typed_failure() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(dialect, "safe_collect",
                          "(fn [^(list int) xs] "
                          "  (recover "
                          "    (pipe/collect "
                          "      (pipe/map (pipe/from-list xs) "
                          "                (fn [x] (if (< x 0) (fail \"negative\") (* x 2))))) "
                          "    err []))"),
      "safe_collect");

  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::Runtime rt(2);

  auto ok_list = ok_klisp(klisp::Value::list({make_int(1), make_int(2), make_int(3)}), "ok_list");
  auto ok_res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {ok_list}, registry));
  CHECK(ok_res.has_value());
  if (ok_res.has_value()) {
    CHECK(ok_klisp(ok_res.value().to_edn(), "ok_edn") == "[2 4 6]");
  }

  auto bad_list =
      ok_klisp(klisp::Value::list({make_int(1), make_int(-5), make_int(3)}), "bad_list");
  auto bad_res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {bad_list}, registry));
  CHECK(bad_res.has_value());
  if (bad_res.has_value()) {
    CHECK(ok_klisp(bad_res.value().to_edn(), "bad_edn") == "[]");
  }
}

void given_iterate_unfold_scan_chunks_enumerate_zip_merge_when_driven_then_succeed() {
  auto dialect = make_test_dialect();
  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::Runtime rt(4);

  auto iter_fn = ok_klisp(
      klisp::declare_with(
          dialect, "iter_test",
          "(fn [] (pipe/collect (pipe/take (pipe/drop (pipe/iterate 1 (fn [x] (* x 2))) 1) 4)))"),
      "iter_test");
  auto iter_res = rt.block_on(lazyflow::klisp_bridge::drive(iter_fn, {}, registry));
  CHECK(iter_res.has_value());
  if (iter_res.has_value()) {
    CHECK(ok_klisp(iter_res.value().to_edn(), "iter_edn") == "[2 4 8 16]");
  }

  auto scan_chunks_fn = ok_klisp(
      klisp::declare_with(
          dialect, "scan_chunks",
          "(fn [] (pipe/collect (pipe/chunks (pipe/scan (pipe/from-list [1 2 3 4]) 0 (fn [a x] (+ a x))) 2)))"),
      "scan_chunks");
  auto sc_res = rt.block_on(lazyflow::klisp_bridge::drive(scan_chunks_fn, {}, registry));
  CHECK(sc_res.has_value());
  if (sc_res.has_value()) {
    CHECK(ok_klisp(sc_res.value().to_edn(), "scan_chunks_edn") == "[[1 3] [6 10]]");
  }

  auto flat_zip_fn = ok_klisp(
      klisp::declare_with(
          dialect, "flat_zip",
          "(fn [] (pipe/count (pipe/zip (pipe/flat-map (pipe/from-list [1 2]) (fn [x] (pipe/from-list (cons x (cons (* x 10) []))))) (pipe/from-list [100 200 300]))))"),
      "flat_zip");
  auto fz_res = rt.block_on(lazyflow::klisp_bridge::drive(flat_zip_fn, {}, registry));
  CHECK(fz_res.has_value());
  if (fz_res.has_value()) {
    CHECK(ok_klisp(fz_res.value().as_int(), "flat_zip int") == 3);
  }

  auto merge_fn = ok_klisp(
      klisp::declare_with(
          dialect, "merge_count",
          "(fn [] (pipe/count (pipe/merge (cons (pipe/from-list [1 2]) (cons (pipe/from-list [3 4 5]) [])))))"),
      "merge_count");
  auto m_res = rt.block_on(lazyflow::klisp_bridge::drive(merge_fn, {}, registry));
  CHECK(m_res.has_value());
  if (m_res.has_value()) {
    CHECK(ok_klisp(m_res.value().as_int(), "merge_count int") == 5);
  }
}

void given_for_each_with_command_when_driven_then_invokes_handler_per_element() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(
          dialect, "run_fe",
          "(fn [] (pipe/for-each (pipe/from-list [10 20 30]) (fn [x] (record x))))"),
      "run_fe");

  auto total = std::make_shared<std::atomic<std::int64_t>>(0);
  lazyflow::klisp_bridge::PipeRegistry registry;
  registry.register_command(
      "record",
      [total](std::vector<klisp::Value> args)
          -> lazyflow::Task<lazyflow::Result<klisp::Value, std::string>> {
        total->fetch_add(args[0].as_int().value(), std::memory_order_relaxed);
        co_return lazyflow::Result<klisp::Value, std::string>::ok(klisp::Value::unit().value());
      });

  lazyflow::Runtime rt(2);
  auto res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {}, registry));
  CHECK(res.has_value());
  if (res.has_value()) {
    CHECK(ok_klisp(res.value().as_int(), "for_each count") == 3);
  }
  CHECK(total->load(std::memory_order_relaxed) == 60);
}

void given_max_elements_limit_when_exceeded_then_fails_with_budget_error() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(
          dialect, "too_many",
          "(fn [] (pipe/collect (pipe/take (pipe/iterate 0 (fn [x] (+ x 1))) 100)))"),
      "too_many");

  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::klisp_bridge::PipeLimits limits;
  limits.max_elements = 10;

  lazyflow::Runtime rt(2);
  auto res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {}, registry, limits));
  CHECK(!res.has_value());
}

void given_timeout_stage_when_source_too_slow_then_fails_with_timeout() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(
          dialect, "slow_pipe",
          "(fn [] (pipe/collect (pipe/timeout (pipe/delay-by (pipe/from-list [1 2]) 120) 20)))"),
      "slow_pipe");

  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::Runtime rt(2);
  auto res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {}, registry));
  CHECK(!res.has_value());
}

void given_pure_stage_chain_when_planned_then_fuses_into_single_op_and_splits_on_effects() {
  auto dialect = make_test_dialect();
  auto pure_fn = ok_klisp(
      klisp::declare_with(
          dialect, "pure_chain",
          "(fn [] "
          "  (pipe/map "
          "    (pipe/filter-map "
          "      (pipe/filter "
          "        (pipe/map (pipe/from-list [1 2 3 4 5]) (fn [x] (+ x 1))) "
          "        (fn [x] (> x 2))) "
          "      (fn [x] (if (> x 3) (some (* x 10)) nil))) "
          "    (fn [x] (+ x 1))))"),
      "pure_chain");

  auto pure_out = pure_fn.call({});
  CHECK(pure_out.result.has_value());
  auto pure_pipe = ok_klisp(pure_out.result.value().as_pipe(), "pure_pipe");
  auto pure_plan = lazyflow::klisp_bridge::plan_lowered_ops(pure_fn, pure_pipe);
  CHECK(pure_plan.has_value());
  if (pure_plan.has_value()) {
    CHECK(pure_plan.value().size() == 1);
    CHECK(pure_plan.value()[0].is_fused());
  }

  auto collect_fn = ok_klisp(
      klisp::declare_with(
          dialect, "pure_chain_collect",
          "(fn [] "
          "  (pipe/collect "
          "    (pipe/map "
          "      (pipe/filter-map "
          "        (pipe/filter "
          "          (pipe/map (pipe/from-list [1 2 3 4 5]) (fn [x] (+ x 1))) "
          "          (fn [x] (> x 2))) "
          "        (fn [x] (if (> x 3) (some (* x 10)) nil))) "
          "      (fn [x] (+ x 1)))))"),
      "pure_chain_collect");
  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::Runtime rt(2);
  auto collected = rt.block_on(lazyflow::klisp_bridge::drive(collect_fn, {}, registry));
  CHECK(collected.has_value());
  if (collected.has_value()) {
    CHECK(ok_klisp(collected.value().to_edn(), "pure_chain_edn") == "[41 51 61]");
  }

  auto mixed_fn = ok_klisp(
      klisp::declare_with(
          dialect, "mixed_chain",
          "(fn [] "
          "  (pipe/map "
          "    (pipe/map "
          "      (pipe/filter (pipe/from-list [1 2 3]) (fn [x] (> x 0))) "
          "      (fn [x] (enrich x))) "
          "    (fn [x] (+ x 1))))"),
      "mixed_chain");
  auto mixed_out = mixed_fn.call({});
  CHECK(mixed_out.result.has_value());
  auto mixed_pipe = ok_klisp(mixed_out.result.value().as_pipe(), "mixed_pipe");
  auto mixed_plan = lazyflow::klisp_bridge::plan_lowered_ops(mixed_fn, mixed_pipe);
  CHECK(mixed_plan.has_value());
  if (mixed_plan.has_value()) {
    CHECK(mixed_plan.value().size() == 3);
    CHECK(mixed_plan.value()[0].is_fused());
    CHECK(!mixed_plan.value()[1].is_fused());
    CHECK(mixed_plan.value()[2].is_fused());
  }
}

void given_branched_pipe_with_shared_prefix_when_planned_then_reuses_fused_segment() {
  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(
          dialect, "shared_prefix",
          "(fn [] "
          "  (let [base (pipe/filter (pipe/map (pipe/from-list [1 2 3 4]) (fn [x] (* x 2))) (fn [x] (> x 2))) "
          "        left (pipe/map base (fn [x] (+ x 1))) "
          "        right (pipe/map base (fn [x] (+ x 10)))] "
          "    (pipe/merge (cons left (cons right [])))))"),
      "shared_prefix");

  auto out = fn.call({});
  CHECK(out.result.has_value());
  auto merged = ok_klisp(out.result.value().as_pipe(), "merged_pipe");
  auto left_pipe = ok_klisp(merged.head_input(0), "left_pipe");
  auto right_pipe = ok_klisp(merged.head_input(1), "right_pipe");

  lazyflow::klisp_bridge::PrefixCache cache;
  auto left_plan = lazyflow::klisp_bridge::plan_lowered_ops(fn, left_pipe, &cache);
  auto right_plan = lazyflow::klisp_bridge::plan_lowered_ops(fn, right_pipe, &cache);
  CHECK(left_plan.has_value() && right_plan.has_value());
  if (left_plan.has_value() && right_plan.has_value()) {
    CHECK(left_plan.value().size() == 1);
    CHECK(right_plan.value().size() == 1);
    auto left_steps = left_plan.value()[0].fused_run->last.steps;
    auto right_earlier = right_plan.value()[0].fused_run->earlier;
    CHECK(left_steps != nullptr);
    CHECK(right_earlier != nullptr);
    if (right_earlier != nullptr) {
      CHECK(right_earlier->last.steps.get() == left_steps.get());
      CHECK(right_earlier->last.len == 2);
    }
  }
}

void given_value_heap_budget_when_collect_exceeds_cap_then_fails_and_releases_to_zero() {
  class AtomicBudget final : public lazyflow::MemoryBudget {
   public:
    explicit AtomicBudget(std::size_t cap) : cap_(cap) {}
    lazyflow::Result<void, lazyflow::MemoryExceeded> charge(std::size_t bytes) override {
      std::size_t cur = used_.load(std::memory_order_relaxed);
      for (;;) {
        if (bytes > cap_ || cur > cap_ - bytes) {
          return lazyflow::Result<void, lazyflow::MemoryExceeded>::err(lazyflow::MemoryExceeded{});
        }
        if (used_.compare_exchange_weak(cur, cur + bytes, std::memory_order_acq_rel,
                                        std::memory_order_relaxed)) {
          return lazyflow::Result<void, lazyflow::MemoryExceeded>::ok();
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

  auto dialect = make_test_dialect();
  auto fn = ok_klisp(
      klisp::declare_with(
          dialect, "big_strings",
          "(fn [] (pipe/collect (pipe/from-list [\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\" \"cccccccccccccccccccccccccccccccc\"])))"),
      "big_strings");

  auto budget = std::make_shared<AtomicBudget>(64);
  lazyflow::klisp_bridge::PipeRegistry registry;
  lazyflow::klisp_bridge::PipeLimits limits;
  limits.budget = budget;

  lazyflow::Runtime rt(2);
  auto res = rt.block_on(lazyflow::klisp_bridge::drive(fn, {}, registry, limits));
  CHECK(!res.has_value());
  CHECK(budget->used() == 0);
}

}

int main() {
  if (!klisp::abi_matches()) {
    return 2;
  }
  RUN(given_host_source_effectful_map_take_fold_when_driven_then_matches_pipe_app);
  RUN(given_stage_fail_with_recover_when_driven_then_preserves_typed_failure);
  RUN(given_iterate_unfold_scan_chunks_enumerate_zip_merge_when_driven_then_succeed);
  RUN(given_for_each_with_command_when_driven_then_invokes_handler_per_element);
  RUN(given_max_elements_limit_when_exceeded_then_fails_with_budget_error);
  RUN(given_timeout_stage_when_source_too_slow_then_fails_with_timeout);
  RUN(given_pure_stage_chain_when_planned_then_fuses_into_single_op_and_splits_on_effects);
  RUN(given_branched_pipe_with_shared_prefix_when_planned_then_reuses_fused_segment);
  RUN(given_value_heap_budget_when_collect_exceeds_cap_then_fails_and_releases_to_zero);
  return check::finish("test_klisp_bridge");
}
