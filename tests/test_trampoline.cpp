#include "check.hpp"
#include "lazyflow/budget.hpp"
#include "lazyflow/runtime.hpp"
#include "lazyflow/trampoline.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <vector>

namespace {

using namespace lazyflow;
using namespace std::chrono_literals;

class VecSourceOp final : public StepOperator {
 public:
  explicit VecSourceOp(std::vector<int> items) : items_(std::move(items)) {}

  StepAction step(StepInput) override {
    if (done_) {
      return StepAction::emit(std::nullopt);
    }
    done_ = true;
    return StepAction::emit(pack_chunk(std::move(items_)));
  }

 private:
  std::vector<int> items_;
  bool done_ = false;
};

class AddOneOp final : public StepOperator {
 public:
  explicit AddOneOp(std::unique_ptr<StepOperator> child) : child_(std::move(child)) {}

  StepAction step(StepInput input) override {
    switch (input.kind) {
      case StepInputKind::Start:
        return StepAction::pull_child(0);
      case StepInputKind::Chunk: {
        if (!input.chunk.has_value()) {
          return StepAction::emit(std::nullopt);
        }
        auto vec = unpack_chunk<int>(std::move(*input.chunk));
        for (int &x : vec) {
          x += 1;
        }
        return StepAction::emit(pack_chunk(std::move(vec)));
      }
      case StepInputKind::Error:
        return StepAction::fail(std::move(*input.error));
      case StepInputKind::SubChunk:
        std::abort();
    }
    std::abort();
  }

  std::unique_ptr<StepOperator> take_child(std::size_t) override { return std::move(child_); }

  void put_child(std::size_t, std::unique_ptr<StepOperator> child) override {
    child_ = std::move(child);
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    if (child_) {
      out.push_back(std::move(child_));
    }
  }

 private:
  std::unique_ptr<StepOperator> child_;
};

class SlowAsyncOp final : public StepOperator {
 public:
  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::await_fut([]() -> StepFuture {
        co_await Runtime::current()->sleep_for(200ms);
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::vector<int>{1}));
      }());
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    std::abort();
  }
};

class TimeoutGuardOp final : public StepOperator {
 public:
  TimeoutGuardOp(std::unique_ptr<StepOperator> child, Runtime::Duration dur)
      : child_(std::move(child)), dur_(dur) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child_guarded(0, StepGuard{Runtime::Clock::now() + dur_});
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    std::abort();
  }

  std::unique_ptr<StepOperator> take_child(std::size_t) override { return std::move(child_); }
  void put_child(std::size_t, std::unique_ptr<StepOperator> c) override { child_ = std::move(c); }
  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    if (child_) {
      out.push_back(std::move(child_));
    }
  }

 private:
  std::unique_ptr<StepOperator> child_;
  Runtime::Duration dur_;
};

void given_deep_plan_graph_when_materialized_and_pulled_then_runs_iteratively() {
  auto plan = PlanNode::leaf([](const MaterializeCtx &) {
    return std::make_unique<VecSourceOp>(std::vector<int>{1, 2, 3});
  });

  constexpr int depth = 2500;
  for (int i = 0; i < depth; ++i) {
    plan = PlanNode::unary(plan, [](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
      return std::make_unique<AddOneOp>(std::move(child));
    });
  }

  Runtime rt(2);
  auto out = rt.block_on([](std::shared_ptr<PlanNode> p) -> Task<Result<std::vector<int>, PipeError>> {
    PullDriver driver(PlanNode::materialize(p));
    std::vector<int> collected;
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<std::vector<int>, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<int>(std::move(*res.value()));
      collected.insert(collected.end(), chunk.begin(), chunk.end());
    }
    co_return Result<std::vector<int>, PipeError>::ok(std::move(collected));
  }(plan));

  CHECK(out.has_value());
  if (out.has_value()) {
    CHECK(out.value().size() == 3);
    CHECK(out.value()[0] == 1 + depth);
    CHECK(out.value()[1] == 2 + depth);
    CHECK(out.value()[2] == 3 + depth);
  }
}

void given_nested_budgets_when_materialized_then_outer_budget_wins() {
  class DummyBudget final : public MemoryBudget {
   public:
    Result<void, MemoryExceeded> charge(std::size_t) override {
      return Result<void, MemoryExceeded>::ok();
    }
    void release(std::size_t) noexcept override {}
  };

  auto inner_ctx = std::make_shared<MemoryContext>(std::make_shared<DummyBudget>());
  auto outer_ctx = std::make_shared<MemoryContext>(std::make_shared<DummyBudget>());
  std::shared_ptr<MemoryContext> observed;

  auto leaf = PlanNode::leaf([&observed](const MaterializeCtx &ctx) {
    observed = ctx.budget;
    return std::make_unique<VecSourceOp>(std::vector<int>{});
  });
  auto inner = PlanNode::with_budget(leaf, inner_ctx);
  auto outer = PlanNode::with_budget(inner, outer_ctx);

  auto op = PlanNode::materialize(outer);
  drop_operator(std::move(op));
  CHECK(observed.get() == outer_ctx.get());
}

void given_timeout_guard_when_async_child_exceeds_deadline_then_fails_with_timeout() {
  auto leaf = PlanNode::leaf(
      [](const MaterializeCtx &) { return std::make_unique<SlowAsyncOp>(); });
  auto guarded = PlanNode::unary(
      leaf, [](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
        return std::make_unique<TimeoutGuardOp>(std::move(child), 25ms);
      });

  Runtime rt(2);
  auto res = rt.block_on([](std::shared_ptr<PlanNode> g) -> Task<Result<std::optional<AnyChunk>, PipeError>> {
    PullDriver driver(PlanNode::materialize(g));
    co_return co_await driver.next_chunk();
  }(guarded));

  CHECK(!res.has_value());
  if (!res.has_value()) {
    CHECK(res.error().kind() == PipeErrorKind::Timeout);
  }
}

}

int main() {
  RUN(given_deep_plan_graph_when_materialized_and_pulled_then_runs_iteratively);
  RUN(given_nested_budgets_when_materialized_then_outer_budget_wins);
  RUN(given_timeout_guard_when_async_child_exceeds_deadline_then_fails_with_timeout);
  return check::finish("test_trampoline");
}
